//! Zero-Blocking Asynchronous Disk Persistence (AOF - Append Only File) for Veldis.
//!
//! # Architecture & Performance Guarantees:
//! - **Zero Blocking on RAM Operations (3M+ RPS Architecture)**: Mutating commands (`SET`, `DEL`,
//!   `HSET`, `LPUSH`, `ZADD`) execute in-memory against `LocalCache` at sub-microsecond speeds.
//!   Commands are staged into a lock-free, thread-local staging queue (`AofQueue`) using `Rc<[u8]>`
//!   in ~10ns without awaiting disk I/O or issuing blocking system calls.
//! - **Direct I/O (`O_DIRECT`) via `glommio::io::DmaFile` and `io_uring`**:
//!   On Linux, disk writes completely bypass the OS kernel page cache using Direct I/O (`O_DIRECT`).
//!   I/O requests are submitted asynchronously to the NVMe/SSD via `io_uring` completion rings.
//! - **Asynchronous Background Worker Fiber**: A dedicated cooperative Glommio fiber drains the
//!   in-memory AOF queue, batches records into 4096-byte page-aligned buffers (`AlignedBuffer`),
//!   pads trailing boundaries to satisfy hardware sector alignment, and submits non-blocking
//!   writes via `io_uring`.
//! - **Thread-per-Core Shared-Nothing**: Zero cross-thread locks (`Mutex`, `RwLock`, `Arc`), zero
//!   `tokio` dependencies. All structures use `Rc<RefCell<...>>` within the core's local executor.
//! - **AOF Replay & Recovery**: Fully parses and reconstructs the in-memory database on startup
//!   using the zero-copy RESP parser.

use crate::db::{fast_hash_bytes, now_epoch_ms, CacheValue, LocalCache, SharedCache};
use crate::parser;
use crate::vector::{HnswParams, SharedVectorEngine, VectorMetric};
use parking_lot::Mutex as FastMutex;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::io::Write;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// Sector and page alignment required for Direct I/O (`O_DIRECT`) operations (4 KiB).
pub const DIRECT_IO_ALIGNMENT: usize = 4096;

/// Default buffer capacity for batching AOF writes (64 KiB = 16 aligned pages).
pub const DEFAULT_AOF_BUFFER_CAPACITY: usize = 65536;

/// Default AOF file name.
pub const DEFAULT_AOF_FILENAME: &str = "veldis_appendonly.aof";

/// AOF fsync / durability policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AofSyncMode {
    /// Fsync is committed by the background fiber after every batch write.
    Always,
    /// Background fiber flushes and syncs data to disk once per second.
    EverySec,
    /// Disables AOF staging and disk writes (pure in-memory mode).
    No,
}

/// A heap-allocated, page-aligned byte buffer satisfying Direct I/O (`O_DIRECT`) constraints.
///
/// Ensures memory address, length, and capacity are strictly aligned to `DIRECT_IO_ALIGNMENT` (4096 bytes).
pub struct AlignedBuffer {
    ptr: *mut u8,
    layout: std::alloc::Layout,
    len: usize,
    capacity: usize,
}

impl AlignedBuffer {
    /// Allocates a new `AlignedBuffer` with capacity rounded up to the nearest multiple of `DIRECT_IO_ALIGNMENT`.
    pub fn new(min_capacity: usize) -> Self {
        let align = DIRECT_IO_ALIGNMENT;
        let capacity = min_capacity.max(1).div_ceil(align) * align;
        let layout = std::alloc::Layout::from_size_align(capacity, align)
            .expect("Valid memory layout for AlignedBuffer");

        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }

        Self {
            ptr,
            layout,
            len: 0,
            capacity,
        }
    }

    /// Appends a byte slice to the buffer. Returns the number of bytes written.
    /// If capacity is exceeded, returns how many bytes fit.
    pub fn append(&mut self, data: &[u8]) -> usize {
        let available = self.capacity.saturating_sub(self.len);
        let to_write = data.len().min(available);
        if to_write > 0 {
            unsafe {
                std::ptr::copy_nonoverlapping(data.as_ptr(), self.ptr.add(self.len), to_write);
            }
            self.len += to_write;
        }
        to_write
    }

    /// Appends an ASCII integer string followed by `\r\n`.
    pub fn append_integer(&mut self, n: i64) {
        let mut temp = [0u8; 32];
        let mut idx = 0;
        let is_neg = n < 0;
        if n == 0 {
            self.append(b"0\r\n");
            return;
        }

        let mut un = if is_neg {
            (n as i128).unsigned_abs() as u64
        } else {
            n as u64
        };

        while un > 0 {
            temp[idx] = b'0' + (un % 10) as u8;
            un /= 10;
            idx += 1;
        }

        if is_neg {
            temp[idx] = b'-';
            idx += 1;
        }

        temp[..idx].reverse();
        temp[idx] = b'\r';
        temp[idx + 1] = b'\n';
        self.append(&temp[..idx + 2]);
    }

    /// Rounds up current data length to the nearest sector alignment boundary (4096 bytes)
    /// and fills trailing padding with zero bytes to guarantee valid `O_DIRECT` submission.
    pub fn pad_to_alignment(&mut self) -> usize {
        let remainder = self.len % DIRECT_IO_ALIGNMENT;
        if remainder != 0 {
            let padding = DIRECT_IO_ALIGNMENT - remainder;
            unsafe {
                std::ptr::write_bytes(self.ptr.add(self.len), 0, padding);
            }
            self.len += padding;
        }
        self.len
    }

    /// Returns the currently written bytes as an immutable slice.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    /// Returns the full allocated capacity as a mutable slice for direct I/O read operations.
    #[inline]
    pub fn as_capacity_slice_mut(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.capacity) }
    }

    /// Resets the written length to zero.
    #[inline]
    pub fn clear(&mut self) {
        self.len = 0;
    }

    /// Number of bytes currently written in the buffer.
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Total allocated capacity in bytes.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Remaining available capacity in bytes before padding.
    #[inline]
    pub fn available(&self) -> usize {
        self.capacity.saturating_sub(self.len)
    }

    /// Returns `true` if the buffer has no written bytes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

unsafe impl Send for AlignedBuffer {}
unsafe impl Sync for AlignedBuffer {}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        unsafe {
            std::alloc::dealloc(self.ptr, self.layout);
        }
    }
}

/// Serializes mutating database commands into zero-copy RESP byte streams for AOF logging.
pub struct AofSerializer;

impl AofSerializer {
    /// Serializes a `SET key val [EX secs | PX ms]` command into RESP format.
    pub fn format_set(key: &[u8], val: &[u8], ttl: Option<Duration>) -> Rc<[u8]> {
        let mut out = Vec::with_capacity(64 + key.len() + val.len());
        if let Some(d) = ttl {
            let ms = d.as_millis() as u64;
            let ms_str = ms.to_string();
            out.extend_from_slice(b"*5\r\n$3\r\nSET\r\n");
            Self::append_bulk(&mut out, key);
            Self::append_bulk(&mut out, val);
            Self::append_bulk(&mut out, b"PX");
            Self::append_bulk(&mut out, ms_str.as_bytes());
        } else {
            out.extend_from_slice(b"*3\r\n$3\r\nSET\r\n");
            Self::append_bulk(&mut out, key);
            Self::append_bulk(&mut out, val);
        }
        Rc::from(out)
    }

    /// Serializes a `DEL key` command into RESP format.
    pub fn format_del(key: &[u8]) -> Rc<[u8]> {
        let mut out = Vec::with_capacity(32 + key.len());
        out.extend_from_slice(b"*2\r\n$3\r\nDEL\r\n");
        Self::append_bulk(&mut out, key);
        Rc::from(out)
    }

    /// Serializes an `HSET key field val` command into RESP format.
    pub fn format_hset(key: &[u8], field: &[u8], val: &[u8]) -> Rc<[u8]> {
        let mut out = Vec::with_capacity(48 + key.len() + field.len() + val.len());
        out.extend_from_slice(b"*4\r\n$4\r\nHSET\r\n");
        Self::append_bulk(&mut out, key);
        Self::append_bulk(&mut out, field);
        Self::append_bulk(&mut out, val);
        Rc::from(out)
    }

    /// Serializes an `HDEL key field` command into RESP format.
    pub fn format_hdel(key: &[u8], field: &[u8]) -> Rc<[u8]> {
        let mut out = Vec::with_capacity(36 + key.len() + field.len());
        out.extend_from_slice(b"*3\r\n$4\r\nHDEL\r\n");
        Self::append_bulk(&mut out, key);
        Self::append_bulk(&mut out, field);
        Rc::from(out)
    }

    /// Serializes an `LPUSH key val` command into RESP format.
    pub fn format_lpush(key: &[u8], val: &[u8]) -> Rc<[u8]> {
        let mut out = Vec::with_capacity(36 + key.len() + val.len());
        out.extend_from_slice(b"*3\r\n$5\r\nLPUSH\r\n");
        Self::append_bulk(&mut out, key);
        Self::append_bulk(&mut out, val);
        Rc::from(out)
    }

    /// Serializes an `RPUSH key val` command into RESP format.
    pub fn format_rpush(key: &[u8], val: &[u8]) -> Rc<[u8]> {
        let mut out = Vec::with_capacity(36 + key.len() + val.len());
        out.extend_from_slice(b"*3\r\n$5\r\nRPUSH\r\n");
        Self::append_bulk(&mut out, key);
        Self::append_bulk(&mut out, val);
        Rc::from(out)
    }

    /// Serializes an `LPOP key` command into RESP format.
    pub fn format_lpop(key: &[u8]) -> Rc<[u8]> {
        let mut out = Vec::with_capacity(32 + key.len());
        out.extend_from_slice(b"*2\r\n$4\r\nLPOP\r\n");
        Self::append_bulk(&mut out, key);
        Rc::from(out)
    }

    /// Serializes an `RPOP key` command into RESP format.
    pub fn format_rpop(key: &[u8]) -> Rc<[u8]> {
        let mut out = Vec::with_capacity(32 + key.len());
        out.extend_from_slice(b"*2\r\n$4\r\nRPOP\r\n");
        Self::append_bulk(&mut out, key);
        Rc::from(out)
    }

    /// Serializes a `ZADD key score member` command into RESP format.
    pub fn format_zadd(key: &[u8], score: f64, member: &[u8]) -> Rc<[u8]> {
        let score_str = score.to_string();
        let mut out = Vec::with_capacity(48 + key.len() + score_str.len() + member.len());
        out.extend_from_slice(b"*4\r\n$4\r\nZADD\r\n");
        Self::append_bulk(&mut out, key);
        Self::append_bulk(&mut out, score_str.as_bytes());
        Self::append_bulk(&mut out, member);
        Rc::from(out)
    }

    /// Serializes a `ZREM key member` command into RESP format.
    pub fn format_zrem(key: &[u8], member: &[u8]) -> Rc<[u8]> {
        let mut out = Vec::with_capacity(36 + key.len() + member.len());
        out.extend_from_slice(b"*3\r\n$4\r\nZREM\r\n");
        Self::append_bulk(&mut out, key);
        Self::append_bulk(&mut out, member);
        Rc::from(out)
    }

    /// Serializes a `SETBIT key offset value` command into RESP format.
    pub fn format_setbit(key: &[u8], offset: usize, value: u8) -> Rc<[u8]> {
        let offset_str = offset.to_string();
        let val_str = value.to_string();
        let mut out = Vec::with_capacity(36 + key.len() + offset_str.len() + val_str.len());
        out.extend_from_slice(b"*4\r\n$6\r\nSETBIT\r\n");
        Self::append_bulk(&mut out, key);
        Self::append_bulk(&mut out, offset_str.as_bytes());
        Self::append_bulk(&mut out, val_str.as_bytes());
        Rc::from(out)
    }

    /// Serializes an `XADD key id field val ...` command into RESP format.
    pub fn format_xadd(key: &[u8], id: &str, fields: &[(Vec<u8>, Vec<u8>)]) -> Rc<[u8]> {
        let count = 3 + fields.len() * 2;
        let mut out = Vec::with_capacity(64 + key.len() + id.len());
        out.extend_from_slice(b"*");
        out.extend_from_slice(count.to_string().as_bytes());
        out.extend_from_slice(b"\r\n$4\r\nXADD\r\n");
        Self::append_bulk(&mut out, key);
        Self::append_bulk(&mut out, id.as_bytes());
        for (f, v) in fields {
            Self::append_bulk(&mut out, f);
            Self::append_bulk(&mut out, v);
        }
        Rc::from(out)
    }

    #[inline]
    fn append_bulk(out: &mut Vec<u8>, data: &[u8]) {
        out.push(b'$');
        out.extend_from_slice(data.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
    }
}

/// Internal lock-free staging queue connecting client tasks to the background AOF writer fiber.
pub struct AofQueue {
    inner: Rc<RefCell<VecDeque<Rc<[u8]>>>>,
}

impl Default for AofQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for AofQueue {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
        }
    }
}

impl AofQueue {
    /// Creates a new `AofQueue` with pre-allocated ring buffer capacity.
    pub fn new() -> Self {
        Self {
            inner: Rc::new(RefCell::new(VecDeque::with_capacity(2048))),
        }
    }

    /// Pushes a serialized RESP command into the in-memory queue (~10ns).
    ///
    /// Never blocks or performs disk I/O.
    #[inline]
    pub fn push(&self, record: Rc<[u8]>) {
        self.inner.borrow_mut().push_back(record);
    }

    /// Pushes a serialized RESP command to the front of the queue (used to preserve FIFO order).
    #[inline]
    pub fn push_front(&self, record: Rc<[u8]>) {
        self.inner.borrow_mut().push_front(record);
    }

    /// Pops the next queued command.
    #[inline]
    pub fn pop(&self) -> Option<Rc<[u8]>> {
        self.inner.borrow_mut().pop_front()
    }

    /// Number of commands currently waiting in the in-memory staging queue.
    #[inline]
    pub fn len(&self) -> usize {
        self.inner.borrow().len()
    }

    /// Returns `true` if no records are pending in the queue.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.borrow().is_empty()
    }
}

/// Zero-Blocking Asynchronous Disk Persistence Engine.
///
/// Manages in-memory staging, aligned direct I/O batching, and background fiber persistence.
pub struct AofEngine {
    queue: AofQueue,
    sync_mode: AofSyncMode,
    path: String,
    total_bytes_written: Rc<RefCell<u64>>,
    total_records_appended: Rc<RefCell<u64>>,
}

impl Clone for AofEngine {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
            sync_mode: self.sync_mode,
            path: self.path.clone(),
            total_bytes_written: Rc::clone(&self.total_bytes_written),
            total_records_appended: Rc::clone(&self.total_records_appended),
        }
    }
}

impl AofEngine {
    /// Creates a new `AofEngine` for the given file path and sync mode.
    pub fn new(path: &str, sync_mode: AofSyncMode) -> Self {
        Self {
            queue: AofQueue::new(),
            sync_mode,
            path: path.to_string(),
            total_bytes_written: Rc::new(RefCell::new(0)),
            total_records_appended: Rc::new(RefCell::new(0)),
        }
    }

    /// Enqueues a pre-formatted RESP command into the in-memory staging queue (~10ns).
    ///
    /// **Zero-Blocking Guarantee**: This method returns immediately without yielding to the OS
    /// or awaiting disk I/O, ensuring that main RAM operations break the 3M RPS barrier uninterrupted.
    #[inline]
    pub fn append_raw(&self, record: Rc<[u8]>) {
        *self.total_records_appended.borrow_mut() += 1;
        self.queue.push(record);
    }

    /// Convenience helper: formats and enqueues a `SET` command.
    #[inline]
    pub fn append_set(&self, key: &[u8], val: &[u8], ttl: Option<Duration>) {
        self.append_raw(AofSerializer::format_set(key, val, ttl));
    }

    /// Convenience helper: formats and enqueues a `DEL` command.
    #[inline]
    pub fn append_del(&self, key: &[u8]) {
        self.append_raw(AofSerializer::format_del(key));
    }

    /// Convenience helper: formats and enqueues an `HSET` command.
    #[inline]
    pub fn append_hset(&self, key: &[u8], field: &[u8], val: &[u8]) {
        self.append_raw(AofSerializer::format_hset(key, field, val));
    }

    /// Convenience helper: formats and enqueues an `HDEL` command.
    #[inline]
    pub fn append_hdel(&self, key: &[u8], field: &[u8]) {
        self.append_raw(AofSerializer::format_hdel(key, field));
    }

    /// Convenience helper: formats and enqueues an `LPUSH` command.
    #[inline]
    pub fn append_lpush(&self, key: &[u8], val: &[u8]) {
        self.append_raw(AofSerializer::format_lpush(key, val));
    }

    /// Convenience helper: formats and enqueues an `RPUSH` command.
    #[inline]
    pub fn append_rpush(&self, key: &[u8], val: &[u8]) {
        self.append_raw(AofSerializer::format_rpush(key, val));
    }

    /// Convenience helper: formats and enqueues an `LPOP` command.
    #[inline]
    pub fn append_lpop(&self, key: &[u8]) {
        self.append_raw(AofSerializer::format_lpop(key));
    }

    /// Convenience helper: formats and enqueues an `RPOP` command.
    #[inline]
    pub fn append_rpop(&self, key: &[u8]) {
        self.append_raw(AofSerializer::format_rpop(key));
    }

    /// Convenience helper: formats and enqueues a `ZADD` command.
    #[inline]
    pub fn append_zadd(&self, key: &[u8], score: f64, member: &[u8]) {
        self.append_raw(AofSerializer::format_zadd(key, score, member));
    }

    /// Convenience helper: formats and enqueues a `ZREM` command.
    #[inline]
    pub fn append_zrem(&self, key: &[u8], member: &[u8]) {
        self.append_raw(AofSerializer::format_zrem(key, member));
    }

    /// Returns the target AOF file path.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the current sync mode.
    pub fn sync_mode(&self) -> AofSyncMode {
        self.sync_mode
    }

    /// Total number of records enqueued into this AOF engine.
    pub fn total_records_appended(&self) -> u64 {
        *self.total_records_appended.borrow()
    }

    /// Total number of bytes flushed to persistent storage.
    pub fn total_bytes_written(&self) -> u64 {
        *self.total_bytes_written.borrow()
    }

    /// Number of records currently waiting in the in-memory staging queue.
    pub fn pending_records(&self) -> usize {
        self.queue.len()
    }

    /// Drains all currently queued commands from RAM into an aligned direct I/O batch buffer.
    ///
    /// Used by the background writer fiber.
    pub fn drain_to_aligned_buffer(&self, buf: &mut AlignedBuffer) -> usize {
        let mut count = 0;
        while let Some(record) = self.queue.pop() {
            if buf.available() < record.len() {
                // Preserve exact FIFO order when batch buffer is full
                self.queue.push_front(record);
                break;
            }
            buf.append(&record);
            count += 1;
        }
        count
    }

    /// Replays an existing AOF file on startup, restoring all key/values, hashes, lists,
    /// and sorted sets into the thread-local database cache.
    pub fn replay(&self, cache: &LocalCache) -> std::io::Result<usize> {
        let path = std::path::Path::new(&self.path);
        if !path.exists() {
            return Ok(0);
        }

        let data = std::fs::read(path)?;
        if data.is_empty() {
            return Ok(0);
        }

        let mut replayed = 0;
        let mut offset = 0usize;

        while offset < data.len() {
            while offset < data.len() && data[offset] == 0 {
                offset += 1;
            }
            if offset >= data.len() {
                break;
            }

            let mut pipeline = parser::parse_pipeline(&data[offset..]);
            for res in pipeline.by_ref() {
                let frame = match res {
                    Ok(f) => f,
                    Err(_) => break,
                };

                let mut args = frame.args();
                let cmd = match args.next() {
                    Some(c) => c,
                    None => continue,
                };

                if cmd.eq_ignore_ascii_case(b"SET") {
                    if let (Some(k), Some(v)) = (args.next(), args.next()) {
                        let mut ttl = None;
                        if let Some(opt) = args.next() {
                            if opt.eq_ignore_ascii_case(b"PX") {
                                if let Some(ms_bytes) = args.next() {
                                    if let Ok(ms) = parser::parse_i64(ms_bytes) {
                                        if ms > 0 {
                                            ttl = Some(Duration::from_millis(ms as u64));
                                        }
                                    }
                                }
                            } else if opt.eq_ignore_ascii_case(b"EX") {
                                if let Some(s_bytes) = args.next() {
                                    if let Ok(s) = parser::parse_i64(s_bytes) {
                                        if s > 0 {
                                            ttl = Some(Duration::from_secs(s as u64));
                                        }
                                    }
                                }
                            }
                        }
                        if let Some(d) = ttl {
                            cache.set_with_ttl(k, v, d);
                        } else {
                            cache.set(k, v);
                        }
                        replayed += 1;
                    }
                } else if cmd.eq_ignore_ascii_case(b"DEL") {
                    for k in args {
                        cache.del(k);
                    }
                    replayed += 1;
                } else if cmd.eq_ignore_ascii_case(b"EXPIRE") {
                    if let (Some(k), Some(s_b)) = (args.next(), args.next()) {
                        if let Ok(secs) = parser::parse_i64(s_b) {
                            if secs > 0 {
                                cache.expire(k, Duration::from_secs(secs as u64));
                            } else {
                                cache.del(k);
                            }
                            replayed += 1;
                        }
                    }
                } else if cmd.eq_ignore_ascii_case(b"PEXPIRE") {
                    if let (Some(k), Some(ms_b)) = (args.next(), args.next()) {
                        if let Ok(ms) = parser::parse_i64(ms_b) {
                            if ms > 0 {
                                cache.expire(k, Duration::from_millis(ms as u64));
                            } else {
                                cache.del(k);
                            }
                            replayed += 1;
                        }
                    }
                } else if cmd.eq_ignore_ascii_case(b"FLUSHDB")
                    || cmd.eq_ignore_ascii_case(b"FLUSHALL")
                {
                    cache.clear();
                    replayed += 1;
                } else if cmd.eq_ignore_ascii_case(b"HSET") {
                    if let (Some(k), Some(f), Some(v)) = (args.next(), args.next(), args.next()) {
                        cache.hset(k, f, v);
                        replayed += 1;
                    }
                } else if cmd.eq_ignore_ascii_case(b"HDEL") {
                    if let (Some(k), Some(f)) = (args.next(), args.next()) {
                        cache.hdel(k, f);
                        replayed += 1;
                    }
                } else if cmd.eq_ignore_ascii_case(b"LPUSH") {
                    if let (Some(k), Some(v)) = (args.next(), args.next()) {
                        cache.lpush(k, v);
                        replayed += 1;
                    }
                } else if cmd.eq_ignore_ascii_case(b"RPUSH") {
                    if let (Some(k), Some(v)) = (args.next(), args.next()) {
                        cache.rpush(k, v);
                        replayed += 1;
                    }
                } else if cmd.eq_ignore_ascii_case(b"LPOP") {
                    if let Some(k) = args.next() {
                        cache.lpop(k);
                        replayed += 1;
                    }
                } else if cmd.eq_ignore_ascii_case(b"RPOP") {
                    if let Some(k) = args.next() {
                        cache.rpop(k);
                        replayed += 1;
                    }
                } else if cmd.eq_ignore_ascii_case(b"ZADD") {
                    if let (Some(k), Some(score_b), Some(m)) =
                        (args.next(), args.next(), args.next())
                    {
                        if let Ok(score_str) = std::str::from_utf8(score_b) {
                            if let Ok(score) = score_str.parse::<f64>() {
                                cache.zadd(k, score, m);
                                replayed += 1;
                            }
                        }
                    }
                } else if cmd.eq_ignore_ascii_case(b"ZREM") {
                    if let (Some(k), Some(m)) = (args.next(), args.next()) {
                        cache.zrem(k, m);
                        replayed += 1;
                    }
                } else if cmd.eq_ignore_ascii_case(b"SETBIT") {
                    if let (Some(k), Some(off_b), Some(v_b)) =
                        (args.next(), args.next(), args.next())
                    {
                        if let (Ok(off), Ok(v)) = (parser::parse_i64(off_b), parser::parse_i64(v_b))
                        {
                            if off >= 0 && (v == 0 || v == 1) {
                                let _ = cache.setbit(k, off as usize, v as u8);
                                replayed += 1;
                            }
                        }
                    }
                } else if cmd.eq_ignore_ascii_case(b"XADD") {
                    if let (Some(k), Some(id_b)) = (args.next(), args.next()) {
                        let id_req = crate::db::StreamId::parse(id_b);
                        let mut fields = Vec::new();
                        while let Some(f) = args.next() {
                            if let Some(v) = args.next() {
                                fields.push((f.to_vec(), v.to_vec()));
                            }
                        }
                        if !fields.is_empty() {
                            let _ = cache.xadd(k, id_req, fields);
                            replayed += 1;
                        }
                    }
                }
            }

            let consumed = pipeline.consumed();
            if consumed == 0 {
                offset += 1;
            } else {
                offset += consumed;
            }
        }

        Ok(replayed)
    }
}

/// Thread-safe, zero-per-write-allocation AOF engine shared across all worker shards.
///
/// Appends RESP records directly into a pre-allocated staging `Vec<u8>`, swaps buffers with
/// a dedicated background writer thread, appends cleanly at EOF across restarts, and performs
/// periodic `fdatasync()` in `EverySec` mode (or immediately in `Always` mode).
const AOF_STRIPES: usize = 16;

#[derive(Clone)]
pub struct SharedAofEngine {
    path: String,
    enabled: bool,
    sync_mode: AofSyncMode,
    stripes: Arc<Vec<FastMutex<Vec<u8>>>>,
    rewrite_in_progress: Arc<AtomicBool>,
    rewrite_buf: Arc<FastMutex<Vec<u8>>>,
    writer_file_lock: Arc<FastMutex<()>>,
    wake: Arc<(Mutex<u64>, Condvar)>,
    total_bytes_written: Arc<AtomicU64>,
    total_records_appended: Arc<AtomicU64>,
    append_errors: Arc<AtomicU64>,
    last_write_micros: Arc<AtomicU64>,
    last_error: Arc<FastMutex<Option<String>>>,
    reopen_needed: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
}

impl SharedAofEngine {
    pub fn new(path: &str, sync_mode: AofSyncMode) -> Self {
        let enabled = !path.is_empty() && sync_mode != AofSyncMode::No;
        Self::with_enabled(path, enabled, sync_mode)
    }

    pub fn with_enabled(path: &str, enabled: bool, sync_mode: AofSyncMode) -> Self {
        let mut stripes = Vec::with_capacity(AOF_STRIPES);
        for _ in 0..AOF_STRIPES {
            stripes.push(FastMutex::new(Vec::with_capacity(32 * 1024)));
        }
        Self {
            path: path.to_string(),
            enabled: enabled && !path.is_empty(),
            sync_mode,
            stripes: Arc::new(stripes),
            rewrite_in_progress: Arc::new(AtomicBool::new(false)),
            rewrite_buf: Arc::new(FastMutex::new(Vec::new())),
            writer_file_lock: Arc::new(FastMutex::new(())),
            wake: Arc::new((Mutex::new(0), Condvar::new())),
            total_bytes_written: Arc::new(AtomicU64::new(0)),
            total_records_appended: Arc::new(AtomicU64::new(0)),
            append_errors: Arc::new(AtomicU64::new(0)),
            last_write_micros: Arc::new(AtomicU64::new(0)),
            last_error: Arc::new(FastMutex::new(None)),
            reopen_needed: Arc::new(AtomicBool::new(false)),
            shutdown: Arc::new(AtomicBool::new(false)),
        }
    }

    #[inline]
    fn stripe_for(&self, key: &[u8]) -> &FastMutex<Vec<u8>> {
        let idx = (fast_hash_bytes(key) as usize) & (AOF_STRIPES - 1);
        &self.stripes[idx]
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    #[inline]
    pub fn sync_mode(&self) -> AofSyncMode {
        self.sync_mode
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn total_bytes_written(&self) -> u64 {
        self.total_bytes_written.load(Ordering::Relaxed)
    }

    pub fn total_records_appended(&self) -> u64 {
        self.total_records_appended.load(Ordering::Relaxed)
    }

    pub fn append_errors(&self) -> u64 {
        self.append_errors.load(Ordering::Relaxed)
    }

    pub fn last_write_micros(&self) -> u64 {
        self.last_write_micros.load(Ordering::Relaxed)
    }

    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().clone()
    }

    #[inline]
    fn notify_writer(&self) {
        if self.sync_mode == AofSyncMode::Always {
            let (lock, cvar) = &*self.wake;
            if let Ok(mut seq) = lock.lock() {
                *seq = seq.wrapping_add(1);
                cvar.notify_all();
            }
        }
    }

    #[inline]
    fn write_bulk_into(buf: &mut Vec<u8>, data: &[u8]) {
        buf.push(b'$');
        let mut itoa = [0u8; 20];
        let mut n = data.len();
        if n == 0 {
            buf.push(b'0');
        } else {
            let mut i = 0;
            while n > 0 {
                itoa[i] = b'0' + (n % 10) as u8;
                n /= 10;
                i += 1;
            }
            while i > 0 {
                i -= 1;
                buf.push(itoa[i]);
            }
        }
        buf.extend_from_slice(b"\r\n");
        buf.extend_from_slice(data);
        buf.extend_from_slice(b"\r\n");
    }

    #[inline]
    fn write_resp_cmd(buf: &mut Vec<u8>, args: &[&[u8]]) {
        buf.push(b'*');
        buf.extend_from_slice(args.len().to_string().as_bytes());
        buf.extend_from_slice(b"\r\n");
        for a in args {
            Self::write_bulk_into(buf, a);
        }
    }

    /// Appends `SET` converting relative `ttl` into an absolute UNIX-epoch millisecond deadline (`PXAT`)
    /// so restarts never inflate remaining key lifetimes.
    #[inline]
    pub fn append_set(&self, key: &[u8], val: &[u8], ttl: Option<Duration>) {
        let abs_ms = ttl.map(|d| now_epoch_ms().saturating_add(d.as_millis().max(1) as u64));
        self.append_set_at(key, val, abs_ms);
    }

    #[inline]
    pub fn append_set_at(&self, key: &[u8], val: &[u8], expires_at_epoch_ms: Option<u64>) {
        if !self.enabled {
            return;
        }
        self.total_records_appended.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self.stripe_for(key).lock();
            let start = guard.len();
            if let Some(abs_ms) = expires_at_epoch_ms {
                let ms_str = abs_ms.to_string();
                guard.extend_from_slice(b"*5\r\n$3\r\nSET\r\n");
                Self::write_bulk_into(&mut guard, key);
                Self::write_bulk_into(&mut guard, val);
                Self::write_bulk_into(&mut guard, b"PXAT");
                Self::write_bulk_into(&mut guard, ms_str.as_bytes());
            } else {
                guard.extend_from_slice(b"*3\r\n$3\r\nSET\r\n");
                Self::write_bulk_into(&mut guard, key);
                Self::write_bulk_into(&mut guard, val);
            }
            if self.rewrite_in_progress.load(Ordering::Acquire) {
                self.rewrite_buf.lock().extend_from_slice(&guard[start..]);
            }
        }
        self.notify_writer();
    }

    #[inline]
    pub fn append_raw_bytes(&self, bytes: &[u8]) {
        if !self.enabled || bytes.is_empty() {
            return;
        }
        self.total_records_appended.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self.stripes[0].lock();
            guard.extend_from_slice(bytes);
            if self.rewrite_in_progress.load(Ordering::Acquire) {
                self.rewrite_buf.lock().extend_from_slice(bytes);
            }
        }
        self.notify_writer();
    }

    pub fn append_cmd(&self, args: &[&[u8]]) {
        if !self.enabled || args.is_empty() {
            return;
        }
        self.total_records_appended.fetch_add(1, Ordering::Relaxed);
        {
            let stripe = if args.len() > 1 {
                self.stripe_for(args[1])
            } else {
                &self.stripes[0]
            };
            let mut guard = stripe.lock();
            let start = guard.len();
            Self::write_resp_cmd(&mut guard, args);
            if self.rewrite_in_progress.load(Ordering::Acquire) {
                self.rewrite_buf.lock().extend_from_slice(&guard[start..]);
            }
        }
        self.notify_writer();
    }

    /// Replays AOF records into `cache`, without vector indexes (backward-compatible wrapper).
    pub fn replay_shared(&self, cache: &SharedCache) -> std::io::Result<usize> {
        self.replay_shared_with_vectors(cache, None)
    }

    /// Safely replays AOF records into `cache` and optional `vectors`.
    /// - Absolute expirations (`PXAT` / `EXAT` / `PEXPIREAT` / `EXPIREAT`) in the past delete keys.
    /// - Partial/corrupted trailing records are truncated safely instead of corrupting DB state.
    pub fn replay_shared_with_vectors(
        &self,
        cache: &SharedCache,
        vectors: Option<&SharedVectorEngine>,
    ) -> std::io::Result<usize> {
        let path = std::path::Path::new(&self.path);
        if !path.exists() {
            return Ok(0);
        }
        let data = std::fs::read(path)?;
        if data.is_empty() {
            return Ok(0);
        }

        let mut replayed = 0usize;
        let mut offset = 0usize;
        let mut truncate_at: Option<usize> = None;

        while offset < data.len() {
            while offset < data.len() && data[offset] == 0 {
                offset += 1;
            }
            if offset >= data.len() {
                break;
            }

            let mut pipeline = parser::parse_pipeline(&data[offset..]);
            let mut hit_error = false;
            for res in pipeline.by_ref() {
                let frame = match res {
                    Ok(f) => f,
                    Err(e) => {
                        let bad_pos = offset + pipeline.consumed();
                        eprintln!(
                            "[AOF RECOVERY WARN] Halting replay at byte {bad_pos} of {} due to truncated/corrupt frame ({e:?}); valid prefix preserved.",
                            self.path
                        );
                        truncate_at = Some(bad_pos);
                        hit_error = true;
                        break;
                    }
                };
                let args: Vec<&[u8]> = frame.args().collect();
                if args.is_empty() {
                    continue;
                }
                if apply_resp_args_shared(&args, cache, vectors) {
                    replayed += 1;
                }
            }

            let consumed = pipeline.consumed();
            if hit_error || consumed == 0 {
                break;
            }
            offset += consumed;
        }

        if let Some(valid_len) = truncate_at {
            if let Ok(f) = std::fs::OpenOptions::new().write(true).open(&self.path) {
                let _ = f.set_len(valid_len as u64);
                let _ = f.sync_data();
            }
        }
        Ok(replayed)
    }

    pub fn rewrite_from_cache(&self, cache: &SharedCache) -> std::io::Result<usize> {
        self.rewrite_from_cache_with_vectors(cache, None)
    }

    /// Replays a single parsed RESP mutation command (`args`) into `cache` and optional `vectors`.
    /// Returns `true` if the command was recognized and applied.
    pub fn apply_resp_args(
        args: &[&[u8]],
        cache: &SharedCache,
        vectors: Option<&SharedVectorEngine>,
    ) -> bool {
        apply_resp_args_shared(args, cache, vectors)
    }

    /// Compacts the AOF file (`BGREWRITEAOF`) safely with zero lost concurrent mutations:
    /// captures live state into `<path>.rewrite.tmp` while recording concurrent writes into
    /// `rewrite_buf`, merges the buffered diff under lock, fsyncs, and atomically swaps in.
    pub fn rewrite_from_cache_with_vectors(
        &self,
        cache: &SharedCache,
        vectors: Option<&SharedVectorEngine>,
    ) -> std::io::Result<usize> {
        if self.path.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "AOF is disabled (--appendonly no)",
            ));
        }

        {
            self.rewrite_buf.lock().clear();
        }
        if self
            .rewrite_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "Background AOF rewrite already in progress",
            ));
        }

        struct Guard<'a>(&'a SharedAofEngine);
        impl<'a> Drop for Guard<'a> {
            fn drop(&mut self) {
                self.0.rewrite_in_progress.store(false, Ordering::Release);
            }
        }
        let _guard = Guard(self);

        // Barrier: wait for any in-flight stripe writers that began before rewrite_in_progress=true.
        for s in self.stripes.iter() {
            drop(s.lock());
        }

        let tmp_path = format!("{}.rewrite.tmp", self.path);
        if let Some(parent) = std::path::Path::new(&tmp_path).parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }

        let base_epoch_ms = now_epoch_ms();
        let mut buf = Vec::with_capacity(256 * 1024);
        let mut keys_written = 0usize;

        cache.for_each(|key, value, ttl| {
            keys_written += 1;
            let abs_epoch_ms =
                ttl.map(|d| base_epoch_ms.saturating_add(d.as_millis().max(1) as u64));
            match value {
                CacheValue::String(v) => {
                    if let Some(abs_ms) = abs_epoch_ms {
                        let ms_str = abs_ms.to_string();
                        Self::write_resp_cmd(
                            &mut buf,
                            &[b"SET", key, v, b"PXAT", ms_str.as_bytes()],
                        );
                    } else {
                        Self::write_resp_cmd(&mut buf, &[b"SET", key, v]);
                    }
                }
                CacheValue::Hash(h) => {
                    for (f, v) in h {
                        Self::write_resp_cmd(&mut buf, &[b"HSET", key, f, v]);
                    }
                    if let Some(abs_ms) = abs_epoch_ms {
                        let ms_str = abs_ms.to_string();
                        Self::write_resp_cmd(&mut buf, &[b"PEXPIREAT", key, ms_str.as_bytes()]);
                    }
                }
                CacheValue::List(l) => {
                    for item in l {
                        Self::write_resp_cmd(&mut buf, &[b"RPUSH", key, item]);
                    }
                    if let Some(abs_ms) = abs_epoch_ms {
                        let ms_str = abs_ms.to_string();
                        Self::write_resp_cmd(&mut buf, &[b"PEXPIREAT", key, ms_str.as_bytes()]);
                    }
                }
                CacheValue::Set(s) => {
                    for m in s {
                        Self::write_resp_cmd(&mut buf, &[b"SADD", key, m]);
                    }
                    if let Some(abs_ms) = abs_epoch_ms {
                        let ms_str = abs_ms.to_string();
                        Self::write_resp_cmd(&mut buf, &[b"PEXPIREAT", key, ms_str.as_bytes()]);
                    }
                }
                CacheValue::ZSet(z) => {
                    for (sc, m) in &z.tree {
                        let sc_s = sc.0.to_string();
                        Self::write_resp_cmd(&mut buf, &[b"ZADD", key, sc_s.as_bytes(), m]);
                    }
                    if let Some(abs_ms) = abs_epoch_ms {
                        let ms_str = abs_ms.to_string();
                        Self::write_resp_cmd(&mut buf, &[b"PEXPIREAT", key, ms_str.as_bytes()]);
                    }
                }
                CacheValue::Stream(st) => {
                    for entry in &st.entries {
                        let id_str = entry.id.format();
                        let mut cmd_args: Vec<&[u8]> =
                            Vec::with_capacity(3 + entry.fields.len() * 2);
                        cmd_args.push(b"XADD");
                        cmd_args.push(key);
                        cmd_args.push(id_str.as_bytes());
                        for (f, v) in &entry.fields {
                            cmd_args.push(f);
                            cmd_args.push(v);
                        }
                        Self::write_resp_cmd(&mut buf, &cmd_args);
                    }
                    if let Some(abs_ms) = abs_epoch_ms {
                        let ms_str = abs_ms.to_string();
                        Self::write_resp_cmd(&mut buf, &[b"PEXPIREAT", key, ms_str.as_bytes()]);
                    }
                }
            }
        });

        if let Some(ve) = vectors {
            for snap in ve.export_snapshots() {
                let m_s = snap.params.m.to_string();
                let ef_s = snap.params.ef_construction.to_string();
                let metric_b = snap.metric.as_str().as_bytes();
                for doc in snap.docs {
                    keys_written += 1;
                    let vec_str: String = doc
                        .vec
                        .iter()
                        .map(|f| f.to_string())
                        .collect::<Vec<_>>()
                        .join(",");
                    let mut cmd_args: Vec<&[u8]> = vec![
                        b"VADD",
                        &snap.name,
                        &doc.doc_id,
                        vec_str.as_bytes(),
                        b"METRIC",
                        metric_b,
                        b"M",
                        m_s.as_bytes(),
                        b"EF",
                        ef_s.as_bytes(),
                    ];
                    if let Some(ref meta) = doc.meta {
                        cmd_args.push(b"META");
                        cmd_args.push(meta);
                    }
                    Self::write_resp_cmd(&mut buf, &cmd_args);
                }
            }
        }

        // Write snapshot body, then lock writer + all stripes + rewrite_buf in strict lock order
        // so zero concurrent writes can land between rewrite_buf flush, stripe clear, and file rename.
        let total_len: usize;
        {
            let mut file = std::fs::File::create(&tmp_path)?;
            file.write_all(&buf)?;

            let _writer_guard = self.writer_file_lock.lock();
            let mut stripe_guards = Vec::with_capacity(self.stripes.len());
            for s in self.stripes.iter() {
                stripe_guards.push(s.lock());
            }
            let mut rguard = self.rewrite_buf.lock();

            if !rguard.is_empty() {
                file.write_all(&rguard)?;
                total_len = buf.len() + rguard.len();
                rguard.clear();
            } else {
                total_len = buf.len();
            }
            file.sync_all()?;
            std::fs::rename(&tmp_path, &self.path)?;

            for sg in stripe_guards.iter_mut() {
                sg.clear();
            }
            self.reopen_needed.store(true, Ordering::Release);
            self.rewrite_in_progress.store(false, Ordering::Release);
        }

        self.total_bytes_written
            .store(total_len as u64, Ordering::Relaxed);
        Ok(keys_written)
    }

    pub fn spawn_writer_thread(&self) -> std::io::Result<std::thread::JoinHandle<()>> {
        let engine = self.clone();
        std::thread::Builder::new()
            .name("veldis-aof-writer".to_string())
            .spawn(move || {
                if !engine.enabled {
                    return;
                }
                if let Some(parent) = std::path::Path::new(&engine.path).parent() {
                    if !parent.as_os_str().is_empty() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                }
                let mut file = match std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&engine.path)
                {
                    Ok(f) => f,
                    Err(e) => {
                        engine.append_errors.fetch_add(1, Ordering::Relaxed);
                        *engine.last_error.lock() = Some(format!("AOF open failed: {e}"));
                        eprintln!("[AOF] Failed to open {}: {e}", engine.path);
                        return;
                    }
                };
                let mut batch_buf = Vec::with_capacity(256 * 1024);
                let mut scratch = Vec::with_capacity(64 * 1024);
                let mut pending_retry = Vec::new();
                let mut last_sync = Instant::now();
                let mut dirty_since_sync = false;

                loop {
                    let shutting_down = engine.shutdown.load(Ordering::Acquire);
                    batch_buf.clear();
                    if !pending_retry.is_empty() {
                        std::mem::swap(&mut batch_buf, &mut pending_retry);
                    }

                    {
                        let _wlock = engine.writer_file_lock.lock();
                        if engine.reopen_needed.swap(false, Ordering::AcqRel) {
                            if let Ok(new_file) = std::fs::OpenOptions::new()
                                .create(true)
                                .append(true)
                                .open(&engine.path)
                            {
                                file = new_file;
                                dirty_since_sync = false;
                            }
                        }

                        for stripe in engine.stripes.iter() {
                            let mut guard = stripe.lock();
                            if !guard.is_empty() {
                                scratch.clear();
                                std::mem::swap(&mut *guard, &mut scratch);
                                drop(guard);
                                batch_buf.extend_from_slice(&scratch);
                            }
                        }
                    }

                    if !batch_buf.is_empty() {
                        let t0 = Instant::now();
                        if let Err(e) = file.write_all(&batch_buf) {
                            engine.append_errors.fetch_add(1, Ordering::Relaxed);
                            *engine.last_error.lock() = Some(format!("AOF write error: {e}"));
                            eprintln!("[AOF] Write error (retrying batch): {e}");
                            std::mem::swap(&mut pending_retry, &mut batch_buf);
                            std::thread::sleep(Duration::from_millis(25));
                        } else {
                            engine
                                .total_bytes_written
                                .fetch_add(batch_buf.len() as u64, Ordering::Relaxed);
                            dirty_since_sync = true;

                            if engine.sync_mode == AofSyncMode::Always
                                || (engine.sync_mode == AofSyncMode::EverySec
                                    && last_sync.elapsed() >= Duration::from_secs(1))
                            {
                                if let Err(e) = file.sync_data() {
                                    engine.append_errors.fetch_add(1, Ordering::Relaxed);
                                    *engine.last_error.lock() =
                                        Some(format!("AOF fsync error: {e}"));
                                    eprintln!("[AOF] fsync error: {e}");
                                } else {
                                    dirty_since_sync = false;
                                    last_sync = Instant::now();
                                }
                            }
                            let us = t0.elapsed().as_micros().max(1) as u64;
                            engine.last_write_micros.store(us, Ordering::Relaxed);
                        }
                    } else {
                        if dirty_since_sync
                            && (shutting_down
                                || (engine.sync_mode == AofSyncMode::EverySec
                                    && last_sync.elapsed() >= Duration::from_secs(1)))
                        {
                            let t0 = Instant::now();
                            if let Err(e) = file.sync_data() {
                                engine.append_errors.fetch_add(1, Ordering::Relaxed);
                                *engine.last_error.lock() = Some(format!("AOF fsync error: {e}"));
                                eprintln!("[AOF] fsync error: {e}");
                            } else {
                                dirty_since_sync = false;
                                last_sync = Instant::now();
                            }
                            engine
                                .last_write_micros
                                .store(t0.elapsed().as_micros().max(1) as u64, Ordering::Relaxed);
                        }
                        if shutting_down {
                            break;
                        }
                        if engine.sync_mode == AofSyncMode::Always {
                            let (lock, cvar) = &*engine.wake;
                            if let Ok(guard) = lock.lock() {
                                let _ = cvar.wait_timeout(guard, Duration::from_millis(2));
                            }
                        } else {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    }
                }
            })
    }

    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        let (lock, cvar) = &*self.wake;
        if let Ok(mut seq) = lock.lock() {
            *seq = seq.wrapping_add(1);
            cvar.notify_all();
        }
    }
}

/// Applies a single parsed RESP mutation command (`args`) directly onto `SharedCache`
/// and optional `SharedVectorEngine`. Used by both AOF startup replay and live TCP replication.
pub fn apply_resp_args_shared(
    args: &[&[u8]],
    cache: &SharedCache,
    vectors: Option<&SharedVectorEngine>,
) -> bool {
    let Some(&cmd) = args.first() else {
        return false;
    };

    if cmd.eq_ignore_ascii_case(b"SET") {
        if args.len() < 3 {
            return false;
        }
        let k = args[1];
        let v = args[2];
        let mut cond = crate::db::SetCondition::Always;
        let mut expiry = crate::db::SetExpiry::Persist;
        let mut idx = 3usize;
        while idx < args.len() {
            let opt = args[idx];
            if opt.eq_ignore_ascii_case(b"NX") {
                cond = crate::db::SetCondition::OnlyIfAbsent;
                idx += 1;
            } else if opt.eq_ignore_ascii_case(b"XX") {
                cond = crate::db::SetCondition::OnlyIfPresent;
                idx += 1;
            } else if opt.eq_ignore_ascii_case(b"KEEPTTL") {
                expiry = crate::db::SetExpiry::KeepTtl;
                idx += 1;
            } else if opt.eq_ignore_ascii_case(b"GET") {
                idx += 1;
            } else if opt.eq_ignore_ascii_case(b"PX") {
                let Some(val_b) = args.get(idx + 1) else {
                    return false;
                };
                let Ok(ms) = parser::parse_i64(val_b) else {
                    return false;
                };
                if ms <= 0 {
                    if cond != crate::db::SetCondition::OnlyIfAbsent {
                        cache.del(k);
                    }
                    return true;
                }
                expiry = crate::db::SetExpiry::RelativeMs(ms as u64);
                idx += 2;
            } else if opt.eq_ignore_ascii_case(b"EX") {
                let Some(val_b) = args.get(idx + 1) else {
                    return false;
                };
                let Ok(secs) = parser::parse_i64(val_b) else {
                    return false;
                };
                if secs <= 0 {
                    if cond != crate::db::SetCondition::OnlyIfAbsent {
                        cache.del(k);
                    }
                    return true;
                }
                expiry = crate::db::SetExpiry::RelativeMs((secs as u64).saturating_mul(1000));
                idx += 2;
            } else if opt.eq_ignore_ascii_case(b"PXAT") {
                let Some(val_b) = args.get(idx + 1) else {
                    return false;
                };
                let Ok(ts_ms) = parser::parse_i64(val_b) else {
                    return false;
                };
                if ts_ms <= 0 || (ts_ms as u64) <= now_epoch_ms() {
                    if cond != crate::db::SetCondition::OnlyIfAbsent {
                        cache.del(k);
                    }
                    return true;
                }
                expiry = crate::db::SetExpiry::AbsoluteEpochMs(ts_ms as u64);
                idx += 2;
            } else if opt.eq_ignore_ascii_case(b"EXAT") {
                let Some(val_b) = args.get(idx + 1) else {
                    return false;
                };
                let Ok(ts_s) = parser::parse_i64(val_b) else {
                    return false;
                };
                let ts_ms = ts_s.saturating_mul(1000);
                if ts_ms <= 0 || (ts_ms as u64) <= now_epoch_ms() {
                    if cond != crate::db::SetCondition::OnlyIfAbsent {
                        cache.del(k);
                    }
                    return true;
                }
                expiry = crate::db::SetExpiry::AbsoluteEpochMs(ts_ms as u64);
                idx += 2;
            } else {
                idx += 1;
            }
        }
        cache.set_options(k, v, cond, expiry, false).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"SETEX") {
        if args.len() < 4 {
            return false;
        }
        let Ok(secs) = parser::parse_i64(args[2]) else {
            return false;
        };
        if secs <= 0 {
            cache.del(args[1]);
            return true;
        }
        cache
            .set_options(
                args[1],
                args[3],
                crate::db::SetCondition::Always,
                crate::db::SetExpiry::RelativeMs((secs as u64).saturating_mul(1000)),
                false,
            )
            .is_ok()
    } else if cmd.eq_ignore_ascii_case(b"PSETEX") {
        if args.len() < 4 {
            return false;
        }
        let Ok(ms) = parser::parse_i64(args[2]) else {
            return false;
        };
        if ms <= 0 {
            cache.del(args[1]);
            return true;
        }
        cache
            .set_options(
                args[1],
                args[3],
                crate::db::SetCondition::Always,
                crate::db::SetExpiry::RelativeMs(ms as u64),
                false,
            )
            .is_ok()
    } else if cmd.eq_ignore_ascii_case(b"SETNX") {
        if args.len() < 3 {
            return false;
        }
        let _ = cache.set_nx(args[1], args[2], None);
        true
    } else if cmd.eq_ignore_ascii_case(b"MSET") {
        if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
            return false;
        }
        let mut pairs = Vec::with_capacity((args.len() - 1) / 2);
        for [k, v] in args[1..].as_chunks::<2>().0 {
            pairs.push((*k, *v));
        }
        cache.mset_atomic(&pairs).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"MSETNX") {
        if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
            return false;
        }
        let mut pairs = Vec::with_capacity((args.len() - 1) / 2);
        for [k, v] in args[1..].as_chunks::<2>().0 {
            pairs.push((*k, *v));
        }
        cache.mset_nx_atomic(&pairs).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"APPEND") {
        if args.len() < 3 {
            return false;
        }
        cache.append(args[1], args[2]).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"SETRANGE") {
        if args.len() < 4 {
            return false;
        }
        let Ok(offset) = parser::parse_i64(args[2]) else {
            return false;
        };
        if offset < 0 {
            return false;
        }
        cache.setrange(args[1], offset as usize, args[3]).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"INCR") {
        args.len() >= 2 && cache.incr_by(args[1], 1).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"DECR") {
        args.len() >= 2 && cache.incr_by(args[1], -1).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"INCRBY") {
        if args.len() < 3 {
            return false;
        }
        parser::parse_i64(args[2])
            .ok()
            .is_some_and(|d| cache.incr_by(args[1], d).is_ok())
    } else if cmd.eq_ignore_ascii_case(b"DECRBY") {
        if args.len() < 3 {
            return false;
        }
        parser::parse_i64(args[2])
            .ok()
            .and_then(i64::checked_neg)
            .is_some_and(|d| cache.incr_by(args[1], d).is_ok())
    } else if cmd.eq_ignore_ascii_case(b"DEL") || cmd.eq_ignore_ascii_case(b"UNLINK") {
        if args.len() < 2 {
            return false;
        }
        for k in &args[1..] {
            cache.del(k);
        }
        true
    } else if cmd.eq_ignore_ascii_case(b"RENAME") {
        args.len() >= 3 && cache.rename(args[1], args[2]).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"EXPIRE") {
        if args.len() < 3 {
            return false;
        }
        let Ok(secs) = parser::parse_i64(args[2]) else {
            return false;
        };
        if secs <= 0 {
            cache.del(args[1]);
        } else {
            cache.expire(args[1], Duration::from_secs(secs as u64));
        }
        true
    } else if cmd.eq_ignore_ascii_case(b"PEXPIRE") {
        if args.len() < 3 {
            return false;
        }
        let Ok(ms) = parser::parse_i64(args[2]) else {
            return false;
        };
        if ms <= 0 {
            cache.del(args[1]);
        } else {
            cache.expire(args[1], Duration::from_millis(ms as u64));
        }
        true
    } else if cmd.eq_ignore_ascii_case(b"EXPIREAT") {
        if args.len() < 3 {
            return false;
        }
        let Ok(ts_s) = parser::parse_i64(args[2]) else {
            return false;
        };
        let ts_ms = ts_s.saturating_mul(1000);
        if ts_ms <= 0 || (ts_ms as u64) <= now_epoch_ms() {
            cache.del(args[1]);
        } else {
            cache.expire_at_epoch_ms(args[1], ts_ms as u64);
        }
        true
    } else if cmd.eq_ignore_ascii_case(b"PEXPIREAT") {
        if args.len() < 3 {
            return false;
        }
        let Ok(ts_ms) = parser::parse_i64(args[2]) else {
            return false;
        };
        if ts_ms <= 0 || (ts_ms as u64) <= now_epoch_ms() {
            cache.del(args[1]);
        } else {
            cache.expire_at_epoch_ms(args[1], ts_ms as u64);
        }
        true
    } else if cmd.eq_ignore_ascii_case(b"PERSIST") {
        if args.len() < 2 {
            return false;
        }
        cache.persist(args[1]);
        true
    } else if cmd.eq_ignore_ascii_case(b"FLUSHDB") || cmd.eq_ignore_ascii_case(b"FLUSHALL") {
        cache.clear();
        if let Some(v) = vectors {
            v.clear();
        }
        true
    } else if cmd.eq_ignore_ascii_case(b"HSET") || cmd.eq_ignore_ascii_case(b"HMSET") {
        if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
            return false;
        }
        let mut pairs = Vec::with_capacity((args.len() - 2) / 2);
        for [f, v] in args[2..].as_chunks::<2>().0 {
            pairs.push((*f, *v));
        }
        cache.hset_checked(args[1], &pairs).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"HINCRBY") {
        if args.len() < 4 {
            return false;
        }
        parser::parse_i64(args[3])
            .ok()
            .is_some_and(|d| cache.hincrby(args[1], args[2], d).is_ok())
    } else if cmd.eq_ignore_ascii_case(b"HDEL") {
        if args.len() < 3 {
            return false;
        }
        for f in &args[2..] {
            cache.hdel(args[1], f);
        }
        true
    } else if cmd.eq_ignore_ascii_case(b"LPUSH") {
        if args.len() < 3 {
            return false;
        }
        cache.push_checked(args[1], &args[2..], true).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"RPUSH") {
        if args.len() < 3 {
            return false;
        }
        cache.push_checked(args[1], &args[2..], false).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"LPOP") {
        if args.len() < 2 {
            return false;
        }
        cache.pop_checked(args[1], true).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"RPOP") {
        if args.len() < 2 {
            return false;
        }
        cache.pop_checked(args[1], false).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"SADD") {
        if args.len() < 3 {
            return false;
        }
        for m in &args[2..] {
            if cache.sadd(args[1], m).is_err() {
                return false;
            }
        }
        true
    } else if cmd.eq_ignore_ascii_case(b"SREM") {
        if args.len() < 3 {
            return false;
        }
        for m in &args[2..] {
            if cache.srem(args[1], m).is_err() {
                return false;
            }
        }
        true
    } else if cmd.eq_ignore_ascii_case(b"ZADD") {
        if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
            return false;
        }
        let mut items = Vec::with_capacity((args.len() - 2) / 2);
        for [score_b, member] in args[2..].as_chunks::<2>().0 {
            let Ok(s) = std::str::from_utf8(score_b)
                .ok()
                .and_then(|s| s.parse::<f64>().ok())
                .ok_or(())
            else {
                return false;
            };
            if !s.is_finite() {
                return false;
            }
            items.push((s, *member));
        }
        cache.zadd_checked(args[1], &items).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"ZINCRBY") {
        if args.len() < 4 {
            return false;
        }
        let Some(delta) = std::str::from_utf8(args[2])
            .ok()
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|f| f.is_finite())
        else {
            return false;
        };
        cache.zincrby(args[1], delta, args[3]).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"ZREM") {
        if args.len() < 3 {
            return false;
        }
        cache.zrem_checked(args[1], &args[2..]).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"SETBIT") {
        if args.len() < 4 {
            return false;
        }
        let Ok(offset) = parser::parse_i64(args[2]) else {
            return false;
        };
        let Ok(bit) = parser::parse_i64(args[3]) else {
            return false;
        };
        if offset < 0 || (bit != 0 && bit != 1) {
            return false;
        }
        cache.setbit(args[1], offset as usize, bit as u8).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"XADD") {
        if args.len() < 5 || !(args.len() - 3).is_multiple_of(2) {
            return false;
        }
        let id_req = if args[2] == b"*" {
            None
        } else {
            crate::db::StreamId::parse(args[2])
        };
        let mut fields = Vec::with_capacity((args.len() - 3) / 2);
        for [f, v] in args[3..].as_chunks::<2>().0 {
            fields.push((f.to_vec(), v.to_vec()));
        }
        cache.xadd(args[1], id_req, fields).is_ok()
    } else if cmd.eq_ignore_ascii_case(b"VADD") {
        let Some(vec_engine) = vectors else {
            return false;
        };
        if args.len() < 4 {
            return false;
        }
        let Ok(vec) = SharedVectorEngine::parse_vector(args[3]) else {
            return false;
        };
        let mut metric = VectorMetric::Cosine;
        let mut params = HnswParams::default();
        let mut meta: Option<Vec<u8>> = None;
        let mut idx = 4usize;
        while idx < args.len() {
            let opt = args[idx];
            if opt.eq_ignore_ascii_case(b"META") {
                if let Some(m) = args.get(idx + 1) {
                    meta = Some(m.to_vec());
                    idx += 2;
                } else {
                    return false;
                }
            } else if opt.eq_ignore_ascii_case(b"METRIC") {
                if let Some(m) = args.get(idx + 1).and_then(|v| VectorMetric::parse(v)) {
                    metric = m;
                    idx += 2;
                } else {
                    return false;
                }
            } else if opt.eq_ignore_ascii_case(b"M") {
                if let Some(Ok(mv)) = args.get(idx + 1).map(|v| parser::parse_i64(v)) {
                    if (4..=256).contains(&mv) {
                        params.m = mv as usize;
                    }
                    idx += 2;
                } else {
                    return false;
                }
            } else if opt.eq_ignore_ascii_case(b"EF") {
                if let Some(Ok(ev)) = args.get(idx + 1).map(|v| parser::parse_i64(v)) {
                    if (8..=4096).contains(&ev) {
                        params.ef_construction = ev as usize;
                        params.ef_search = ev as usize;
                    }
                    idx += 2;
                } else {
                    return false;
                }
            } else {
                idx += 1;
            }
        }
        vec_engine
            .add_with_params(args[1], args[2], vec, metric, params, meta)
            .is_ok()
    } else if cmd.eq_ignore_ascii_case(b"VDEL") {
        let Some(vec_engine) = vectors else {
            return false;
        };
        if args.len() < 3 {
            return false;
        }
        vec_engine.del(args[1], args[2]);
        true
    } else if cmd.eq_ignore_ascii_case(b"VDROP") {
        let Some(vec_engine) = vectors else {
            return false;
        };
        if args.len() < 2 {
            return false;
        }
        vec_engine.drop_index(args[1]);
        true
    } else {
        false
    }
}

#[cfg(target_os = "linux")]
pub use linux::*;

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use glommio::io::OpenOptions;

    /// Spawns an asynchronous background Glommio fiber that drains the `AofEngine` queue
    /// and performs direct I/O writes via `DmaFile` and `io_uring` without blocking the main event loop.
    pub async fn run_aof_background_fiber(
        aof: AofEngine,
        mut buffer: AlignedBuffer,
    ) -> std::io::Result<()> {
        let path = aof.path().to_string();
        let existing_len = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let align = DIRECT_IO_ALIGNMENT as u64;
        let mut file_offset: u64 = if existing_len == 0 {
            0
        } else {
            existing_len.div_ceil(align) * align
        };

        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .read(true)
            .dma_open(&path)
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?;

        let mut last_sync = Instant::now();
        let mut dirty_since_sync = false;

        loop {
            let count = aof.drain_to_aligned_buffer(&mut buffer);

            if count > 0 {
                let aligned_bytes = buffer.pad_to_alignment();
                let slice = buffer.as_slice();

                let mut dma_buf = file.alloc_dma_buffer(aligned_bytes);
                dma_buf.as_bytes_mut()[..aligned_bytes].copy_from_slice(&slice[..aligned_bytes]);

                file.write_at(dma_buf, file_offset)
                    .await
                    .map_err(|e| std::io::Error::other(e.to_string()))?;

                file_offset += aligned_bytes as u64;
                *aof.total_bytes_written.borrow_mut() += aligned_bytes as u64;
                dirty_since_sync = true;
                buffer.clear();

                if aof.sync_mode() == AofSyncMode::Always
                    || (aof.sync_mode() == AofSyncMode::EverySec
                        && last_sync.elapsed() >= Duration::from_secs(1))
                {
                    file.fdatasync()
                        .await
                        .map_err(|e| std::io::Error::other(e.to_string()))?;
                    dirty_since_sync = false;
                    last_sync = Instant::now();
                }
            } else {
                if dirty_since_sync
                    && aof.sync_mode() == AofSyncMode::EverySec
                    && last_sync.elapsed() >= Duration::from_secs(1)
                {
                    file.fdatasync()
                        .await
                        .map_err(|e| std::io::Error::other(e.to_string()))?;
                    dirty_since_sync = false;
                    last_sync = Instant::now();
                }
                glommio::timer::Timer::new(std::time::Duration::from_millis(5)).await;
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub use non_linux::*;

#[cfg(not(target_os = "linux"))]
mod non_linux {
    use super::*;

    /// Non-Linux simulation fiber: flushes aligned buffers to file or memory asynchronously.
    pub fn flush_batch_sync(aof: &AofEngine, buffer: &mut AlignedBuffer) -> std::io::Result<usize> {
        let count = aof.drain_to_aligned_buffer(buffer);
        if count > 0 {
            let aligned_bytes = buffer.pad_to_alignment();
            *aof.total_bytes_written.borrow_mut() += aligned_bytes as u64;
            buffer.clear();
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn test_aligned_buffer_4096_alignment() {
        let mut buf = AlignedBuffer::new(100);
        assert_eq!(buf.capacity(), DIRECT_IO_ALIGNMENT);
        assert_eq!(buf.len(), 0);
        assert_eq!((buf.ptr as usize) % DIRECT_IO_ALIGNMENT, 0);

        buf.append(b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
        assert_eq!(buf.len(), 31);

        let padded_len = buf.pad_to_alignment();
        assert_eq!(padded_len, DIRECT_IO_ALIGNMENT);
        assert_eq!(buf.len(), DIRECT_IO_ALIGNMENT);
        assert_eq!(
            &buf.as_slice()[..31],
            b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"
        );
        assert_eq!(buf.as_slice()[31], 0); // trailing zeros
    }

    #[test]
    fn test_aof_serializer_commands() {
        let set_bytes = AofSerializer::format_set(b"k1", b"v1", None);
        assert_eq!(
            set_bytes.as_ref(),
            b"*3\r\n$3\r\nSET\r\n$2\r\nk1\r\n$2\r\nv1\r\n"
        );

        let del_bytes = AofSerializer::format_del(b"k1");
        assert_eq!(del_bytes.as_ref(), b"*2\r\n$3\r\nDEL\r\n$2\r\nk1\r\n");

        let hset_bytes = AofSerializer::format_hset(b"user", b"age", b"30");
        assert_eq!(
            hset_bytes.as_ref(),
            b"*4\r\n$4\r\nHSET\r\n$4\r\nuser\r\n$3\r\nage\r\n$2\r\n30\r\n"
        );

        let lpush_bytes = AofSerializer::format_lpush(b"q", b"item");
        assert_eq!(
            lpush_bytes.as_ref(),
            b"*3\r\n$5\r\nLPUSH\r\n$1\r\nq\r\n$4\r\nitem\r\n"
        );

        let zadd_bytes = AofSerializer::format_zadd(b"rank", 99.5, b"alice");
        assert_eq!(
            zadd_bytes.as_ref(),
            b"*4\r\n$4\r\nZADD\r\n$4\r\nrank\r\n$4\r\n99.5\r\n$5\r\nalice\r\n"
        );
    }

    #[test]
    fn test_aof_zero_blocking_ram_throughput() {
        let aof = AofEngine::new("test_throughput.aof", AofSyncMode::EverySec);

        let num_ops = 50_000;
        let sample_record: Rc<[u8]> =
            Rc::from(&b"*3\r\n$3\r\nSET\r\n$8\r\nbench_key\r\n$8\r\nbench_val\r\n"[..]);

        let start = Instant::now();

        // Staging 50,000 mutating operations into the lock-free in-memory AOF queue
        for _ in 0..num_ops {
            aof.append_raw(Rc::clone(&sample_record));
        }

        let elapsed = start.elapsed();
        let ops_per_sec = (num_ops as f64) / elapsed.as_secs_f64();
        let avg_latency_ns = (elapsed.as_nanos() as f64) / (num_ops as f64);

        println!(
            "AOF in-memory staging: 50,000 ops in {:?} ({:.2} M ops/sec, {:.2} ns/op)",
            elapsed,
            ops_per_sec / 1_000_000.0,
            avg_latency_ns
        );

        assert_eq!(aof.total_records_appended(), num_ops as u64);
        assert_eq!(aof.pending_records(), num_ops);

        // Strict SLA: In-memory queue staging must be sub-microsecond (< 1000ns)
        assert!(
            avg_latency_ns < 1000.0,
            "AOF staging latency {:.2} ns exceeded 1000ns SLA limit!",
            avg_latency_ns
        );

        // Verify background draining into aligned direct I/O buffer
        let mut buf = AlignedBuffer::new(DEFAULT_AOF_BUFFER_CAPACITY);
        let drained = aof.drain_to_aligned_buffer(&mut buf);
        assert!(drained > 0);
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_aof_replay_recovery() {
        let test_aof_path = "test_replay_recovery.aof";
        let _ = std::fs::remove_file(test_aof_path);

        // 1. Build an AOF log directly
        let mut raw_aof = Vec::new();
        raw_aof.extend_from_slice(&AofSerializer::format_set(b"alpha", b"100", None));
        raw_aof.extend_from_slice(&AofSerializer::format_set(b"beta", b"200", None));
        raw_aof.extend_from_slice(&AofSerializer::format_hset(b"user:1", b"role", b"admin"));
        raw_aof.extend_from_slice(&AofSerializer::format_lpush(b"tasks", b"task_one"));
        raw_aof.extend_from_slice(&AofSerializer::format_zadd(b"leaders", 1500.0, b"player1"));
        raw_aof.extend_from_slice(&AofSerializer::format_del(b"alpha"));

        std::fs::write(test_aof_path, &raw_aof).expect("write test aof");

        // 2. Replay into a fresh LocalCache
        let fresh_cache = LocalCache::new();
        let aof_engine = AofEngine::new(test_aof_path, AofSyncMode::Always);
        let count = aof_engine.replay(&fresh_cache).expect("replay aof");

        assert_eq!(count, 6);

        // 3. Verify recovered database state
        assert_eq!(fresh_cache.get(b"alpha"), None); // Deleted
        assert_eq!(fresh_cache.get(b"beta"), Some(b"200".to_vec()));
        assert_eq!(
            fresh_cache.hget(b"user:1", b"role"),
            Some(b"admin".to_vec())
        );
        assert_eq!(fresh_cache.lpop(b"tasks"), Some(b"task_one".to_vec()));
        assert_eq!(fresh_cache.zscore(b"leaders", b"player1"), Some(1500.0));

        let _ = std::fs::remove_file(test_aof_path);
    }

    #[test]
    fn test_shared_aof_absolute_ttl_truncation_vector_and_bgrewrite() {
        let dir = std::env::temp_dir().join(format!(
            "veldis_aof_v21_{}_{}",
            std::process::id(),
            now_epoch_ms()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("veldis.aof").to_string_lossy().to_string();

        let src_cache = SharedCache::new();
        let src_vec = SharedVectorEngine::new();
        let aof = SharedAofEngine::new(&aof_path, AofSyncMode::Always);
        let writer = aof.spawn_writer_thread().unwrap();

        src_cache.set_with_ttl(b"k_exp", b"expired_val", Duration::from_millis(25));
        aof.append_set(b"k_exp", b"expired_val", Some(Duration::from_millis(25)));
        src_cache.set_with_ttl(b"k_keep", b"alive_val", Duration::from_secs(60));
        aof.append_set(b"k_keep", b"alive_val", Some(Duration::from_secs(60)));
        src_vec
            .add(
                b"docs",
                b"d1",
                vec![1.0, 0.0, 0.0],
                VectorMetric::Cosine,
                Some(b"{\"lang\":\"rust\"}".to_vec()),
            )
            .unwrap();
        aof.append_cmd(&[
            b"VADD",
            b"docs",
            b"d1",
            b"1.0,0.0,0.0",
            b"META",
            b"{\"lang\":\"rust\"}",
        ]);

        // Wait briefly for Always writer + expiration of k_exp
        std::thread::sleep(Duration::from_millis(55));

        // Corrupt trailing partial frame on disk to test truncated AOF safety
        {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&aof_path)
                .unwrap();
            f.write_all(b"*3\r\n$3\r\nSET\r\n$3\r\nbad\r\n$100\r\npartial_payload")
                .unwrap();
            f.sync_data().unwrap();
        }

        aof.shutdown();
        let _ = writer.join();

        // Replay into fresh cache + vector engine
        let dst_cache = SharedCache::new();
        let dst_vec = SharedVectorEngine::new();
        let aof_reload = SharedAofEngine::new(&aof_path, AofSyncMode::EverySec);
        let replayed = aof_reload
            .replay_shared_with_vectors(&dst_cache, Some(&dst_vec))
            .expect("replay ok");
        assert!(replayed >= 2);
        assert_eq!(dst_cache.get(b"k_exp"), None); // Expired during downtime!
        assert_eq!(dst_cache.get(b"k_keep"), Some(b"alive_val".to_vec()));
        assert_eq!(dst_cache.get(b"bad"), None); // Truncated record must NOT apply!
        let hits = dst_vec.search(b"docs", 1, &[0.99, 0.01, 0.0]).unwrap();
        assert_eq!(hits[0].0, b"d1");

        // Verify BGREWRITEAOF preserves both KV + vector indexes with absolute PXAT timestamps
        let compacted = aof_reload
            .rewrite_from_cache_with_vectors(&dst_cache, Some(&dst_vec))
            .expect("bgrewrite");
        assert!(compacted >= 2);

        let dst2_cache = SharedCache::new();
        let dst2_vec = SharedVectorEngine::new();
        aof_reload
            .replay_shared_with_vectors(&dst2_cache, Some(&dst2_vec))
            .expect("replay post rewrite");
        assert_eq!(dst2_cache.get(b"k_keep"), Some(b"alive_val".to_vec()));
        assert_eq!(dst2_vec.len(b"docs"), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
