//! Multi-Core TCP Network Engine for Veldis using Glommio and `io_uring`.
//!
//! # Architecture & Pipelining:
//! - **Thread-per-Core**: Spawns an independent `LocalExecutor` pinned to each online CPU core
//!   discovered via `glommio::CpuSet`.
//! - **Zero Cross-Thread Locks**: Each core owns an isolated `LocalCache` (`Rc<RefCell<...>>`),
//!   completely eliminating mutexes and cache-line contention.
//! - **Kernel Connection Distribution (`SO_REUSEPORT`)**: Each core binds its own `TcpListener`
//!   to `0.0.0.0:6379`. The Linux kernel distributes connections across cores via `io_uring`.
//! - **Aggressive TCP Pipelining & Response Batching (3M+ RPS Architecture)**:
//!   When multiple commands (e.g. 50 pipelined requests) arrive in the same TCP buffer, all
//!   commands are parsed zero-copy and executed sequentially against `LocalCache`. Their responses
//!   are accumulated into a dedicated stack-allocated batch buffer and committed in a **single**
//!   socket write syscall/submission, drastically minimizing kernel context switches and SQE overhead.

use crate::aof::{self, AofEngine, AofSerializer};
use crate::db::LocalCache;
use crate::parser::{self, RespFrame};
use crate::pubsub::{self, LocalSender, PubSubHub, PubSubMessage};
use crate::replication::{self, PsyncResult, ReplicationHub};
#[cfg(test)]
use crate::security::create_test_tls_config;
#[cfg(target_os = "linux")]
use crate::security::AsyncTlsStream;
#[cfg(any(target_os = "linux", test))]
use crate::security::StreamWrapper;
use crate::security::{acl, AclEngine, ConnectionAcl};
use futures_lite::io::AsyncWriteExt;
#[cfg(target_os = "linux")]
use rustls::ServerConfig;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
#[cfg(target_os = "linux")]
use std::sync::Arc;
use std::time::Duration;

/// Global real-time throughput counter shared between io_uring data plane and management HTTP plane.
pub static GLOBAL_TOTAL_OPS: AtomicU64 = AtomicU64::new(0);

/// Global active TCP client connection counter.
pub static GLOBAL_ACTIVE_CONNS: AtomicUsize = AtomicUsize::new(0);

/// Global TCP bytes received and transmitted for real telemetry.
pub static GLOBAL_NET_RX_BYTES: AtomicU64 = AtomicU64::new(0);
pub static GLOBAL_NET_TX_BYTES: AtomicU64 = AtomicU64::new(0);

/// Default Redis port for Veldis.
pub const DEFAULT_PORT: u16 = 6379;

/// Default binding address (safe loopback default; require explicit opt-in for 0.0.0.0).
pub const DEFAULT_BIND_ADDR: &str = "127.0.0.1:6379";

/// Stack buffer size for incoming TCP socket reads (16 KiB).
pub const STACK_BUFFER_SIZE: usize = 16384;

/// Stack buffer size for batching outgoing TCP socket writes (16 KiB).
pub const OUTPUT_BUFFER_SIZE: usize = 16384;

/// Static RESP byte response slices (zero heap allocation).
pub const RESP_OK: &[u8] = b"+OK\r\n";
pub const RESP_PONG: &[u8] = b"+PONG\r\n";
pub const RESP_NULL: &[u8] = b"$-1\r\n";
pub const RESP_ERR_UNKNOWN: &[u8] = b"-ERR unknown command\r\n";
pub const RESP_ERR_WRONG_ARGS_SET: &[u8] = b"-ERR wrong number of arguments for 'set' command\r\n";
pub const RESP_ERR_WRONG_ARGS_GET: &[u8] = b"-ERR wrong number of arguments for 'get' command\r\n";
pub const RESP_ERR_WRONG_ARGS_DEL: &[u8] = b"-ERR wrong number of arguments for 'del' command\r\n";
pub const RESP_ERR_WRONG_ARGS_SUBSCRIBE: &[u8] =
    b"-ERR wrong number of arguments for 'subscribe' command\r\n";
pub const RESP_ERR_WRONG_ARGS_PUBLISH: &[u8] =
    b"-ERR wrong number of arguments for 'publish' command\r\n";

/// Writes an ASCII unsigned integer into a byte buffer without heap allocations.
#[inline]
pub fn write_usize_to_buf(mut n: usize, buf: &mut [u8]) -> usize {
    if n == 0 {
        buf[0] = b'0';
        return 1;
    }
    let mut temp = [0u8; 20];
    let mut i = 0;
    while n > 0 {
        temp[i] = b'0' + (n % 10) as u8;
        n /= 10;
        i += 1;
    }
    let mut out_idx = 0;
    while i > 0 {
        i -= 1;
        buf[out_idx] = temp[i];
        out_idx += 1;
    }
    out_idx
}

/// Writes an ASCII signed 64-bit integer into a byte buffer without heap allocations.
#[inline]
pub fn write_i64_to_buf(n: i64, buf: &mut [u8]) -> usize {
    if n == 0 {
        buf[0] = b'0';
        return 1;
    }
    let is_neg = n < 0;
    let mut temp = [0u8; 20];
    let mut i = 0;

    let mut un = if is_neg {
        (n as i128).unsigned_abs() as u64
    } else {
        n as u64
    };

    while un > 0 {
        temp[i] = b'0' + (un % 10) as u8;
        un /= 10;
        i += 1;
    }

    let mut out_idx = 0;
    if is_neg {
        buf[out_idx] = b'-';
        out_idx += 1;
    }

    while i > 0 {
        i -= 1;
        buf[out_idx] = temp[i];
        out_idx += 1;
    }
    out_idx
}

/// Serializes a RESP bulk string into a stack buffer without heap allocations.
/// Returns total bytes written to `buf`, or `None` if `buf` is too small.
#[inline]
pub fn format_bulk_string_to_slice(val: &[u8], buf: &mut [u8]) -> Option<usize> {
    if buf.len() < 1 + 20 + 2 + val.len() + 2 {
        return None;
    }

    let mut offset = 0;
    buf[offset] = b'$';
    offset += 1;

    let len_digits = write_usize_to_buf(val.len(), &mut buf[offset..]);
    offset += len_digits;

    buf[offset] = b'\r';
    buf[offset + 1] = b'\n';
    offset += 2;

    buf[offset..offset + val.len()].copy_from_slice(val);
    offset += val.len();

    buf[offset] = b'\r';
    buf[offset + 1] = b'\n';
    offset += 2;

    Some(offset)
}

/// Serializes a RESP integer into a stack buffer without heap allocations.
#[inline]
pub fn format_integer_to_slice(n: i64, buf: &mut [u8]) -> usize {
    let mut offset = 0;
    buf[offset] = b':';
    offset += 1;

    let int_bytes = write_i64_to_buf(n, &mut buf[offset..]);
    offset += int_bytes;

    buf[offset] = b'\r';
    buf[offset + 1] = b'\n';
    offset += 2;

    offset
}

/// Zero-allocation, stack-buffered batch response writer.
///
/// Batches up to `OUTPUT_BUFFER_SIZE` bytes of serialized RESP responses directly
/// on the thread stack frame before committing a single write system call.
pub struct BatchWriter<'a, W> {
    writer: &'a mut W,
    buf: [u8; OUTPUT_BUFFER_SIZE],
    pos: usize,
}

impl<'a, W: AsyncWriteExt + Unpin> BatchWriter<'a, W> {
    /// Creates a new `BatchWriter` wrapping an underlying async writer.
    #[inline]
    pub fn new(writer: &'a mut W) -> Self {
        Self {
            writer,
            buf: [0u8; OUTPUT_BUFFER_SIZE],
            pos: 0,
        }
    }

    /// Appends a byte slice to the batch buffer.
    /// Flushes to the underlying socket if the buffer capacity is reached.
    pub async fn write_slice(&mut self, data: &[u8]) -> std::io::Result<()> {
        if self.pos + data.len() > OUTPUT_BUFFER_SIZE {
            self.flush_buffer().await?;
        }

        if data.len() > OUTPUT_BUFFER_SIZE {
            // Oversized payload exceeding full buffer capacity: write directly
            self.writer.write_all(data).await?;
        } else {
            self.buf[self.pos..self.pos + data.len()].copy_from_slice(data);
            self.pos += data.len();
        }

        Ok(())
    }

    /// Appends a RESP bulk string directly into the batch buffer without allocations.
    pub async fn write_bulk_string(&mut self, val: &[u8]) -> std::io::Result<()> {
        let mut header = [0u8; 32];
        header[0] = b'$';
        let len_digits = write_usize_to_buf(val.len(), &mut header[1..]);
        let header_len = 1 + len_digits + 2;
        header[1 + len_digits] = b'\r';
        header[1 + len_digits + 1] = b'\n';

        self.write_slice(&header[..header_len]).await?;
        self.write_slice(val).await?;
        self.write_slice(b"\r\n").await?;
        Ok(())
    }

    /// Appends a RESP integer directly into the batch buffer without allocations.
    pub async fn write_integer(&mut self, n: i64) -> std::io::Result<()> {
        let mut int_buf = [0u8; 32];
        let len = format_integer_to_slice(n, &mut int_buf);
        self.write_slice(&int_buf[..len]).await
    }

    /// Serializes and writes a RESP subscription notification:
    /// `*3\r\n$9\r\nsubscribe\r\n$<ch_len>\r\n<channel>\r\n:<count>\r\n`
    pub async fn write_pubsub_subscribe(
        &mut self,
        channel: &[u8],
        count: usize,
    ) -> std::io::Result<()> {
        self.write_slice(b"*3\r\n$9\r\nsubscribe\r\n").await?;
        self.write_bulk_string(channel).await?;
        self.write_integer(count as i64).await
    }

    /// Serializes and writes a RESP unsubscription notification:
    /// `*3\r\n$11\r\nunsubscribe\r\n$<ch_len>\r\n<channel>\r\n:<remaining_count>\r\n`
    pub async fn write_pubsub_unsubscribe(
        &mut self,
        channel: Option<&[u8]>,
        count: usize,
    ) -> std::io::Result<()> {
        self.write_slice(b"*3\r\n$11\r\nunsubscribe\r\n").await?;
        if let Some(ch) = channel {
            self.write_bulk_string(ch).await?;
        } else {
            self.write_slice(RESP_NULL).await?;
        }
        self.write_integer(count as i64).await
    }

    /// Serializes and writes a RESP pub/sub push message:
    /// `*3\r\n$7\r\nmessage\r\n$<ch_len>\r\n<channel>\r\n$<msg_len>\r\n<payload>\r\n`
    pub async fn write_pubsub_message(
        &mut self,
        channel: &[u8],
        payload: &[u8],
    ) -> std::io::Result<()> {
        self.write_slice(b"*3\r\n$7\r\nmessage\r\n").await?;
        self.write_bulk_string(channel).await?;
        self.write_bulk_string(payload).await
    }

    /// Flushes currently buffered batch bytes to the socket.
    pub async fn flush_buffer(&mut self) -> std::io::Result<()> {
        if self.pos > 0 {
            self.writer.write_all(&self.buf[..self.pos]).await?;
            self.pos = 0;
        }
        Ok(())
    }

    /// Flushes all batched responses and commits the socket stream.
    pub async fn flush_all(&mut self) -> std::io::Result<()> {
        self.flush_buffer().await?;
        self.writer.flush().await?;
        Ok(())
    }

    /// Number of bytes currently pending in the un-flushed batch buffer.
    #[inline]
    pub fn pending_bytes(&self) -> usize {
        self.pos
    }
}

/// Transaction state maintained per client connection.
#[derive(Debug, Clone, Default)]
pub struct TransactionState {
    pub in_multi: bool,
    pub aborted: bool,
    pub cross_slot_error: bool,
    pub expected_slot: Option<u16>,
    pub queue: Vec<Vec<u8>>,
    pub asking: bool,
    pub watched: Vec<(Vec<u8>, u64)>,
}

impl TransactionState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn reset(&mut self) {
        self.in_multi = false;
        self.aborted = false;
        self.cross_slot_error = false;
        self.expected_slot = None;
        self.queue.clear();
        self.asking = false;
    }

    pub fn clear_watched(&mut self) {
        self.watched.clear();
    }
}

/// Extracts all key byte slices referenced by a RESP frame for hash slot verification.
pub fn extract_keys_from_frame(frame: &RespFrame<'_>) -> Vec<Vec<u8>> {
    let mut args = frame.clone().args();
    let cmd = match args.next() {
        Some(c) => c,
        None => return Vec::new(),
    };

    if cmd.eq_ignore_ascii_case(b"PING")
        || cmd.eq_ignore_ascii_case(b"AUTH")
        || cmd.eq_ignore_ascii_case(b"ACL")
        || cmd.eq_ignore_ascii_case(b"COMMAND")
        || cmd.eq_ignore_ascii_case(b"INFO")
        || cmd.eq_ignore_ascii_case(b"ROLE")
        || cmd.eq_ignore_ascii_case(b"MULTI")
        || cmd.eq_ignore_ascii_case(b"EXEC")
        || cmd.eq_ignore_ascii_case(b"DISCARD")
        || cmd.eq_ignore_ascii_case(b"UNWATCH")
        || cmd.eq_ignore_ascii_case(b"CLUSTER")
        || cmd.eq_ignore_ascii_case(b"ASKING")
        || cmd.eq_ignore_ascii_case(b"REPLICAOF")
        || cmd.eq_ignore_ascii_case(b"SLAVEOF")
        || cmd.eq_ignore_ascii_case(b"SAVE")
        || cmd.eq_ignore_ascii_case(b"BGSAVE")
        || cmd.eq_ignore_ascii_case(b"BGREWRITEAOF")
        || cmd.eq_ignore_ascii_case(b"DBSIZE")
        || cmd.eq_ignore_ascii_case(b"FLUSHDB")
        || cmd.eq_ignore_ascii_case(b"FLUSHALL")
        || cmd.eq_ignore_ascii_case(b"KEYS")
        || cmd.eq_ignore_ascii_case(b"SCAN")
        || cmd.eq_ignore_ascii_case(b"SELECT")
        || cmd.eq_ignore_ascii_case(b"CLIENT")
        || cmd.eq_ignore_ascii_case(b"CONFIG")
        || cmd.eq_ignore_ascii_case(b"ECHO")
    {
        return Vec::new();
    }

    if cmd.eq_ignore_ascii_case(b"DEL")
        || cmd.eq_ignore_ascii_case(b"UNLINK")
        || cmd.eq_ignore_ascii_case(b"EXISTS")
        || cmd.eq_ignore_ascii_case(b"MGET")
        || cmd.eq_ignore_ascii_case(b"WATCH")
    {
        return args.map(|k| k.to_vec()).collect();
    }

    if cmd.eq_ignore_ascii_case(b"MSET") || cmd.eq_ignore_ascii_case(b"MSETNX") {
        let mut keys = Vec::new();
        while let Some(k) = args.next() {
            keys.push(k.to_vec());
            let _ = args.next();
        }
        return keys;
    }

    if cmd.eq_ignore_ascii_case(b"RENAME") || cmd.eq_ignore_ascii_case(b"RENAMENX") {
        let mut keys = Vec::with_capacity(2);
        if let Some(k1) = args.next() {
            keys.push(k1.to_vec());
        }
        if let Some(k2) = args.next() {
            keys.push(k2.to_vec());
        }
        return keys;
    }

    if cmd.eq_ignore_ascii_case(b"XREAD") {
        let mut keys = Vec::new();
        let mut in_streams = false;
        let mut streams_args = Vec::new();
        for arg in args.by_ref() {
            if in_streams {
                streams_args.push(arg);
            } else if arg.eq_ignore_ascii_case(b"STREAMS") {
                in_streams = true;
            }
        }
        let half = streams_args.len() / 2;
        for &k in &streams_args[..half] {
            keys.push(k.to_vec());
        }
        return keys;
    }

    if let Some(key) = args.next() {
        vec![key.to_vec()]
    } else {
        Vec::new()
    }
}

/// Serializes a RESP frame into an owned RESP array byte buffer.
pub fn serialize_frame_to_bytes(frame: &RespFrame<'_>) -> Vec<u8> {
    let args: Vec<&[u8]> = frame.clone().args().collect();
    let mut out = Vec::new();
    out.push(b'*');
    out.extend_from_slice(args.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    for arg in args {
        out.push(b'$');
        out.extend_from_slice(arg.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Executes a parsed RESP frame with transaction support and Hash Tagging enforcement.
#[allow(clippy::too_many_arguments)]
pub async fn execute_command_with_repl<W: AsyncWriteExt + Unpin>(
    frame: RespFrame<'_>,
    cache: &LocalCache,
    pubsub_hub: &PubSubHub,
    aof: &AofEngine,
    repl_hub: &ReplicationHub,
    acl_engine: &AclEngine,
    conn_acl: &mut ConnectionAcl,
    txn_state: &mut TransactionState,
    client_id: u64,
    tx: &LocalSender<PubSubMessage>,
    repl_tx: &LocalSender<Rc<[u8]>>,
    batch_writer: &mut BatchWriter<'_, W>,
) -> std::io::Result<()> {
    let mut args = frame.clone().args();
    let cmd = match args.next() {
        Some(c) => c,
        None => return Ok(()),
    };

    // 0. Cluster Mode & ASKING interception
    if cmd.eq_ignore_ascii_case(b"ASKING") {
        txn_state.asking = true;
        batch_writer.write_slice(RESP_OK).await?;
        return Ok(());
    }

    if cmd.eq_ignore_ascii_case(b"CLUSTER") {
        crate::cluster::handle_cluster_command(args, cache, batch_writer).await?;
        return Ok(());
    }

    let top = crate::cluster::get_topology();
    if top.enabled {
        let keys = extract_keys_from_frame(&frame);
        if let Some(primary_key) = keys.first() {
            let slot = crate::db::key_slot(primary_key);
            let key_exists = cache.contains_key(primary_key);
            let asking = txn_state.asking;
            txn_state.asking = false;

            match top.check_key_slot(slot, key_exists, asking) {
                crate::cluster::RedirectDecision::Local => {}
                crate::cluster::RedirectDecision::Moved { slot, target_addr } => {
                    let moved_resp = format!("-MOVED {slot} {target_addr}\r\n");
                    batch_writer.write_slice(moved_resp.as_bytes()).await?;
                    return Ok(());
                }
                crate::cluster::RedirectDecision::Ask { slot, target_addr } => {
                    let ask_resp = format!("-ASK {slot} {target_addr}\r\n");
                    batch_writer.write_slice(ask_resp.as_bytes()).await?;
                    return Ok(());
                }
                crate::cluster::RedirectDecision::ClusterDown => {
                    batch_writer
                        .write_slice(b"-CLUSTERDOWN Hash slot not served\r\n")
                        .await?;
                    return Ok(());
                }
            }
        }
    }

    // 1. Transaction control commands
    if cmd.eq_ignore_ascii_case(b"MULTI") {
        if txn_state.in_multi {
            batch_writer
                .write_slice(b"-ERR MULTI calls can not be nested\r\n")
                .await?;
        } else {
            txn_state.reset();
            txn_state.in_multi = true;
            batch_writer.write_slice(RESP_OK).await?;
        }
        return Ok(());
    }

    if cmd.eq_ignore_ascii_case(b"DISCARD") {
        if txn_state.in_multi {
            txn_state.reset();
            batch_writer.write_slice(RESP_OK).await?;
        } else {
            batch_writer
                .write_slice(b"-ERR DISCARD without MULTI\r\n")
                .await?;
        }
        return Ok(());
    }

    if cmd.eq_ignore_ascii_case(b"EXEC") {
        if !txn_state.in_multi {
            batch_writer
                .write_slice(b"-ERR EXEC without MULTI\r\n")
                .await?;
            return Ok(());
        }

        if txn_state.aborted {
            if txn_state.cross_slot_error {
                batch_writer
                    .write_slice(b"-EXECABORT Transaction discarded because of cross-slot keys\r\n")
                    .await?;
            } else {
                batch_writer
                    .write_slice(
                        b"-EXECABORT Transaction discarded because of previous errors.\r\n",
                    )
                    .await?;
            }
            txn_state.reset();
            return Ok(());
        }

        let queued = std::mem::take(&mut txn_state.queue);
        txn_state.reset();

        batch_writer.write_slice(b"*").await?;
        batch_writer
            .write_slice(queued.len().to_string().as_bytes())
            .await?;
        batch_writer.write_slice(b"\r\n").await?;

        for cmd_bytes in &queued {
            if let Ok((queued_frame, _)) = parser::parse(cmd_bytes) {
                execute_command_internal(
                    queued_frame,
                    cache,
                    pubsub_hub,
                    aof,
                    repl_hub,
                    acl_engine,
                    conn_acl,
                    client_id,
                    tx,
                    repl_tx,
                    batch_writer,
                )
                .await?;
            }
        }
        return Ok(());
    }

    // 2. Hash Tagging & Shard Enforcement inside MULTI block
    if txn_state.in_multi {
        let keys = extract_keys_from_frame(&frame);
        let mut cross_slot = false;

        for key in &keys {
            let slot = crate::db::key_slot(key);
            match txn_state.expected_slot {
                Some(expected) => {
                    if expected != slot {
                        cross_slot = true;
                        break;
                    }
                }
                None => {
                    txn_state.expected_slot = Some(slot);
                }
            }
        }

        if cross_slot {
            txn_state.aborted = true;
            txn_state.cross_slot_error = true;
            batch_writer
                .write_slice(b"-CROSSSLOT Keys in MULTI block hash to different cores\r\n")
                .await?;
            return Ok(());
        }

        let serialized = serialize_frame_to_bytes(&frame);
        txn_state.queue.push(serialized);
        batch_writer.write_slice(b"+QUEUED\r\n").await?;
        return Ok(());
    }

    // 3. Normal non-transaction execution
    execute_command_internal(
        frame,
        cache,
        pubsub_hub,
        aof,
        repl_hub,
        acl_engine,
        conn_acl,
        client_id,
        tx,
        repl_tx,
        batch_writer,
    )
    .await
}

/// Executes a single parsed RESP command against LocalCache, PubSub, AOF, and Replication.
#[allow(clippy::too_many_arguments, clippy::if_same_then_else)]
pub async fn execute_command_internal<W: AsyncWriteExt + Unpin>(
    frame: RespFrame<'_>,
    cache: &LocalCache,
    pubsub_hub: &PubSubHub,
    aof: &AofEngine,
    repl_hub: &ReplicationHub,
    acl_engine: &AclEngine,
    conn_acl: &mut ConnectionAcl,
    client_id: u64,
    tx: &LocalSender<PubSubMessage>,
    repl_tx: &LocalSender<Rc<[u8]>>,
    batch_writer: &mut BatchWriter<'_, W>,
) -> std::io::Result<()> {
    let mut args = frame.args();
    let cmd = match args.next() {
        Some(c) => c,
        None => return Ok(()),
    };

    // Determine required permission category for O(1) authorization check
    let required_cat = if cmd.eq_ignore_ascii_case(b"PING") || cmd.eq_ignore_ascii_case(b"AUTH") {
        acl::CAT_CONNECTION
    } else if cmd.eq_ignore_ascii_case(b"GET")
        || cmd.eq_ignore_ascii_case(b"HGET")
        || cmd.eq_ignore_ascii_case(b"HEXISTS")
        || cmd.eq_ignore_ascii_case(b"HLEN")
        || cmd.eq_ignore_ascii_case(b"HGETALL")
        || cmd.eq_ignore_ascii_case(b"LLEN")
        || cmd.eq_ignore_ascii_case(b"LRANGE")
        || cmd.eq_ignore_ascii_case(b"LINDEX")
        || cmd.eq_ignore_ascii_case(b"ZSCORE")
        || cmd.eq_ignore_ascii_case(b"ZCARD")
        || cmd.eq_ignore_ascii_case(b"ZRANGE")
        || cmd.eq_ignore_ascii_case(b"ZREVRANGE")
        || cmd.eq_ignore_ascii_case(b"ZRANGEBYSCORE")
        || cmd.eq_ignore_ascii_case(b"TTL")
        || cmd.eq_ignore_ascii_case(b"GETBIT")
        || cmd.eq_ignore_ascii_case(b"BITCOUNT")
        || cmd.eq_ignore_ascii_case(b"XREAD")
        || cmd.eq_ignore_ascii_case(b"XLEN")
        || cmd.eq_ignore_ascii_case(b"XRANGE")
    {
        acl::CAT_READ
    } else if cmd.eq_ignore_ascii_case(b"SET")
        || cmd.eq_ignore_ascii_case(b"DEL")
        || cmd.eq_ignore_ascii_case(b"HSET")
        || cmd.eq_ignore_ascii_case(b"HDEL")
        || cmd.eq_ignore_ascii_case(b"LPUSH")
        || cmd.eq_ignore_ascii_case(b"RPUSH")
        || cmd.eq_ignore_ascii_case(b"LPOP")
        || cmd.eq_ignore_ascii_case(b"RPOP")
        || cmd.eq_ignore_ascii_case(b"ZADD")
        || cmd.eq_ignore_ascii_case(b"ZREM")
        || cmd.eq_ignore_ascii_case(b"EXPIRE")
        || cmd.eq_ignore_ascii_case(b"SETBIT")
        || cmd.eq_ignore_ascii_case(b"XADD")
    {
        acl::CAT_WRITE
    } else if cmd.eq_ignore_ascii_case(b"SUBSCRIBE")
        || cmd.eq_ignore_ascii_case(b"UNSUBSCRIBE")
        || cmd.eq_ignore_ascii_case(b"PUBLISH")
    {
        acl::CAT_PUBSUB
    } else if cmd.eq_ignore_ascii_case(b"PSYNC")
        || cmd.eq_ignore_ascii_case(b"SYNC")
        || cmd.eq_ignore_ascii_case(b"REPLCONF")
    {
        acl::CAT_REPLICATION
    } else if cmd.eq_ignore_ascii_case(b"ACL") {
        let mut peek_args = args.clone();
        if let Some(sub) = peek_args.next() {
            if sub.eq_ignore_ascii_case(b"WHOAMI") {
                acl::CAT_CONNECTION
            } else {
                acl::CAT_ADMIN
            }
        } else {
            acl::CAT_ADMIN
        }
    } else if cmd.eq_ignore_ascii_case(b"ROLE")
        || cmd.eq_ignore_ascii_case(b"INFO")
        || cmd.eq_ignore_ascii_case(b"COMMAND")
        || cmd.eq_ignore_ascii_case(b"CONFIG")
    {
        acl::CAT_CONNECTION
    } else {
        acl::CAT_CONNECTION
    };

    // Zero-allocation O(1) permission check (~0.5ns)
    if let Err(err_bytes) = conn_acl.check(required_cat) {
        batch_writer.write_slice(err_bytes).await?;
        return Ok(());
    }

    if cmd.eq_ignore_ascii_case(b"CONFIG") {
        let sub = args.next();
        if let Some(sub_cmd) = sub {
            if sub_cmd.eq_ignore_ascii_case(b"GET") {
                batch_writer.write_slice(b"*0\r\n").await?;
                return Ok(());
            } else if sub_cmd.eq_ignore_ascii_case(b"SET")
                || sub_cmd.eq_ignore_ascii_case(b"RESETSTAT")
            {
                batch_writer.write_slice(RESP_OK).await?;
                return Ok(());
            }
        }
        batch_writer.write_slice(b"*0\r\n").await?;
        return Ok(());
    }

    if cmd.eq_ignore_ascii_case(b"CLUSTER") {
        crate::cluster::handle_cluster_command(args, cache, batch_writer).await?;
        return Ok(());
    }

    if cmd.eq_ignore_ascii_case(b"ASKING") {
        batch_writer.write_slice(RESP_OK).await?;
        return Ok(());
    }

    if cmd.eq_ignore_ascii_case(b"PING") {
        if let Some(msg) = args.next() {
            batch_writer.write_bulk_string(msg).await?;
        } else {
            batch_writer.write_slice(RESP_PONG).await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"SET") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer.write_slice(RESP_ERR_WRONG_ARGS_SET).await?;
                return Ok(());
            }
        };
        let val = match args.next() {
            Some(v) => v,
            None => {
                batch_writer.write_slice(RESP_ERR_WRONG_ARGS_SET).await?;
                return Ok(());
            }
        };

        // Support optional EX <seconds> or PX <milliseconds>
        let mut ttl: Option<Duration> = None;
        if let Some(opt) = args.next() {
            if opt.eq_ignore_ascii_case(b"EX") {
                if let Some(secs_bytes) = args.next() {
                    if let Ok(secs) = parser::parse_i64(secs_bytes) {
                        if secs > 0 {
                            ttl = Some(Duration::from_secs(secs as u64));
                        }
                    }
                }
            } else if opt.eq_ignore_ascii_case(b"PX") {
                if let Some(ms_bytes) = args.next() {
                    if let Ok(ms) = parser::parse_i64(ms_bytes) {
                        if ms > 0 {
                            ttl = Some(Duration::from_millis(ms as u64));
                        }
                    }
                }
            }
        }

        match ttl {
            Some(d) => cache.set_with_ttl(key, val, d),
            None => cache.set(key, val),
        }

        // Asynchronous non-blocking AOF persistence (~10ns) & Replication Backlog broadcast
        let record = AofSerializer::format_set(key, val, ttl);
        aof.append_raw(record.clone());
        repl_hub.record_and_broadcast(record);

        batch_writer.write_slice(RESP_OK).await?;
    } else if cmd.eq_ignore_ascii_case(b"GET") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer.write_slice(RESP_ERR_WRONG_ARGS_GET).await?;
                return Ok(());
            }
        };

        let mut stack_resp = [0u8; 4096];
        let stack_len =
            cache.with_value(key, |val| format_bulk_string_to_slice(val, &mut stack_resp));

        match stack_resp_result(stack_len) {
            StackResp::Formatted(len) => {
                batch_writer.write_slice(&stack_resp[..len]).await?;
            }
            StackResp::ValueTooLarge => {
                if let Some(val) = cache.get(key) {
                    batch_writer.write_bulk_string(&val).await?;
                } else {
                    batch_writer.write_slice(RESP_NULL).await?;
                }
            }
            StackResp::NotFound => {
                batch_writer.write_slice(RESP_NULL).await?;
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"DEL") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer.write_slice(RESP_ERR_WRONG_ARGS_DEL).await?;
                return Ok(());
            }
        };

        let deleted = cache.del(key);
        if deleted {
            let record = AofSerializer::format_del(key);
            aof.append_raw(record.clone());
            repl_hub.record_and_broadcast(record);
        }
        batch_writer
            .write_integer(if deleted { 1 } else { 0 })
            .await?;
    } else if cmd.eq_ignore_ascii_case(b"SUBSCRIBE") {
        let mut has_channels = false;
        for ch in args {
            has_channels = true;
            let count = pubsub_hub.subscribe(ch, client_id, tx.clone());
            batch_writer.write_pubsub_subscribe(ch, count).await?;
        }
        if !has_channels {
            batch_writer
                .write_slice(RESP_ERR_WRONG_ARGS_SUBSCRIBE)
                .await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"UNSUBSCRIBE") {
        let mut has_channels = false;
        for ch in args {
            has_channels = true;
            let remaining = pubsub_hub.unsubscribe(ch, client_id);
            batch_writer
                .write_pubsub_unsubscribe(Some(ch), remaining)
                .await?;
        }
        if !has_channels {
            let unsubs = pubsub_hub.unsubscribe_all(client_id);
            if unsubs.is_empty() {
                batch_writer.write_pubsub_unsubscribe(None, 0).await?;
            } else {
                for (ch, rem) in unsubs {
                    batch_writer
                        .write_pubsub_unsubscribe(Some(&ch), rem)
                        .await?;
                }
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"PUBLISH") {
        let channel = match args.next() {
            Some(ch) => ch,
            None => {
                batch_writer
                    .write_slice(RESP_ERR_WRONG_ARGS_PUBLISH)
                    .await?;
                return Ok(());
            }
        };
        let message = match args.next() {
            Some(msg) => msg,
            None => {
                batch_writer
                    .write_slice(RESP_ERR_WRONG_ARGS_PUBLISH)
                    .await?;
                return Ok(());
            }
        };
        let delivered = pubsub_hub.publish(channel, message);
        batch_writer.write_integer(delivered as i64).await?;
    } else if cmd.eq_ignore_ascii_case(b"HSET") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'hset' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let field = match args.next() {
            Some(f) => f,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'hset' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let val = match args.next() {
            Some(v) => v,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'hset' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let is_new = cache.hset(key, field, val);
        let record = AofSerializer::format_hset(key, field, val);
        aof.append_raw(record.clone());
        repl_hub.record_and_broadcast(record);
        batch_writer
            .write_integer(if is_new { 1 } else { 0 })
            .await?;
    } else if cmd.eq_ignore_ascii_case(b"HGET") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'hget' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let field = match args.next() {
            Some(f) => f,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'hget' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        if let Some(val) = cache.hget(key, field) {
            batch_writer.write_bulk_string(&val).await?;
        } else {
            batch_writer.write_slice(RESP_NULL).await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"HDEL") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'hdel' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let field = match args.next() {
            Some(f) => f,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'hdel' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let del = cache.hdel(key, field);
        if del {
            let record = AofSerializer::format_hdel(key, field);
            aof.append_raw(record.clone());
            repl_hub.record_and_broadcast(record);
        }
        batch_writer.write_integer(if del { 1 } else { 0 }).await?;
    } else if cmd.eq_ignore_ascii_case(b"LPUSH") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'lpush' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let val = match args.next() {
            Some(v) => v,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'lpush' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let len = cache.lpush(key, val);
        let record = AofSerializer::format_lpush(key, val);
        aof.append_raw(record.clone());
        repl_hub.record_and_broadcast(record);
        batch_writer.write_integer(len as i64).await?;
    } else if cmd.eq_ignore_ascii_case(b"RPUSH") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'rpush' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let val = match args.next() {
            Some(v) => v,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'rpush' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let len = cache.rpush(key, val);
        let record = AofSerializer::format_rpush(key, val);
        aof.append_raw(record.clone());
        repl_hub.record_and_broadcast(record);
        batch_writer.write_integer(len as i64).await?;
    } else if cmd.eq_ignore_ascii_case(b"LPOP") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'lpop' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        if let Some(val) = cache.lpop(key) {
            let record = AofSerializer::format_lpop(key);
            aof.append_raw(record.clone());
            repl_hub.record_and_broadcast(record);
            batch_writer.write_bulk_string(&val).await?;
        } else {
            batch_writer.write_slice(RESP_NULL).await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"RPOP") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'rpop' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        if let Some(val) = cache.rpop(key) {
            let record = AofSerializer::format_rpop(key);
            aof.append_raw(record.clone());
            repl_hub.record_and_broadcast(record);
            batch_writer.write_bulk_string(&val).await?;
        } else {
            batch_writer.write_slice(RESP_NULL).await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"ZADD") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'zadd' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let score_bytes = match args.next() {
            Some(s) => s,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'zadd' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let score: f64 = match std::str::from_utf8(score_bytes)
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(sc) => sc,
            None => {
                batch_writer
                    .write_slice(b"-ERR value is not a valid float\r\n")
                    .await?;
                return Ok(());
            }
        };
        let member = match args.next() {
            Some(m) => m,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'zadd' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let is_new = cache.zadd(key, score, member);
        let record = AofSerializer::format_zadd(key, score, member);
        aof.append_raw(record.clone());
        repl_hub.record_and_broadcast(record);
        batch_writer
            .write_integer(if is_new { 1 } else { 0 })
            .await?;
    } else if cmd.eq_ignore_ascii_case(b"ZSCORE") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'zscore' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let member = match args.next() {
            Some(m) => m,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'zscore' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        if let Some(score) = cache.zscore(key, member) {
            let score_str = score.to_string();
            batch_writer.write_bulk_string(score_str.as_bytes()).await?;
        } else {
            batch_writer.write_slice(RESP_NULL).await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"ZREM") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'zrem' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let member = match args.next() {
            Some(m) => m,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'zrem' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let rem = cache.zrem(key, member);
        if rem {
            let record = AofSerializer::format_zrem(key, member);
            aof.append_raw(record.clone());
            repl_hub.record_and_broadcast(record);
        }
        batch_writer.write_integer(if rem { 1 } else { 0 }).await?;
    } else if cmd.eq_ignore_ascii_case(b"PSYNC") {
        if !repl_hub.is_replica(client_id) {
            repl_hub.register_replica(client_id, repl_tx.clone());
        }
        let req_replid = args.next().unwrap_or(b"?");
        let req_offset_str = args.next().unwrap_or(b"-1");
        let req_offset = parser::parse_i64(req_offset_str).unwrap_or(-1);
        match repl_hub.handle_psync(client_id, req_replid, req_offset, cache) {
            PsyncResult::Continue {
                replid,
                backlog_bytes,
            } => {
                let mut header = Vec::with_capacity(64);
                header.extend_from_slice(b"+CONTINUE ");
                header.extend_from_slice(replid.as_bytes());
                header.extend_from_slice(b"\r\n");
                batch_writer.write_slice(&header).await?;
                if !backlog_bytes.is_empty() {
                    batch_writer.write_slice(&backlog_bytes).await?;
                }
            }
            PsyncResult::FullResync {
                replid,
                offset,
                snapshot_payload,
            } => {
                let mut header = Vec::with_capacity(64);
                header.extend_from_slice(b"+FULLRESYNC ");
                header.extend_from_slice(replid.as_bytes());
                header.extend_from_slice(b" ");
                header.extend_from_slice(offset.to_string().as_bytes());
                header.extend_from_slice(b"\r\n");
                batch_writer.write_slice(&header).await?;
                batch_writer.write_bulk_string(&snapshot_payload).await?;
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"SYNC") {
        if !repl_hub.is_replica(client_id) {
            repl_hub.register_replica(client_id, repl_tx.clone());
        }
        if let PsyncResult::FullResync {
            replid,
            offset,
            snapshot_payload,
        } = repl_hub.handle_sync(client_id, cache)
        {
            let mut header = Vec::with_capacity(64);
            header.extend_from_slice(b"+FULLRESYNC ");
            header.extend_from_slice(replid.as_bytes());
            header.extend_from_slice(b" ");
            header.extend_from_slice(offset.to_string().as_bytes());
            header.extend_from_slice(b"\r\n");
            batch_writer.write_slice(&header).await?;
            batch_writer.write_bulk_string(&snapshot_payload).await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"REPLCONF") {
        if !repl_hub.is_replica(client_id) {
            repl_hub.register_replica(client_id, repl_tx.clone());
        }
        let subcmd = args.next().unwrap_or(b"");
        if subcmd.eq_ignore_ascii_case(b"listening-port") {
            if let Some(port_bytes) = args.next() {
                if let Ok(port) = parser::parse_i64(port_bytes) {
                    repl_hub.set_replica_listening_port(client_id, port as u16);
                }
            }
            batch_writer.write_slice(RESP_OK).await?;
        } else if subcmd.eq_ignore_ascii_case(b"capa") {
            batch_writer.write_slice(RESP_OK).await?;
        } else if subcmd.eq_ignore_ascii_case(b"ACK") {
            if let Some(offset_bytes) = args.next() {
                if let Ok(off) = parser::parse_i64(offset_bytes) {
                    repl_hub.update_replica_ack(client_id, off);
                }
            }
            // ACK commands in Redis replication are silent
        } else if subcmd.eq_ignore_ascii_case(b"GETACK") {
            let offset = repl_hub.master_repl_offset();
            let offset_str = offset.to_string();
            let mut resp = Vec::with_capacity(64);
            resp.extend_from_slice(b"*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$");
            resp.extend_from_slice(offset_str.len().to_string().as_bytes());
            resp.extend_from_slice(b"\r\n");
            resp.extend_from_slice(offset_str.as_bytes());
            resp.extend_from_slice(b"\r\n");
            batch_writer.write_slice(&resp).await?;
        } else {
            batch_writer.write_slice(RESP_OK).await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"ROLE") {
        let role_bytes = repl_hub.generate_role_resp();
        batch_writer.write_slice(&role_bytes).await?;
    } else if cmd.eq_ignore_ascii_case(b"INFO") {
        let section = args.next();
        if section.is_none() || section.unwrap().eq_ignore_ascii_case(b"replication") {
            let info_str = repl_hub.generate_info_replication();
            batch_writer.write_bulk_string(info_str.as_bytes()).await?;
        } else {
            batch_writer.write_bulk_string(b"# Info\r\n").await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"AUTH") {
        let first = match args.next() {
            Some(a) => a,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'auth' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let second = args.next();
        let (user, pass) = match second {
            Some(p) => (std::str::from_utf8(first).unwrap_or(""), p),
            None => ("default", first),
        };

        if let Some(new_acl) = acl_engine.authenticate(user, pass) {
            *conn_acl = new_acl;
            batch_writer.write_slice(RESP_OK).await?;
        } else {
            batch_writer
                .write_slice(b"-WRONGPASS invalid username-password pair or user is disabled.\r\n")
                .await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"ACL") {
        let sub = args.next().unwrap_or(b"");
        if sub.eq_ignore_ascii_case(b"WHOAMI") {
            batch_writer
                .write_bulk_string(conn_acl.username.as_bytes())
                .await?;
        } else if sub.eq_ignore_ascii_case(b"LIST") {
            let list_bytes = acl_engine.format_acl_list();
            batch_writer.write_slice(&list_bytes).await?;
        } else if sub.eq_ignore_ascii_case(b"USERS") {
            let usernames = acl_engine.list_usernames();
            let mut out = Vec::new();
            out.extend_from_slice(b"*");
            out.extend_from_slice(usernames.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            for u in usernames {
                out.extend_from_slice(b"$");
                out.extend_from_slice(u.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(u.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            batch_writer.write_slice(&out).await?;
        } else if sub.eq_ignore_ascii_case(b"SETUSER") {
            let username = match args.next() {
                Some(u) => std::str::from_utf8(u).unwrap_or(""),
                None => {
                    batch_writer
                        .write_slice(b"-ERR wrong number of arguments for 'acl setuser'\r\n")
                        .await?;
                    return Ok(());
                }
            };
            let mut pass = None;
            let mut perms = acl::CAT_READ | acl::CAT_CONNECTION;
            for rule in args {
                if rule.starts_with(b">") {
                    pass = std::str::from_utf8(&rule[1..]).ok();
                } else if rule.eq_ignore_ascii_case(b"+@all") {
                    perms = acl::ALL_PERMISSIONS;
                } else if rule.eq_ignore_ascii_case(b"+@write") {
                    perms |= acl::CAT_WRITE;
                } else if rule.eq_ignore_ascii_case(b"+@read") {
                    perms |= acl::CAT_READ;
                }
            }
            acl_engine.set_user(username, pass, perms);
            batch_writer.write_slice(RESP_OK).await?;
        } else if sub.eq_ignore_ascii_case(b"DELUSER") {
            let username = match args.next() {
                Some(u) => std::str::from_utf8(u).unwrap_or(""),
                None => {
                    batch_writer
                        .write_slice(b"-ERR wrong number of arguments for 'acl deluser'\r\n")
                        .await?;
                    return Ok(());
                }
            };
            let del = acl_engine.del_user(username);
            batch_writer.write_integer(if del { 1 } else { 0 }).await?;
        } else {
            batch_writer.write_slice(RESP_ERR_UNKNOWN).await?;
        }
    } else if cmd.eq_ignore_ascii_case(b"SETBIT") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'setbit' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let off_b = match args.next() {
            Some(o) => o,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'setbit' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let val_b = match args.next() {
            Some(v) => v,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'setbit' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let offset = match parser::parse_i64(off_b) {
            Ok(o) if o >= 0 => o as usize,
            _ => {
                batch_writer
                    .write_slice(b"-ERR bit offset is not an integer or out of range\r\n")
                    .await?;
                return Ok(());
            }
        };
        let val = match parser::parse_i64(val_b) {
            Ok(v) if v == 0 || v == 1 => v as u8,
            _ => {
                batch_writer
                    .write_slice(b"-ERR bit is not an integer or out of range\r\n")
                    .await?;
                return Ok(());
            }
        };
        match cache.setbit(key, offset, val) {
            Ok(old_bit) => {
                let record = AofSerializer::format_setbit(key, offset, val);
                aof.append_raw(record.clone());
                repl_hub.record_and_broadcast(record);
                batch_writer.write_integer(old_bit as i64).await?;
            }
            Err(e) => {
                batch_writer.write_slice(b"-").await?;
                batch_writer.write_slice(e.as_bytes()).await?;
                batch_writer.write_slice(b"\r\n").await?;
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"GETBIT") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'getbit' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let off_b = match args.next() {
            Some(o) => o,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'getbit' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let offset = match parser::parse_i64(off_b) {
            Ok(o) if o >= 0 => o as usize,
            _ => {
                batch_writer
                    .write_slice(b"-ERR bit offset is not an integer or out of range\r\n")
                    .await?;
                return Ok(());
            }
        };
        let bit = cache.getbit(key, offset);
        batch_writer.write_integer(bit as i64).await?;
    } else if cmd.eq_ignore_ascii_case(b"BITCOUNT") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'bitcount' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let start = args
            .next()
            .and_then(|b| parser::parse_i64(b).ok())
            .map(|v| v as isize);
        let end = args
            .next()
            .and_then(|b| parser::parse_i64(b).ok())
            .map(|v| v as isize);
        let count = cache.bitcount(key, start, end);
        batch_writer.write_integer(count as i64).await?;
    } else if cmd.eq_ignore_ascii_case(b"XADD") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'xadd' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let id_or_field = match args.next() {
            Some(i) => i,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'xadd' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let (id_req, first_field) = if id_or_field == b"*" || id_or_field.contains(&b'-') {
            (crate::db::StreamId::parse(id_or_field), args.next())
        } else {
            (None, Some(id_or_field))
        };

        let mut fields = Vec::new();
        if let Some(f1) = first_field {
            let v1 = match args.next() {
                Some(v) => v,
                None => {
                    batch_writer
                        .write_slice(b"-ERR wrong number of arguments for 'xadd' command\r\n")
                        .await?;
                    return Ok(());
                }
            };
            fields.push((f1.to_vec(), v1.to_vec()));
            while let Some(f) = args.next() {
                let v = match args.next() {
                    Some(val) => val,
                    None => {
                        batch_writer
                            .write_slice(b"-ERR wrong number of arguments for 'xadd' command\r\n")
                            .await?;
                        return Ok(());
                    }
                };
                fields.push((f.to_vec(), v.to_vec()));
            }
        } else {
            batch_writer
                .write_slice(b"-ERR wrong number of arguments for 'xadd' command\r\n")
                .await?;
            return Ok(());
        }

        match cache.xadd(key, id_req, fields.clone()) {
            Ok(final_id) => {
                let final_id_str = final_id.format();
                let record = AofSerializer::format_xadd(key, &final_id_str, &fields);
                aof.append_raw(record.clone());
                repl_hub.record_and_broadcast(record);
                batch_writer
                    .write_bulk_string(final_id_str.as_bytes())
                    .await?;
            }
            Err(e) => {
                batch_writer.write_slice(b"-").await?;
                batch_writer.write_slice(e.as_bytes()).await?;
                batch_writer.write_slice(b"\r\n").await?;
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"XREAD") {
        let mut count = None;
        let mut in_streams = false;
        let mut raw_stream_args = Vec::new();

        while let Some(arg) = args.next() {
            if in_streams {
                raw_stream_args.push(arg);
            } else if arg.eq_ignore_ascii_case(b"COUNT") {
                if let Some(c_b) = args.next() {
                    if let Ok(c) = parser::parse_i64(c_b) {
                        count = Some(c as usize);
                    }
                }
            } else if arg.eq_ignore_ascii_case(b"BLOCK") {
                let _ = args.next();
            } else if arg.eq_ignore_ascii_case(b"STREAMS") {
                in_streams = true;
            }
        }

        if raw_stream_args.is_empty() || raw_stream_args.len() % 2 != 0 {
            batch_writer
                .write_slice(b"-ERR wrong number of arguments for 'xread' command\r\n")
                .await?;
            return Ok(());
        }

        let half = raw_stream_args.len() / 2;
        let mut streams = Vec::new();
        for i in 0..half {
            let key = raw_stream_args[i];
            let id_raw = raw_stream_args[half + i];
            let start_id =
                crate::db::StreamId::parse(id_raw).unwrap_or(crate::db::StreamId::new(0, 0));
            streams.push((key, start_id));
        }

        let results = cache.xread(&streams, count);
        if results.is_empty() {
            batch_writer.write_slice(RESP_NULL).await?;
        } else {
            batch_writer.write_slice(b"*").await?;
            batch_writer
                .write_slice(results.len().to_string().as_bytes())
                .await?;
            batch_writer.write_slice(b"\r\n").await?;

            for (stream_key, entries) in results {
                batch_writer.write_slice(b"*2\r\n").await?;
                batch_writer.write_bulk_string(&stream_key).await?;

                batch_writer.write_slice(b"*").await?;
                batch_writer
                    .write_slice(entries.len().to_string().as_bytes())
                    .await?;
                batch_writer.write_slice(b"\r\n").await?;

                for entry in entries {
                    batch_writer.write_slice(b"*2\r\n").await?;
                    let id_str = entry.id.format();
                    batch_writer.write_bulk_string(id_str.as_bytes()).await?;

                    let fields_count = entry.fields.len() * 2;
                    batch_writer.write_slice(b"*").await?;
                    batch_writer
                        .write_slice(fields_count.to_string().as_bytes())
                        .await?;
                    batch_writer.write_slice(b"\r\n").await?;

                    for (f, v) in entry.fields {
                        batch_writer.write_bulk_string(&f).await?;
                        batch_writer.write_bulk_string(&v).await?;
                    }
                }
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"XLEN") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'xlen' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let len = cache.xlen(key);
        batch_writer.write_integer(len as i64).await?;
    } else if cmd.eq_ignore_ascii_case(b"XRANGE") {
        let key = match args.next() {
            Some(k) => k,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'xrange' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let start_raw = match args.next() {
            Some(s) => s,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'xrange' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let end_raw = match args.next() {
            Some(e) => e,
            None => {
                batch_writer
                    .write_slice(b"-ERR wrong number of arguments for 'xrange' command\r\n")
                    .await?;
                return Ok(());
            }
        };
        let start_id = if start_raw == b"-" {
            crate::db::StreamId::new(0, 0)
        } else {
            crate::db::StreamId::parse(start_raw).unwrap_or(crate::db::StreamId::new(0, 0))
        };
        let end_id = if end_raw == b"+" {
            crate::db::StreamId::new(u64::MAX, u64::MAX)
        } else {
            crate::db::StreamId::parse(end_raw)
                .unwrap_or(crate::db::StreamId::new(u64::MAX, u64::MAX))
        };
        let mut count = None;
        if let Some(opt) = args.next() {
            if opt.eq_ignore_ascii_case(b"COUNT") {
                if let Some(c_b) = args.next() {
                    if let Ok(c) = parser::parse_i64(c_b) {
                        count = Some(c as usize);
                    }
                }
            }
        }
        let entries = cache.xrange(key, start_id, end_id, count);
        batch_writer.write_slice(b"*").await?;
        batch_writer
            .write_slice(entries.len().to_string().as_bytes())
            .await?;
        batch_writer.write_slice(b"\r\n").await?;
        for entry in entries {
            batch_writer.write_slice(b"*2\r\n").await?;
            let id_str = entry.id.format();
            batch_writer.write_bulk_string(id_str.as_bytes()).await?;

            let fields_count = entry.fields.len() * 2;
            batch_writer.write_slice(b"*").await?;
            batch_writer
                .write_slice(fields_count.to_string().as_bytes())
                .await?;
            batch_writer.write_slice(b"\r\n").await?;
            for (f, v) in entry.fields {
                batch_writer.write_bulk_string(&f).await?;
                batch_writer.write_bulk_string(&v).await?;
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"COMMAND") {
        batch_writer.write_slice(b"*0\r\n").await?;
    } else {
        batch_writer.write_slice(RESP_ERR_UNKNOWN).await?;
    }

    Ok(())
}

/// Backwards-compatible convenience wrapper around `execute_command_with_repl`.
pub async fn execute_command_with_aof<W: AsyncWriteExt + Unpin>(
    frame: RespFrame<'_>,
    cache: &LocalCache,
    pubsub_hub: &PubSubHub,
    aof: &AofEngine,
    client_id: u64,
    tx: &LocalSender<PubSubMessage>,
    batch_writer: &mut BatchWriter<'_, W>,
) -> std::io::Result<()> {
    let dummy_repl = ReplicationHub::new(replication::DEFAULT_REPL_BACKLOG_SIZE);
    let dummy_acl = AclEngine::new();
    let mut conn_acl = ConnectionAcl::default();
    let mut txn_state = TransactionState::new();

    GLOBAL_ACTIVE_CONNS.fetch_add(1, Ordering::Relaxed);
    struct ConnGuard;
    impl Drop for ConnGuard {
        fn drop(&mut self) {
            GLOBAL_ACTIVE_CONNS.fetch_sub(1, Ordering::Relaxed);
        }
    }
    let _guard = ConnGuard;
    let (repl_tx, _repl_rx) = replication::replica_channel(16);
    execute_command_with_repl(
        frame,
        cache,
        pubsub_hub,
        aof,
        &dummy_repl,
        &dummy_acl,
        &mut conn_acl,
        &mut txn_state,
        client_id,
        tx,
        &repl_tx,
        batch_writer,
    )
    .await
}

/// Backwards-compatible convenience wrapper around `execute_command_with_aof`.
pub async fn execute_command_full<W: AsyncWriteExt + Unpin>(
    frame: RespFrame<'_>,
    cache: &LocalCache,
    pubsub_hub: &PubSubHub,
    client_id: u64,
    tx: &LocalSender<PubSubMessage>,
    batch_writer: &mut BatchWriter<'_, W>,
) -> std::io::Result<()> {
    let dummy_aof = AofEngine::new("default.aof", aof::AofSyncMode::No);
    execute_command_with_aof(
        frame,
        cache,
        pubsub_hub,
        &dummy_aof,
        client_id,
        tx,
        batch_writer,
    )
    .await
}

/// Executes a parsed RESP frame against the thread-local database and writes the response into `batch_writer`.
///
/// Backwards-compatible convenience wrapper around `execute_command_full`.
pub async fn execute_command_batched<W: AsyncWriteExt + Unpin>(
    frame: RespFrame<'_>,
    cache: &LocalCache,
    batch_writer: &mut BatchWriter<'_, W>,
) -> std::io::Result<()> {
    let dummy_hub = PubSubHub::new();
    let (tx, _rx) = pubsub::local_channel(16);
    execute_command_full(frame, cache, &dummy_hub, 0, &tx, batch_writer).await
}

enum StackResp {
    Formatted(usize),
    ValueTooLarge,
    NotFound,
}

#[inline]
fn stack_resp_result(len_opt: Option<Option<usize>>) -> StackResp {
    match len_opt {
        Some(Some(len)) => StackResp::Formatted(len),
        Some(None) => StackResp::ValueTooLarge,
        None => StackResp::NotFound,
    }
}

// -----------------------------------------------------------------------------
// Ultra-Fast Shared Runtime, Latency Telemetry & Synchronous RESP Pipeline
// -----------------------------------------------------------------------------

/// Lock-free log-linear microsecond latency histogram for live P50/P99 telemetry.
#[derive(Debug)]
pub struct LatencyHistogram {
    buckets: [std::sync::atomic::AtomicU64; 64],
    total_samples: std::sync::atomic::AtomicU64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    pub fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            total_samples: std::sync::atomic::AtomicU64::new(0),
        }
    }

    #[inline]
    fn bucket_index(micros: u64) -> usize {
        if micros < 20 {
            micros as usize
        } else if micros < 100 {
            20 + ((micros - 20) / 5) as usize
        } else if micros < 1000 {
            36 + ((micros - 100) / 50) as usize
        } else if micros < 10_000 {
            54 + ((micros - 1000) / 1000) as usize
        } else {
            63
        }
    }

    #[inline]
    fn bucket_upper_micros(idx: usize) -> f64 {
        if idx < 20 {
            (idx + 1) as f64
        } else if idx < 36 {
            (20 + (idx - 19) * 5) as f64
        } else if idx < 54 {
            (100 + (idx - 35) * 50) as f64
        } else if idx < 63 {
            (1000 + (idx - 53) * 1000) as f64
        } else {
            15_000.0
        }
    }

    #[inline]
    pub fn record_micros(&self, micros: u64) {
        let idx = Self::bucket_index(micros);
        self.buckets[idx].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.total_samples
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn p50_p99_micros(&self) -> (f64, f64) {
        let (p50, _, p99) = self.p50_p95_p99_micros();
        (p50, p99)
    }

    pub fn p50_p95_p99_micros(&self) -> (f64, f64, f64) {
        let mut counts = [0u64; 64];
        let mut total = 0u64;
        for (i, b) in self.buckets.iter().enumerate() {
            let c = b.load(std::sync::atomic::Ordering::Relaxed);
            counts[i] = c;
            total += c;
        }
        if total == 0 {
            return (0.0, 0.0, 0.0);
        }
        let target_p50 = (total as f64 * 0.50).ceil() as u64;
        let target_p95 = (total as f64 * 0.95).ceil() as u64;
        let target_p99 = (total as f64 * 0.99).ceil() as u64;
        let mut cum = 0u64;
        let mut p50 = 0.0;
        let mut p95 = 0.0;
        let mut p99 = 0.0;
        let mut got_p50 = false;
        let mut got_p95 = false;
        for (i, &c) in counts.iter().enumerate() {
            cum += c;
            if !got_p50 && cum >= target_p50 {
                p50 = Self::bucket_upper_micros(i);
                got_p50 = true;
            }
            if !got_p95 && cum >= target_p95 {
                p95 = Self::bucket_upper_micros(i);
                got_p95 = true;
            }
            if cum >= target_p99 {
                p99 = Self::bucket_upper_micros(i);
                break;
            }
        }
        (p50, p95, p99)
    }
}

/// Runtime configuration resolved from CLI flags and environment variables.
#[derive(Clone)]
pub struct ServerRuntimeConfig {
    pub bind_addr: String,
    pub studio_addr: String,
    pub aof_path: String,
    pub snapshot_path: String,
    pub aof_enabled: bool,
    pub aof_sync_mode: crate::aof::AofSyncMode,
    pub io_engine: String,
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    pub max_memory_bytes: usize,
    pub eviction_policy: crate::db::EvictionPolicy,
    pub tls_config: Option<Arc<ServerConfig>>,
}

impl std::fmt::Debug for ServerRuntimeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerRuntimeConfig")
            .field("bind_addr", &self.bind_addr)
            .field("studio_addr", &self.studio_addr)
            .field("aof_path", &self.aof_path)
            .field("snapshot_path", &self.snapshot_path)
            .field("aof_enabled", &self.aof_enabled)
            .field("aof_sync_mode", &self.aof_sync_mode)
            .field("io_engine", &self.io_engine)
            .field("max_connections", &self.max_connections)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("max_memory_bytes", &self.max_memory_bytes)
            .field("eviction_policy", &self.eviction_policy)
            .field("tls_enabled", &self.tls_config.is_some())
            .finish()
    }
}

/// Parses human-readable byte sizes such as `512mb`, `2gb`, `1073741824`.
pub fn parse_memory_limit(raw: &str) -> Option<usize> {
    let s = raw.trim().to_ascii_lowercase();
    if s.is_empty() || s == "0" {
        return Some(0);
    }
    if let Some(num) = s.strip_suffix("gb").or_else(|| s.strip_suffix('g')) {
        return num
            .trim()
            .parse::<usize>()
            .ok()
            .map(|n| n.saturating_mul(1024 * 1024 * 1024));
    }
    if let Some(num) = s.strip_suffix("mb").or_else(|| s.strip_suffix('m')) {
        return num
            .trim()
            .parse::<usize>()
            .ok()
            .map(|n| n.saturating_mul(1024 * 1024));
    }
    if let Some(num) = s.strip_suffix("kb").or_else(|| s.strip_suffix('k')) {
        return num
            .trim()
            .parse::<usize>()
            .ok()
            .map(|n| n.saturating_mul(1024));
    }
    s.parse::<usize>().ok()
}

/// Parses eviction policy names cleanly.
pub fn parse_eviction_policy(raw: &str) -> crate::db::EvictionPolicy {
    match raw.trim().to_ascii_lowercase().as_str() {
        "allkeys-lfu" | "lfu" => crate::db::EvictionPolicy::AllKeysLfu,
        "volatile-lru" => crate::db::EvictionPolicy::VolatileLru,
        "volatile-lfu" => crate::db::EvictionPolicy::VolatileLfu,
        "noeviction" => crate::db::EvictionPolicy::NoEviction,
        _ => crate::db::EvictionPolicy::AllKeysLru,
    }
}

impl ServerRuntimeConfig {
    pub fn from_env(bind_addr: &str) -> Self {
        let studio_addr =
            std::env::var("STUDIO_BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string());
        let data_dir = std::env::var("VELDIS_DATA_DIR").unwrap_or_else(|_| ".".to_string());
        let _ = std::fs::create_dir_all(&data_dir);
        let dir_clean = data_dir.trim_end_matches('/');
        let aof_path = format!("{dir_clean}/veldis.aof");
        let snapshot_path = format!("{dir_clean}/veldis.vdb");

        let aof_enabled = std::env::var("VELDIS_APPENDONLY")
            .map(|v| {
                let l = v.trim().to_ascii_lowercase();
                l != "no" && l != "false" && l != "0" && l != "off"
            })
            .unwrap_or(true);

        let aof_sync_mode = if !aof_enabled {
            crate::aof::AofSyncMode::No
        } else {
            match std::env::var("VELDIS_AOF_FSYNC")
                .unwrap_or_else(|_| "everysec".to_string())
                .trim()
                .to_ascii_lowercase()
                .as_str()
            {
                "always" => crate::aof::AofSyncMode::Always,
                "no" => crate::aof::AofSyncMode::No,
                _ => crate::aof::AofSyncMode::EverySec,
            }
        };

        let io_engine = std::env::var("VELDIS_IO_ENGINE")
            .unwrap_or_else(|_| "epoll".to_string())
            .trim()
            .to_ascii_lowercase();

        let max_connections = std::env::var("VELDIS_MAX_CONNS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(10_000);

        let max_frame_bytes = std::env::var("VELDIS_MAX_FRAME_BYTES")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n >= 65_536)
            .unwrap_or(64 * 1024 * 1024);

        let max_memory_bytes = std::env::var("VELDIS_MAX_MEMORY")
            .ok()
            .and_then(|v| parse_memory_limit(&v))
            .unwrap_or(0);

        let eviction_policy = std::env::var("VELDIS_EVICTION_POLICY")
            .map(|v| parse_eviction_policy(&v))
            .unwrap_or(crate::db::EvictionPolicy::AllKeysLru);

        let tls_config = match (
            std::env::var("VELDIS_TLS_CERT")
                .ok()
                .filter(|s| !s.is_empty()),
            std::env::var("VELDIS_TLS_KEY")
                .ok()
                .filter(|s| !s.is_empty()),
        ) {
            (Some(cert), Some(key)) => {
                let ca = std::env::var("VELDIS_TLS_CA")
                    .ok()
                    .filter(|s| !s.is_empty());
                match crate::security::load_tls_config_from_files(&cert, &key, ca.as_deref()) {
                    Ok(cfg) => Some(cfg),
                    Err(e) => {
                        eprintln!("Failed to load TLS certificate/key ({cert}, {key}): {e}");
                        None
                    }
                }
            }
            _ => None,
        };

        Self {
            bind_addr: bind_addr.to_string(),
            studio_addr,
            aof_path,
            snapshot_path,
            aof_enabled,
            aof_sync_mode,
            io_engine,
            max_connections,
            max_frame_bytes,
            max_memory_bytes,
            eviction_policy,
            tls_config,
        }
    }
}

/// Cache-line padded atomic counter preventing false sharing across pinned cores.
#[repr(align(64))]
#[derive(Debug, Default)]
pub struct CachePaddedAtomicU64(pub std::sync::atomic::AtomicU64);

/// Shared execution context passed across all worker cores and Studio HTTP plane.
#[derive(Clone)]
pub struct ServerContext {
    pub cache: crate::db::SharedCache,
    pub aof: crate::aof::SharedAofEngine,
    pub acl: AclEngine,
    pub vector_engine: crate::vector::SharedVectorEngine,
    pub lua_registry: crate::lua_engine::SharedLuaRegistry,
    pub repl_hub: crate::replication::SharedReplicationHub,
    pub latency: Arc<LatencyHistogram>,
    pub core_ops: Arc<Vec<CachePaddedAtomicU64>>,
    pub config: ServerRuntimeConfig,
    pub start_time: std::time::Instant,
    pub client_port: u16,
    pub studio_port: u16,
}

impl ServerContext {
    pub fn new(config: ServerRuntimeConfig) -> std::io::Result<Self> {
        let cache = crate::db::SharedCache::new();
        if config.max_memory_bytes > 0 {
            cache.set_max_memory(config.max_memory_bytes);
        }
        cache.set_eviction_policy(config.eviction_policy);

        let vector_engine = crate::vector::SharedVectorEngine::new();

        if std::path::Path::new(&config.snapshot_path).exists() {
            match crate::snapshot::load_snapshot_with_vectors(
                &cache,
                &vector_engine,
                &config.snapshot_path,
            ) {
                Ok((n, v)) if n > 0 || v > 0 => {
                    println!(
                        "Loaded {n} keys and {v} vector indexes from snapshot ({})",
                        config.snapshot_path
                    );
                }
                Ok(_) => {}
                Err(e) => {
                    eprintln!("Snapshot load warning ({}): {e}", config.snapshot_path);
                }
            }
        }

        let aof = if config.aof_enabled {
            let engine = crate::aof::SharedAofEngine::with_enabled(
                &config.aof_path,
                true,
                config.aof_sync_mode,
            );
            let replayed = engine.replay_shared_with_vectors(&cache, Some(&vector_engine))?;
            if replayed > 0 {
                println!(
                    "Recovered {replayed} operations from AOF ({})",
                    config.aof_path
                );
            }
            let _writer_handle = engine.spawn_writer_thread()?;
            engine
        } else {
            crate::aof::SharedAofEngine::with_enabled("", false, crate::aof::AofSyncMode::No)
        };

        let acl = AclEngine::new();
        let num_shards = std::env::var("VELDIS_SHARDS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1)
            });

        let core_ops = (0..num_shards)
            .map(|_| CachePaddedAtomicU64::default())
            .collect();

        let client_port = config
            .bind_addr
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(DEFAULT_PORT);

        let studio_port = config
            .studio_addr
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(8080);

        let repl_hub = crate::replication::SharedReplicationHub::new(
            crate::replication::DEFAULT_REPL_BACKLOG_SIZE,
            client_port,
        );

        Ok(Self {
            cache,
            aof,
            acl,
            vector_engine,
            lua_registry: crate::lua_engine::SharedLuaRegistry::new(),
            repl_hub,
            latency: Arc::new(LatencyHistogram::new()),
            core_ops: Arc::new(core_ops),
            config,
            start_time: std::time::Instant::now(),
            client_port,
            studio_port,
        })
    }
}

/// Outcome returned by synchronous command execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncExecOutcome {
    Continue,
    Quit,
    FallbackAsync,
}

#[inline(always)]
fn write_usize_out(out: &mut Vec<u8>, val: usize) {
    let mut buf = [0u8; 24];
    let len = write_usize_to_buf(val, &mut buf);
    out.extend_from_slice(&buf[..len]);
}

#[inline(always)]
fn write_i64_out(out: &mut Vec<u8>, val: i64) {
    let mut buf = [0u8; 24];
    let len = write_i64_to_buf(val, &mut buf);
    out.extend_from_slice(&buf[..len]);
}

#[inline(always)]
fn write_bulk_out(out: &mut Vec<u8>, data: &[u8]) {
    out.push(b'$');
    write_usize_out(out, data.len());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

#[inline(always)]
fn write_int_out(out: &mut Vec<u8>, val: i64) {
    out.push(b':');
    write_i64_out(out, val);
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn parse_i64_slice(s: &[u8]) -> Option<i64> {
    std::str::from_utf8(s).ok()?.trim().parse::<i64>().ok()
}

#[inline]
fn parse_u64_slice(s: &[u8]) -> Option<u64> {
    std::str::from_utf8(s).ok()?.trim().parse::<u64>().ok()
}

#[inline]
fn parse_f64_slice(s: &[u8]) -> Option<f64> {
    std::str::from_utf8(s).ok()?.trim().parse::<f64>().ok()
}

#[inline]
fn format_f64_score(score: f64) -> String {
    if score.fract() == 0.0 && score.abs() < 9_007_199_254_740_992.0 {
        format!("{}", score as i64)
    } else {
        format!("{score}")
    }
}

#[inline]
fn log_write_cmd(aof: &crate::aof::SharedAofEngine, ctx: Option<&ServerContext>, args: &[&[u8]]) {
    if aof.is_enabled() {
        aof.append_cmd(args);
    }
    if let Some(c) = ctx {
        c.repl_hub.record_cmd_and_broadcast(args);
    }
}

#[inline]
fn log_set_write(
    aof: &crate::aof::SharedAofEngine,
    ctx: Option<&ServerContext>,
    key: &[u8],
    val: &[u8],
    abs_epoch_ms: Option<u64>,
) {
    if aof.is_enabled() {
        aof.append_set_at(key, val, abs_epoch_ms);
    }
    if let Some(c) = ctx {
        match abs_epoch_ms {
            Some(ts) => {
                let mut buf = [0u8; 24];
                let n = write_usize_to_buf(ts as usize, &mut buf);
                c.repl_hub
                    .record_cmd_and_broadcast(&[b"SET", key, val, b"PXAT", &buf[..n]]);
            }
            None => {
                c.repl_hub.record_cmd_and_broadcast(&[b"SET", key, val]);
            }
        }
    }
}

fn exec_set_shared<'a>(
    mut args: impl Iterator<Item = &'a [u8]>,
    cache: &crate::db::SharedCache,
    aof: &crate::aof::SharedAofEngine,
    ctx: Option<&ServerContext>,
    out: &mut Vec<u8>,
) {
    let (Some(key), Some(val)) = (args.next(), args.next()) else {
        out.extend_from_slice(b"-ERR wrong number of arguments for 'set' command\r\n");
        return;
    };
    let mut cond = crate::db::SetCondition::Always;
    let mut saw_nx = false;
    let mut saw_xx = false;
    let mut return_get = false;
    let mut expiry = crate::db::SetExpiry::Persist;
    let mut expiry_count = 0u8;

    while let Some(opt) = args.next() {
        if opt.eq_ignore_ascii_case(b"EX") {
            expiry_count += 1;
            let Some(secs) = args.next().and_then(parse_i64_slice) else {
                out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
                return;
            };
            if secs <= 0 {
                out.extend_from_slice(b"-ERR invalid expire time in 'set' command\r\n");
                return;
            }
            expiry = crate::db::SetExpiry::RelativeMs((secs as u64).saturating_mul(1000));
        } else if opt.eq_ignore_ascii_case(b"PX") {
            expiry_count += 1;
            let Some(ms) = args.next().and_then(parse_i64_slice) else {
                out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
                return;
            };
            if ms <= 0 {
                out.extend_from_slice(b"-ERR invalid expire time in 'set' command\r\n");
                return;
            }
            expiry = crate::db::SetExpiry::RelativeMs(ms as u64);
        } else if opt.eq_ignore_ascii_case(b"EXAT") {
            expiry_count += 1;
            let Some(unix_s) = args.next().and_then(parse_i64_slice) else {
                out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
                return;
            };
            if unix_s <= 0 {
                out.extend_from_slice(b"-ERR invalid expire time in 'set' command\r\n");
                return;
            }
            expiry = crate::db::SetExpiry::AbsoluteEpochMs((unix_s as u64).saturating_mul(1000));
        } else if opt.eq_ignore_ascii_case(b"PXAT") {
            expiry_count += 1;
            let Some(unix_ms) = args.next().and_then(parse_i64_slice) else {
                out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
                return;
            };
            if unix_ms <= 0 {
                out.extend_from_slice(b"-ERR invalid expire time in 'set' command\r\n");
                return;
            }
            expiry = crate::db::SetExpiry::AbsoluteEpochMs(unix_ms as u64);
        } else if opt.eq_ignore_ascii_case(b"KEEPTTL") {
            expiry_count += 1;
            expiry = crate::db::SetExpiry::KeepTtl;
        } else if opt.eq_ignore_ascii_case(b"NX") {
            saw_nx = true;
            cond = crate::db::SetCondition::OnlyIfAbsent;
        } else if opt.eq_ignore_ascii_case(b"XX") {
            saw_xx = true;
            cond = crate::db::SetCondition::OnlyIfPresent;
        } else if opt.eq_ignore_ascii_case(b"GET") {
            return_get = true;
        } else {
            out.extend_from_slice(b"-ERR syntax error\r\n");
            return;
        }
    }

    if (saw_nx && saw_xx) || expiry_count > 1 {
        out.extend_from_slice(b"-ERR syntax error\r\n");
        return;
    }

    if cond == crate::db::SetCondition::Always
        && expiry == crate::db::SetExpiry::Persist
        && !return_get
    {
        match cache.set_checked(key, val, None) {
            Ok(()) => {
                log_set_write(aof, ctx, key, val, None);
                out.extend_from_slice(RESP_OK);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
        return;
    }

    // Check past EXAT/PXAT edge case: if key doesn't need NX/XX skip, expired deadline deletes key
    if let crate::db::SetExpiry::AbsoluteEpochMs(abs_ms) = expiry {
        if abs_ms <= crate::db::now_epoch_ms() {
            let prev = if return_get { cache.get(key) } else { None };
            let should_act = match cond {
                crate::db::SetCondition::Always => true,
                crate::db::SetCondition::OnlyIfAbsent => !cache.contains_key(key),
                crate::db::SetCondition::OnlyIfPresent => cache.contains_key(key),
            };
            if should_act && cache.del(key) {
                log_write_cmd(aof, ctx, &[b"DEL", key]);
            }
            if return_get {
                match prev {
                    Some(v) => write_bulk_out(out, &v),
                    None => out.extend_from_slice(RESP_NULL),
                }
            } else if should_act {
                out.extend_from_slice(RESP_OK);
            } else {
                out.extend_from_slice(RESP_NULL);
            }
            return;
        }
    }

    match cache.set_options(key, val, cond, expiry, return_get) {
        Ok(res) => {
            if res.applied {
                log_set_write(aof, ctx, key, val, res.deadline_epoch_ms);
            }
            if return_get {
                match res.previous {
                    Some(prev) => write_bulk_out(out, &prev),
                    None => out.extend_from_slice(RESP_NULL),
                }
            } else if res.applied {
                out.extend_from_slice(RESP_OK);
            } else {
                out.extend_from_slice(RESP_NULL);
            }
        }
        Err(e) => {
            out.push(b'-');
            out.extend_from_slice(e.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }
}

/// Synchronously executes a RESP frame against `SharedCache` + `SharedAofEngine`, appending RESP bytes directly into `out`.
#[allow(clippy::too_many_arguments)]
pub fn execute_sync_shared(
    frame: &RespFrame<'_>,
    cache: &crate::db::SharedCache,
    aof: &crate::aof::SharedAofEngine,
    acl_engine: &AclEngine,
    conn_acl: &mut ConnectionAcl,
    txn_state: &mut TransactionState,
    ctx: Option<&ServerContext>,
    out: &mut Vec<u8>,
) -> SyncExecOutcome {
    let mut args = frame.clone().args();
    let Some(cmd) = args.next() else {
        return SyncExecOutcome::Continue;
    };

    // Auth & connection setup commands are allowed prior to authentication
    let is_auth_cmd = cmd.eq_ignore_ascii_case(b"AUTH");
    let is_quit_cmd = cmd.eq_ignore_ascii_case(b"QUIT");
    let is_hello_cmd = cmd.eq_ignore_ascii_case(b"HELLO");

    if !conn_acl.authenticated && !is_auth_cmd && !is_quit_cmd && !is_hello_cmd {
        out.extend_from_slice(b"-NOAUTH Authentication required.\r\n");
        return SyncExecOutcome::Continue;
    }

    // Async streaming commands defer cleanly to connection loop
    if cmd.eq_ignore_ascii_case(b"SUBSCRIBE")
        || cmd.eq_ignore_ascii_case(b"UNSUBSCRIBE")
        || cmd.eq_ignore_ascii_case(b"PUBLISH")
        || cmd.eq_ignore_ascii_case(b"PSYNC")
        || cmd.eq_ignore_ascii_case(b"SYNC")
        || cmd.eq_ignore_ascii_case(b"REPLCONF")
    {
        return SyncExecOutcome::FallbackAsync;
    }

    if is_quit_cmd {
        out.extend_from_slice(RESP_OK);
        return SyncExecOutcome::Quit;
    }

    if is_auth_cmd {
        let Some(first) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'auth' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let (user, pass) = match args.next() {
            Some(second) => (std::str::from_utf8(first).unwrap_or("default"), second),
            None => ("default", first),
        };
        match acl_engine.authenticate(user, pass) {
            Some(new_acl) => {
                *conn_acl = new_acl;
                out.extend_from_slice(RESP_OK);
            }
            None => {
                out.extend_from_slice(
                    b"-WRONGPASS invalid username-password pair or user is disabled.\r\n",
                );
            }
        }
        return SyncExecOutcome::Continue;
    }

    if is_hello_cmd {
        let all: Vec<&[u8]> = args.collect();
        // Support optional `HELLO [2|3] [AUTH user pass]`
        let mut i = 0usize;
        let mut resp3 = false;
        if let Some(proto) = all.first() {
            if *proto == b"3" {
                resp3 = true;
                i = 1;
            } else if *proto == b"2" {
                i = 1;
            }
        }
        while i < all.len() {
            if all[i].eq_ignore_ascii_case(b"AUTH") && i + 2 < all.len() {
                let user = std::str::from_utf8(all[i + 1]).unwrap_or("default");
                let pass = all[i + 2];
                match acl_engine.authenticate(user, pass) {
                    Some(new_acl) => {
                        *conn_acl = new_acl;
                    }
                    None => {
                        out.extend_from_slice(
                            b"-WRONGPASS invalid username-password pair or user is disabled.\r\n",
                        );
                        return SyncExecOutcome::Continue;
                    }
                }
                i += 3;
            } else {
                i += 1;
            }
        }
        if !conn_acl.authenticated {
            out.extend_from_slice(b"-NOAUTH Authentication required.\r\n");
            return SyncExecOutcome::Continue;
        }
        let mode_str = if crate::cluster::is_cluster_enabled() {
            "cluster"
        } else {
            "standalone"
        };
        let role_str = if ctx.is_some_and(|c| c.repl_hub.is_replica_role()) {
            "replica"
        } else {
            "master"
        };
        let prefix = if resp3 { "%7\r\n" } else { "*14\r\n" };
        let proto_n = if resp3 { 3 } else { 2 };
        let payload = format!(
            "{prefix}$6\r\nserver\r\n$6\r\nveldis\r\n$7\r\nversion\r\n$5\r\n2.1.0\r\n\
             $5\r\nproto\r\n:{proto_n}\r\n$2\r\nid\r\n:1\r\n\
             $4\r\nmode\r\n${}\r\n{mode_str}\r\n\
             $4\r\nrole\r\n${}\r\n{role_str}\r\n$7\r\nmodules\r\n*0\r\n",
            mode_str.len(),
            role_str.len()
        );
        out.extend_from_slice(payload.as_bytes());
        return SyncExecOutcome::Continue;
    }

    // Lock-free local ACL bitmask check (zero atomic/RwLock contention across cores)
    {
        let cat = if cmd.eq_ignore_ascii_case(b"ACL")
            || cmd.eq_ignore_ascii_case(b"CONFIG")
            || cmd.eq_ignore_ascii_case(b"SAVE")
            || cmd.eq_ignore_ascii_case(b"BGSAVE")
            || cmd.eq_ignore_ascii_case(b"BGREWRITEAOF")
            || cmd.eq_ignore_ascii_case(b"REPLICAOF")
            || cmd.eq_ignore_ascii_case(b"SLAVEOF")
            || cmd.eq_ignore_ascii_case(b"CLUSTER")
        {
            acl::CAT_ADMIN
        } else if cmd.eq_ignore_ascii_case(b"FLUSHDB") || cmd.eq_ignore_ascii_case(b"FLUSHALL") {
            acl::CAT_DANGEROUS | acl::CAT_WRITE
        } else if cmd.eq_ignore_ascii_case(b"GET")
            || cmd.eq_ignore_ascii_case(b"MGET")
            || cmd.eq_ignore_ascii_case(b"STRLEN")
            || cmd.eq_ignore_ascii_case(b"GETRANGE")
            || cmd.eq_ignore_ascii_case(b"EXISTS")
            || cmd.eq_ignore_ascii_case(b"TTL")
            || cmd.eq_ignore_ascii_case(b"PTTL")
            || cmd.eq_ignore_ascii_case(b"TYPE")
            || cmd.eq_ignore_ascii_case(b"KEYS")
            || cmd.eq_ignore_ascii_case(b"SCAN")
            || cmd.eq_ignore_ascii_case(b"DBSIZE")
            || cmd.eq_ignore_ascii_case(b"HGET")
            || cmd.eq_ignore_ascii_case(b"HMGET")
            || cmd.eq_ignore_ascii_case(b"HKEYS")
            || cmd.eq_ignore_ascii_case(b"HVALS")
            || cmd.eq_ignore_ascii_case(b"HEXISTS")
            || cmd.eq_ignore_ascii_case(b"HLEN")
            || cmd.eq_ignore_ascii_case(b"HGETALL")
            || cmd.eq_ignore_ascii_case(b"SMEMBERS")
            || cmd.eq_ignore_ascii_case(b"SISMEMBER")
            || cmd.eq_ignore_ascii_case(b"SCARD")
            || cmd.eq_ignore_ascii_case(b"LLEN")
            || cmd.eq_ignore_ascii_case(b"LRANGE")
            || cmd.eq_ignore_ascii_case(b"LINDEX")
            || cmd.eq_ignore_ascii_case(b"ZSCORE")
            || cmd.eq_ignore_ascii_case(b"ZRANK")
            || cmd.eq_ignore_ascii_case(b"ZCARD")
            || cmd.eq_ignore_ascii_case(b"ZRANGE")
            || cmd.eq_ignore_ascii_case(b"ZREVRANGE")
            || cmd.eq_ignore_ascii_case(b"ZRANGEBYSCORE")
            || cmd.eq_ignore_ascii_case(b"GETBIT")
            || cmd.eq_ignore_ascii_case(b"BITCOUNT")
            || cmd.eq_ignore_ascii_case(b"XLEN")
            || cmd.eq_ignore_ascii_case(b"XRANGE")
            || cmd.eq_ignore_ascii_case(b"XREAD")
            || cmd.eq_ignore_ascii_case(b"MEMORY")
            || cmd.eq_ignore_ascii_case(b"VSEARCH")
            || cmd.eq_ignore_ascii_case(b"VLEN")
            || cmd.eq_ignore_ascii_case(b"VINFO")
        {
            acl::CAT_READ
        } else if cmd.eq_ignore_ascii_case(b"PING")
            || cmd.eq_ignore_ascii_case(b"ECHO")
            || cmd.eq_ignore_ascii_case(b"SELECT")
            || cmd.eq_ignore_ascii_case(b"CLIENT")
            || cmd.eq_ignore_ascii_case(b"INFO")
            || cmd.eq_ignore_ascii_case(b"ROLE")
            || cmd.eq_ignore_ascii_case(b"COMMAND")
            || cmd.eq_ignore_ascii_case(b"MULTI")
            || cmd.eq_ignore_ascii_case(b"EXEC")
            || cmd.eq_ignore_ascii_case(b"DISCARD")
            || cmd.eq_ignore_ascii_case(b"WATCH")
            || cmd.eq_ignore_ascii_case(b"UNWATCH")
            || cmd.eq_ignore_ascii_case(b"ASKING")
        {
            acl::CAT_CONNECTION
        } else {
            acl::CAT_WRITE
        };

        if let Err(err_bytes) = conn_acl.check(cat) {
            out.extend_from_slice(err_bytes);
            return SyncExecOutcome::Continue;
        }
    }

    // Ultra-fast standalone dispatch for top 3 hot commands when not in cluster/MULTI
    if !txn_state.in_multi && !crate::cluster::is_cluster_enabled() {
        if cmd.eq_ignore_ascii_case(b"GET") {
            let Some(key) = args.next() else {
                out.extend_from_slice(b"-ERR wrong number of arguments for 'get' command\r\n");
                return SyncExecOutcome::Continue;
            };
            if cache
                .with_value(key, |val| write_bulk_out(out, val))
                .is_none()
            {
                out.extend_from_slice(RESP_NULL);
            }
            return SyncExecOutcome::Continue;
        }

        if cmd.eq_ignore_ascii_case(b"SET") {
            exec_set_shared(args, cache, aof, ctx, out);
            return SyncExecOutcome::Continue;
        }

        if cmd.eq_ignore_ascii_case(b"PING") {
            match args.next() {
                Some(msg) => write_bulk_out(out, msg),
                None => out.extend_from_slice(RESP_PONG),
            }
            return SyncExecOutcome::Continue;
        }
    }

    // Cluster routing interception if cluster mode enabled
    if cmd.eq_ignore_ascii_case(b"ASKING") {
        txn_state.asking = true;
        out.extend_from_slice(RESP_OK);
        return SyncExecOutcome::Continue;
    }

    if crate::cluster::is_cluster_enabled() {
        let top = crate::cluster::get_topology();
        if top.enabled && !cmd.eq_ignore_ascii_case(b"CLUSTER") {
            let keys = extract_keys_from_frame(frame);
            if let Some(primary_key) = keys.first() {
                let first_slot = crate::db::key_slot(primary_key);
                for extra_k in &keys[1..] {
                    if crate::db::key_slot(extra_k) != first_slot {
                        out.extend_from_slice(
                            b"-CROSSSLOT Keys in request don't hash to the same slot\r\n",
                        );
                        return SyncExecOutcome::Continue;
                    }
                }
                let key_exists = cache.contains_key(primary_key);
                let asking = txn_state.asking;
                txn_state.asking = false;
                match top.check_key_slot(first_slot, key_exists, asking) {
                    crate::cluster::RedirectDecision::Local => {}
                    crate::cluster::RedirectDecision::Moved { slot, target_addr } => {
                        let s = format!("-MOVED {slot} {target_addr}\r\n");
                        out.extend_from_slice(s.as_bytes());
                        return SyncExecOutcome::Continue;
                    }
                    crate::cluster::RedirectDecision::Ask { slot, target_addr } => {
                        let s = format!("-ASK {slot} {target_addr}\r\n");
                        out.extend_from_slice(s.as_bytes());
                        return SyncExecOutcome::Continue;
                    }
                    crate::cluster::RedirectDecision::ClusterDown => {
                        out.extend_from_slice(b"-CLUSTERDOWN Hash slot not served\r\n");
                        return SyncExecOutcome::Continue;
                    }
                }
            }
        }
    }

    // Optimistic locking & transaction control
    if cmd.eq_ignore_ascii_case(b"WATCH") {
        if txn_state.in_multi {
            out.extend_from_slice(b"-ERR WATCH inside MULTI is not allowed\r\n");
            return SyncExecOutcome::Continue;
        }
        let keys: Vec<&[u8]> = args.collect();
        if keys.is_empty() {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'watch' command\r\n");
            return SyncExecOutcome::Continue;
        }
        for k in keys {
            let ver = cache.watch_key_version(k);
            txn_state.watched.push((k.to_vec(), ver));
        }
        out.extend_from_slice(RESP_OK);
        return SyncExecOutcome::Continue;
    }

    if cmd.eq_ignore_ascii_case(b"UNWATCH") {
        txn_state.clear_watched();
        out.extend_from_slice(RESP_OK);
        return SyncExecOutcome::Continue;
    }

    if cmd.eq_ignore_ascii_case(b"MULTI") {
        if txn_state.in_multi {
            out.extend_from_slice(b"-ERR MULTI calls can not be nested\r\n");
        } else {
            txn_state.reset();
            txn_state.in_multi = true;
            out.extend_from_slice(RESP_OK);
        }
        return SyncExecOutcome::Continue;
    }

    if cmd.eq_ignore_ascii_case(b"DISCARD") {
        if txn_state.in_multi {
            txn_state.reset();
            txn_state.clear_watched();
            out.extend_from_slice(RESP_OK);
        } else {
            out.extend_from_slice(b"-ERR DISCARD without MULTI\r\n");
        }
        return SyncExecOutcome::Continue;
    }

    if cmd.eq_ignore_ascii_case(b"EXEC") {
        if !txn_state.in_multi {
            out.extend_from_slice(b"-ERR EXEC without MULTI\r\n");
            return SyncExecOutcome::Continue;
        }
        if txn_state.aborted {
            if txn_state.cross_slot_error {
                out.extend_from_slice(
                    b"-EXECABORT Transaction discarded because of cross-slot keys\r\n",
                );
            } else {
                out.extend_from_slice(
                    b"-EXECABORT Transaction discarded because of previous errors.\r\n",
                );
            }
            txn_state.reset();
            txn_state.clear_watched();
            return SyncExecOutcome::Continue;
        }
        if !cache.verify_watched(&txn_state.watched) {
            txn_state.reset();
            txn_state.clear_watched();
            out.extend_from_slice(b"*-1\r\n");
            return SyncExecOutcome::Continue;
        }
        let queued = std::mem::take(&mut txn_state.queue);
        txn_state.reset();
        txn_state.clear_watched();
        out.push(b'*');
        write_usize_out(out, queued.len());
        out.extend_from_slice(b"\r\n");
        for cmd_bytes in &queued {
            if let Ok((qf, _)) = parser::parse(cmd_bytes) {
                execute_sync_shared(&qf, cache, aof, acl_engine, conn_acl, txn_state, ctx, out);
            }
        }
        return SyncExecOutcome::Continue;
    }

    if txn_state.in_multi {
        if crate::cluster::is_cluster_enabled() {
            let keys = extract_keys_from_frame(frame);
            let mut cross_slot = false;
            for key in &keys {
                let slot = crate::db::key_slot(key);
                match txn_state.expected_slot {
                    Some(expected) if expected != slot => {
                        cross_slot = true;
                        break;
                    }
                    None => txn_state.expected_slot = Some(slot),
                    _ => {}
                }
            }
            if cross_slot {
                txn_state.aborted = true;
                txn_state.cross_slot_error = true;
                out.extend_from_slice(
                    b"-CROSSSLOT Keys in MULTI block hash to different slots\r\n",
                );
                return SyncExecOutcome::Continue;
            }
        }
        txn_state.queue.push(serialize_frame_to_bytes(frame));
        out.extend_from_slice(b"+QUEUED\r\n");
        return SyncExecOutcome::Continue;
    }

    // Standard full command dispatch
    if cmd.eq_ignore_ascii_case(b"GET") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'get' command\r\n");
            return SyncExecOutcome::Continue;
        };
        if cache
            .with_value(key, |val| write_bulk_out(out, val))
            .is_none()
        {
            out.extend_from_slice(RESP_NULL);
        }
    } else if cmd.eq_ignore_ascii_case(b"SET") {
        exec_set_shared(args, cache, aof, ctx, out);
    } else if cmd.eq_ignore_ascii_case(b"SETEX") {
        let (Some(key), Some(secs), Some(val)) = (
            args.next(),
            args.next().and_then(parse_i64_slice),
            args.next(),
        ) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'setex' command\r\n");
            return SyncExecOutcome::Continue;
        };
        if secs <= 0 {
            out.extend_from_slice(b"-ERR invalid expire time in 'setex' command\r\n");
            return SyncExecOutcome::Continue;
        }
        let exp = crate::db::SetExpiry::RelativeMs((secs as u64).saturating_mul(1000));
        match cache.set_options(key, val, crate::db::SetCondition::Always, exp, false) {
            Ok(res) => {
                log_set_write(aof, ctx, key, val, res.deadline_epoch_ms);
                out.extend_from_slice(RESP_OK);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"PSETEX") {
        let (Some(key), Some(ms), Some(val)) = (
            args.next(),
            args.next().and_then(parse_i64_slice),
            args.next(),
        ) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'psetex' command\r\n");
            return SyncExecOutcome::Continue;
        };
        if ms <= 0 {
            out.extend_from_slice(b"-ERR invalid expire time in 'psetex' command\r\n");
            return SyncExecOutcome::Continue;
        }
        let exp = crate::db::SetExpiry::RelativeMs(ms as u64);
        match cache.set_options(key, val, crate::db::SetCondition::Always, exp, false) {
            Ok(res) => {
                log_set_write(aof, ctx, key, val, res.deadline_epoch_ms);
                out.extend_from_slice(RESP_OK);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"SETNX") {
        let (Some(key), Some(val)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'setnx' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.set_options(
            key,
            val,
            crate::db::SetCondition::OnlyIfAbsent,
            crate::db::SetExpiry::Persist,
            false,
        ) {
            Ok(res) => {
                if res.applied {
                    log_set_write(aof, ctx, key, val, None);
                    write_int_out(out, 1);
                } else {
                    write_int_out(out, 0);
                }
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"MGET") {
        let keys: Vec<&[u8]> = args.collect();
        if keys.is_empty() {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'mget' command\r\n");
            return SyncExecOutcome::Continue;
        }
        out.push(b'*');
        write_usize_out(out, keys.len());
        out.extend_from_slice(b"\r\n");
        for key in keys {
            if cache.with_value(key, |v| write_bulk_out(out, v)).is_none() {
                out.extend_from_slice(RESP_NULL);
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"MSET") {
        let raw: Vec<&[u8]> = args.collect();
        if raw.is_empty() || !raw.len().is_multiple_of(2) {
            out.extend_from_slice(b"-ERR wrong number of arguments for MSET\r\n");
            return SyncExecOutcome::Continue;
        }
        let pairs: Vec<(&[u8], &[u8])> = raw
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| (c[0], c[1]))
            .collect();
        match cache.mset_atomic(&pairs) {
            Ok(()) => {
                let mut cmd_parts = Vec::with_capacity(raw.len() + 1);
                cmd_parts.push(b"MSET".as_slice());
                cmd_parts.extend_from_slice(&raw);
                log_write_cmd(aof, ctx, &cmd_parts);
                out.extend_from_slice(RESP_OK);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"MSETNX") {
        let raw: Vec<&[u8]> = args.collect();
        if raw.is_empty() || !raw.len().is_multiple_of(2) {
            out.extend_from_slice(b"-ERR wrong number of arguments for MSETNX\r\n");
            return SyncExecOutcome::Continue;
        }
        let pairs: Vec<(&[u8], &[u8])> = raw
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| (c[0], c[1]))
            .collect();
        match cache.mset_nx_atomic(&pairs) {
            Ok(true) => {
                let mut cmd_parts = Vec::with_capacity(raw.len() + 1);
                cmd_parts.push(b"MSETNX".as_slice());
                cmd_parts.extend_from_slice(&raw);
                log_write_cmd(aof, ctx, &cmd_parts);
                write_int_out(out, 1);
            }
            Ok(false) => {
                write_int_out(out, 0);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"DEL") || cmd.eq_ignore_ascii_case(b"UNLINK") {
        let keys: Vec<&[u8]> = args.collect();
        if keys.is_empty() {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'del' command\r\n");
            return SyncExecOutcome::Continue;
        }
        let mut removed = 0i64;
        for key in keys {
            if cache.del(key) {
                removed += 1;
                log_write_cmd(aof, ctx, &[b"DEL", key]);
            }
        }
        write_int_out(out, removed);
    } else if cmd.eq_ignore_ascii_case(b"APPEND") {
        let (Some(key), Some(val)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'append' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.append(key, val) {
            Ok(len) => {
                log_write_cmd(aof, ctx, &[b"APPEND", key, val]);
                write_int_out(out, len as i64);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"GETRANGE") {
        let (Some(key), Some(start), Some(end)) = (
            args.next(),
            args.next().and_then(parse_i64_slice),
            args.next().and_then(parse_i64_slice),
        ) else {
            out.extend_from_slice(
                b"-ERR wrong number of arguments or invalid integer for 'getrange'\r\n",
            );
            return SyncExecOutcome::Continue;
        };
        match cache.getrange(key, start, end) {
            Ok(sub) => write_bulk_out(out, &sub),
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"SETRANGE") {
        let (Some(key), Some(off_raw), Some(val)) = (args.next(), args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'setrange' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let Some(offset) = parse_i64_slice(off_raw) else {
            out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
            return SyncExecOutcome::Continue;
        };
        if offset < 0 {
            out.extend_from_slice(b"-ERR offset is out of range\r\n");
            return SyncExecOutcome::Continue;
        }
        match cache.setrange(key, offset as usize, val) {
            Ok(new_len) => {
                log_write_cmd(aof, ctx, &[b"SETRANGE", key, off_raw, val]);
                write_int_out(out, new_len as i64);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"STRLEN") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'strlen' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.strlen(key) {
            Ok(len) => write_int_out(out, len as i64),
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"GETDEL") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'getdel' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.getdel(key) {
            Ok(Some(v)) => {
                log_write_cmd(aof, ctx, &[b"DEL", key]);
                write_bulk_out(out, &v);
            }
            Ok(None) => out.extend_from_slice(RESP_NULL),
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"PERSIST") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'persist' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let ok = cache.persist(key);
        if ok {
            log_write_cmd(aof, ctx, &[b"PERSIST", key]);
        }
        write_int_out(out, i64::from(ok));
    } else if cmd.eq_ignore_ascii_case(b"RENAME") {
        let (Some(old_k), Some(new_k)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'rename' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.rename(old_k, new_k) {
            Ok(()) => {
                log_write_cmd(aof, ctx, &[b"RENAME", old_k, new_k]);
                out.extend_from_slice(RESP_OK);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"EXISTS") {
        let mut found = 0i64;
        for key in args {
            if cache.contains_key(key) {
                found += 1;
            }
        }
        write_int_out(out, found);
    } else if cmd.eq_ignore_ascii_case(b"INCR") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'incr' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.incr_by_with_ttl(key, 1) {
            Ok((v, exp_ms)) => {
                let mut buf = [0u8; 24];
                let n = write_i64_to_buf(v, &mut buf);
                log_set_write(aof, ctx, key, &buf[..n], exp_ms);
                write_int_out(out, v);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"DECR") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'decr' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.incr_by_with_ttl(key, -1) {
            Ok((v, exp_ms)) => {
                let mut buf = [0u8; 24];
                let n = write_i64_to_buf(v, &mut buf);
                log_set_write(aof, ctx, key, &buf[..n], exp_ms);
                write_int_out(out, v);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"INCRBY") || cmd.eq_ignore_ascii_case(b"DECRBY") {
        let (Some(key), Some(delta)) = (args.next(), args.next().and_then(parse_i64_slice)) else {
            out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
            return SyncExecOutcome::Continue;
        };
        let signed = if cmd.eq_ignore_ascii_case(b"DECRBY") {
            match delta.checked_neg() {
                Some(n) => n,
                None => {
                    out.extend_from_slice(
                        b"-ERR increment would produce NaN or Infinity / overflow\r\n",
                    );
                    return SyncExecOutcome::Continue;
                }
            }
        } else {
            delta
        };
        match cache.incr_by_with_ttl(key, signed) {
            Ok((v, exp_ms)) => {
                let mut buf = [0u8; 24];
                let n = write_i64_to_buf(v, &mut buf);
                log_set_write(aof, ctx, key, &buf[..n], exp_ms);
                write_int_out(out, v);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"EXPIRE") {
        let (Some(key), Some(secs)) = (args.next(), args.next().and_then(parse_i64_slice)) else {
            out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
            return SyncExecOutcome::Continue;
        };
        if secs <= 0 {
            let deleted = cache.del(key);
            if deleted {
                log_write_cmd(aof, ctx, &[b"DEL", key]);
            }
            write_int_out(out, i64::from(deleted));
        } else {
            let abs_ms =
                crate::db::now_epoch_ms().saturating_add((secs as u64).saturating_mul(1000));
            let ok = cache.expire_at_epoch_ms(key, abs_ms);
            if ok {
                let mut buf = [0u8; 24];
                let n = write_usize_to_buf(abs_ms as usize, &mut buf);
                log_write_cmd(aof, ctx, &[b"PEXPIREAT", key, &buf[..n]]);
            }
            write_int_out(out, i64::from(ok));
        }
    } else if cmd.eq_ignore_ascii_case(b"PEXPIRE") {
        let (Some(key), Some(ms)) = (args.next(), args.next().and_then(parse_i64_slice)) else {
            out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
            return SyncExecOutcome::Continue;
        };
        if ms <= 0 {
            let deleted = cache.del(key);
            if deleted {
                log_write_cmd(aof, ctx, &[b"DEL", key]);
            }
            write_int_out(out, i64::from(deleted));
        } else {
            let abs_ms = crate::db::now_epoch_ms().saturating_add(ms as u64);
            let ok = cache.expire_at_epoch_ms(key, abs_ms);
            if ok {
                let mut buf = [0u8; 24];
                let n = write_usize_to_buf(abs_ms as usize, &mut buf);
                log_write_cmd(aof, ctx, &[b"PEXPIREAT", key, &buf[..n]]);
            }
            write_int_out(out, i64::from(ok));
        }
    } else if cmd.eq_ignore_ascii_case(b"EXPIREAT") {
        let (Some(key), Some(unix_s)) = (args.next(), args.next().and_then(parse_i64_slice)) else {
            out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
            return SyncExecOutcome::Continue;
        };
        let abs_ms = if unix_s <= 0 {
            0
        } else {
            (unix_s as u64).saturating_mul(1000)
        };
        if abs_ms <= crate::db::now_epoch_ms() {
            let deleted = cache.del(key);
            if deleted {
                log_write_cmd(aof, ctx, &[b"DEL", key]);
            }
            write_int_out(out, i64::from(deleted));
        } else {
            let ok = cache.expire_at_epoch_ms(key, abs_ms);
            if ok {
                let mut buf = [0u8; 24];
                let n = write_usize_to_buf(abs_ms as usize, &mut buf);
                log_write_cmd(aof, ctx, &[b"PEXPIREAT", key, &buf[..n]]);
            }
            write_int_out(out, i64::from(ok));
        }
    } else if cmd.eq_ignore_ascii_case(b"PEXPIREAT") {
        let (Some(key), Some(unix_ms)) = (args.next(), args.next().and_then(parse_i64_slice))
        else {
            out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
            return SyncExecOutcome::Continue;
        };
        let abs_ms = if unix_ms <= 0 { 0 } else { unix_ms as u64 };
        if abs_ms <= crate::db::now_epoch_ms() {
            let deleted = cache.del(key);
            if deleted {
                log_write_cmd(aof, ctx, &[b"DEL", key]);
            }
            write_int_out(out, i64::from(deleted));
        } else {
            let ok = cache.expire_at_epoch_ms(key, abs_ms);
            if ok {
                let mut buf = [0u8; 24];
                let n = write_usize_to_buf(abs_ms as usize, &mut buf);
                log_write_cmd(aof, ctx, &[b"PEXPIREAT", key, &buf[..n]]);
            }
            write_int_out(out, i64::from(ok));
        }
    } else if cmd.eq_ignore_ascii_case(b"TTL") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'ttl' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let ans = match cache.ttl(key) {
            None => -2,
            Some(None) => -1,
            Some(Some(rem)) => rem.as_secs() as i64,
        };
        write_int_out(out, ans);
    } else if cmd.eq_ignore_ascii_case(b"PTTL") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'pttl' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let ans = match cache.ttl(key) {
            None => -2,
            Some(None) => -1,
            Some(Some(rem)) => rem.as_millis() as i64,
        };
        write_int_out(out, ans);
    } else if cmd.eq_ignore_ascii_case(b"TYPE") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'type' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let tn = cache.type_name(key);
        out.push(b'+');
        out.extend_from_slice(tn.as_bytes());
        out.extend_from_slice(b"\r\n");
    } else if cmd.eq_ignore_ascii_case(b"KEYS") {
        let pattern = args.next().unwrap_or(b"*");
        let keys = cache.keys_matching(pattern, 10_000);
        out.push(b'*');
        write_usize_out(out, keys.len());
        out.extend_from_slice(b"\r\n");
        for k in keys {
            write_bulk_out(out, &k);
        }
    } else if cmd.eq_ignore_ascii_case(b"SCAN") {
        let cursor = args.next().and_then(parse_u64_slice).unwrap_or(0) as usize;
        let mut pattern: Option<&[u8]> = None;
        let mut count = 100usize;
        while let Some(opt) = args.next() {
            if opt.eq_ignore_ascii_case(b"MATCH") {
                pattern = args.next();
            } else if opt.eq_ignore_ascii_case(b"COUNT") {
                if let Some(c) = args.next().and_then(parse_u64_slice) {
                    count = (c as usize).clamp(1, 10_000);
                }
            }
        }
        let (next_cursor, keys) = cache.scan(cursor, pattern, count);
        out.extend_from_slice(b"*2\r\n");
        let cursor_str = next_cursor.to_string();
        write_bulk_out(out, cursor_str.as_bytes());
        out.push(b'*');
        write_usize_out(out, keys.len());
        out.extend_from_slice(b"\r\n");
        for k in keys {
            write_bulk_out(out, &k);
        }
    } else if cmd.eq_ignore_ascii_case(b"DBSIZE") {
        write_int_out(out, cache.len() as i64);
    } else if cmd.eq_ignore_ascii_case(b"FLUSHDB") || cmd.eq_ignore_ascii_case(b"FLUSHALL") {
        cache.clear();
        if let Some(cctx) = ctx {
            cctx.vector_engine.clear();
        }
        log_write_cmd(aof, ctx, &[b"FLUSHDB"]);
        out.extend_from_slice(RESP_OK);
    } else if cmd.eq_ignore_ascii_case(b"PING") {
        match args.next() {
            Some(msg) => write_bulk_out(out, msg),
            None => out.extend_from_slice(RESP_PONG),
        }
    } else if cmd.eq_ignore_ascii_case(b"ECHO") {
        let Some(msg) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'echo' command\r\n");
            return SyncExecOutcome::Continue;
        };
        write_bulk_out(out, msg);
    } else if cmd.eq_ignore_ascii_case(b"HSET") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hset' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let raw: Vec<&[u8]> = args.collect();
        if raw.is_empty() || !raw.len().is_multiple_of(2) {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hset' command\r\n");
            return SyncExecOutcome::Continue;
        }
        let pairs: Vec<(&[u8], &[u8])> = raw
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| (c[0], c[1]))
            .collect();
        match cache.hset_checked(key, &pairs) {
            Ok(added) => {
                let mut cmd_parts: Vec<&[u8]> = Vec::with_capacity(raw.len() + 2);
                cmd_parts.push(b"HSET");
                cmd_parts.push(key);
                cmd_parts.extend_from_slice(&raw);
                log_write_cmd(aof, ctx, &cmd_parts);
                write_int_out(out, added as i64);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"HGET") {
        let (Some(key), Some(field)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hget' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.hget(key, field) {
            Some(v) => write_bulk_out(out, &v),
            None => out.extend_from_slice(RESP_NULL),
        }
    } else if cmd.eq_ignore_ascii_case(b"HDEL") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hdel' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let mut deleted = 0i64;
        for field in args {
            if cache.hdel(key, field) {
                deleted += 1;
                log_write_cmd(aof, ctx, &[b"HDEL", key, field]);
            }
        }
        write_int_out(out, deleted);
    } else if cmd.eq_ignore_ascii_case(b"HEXISTS") {
        let (Some(key), Some(field)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hexists' command\r\n");
            return SyncExecOutcome::Continue;
        };
        write_int_out(out, i64::from(cache.hexists(key, field)));
    } else if cmd.eq_ignore_ascii_case(b"HLEN") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hlen' command\r\n");
            return SyncExecOutcome::Continue;
        };
        write_int_out(out, cache.hlen(key) as i64);
    } else if cmd.eq_ignore_ascii_case(b"HGETALL") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hgetall' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let all = cache.hgetall(key).unwrap_or_default();
        out.push(b'*');
        write_usize_out(out, all.len() * 2);
        out.extend_from_slice(b"\r\n");
        for (f, v) in all {
            write_bulk_out(out, &f);
            write_bulk_out(out, &v);
        }
    } else if cmd.eq_ignore_ascii_case(b"HMGET") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hmget' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let fields: Vec<&[u8]> = args.collect();
        if fields.is_empty() {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hmget' command\r\n");
            return SyncExecOutcome::Continue;
        }
        let vals = cache.hmget(key, &fields);
        out.push(b'*');
        write_usize_out(out, vals.len());
        out.extend_from_slice(b"\r\n");
        for v_opt in vals {
            match v_opt {
                Some(v) => write_bulk_out(out, &v),
                None => out.extend_from_slice(RESP_NULL),
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"HKEYS") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hkeys' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let keys = cache.hkeys(key);
        out.push(b'*');
        write_usize_out(out, keys.len());
        out.extend_from_slice(b"\r\n");
        for k in keys {
            write_bulk_out(out, &k);
        }
    } else if cmd.eq_ignore_ascii_case(b"HVALS") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hvals' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let vals = cache.hvals(key);
        out.push(b'*');
        write_usize_out(out, vals.len());
        out.extend_from_slice(b"\r\n");
        for v in vals {
            write_bulk_out(out, &v);
        }
    } else if cmd.eq_ignore_ascii_case(b"HINCRBY") {
        let (Some(key), Some(field), Some(delta)) = (
            args.next(),
            args.next(),
            args.next().and_then(parse_i64_slice),
        ) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'hincrby' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.hincrby(key, field, delta) {
            Ok(v) => {
                let mut buf = [0u8; 24];
                let n = write_i64_to_buf(delta, &mut buf);
                log_write_cmd(aof, ctx, &[b"HINCRBY", key, field, &buf[..n]]);
                write_int_out(out, v);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"SADD") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'sadd' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let members: Vec<&[u8]> = args.collect();
        if members.is_empty() {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'sadd' command\r\n");
            return SyncExecOutcome::Continue;
        }
        let mut added = 0i64;
        for m in members {
            match cache.sadd(key, m) {
                Ok(true) => {
                    added += 1;
                    log_write_cmd(aof, ctx, &[b"SADD", key, m]);
                }
                Ok(false) => {}
                Err(e) => {
                    out.push(b'-');
                    out.extend_from_slice(e.as_bytes());
                    out.extend_from_slice(b"\r\n");
                    return SyncExecOutcome::Continue;
                }
            }
        }
        write_int_out(out, added);
    } else if cmd.eq_ignore_ascii_case(b"SREM") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'srem' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let members: Vec<&[u8]> = args.collect();
        if members.is_empty() {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'srem' command\r\n");
            return SyncExecOutcome::Continue;
        }
        let mut removed = 0i64;
        for m in members {
            match cache.srem(key, m) {
                Ok(true) => {
                    removed += 1;
                    log_write_cmd(aof, ctx, &[b"SREM", key, m]);
                }
                Ok(false) => {}
                Err(e) => {
                    out.push(b'-');
                    out.extend_from_slice(e.as_bytes());
                    out.extend_from_slice(b"\r\n");
                    return SyncExecOutcome::Continue;
                }
            }
        }
        write_int_out(out, removed);
    } else if cmd.eq_ignore_ascii_case(b"SMEMBERS") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'smembers' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.smembers(key) {
            Ok(members) => {
                out.push(b'*');
                write_usize_out(out, members.len());
                out.extend_from_slice(b"\r\n");
                for m in members {
                    write_bulk_out(out, &m);
                }
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"SISMEMBER") {
        let (Some(key), Some(member)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'sismember' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.sismember(key, member) {
            Ok(exists) => write_int_out(out, i64::from(exists)),
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"SCARD") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'scard' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.scard(key) {
            Ok(cnt) => write_int_out(out, cnt as i64),
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"LPUSH") || cmd.eq_ignore_ascii_case(b"RPUSH") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for push command\r\n");
            return SyncExecOutcome::Continue;
        };
        let is_left = cmd.eq_ignore_ascii_case(b"LPUSH");
        let vals: Vec<&[u8]> = args.collect();
        if vals.is_empty() {
            out.extend_from_slice(b"-ERR wrong number of arguments for push command\r\n");
            return SyncExecOutcome::Continue;
        }
        match cache.push_checked(key, &vals, is_left) {
            Ok(len) => {
                let mut cmd_parts: Vec<&[u8]> = Vec::with_capacity(vals.len() + 2);
                cmd_parts.push(if is_left { b"LPUSH" } else { b"RPUSH" });
                cmd_parts.push(key);
                cmd_parts.extend_from_slice(&vals);
                log_write_cmd(aof, ctx, &cmd_parts);
                write_int_out(out, len as i64);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"LPOP") || cmd.eq_ignore_ascii_case(b"RPOP") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for pop command\r\n");
            return SyncExecOutcome::Continue;
        };
        let is_left = cmd.eq_ignore_ascii_case(b"LPOP");
        match cache.pop_checked(key, is_left) {
            Ok(Some(v)) => {
                log_write_cmd(aof, ctx, &[if is_left { b"LPOP" } else { b"RPOP" }, key]);
                write_bulk_out(out, &v);
            }
            Ok(None) => out.extend_from_slice(RESP_NULL),
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"LLEN") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'llen' command\r\n");
            return SyncExecOutcome::Continue;
        };
        write_int_out(out, cache.llen(key) as i64);
    } else if cmd.eq_ignore_ascii_case(b"LRANGE") {
        let (Some(key), Some(start), Some(stop)) = (
            args.next(),
            args.next().and_then(parse_i64_slice),
            args.next().and_then(parse_i64_slice),
        ) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'lrange' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let items = cache.lrange(key, start, stop);
        out.push(b'*');
        write_usize_out(out, items.len());
        out.extend_from_slice(b"\r\n");
        for item in items {
            write_bulk_out(out, &item);
        }
    } else if cmd.eq_ignore_ascii_case(b"LINDEX") {
        let (Some(key), Some(idx)) = (args.next(), args.next().and_then(parse_i64_slice)) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'lindex' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.lindex(key, idx) {
            Some(v) => write_bulk_out(out, &v),
            None => out.extend_from_slice(RESP_NULL),
        }
    } else if cmd.eq_ignore_ascii_case(b"ZADD") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'zadd' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let rest: Vec<&[u8]> = args.collect();
        if rest.is_empty() || !rest.len().is_multiple_of(2) {
            out.extend_from_slice(b"-ERR syntax error\r\n");
            return SyncExecOutcome::Continue;
        }
        let mut parsed_items: Vec<(f64, &[u8])> = Vec::with_capacity(rest.len() / 2);
        for chunk in rest.as_chunks::<2>().0 {
            let Some(score) = parse_f64_slice(chunk[0]).filter(|s| !s.is_nan()) else {
                out.extend_from_slice(b"-ERR value is not a valid float\r\n");
                return SyncExecOutcome::Continue;
            };
            parsed_items.push((score, chunk[1]));
        }
        match cache.zadd_checked(key, &parsed_items) {
            Ok(added) => {
                let mut cmd_parts: Vec<&[u8]> = Vec::with_capacity(rest.len() + 2);
                cmd_parts.push(b"ZADD");
                cmd_parts.push(key);
                cmd_parts.extend_from_slice(&rest);
                log_write_cmd(aof, ctx, &cmd_parts);
                write_int_out(out, added as i64);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"ZSCORE") {
        let (Some(key), Some(member)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'zscore' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.zscore(key, member) {
            Some(s) => write_bulk_out(out, format_f64_score(s).as_bytes()),
            None => out.extend_from_slice(RESP_NULL),
        }
    } else if cmd.eq_ignore_ascii_case(b"ZREM") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'zrem' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let members: Vec<&[u8]> = args.collect();
        if members.is_empty() {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'zrem' command\r\n");
            return SyncExecOutcome::Continue;
        }
        match cache.zrem_checked(key, &members) {
            Ok(removed) => {
                if removed > 0 {
                    let mut cmd_parts: Vec<&[u8]> = Vec::with_capacity(members.len() + 2);
                    cmd_parts.push(b"ZREM");
                    cmd_parts.push(key);
                    cmd_parts.extend_from_slice(&members);
                    log_write_cmd(aof, ctx, &cmd_parts);
                }
                write_int_out(out, removed as i64);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"ZCARD") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'zcard' command\r\n");
            return SyncExecOutcome::Continue;
        };
        write_int_out(out, cache.zcard(key) as i64);
    } else if cmd.eq_ignore_ascii_case(b"ZRANGE") || cmd.eq_ignore_ascii_case(b"ZREVRANGE") {
        let (Some(key), Some(start), Some(stop)) = (
            args.next(),
            args.next().and_then(parse_i64_slice),
            args.next().and_then(parse_i64_slice),
        ) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for zrange command\r\n");
            return SyncExecOutcome::Continue;
        };
        let with_scores = args
            .next()
            .is_some_and(|a| a.eq_ignore_ascii_case(b"WITHSCORES"));
        let items = if cmd.eq_ignore_ascii_case(b"ZREVRANGE") {
            cache.zrevrange(key, start, stop)
        } else {
            cache.zrange(key, start, stop)
        };
        let count = if with_scores {
            items.len() * 2
        } else {
            items.len()
        };
        out.push(b'*');
        write_usize_out(out, count);
        out.extend_from_slice(b"\r\n");
        for (m, s) in items {
            write_bulk_out(out, &m);
            if with_scores {
                write_bulk_out(out, format_f64_score(s).as_bytes());
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"ZRANGEBYSCORE") {
        let (Some(key), Some(min), Some(max)) = (
            args.next(),
            args.next().and_then(parse_f64_slice),
            args.next().and_then(parse_f64_slice),
        ) else {
            out.extend_from_slice(
                b"-ERR wrong number of arguments for 'zrangebyscore' command\r\n",
            );
            return SyncExecOutcome::Continue;
        };
        let with_scores = args
            .next()
            .is_some_and(|a| a.eq_ignore_ascii_case(b"WITHSCORES"));
        let items = cache.zrangebyscore(key, min, max);
        let count = if with_scores {
            items.len() * 2
        } else {
            items.len()
        };
        out.push(b'*');
        write_usize_out(out, count);
        out.extend_from_slice(b"\r\n");
        for (m, s) in items {
            write_bulk_out(out, &m);
            if with_scores {
                write_bulk_out(out, format_f64_score(s).as_bytes());
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"ZRANK") {
        let (Some(key), Some(member)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'zrank' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.zrank(key, member) {
            Some(r) => write_int_out(out, r as i64),
            None => out.extend_from_slice(RESP_NULL),
        }
    } else if cmd.eq_ignore_ascii_case(b"ZINCRBY") {
        let (Some(key), Some(delta), Some(member)) = (
            args.next(),
            args.next().and_then(parse_f64_slice),
            args.next(),
        ) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'zincrby' command\r\n");
            return SyncExecOutcome::Continue;
        };
        if !delta.is_finite() {
            out.extend_from_slice(b"-ERR value is not a valid float\r\n");
            return SyncExecOutcome::Continue;
        }
        match cache.zincrby(key, delta, member) {
            Ok(next) => {
                let ds = format_f64_score(delta);
                log_write_cmd(aof, ctx, &[b"ZINCRBY", key, ds.as_bytes(), member]);
                write_bulk_out(out, format_f64_score(next).as_bytes());
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"SETBIT") {
        let (Some(key), Some(offset), Some(val)) = (
            args.next(),
            args.next().and_then(parse_u64_slice),
            args.next().and_then(parse_u64_slice),
        ) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'setbit' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cache.setbit(key, offset as usize, u8::from(val != 0)) {
            Ok(prev) => {
                let off_s = offset.to_string();
                let v_s = if val != 0 { "1" } else { "0" };
                log_write_cmd(
                    aof,
                    ctx,
                    &[b"SETBIT", key, off_s.as_bytes(), v_s.as_bytes()],
                );
                write_int_out(out, prev as i64);
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"GETBIT") {
        let (Some(key), Some(offset)) = (args.next(), args.next().and_then(parse_u64_slice)) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'getbit' command\r\n");
            return SyncExecOutcome::Continue;
        };
        write_int_out(out, cache.getbit(key, offset as usize) as i64);
    } else if cmd.eq_ignore_ascii_case(b"BITCOUNT") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'bitcount' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let start = args.next().and_then(parse_i64_slice).map(|v| v as isize);
        let end = args.next().and_then(parse_i64_slice).map(|v| v as isize);
        write_int_out(out, cache.bitcount(key, start, end) as i64);
    } else if cmd.eq_ignore_ascii_case(b"XADD") {
        let (Some(key), Some(id_bytes)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'xadd' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let rest: Vec<&[u8]> = args.collect();
        if rest.is_empty() || !rest.len().is_multiple_of(2) {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'xadd' command\r\n");
            return SyncExecOutcome::Continue;
        }
        let id_req = if id_bytes == b"*" {
            None
        } else {
            match crate::db::StreamId::parse(id_bytes) {
                Some(id) => Some(id),
                None => {
                    out.extend_from_slice(
                        b"-ERR Invalid stream ID specified as stream command argument\r\n",
                    );
                    return SyncExecOutcome::Continue;
                }
            }
        };
        let fields: Vec<(Vec<u8>, Vec<u8>)> = rest
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| (c[0].to_vec(), c[1].to_vec()))
            .collect();
        match cache.xadd(key, id_req, fields) {
            Ok(generated_id) => {
                let id_str = generated_id.format();
                let mut parts: Vec<&[u8]> = Vec::with_capacity(rest.len() + 3);
                parts.push(b"XADD");
                parts.push(key);
                parts.push(id_str.as_bytes());
                parts.extend_from_slice(&rest);
                log_write_cmd(aof, ctx, &parts);
                write_bulk_out(out, id_str.as_bytes());
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"XLEN") {
        let Some(key) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'xlen' command\r\n");
            return SyncExecOutcome::Continue;
        };
        write_int_out(out, cache.xlen(key) as i64);
    } else if cmd.eq_ignore_ascii_case(b"XRANGE") {
        let (Some(key), Some(start), Some(end)) = (args.next(), args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'xrange' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let start_id = if start == b"-" {
            crate::db::StreamId::new(0, 0)
        } else {
            crate::db::StreamId::parse(start).unwrap_or(crate::db::StreamId::new(0, 0))
        };
        let end_id = if end == b"+" {
            crate::db::StreamId::new(u64::MAX, u64::MAX)
        } else {
            crate::db::StreamId::parse(end).unwrap_or(crate::db::StreamId::new(u64::MAX, u64::MAX))
        };
        let entries = cache.xrange(key, start_id, end_id, None);
        out.push(b'*');
        write_usize_out(out, entries.len());
        out.extend_from_slice(b"\r\n");
        for entry in entries {
            out.extend_from_slice(b"*2\r\n");
            let id_s = entry.id.format();
            write_bulk_out(out, id_s.as_bytes());
            out.push(b'*');
            write_usize_out(out, entry.fields.len() * 2);
            out.extend_from_slice(b"\r\n");
            for (f, v) in entry.fields {
                write_bulk_out(out, &f);
                write_bulk_out(out, &v);
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"XREAD") {
        let mut count: Option<usize> = None;
        let mut in_streams = false;
        let mut streams_args = Vec::new();
        for arg in args {
            if in_streams {
                streams_args.push(arg);
            } else if arg.eq_ignore_ascii_case(b"STREAMS") {
                in_streams = true;
            } else if !arg.eq_ignore_ascii_case(b"COUNT") {
                if let Some(n) = parse_u64_slice(arg) {
                    if count.is_none() {
                        count = Some(n as usize);
                    }
                }
            }
        }
        if !in_streams || streams_args.is_empty() || !streams_args.len().is_multiple_of(2) {
            out.extend_from_slice(b"-ERR Unbalanced XREAD list of streams\r\n");
            return SyncExecOutcome::Continue;
        }
        let half = streams_args.len() / 2;
        let mut streams_req: Vec<(&[u8], crate::db::StreamId)> = Vec::with_capacity(half);
        for i in 0..half {
            let sid = crate::db::StreamId::parse(streams_args[i + half])
                .unwrap_or(crate::db::StreamId::new(0, 0));
            streams_req.push((streams_args[i], sid));
        }
        let results = cache.xread(&streams_req, count);
        if results.is_empty() {
            out.extend_from_slice(RESP_NULL);
        } else {
            out.push(b'*');
            write_usize_out(out, results.len());
            out.extend_from_slice(b"\r\n");
            for (skey, entries) in results {
                out.extend_from_slice(b"*2\r\n");
                write_bulk_out(out, &skey);
                out.push(b'*');
                write_usize_out(out, entries.len());
                out.extend_from_slice(b"\r\n");
                for entry in entries {
                    out.extend_from_slice(b"*2\r\n");
                    let id_s = entry.id.format();
                    write_bulk_out(out, id_s.as_bytes());
                    out.push(b'*');
                    write_usize_out(out, entry.fields.len() * 2);
                    out.extend_from_slice(b"\r\n");
                    for (f, v) in entry.fields {
                        write_bulk_out(out, &f);
                        write_bulk_out(out, &v);
                    }
                }
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"ACL") {
        let sub = args.next().unwrap_or(b"");
        if sub.eq_ignore_ascii_case(b"WHOAMI") {
            write_bulk_out(out, conn_acl.username.as_bytes());
        } else if sub.eq_ignore_ascii_case(b"LIST") {
            out.extend_from_slice(&acl_engine.format_acl_list());
        } else if sub.eq_ignore_ascii_case(b"USERS") {
            let users = acl_engine.list_usernames();
            out.push(b'*');
            write_usize_out(out, users.len());
            out.extend_from_slice(b"\r\n");
            for u in users {
                write_bulk_out(out, u.as_bytes());
            }
        } else if sub.eq_ignore_ascii_case(b"CAT") {
            let cats = ["read", "write", "admin", "connection", "dangerous"];
            out.push(b'*');
            write_usize_out(out, cats.len());
            out.extend_from_slice(b"\r\n");
            for c in cats {
                write_bulk_out(out, c.as_bytes());
            }
        } else if sub.eq_ignore_ascii_case(b"SETUSER") {
            let Some(username) = args.next().and_then(|u| std::str::from_utf8(u).ok()) else {
                out.extend_from_slice(b"-ERR wrong number of arguments for 'acl setuser'\r\n");
                return SyncExecOutcome::Continue;
            };
            let mut pass = None;
            let mut perms = acl::CAT_READ | acl::CAT_CONNECTION;
            for rule in args {
                if rule.starts_with(b">") {
                    pass = std::str::from_utf8(&rule[1..]).ok();
                } else if rule.eq_ignore_ascii_case(b"+@all") {
                    perms = acl::ALL_PERMISSIONS;
                } else if rule.eq_ignore_ascii_case(b"+@write") {
                    perms |= acl::CAT_WRITE;
                } else if rule.eq_ignore_ascii_case(b"+@read") {
                    perms |= acl::CAT_READ;
                } else if rule.eq_ignore_ascii_case(b"+@admin") {
                    perms |= acl::CAT_ADMIN;
                }
            }
            acl_engine.set_user(username, pass, perms);
            out.extend_from_slice(RESP_OK);
        } else if sub.eq_ignore_ascii_case(b"DELUSER") {
            let Some(username) = args.next().and_then(|u| std::str::from_utf8(u).ok()) else {
                out.extend_from_slice(b"-ERR wrong number of arguments for 'acl deluser'\r\n");
                return SyncExecOutcome::Continue;
            };
            write_int_out(out, i64::from(acl_engine.del_user(username)));
        } else {
            out.extend_from_slice(b"-ERR unsupported ACL subcommand\r\n");
        }
    } else if cmd.eq_ignore_ascii_case(b"CLUSTER") {
        let cluster_args: Vec<&[u8]> = args.collect();
        let resp = crate::cluster::execute_cluster_subcommand_shared(&cluster_args, cache);
        out.extend_from_slice(&resp);
    } else if cmd.eq_ignore_ascii_case(b"SELECT") {
        let db = args.next().and_then(parse_i64_slice).unwrap_or(0);
        if db == 0 {
            out.extend_from_slice(RESP_OK);
        } else {
            out.extend_from_slice(b"-ERR DB index is out of range\r\n");
        }
    } else if cmd.eq_ignore_ascii_case(b"CLIENT") {
        let sub = args.next().unwrap_or(b"");
        if sub.eq_ignore_ascii_case(b"ID") {
            write_int_out(out, 1);
        } else if sub.eq_ignore_ascii_case(b"SETNAME") {
            out.extend_from_slice(RESP_OK);
        } else if sub.eq_ignore_ascii_case(b"GETNAME") {
            out.extend_from_slice(RESP_NULL);
        } else {
            out.extend_from_slice(RESP_OK);
        }
    } else if cmd.eq_ignore_ascii_case(b"COMMAND") {
        let sub = args.next().unwrap_or(b"");
        if sub.eq_ignore_ascii_case(b"COUNT") {
            write_int_out(out, 84);
        } else {
            out.extend_from_slice(b"*0\r\n");
        }
    } else if cmd.eq_ignore_ascii_case(b"MEMORY") {
        let sub = args.next().unwrap_or(b"");
        if sub.eq_ignore_ascii_case(b"USAGE") {
            let Some(key) = args.next() else {
                out.extend_from_slice(
                    b"-ERR wrong number of arguments for 'memory|usage' command\r\n",
                );
                return SyncExecOutcome::Continue;
            };
            match cache.key_memory_usage(key) {
                Some(bytes) => write_int_out(out, bytes as i64),
                None => out.extend_from_slice(RESP_NULL),
            }
        } else {
            out.extend_from_slice(b"-ERR unknown MEMORY subcommand\r\n");
        }
    } else if cmd.eq_ignore_ascii_case(b"SAVE") {
        let snap_path = ctx
            .map(|c| c.config.snapshot_path.clone())
            .unwrap_or_else(|| "veldis.vdb".to_string());
        let save_res = match ctx {
            Some(c) => {
                crate::snapshot::save_snapshot_with_vectors(cache, &c.vector_engine, &snap_path)
                    .map(|_| ())
            }
            None => crate::snapshot::save_snapshot(cache, &snap_path).map(|_| ()),
        };
        match save_res {
            Ok(_) => out.extend_from_slice(RESP_OK),
            Err(e) => {
                let err = format!("-ERR SAVE failed: {e}\r\n");
                out.extend_from_slice(err.as_bytes());
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"BGSAVE") {
        let c = cache.clone();
        let v = ctx.map(|cctx| cctx.vector_engine.clone());
        let snap_path = ctx
            .map(|cctx| cctx.config.snapshot_path.clone())
            .unwrap_or_else(|| "veldis.vdb".to_string());
        let _ = std::thread::Builder::new()
            .name("veldis-bgsave".to_string())
            .spawn(move || {
                let res = match v {
                    Some(ref vec_eng) => {
                        crate::snapshot::save_snapshot_with_vectors(&c, vec_eng, &snap_path)
                            .map(|_| ())
                    }
                    None => crate::snapshot::save_snapshot(&c, &snap_path).map(|_| ()),
                };
                if let Err(e) = res {
                    eprintln!("[BGSAVE] Snapshot error: {e}");
                }
            });
        out.extend_from_slice(b"+Background saving started\r\n");
    } else if cmd.eq_ignore_ascii_case(b"BGREWRITEAOF") {
        if !aof.is_enabled() {
            out.extend_from_slice(b"-ERR AOF is disabled (--appendonly no)\r\n");
        } else {
            let c = cache.clone();
            let v = ctx.map(|cctx| cctx.vector_engine.clone());
            let a = aof.clone();
            let _ = std::thread::Builder::new()
                .name("veldis-aof-rewrite".to_string())
                .spawn(move || {
                    if let Err(e) = a.rewrite_from_cache_with_vectors(&c, v.as_ref()) {
                        eprintln!("[BGREWRITEAOF] Rewrite error: {e}");
                    }
                });
            out.extend_from_slice(b"+Background append only file rewriting started\r\n");
        }
    } else if cmd.eq_ignore_ascii_case(b"SCRIPT") {
        let sub = args.next().unwrap_or(b"");
        let Some(cctx) = ctx else {
            out.extend_from_slice(b"-ERR SCRIPT requires ServerContext\r\n");
            return SyncExecOutcome::Continue;
        };
        if sub.eq_ignore_ascii_case(b"LOAD") {
            let Some(src) = args.next().and_then(|s| std::str::from_utf8(s).ok()) else {
                out.extend_from_slice(b"-ERR wrong number of arguments for 'script|load'\r\n");
                return SyncExecOutcome::Continue;
            };
            let sha = cctx.lua_registry.load(src);
            write_bulk_out(out, sha.as_bytes());
        } else if sub.eq_ignore_ascii_case(b"EXISTS") {
            let shas: Vec<&str> = args.filter_map(|s| std::str::from_utf8(s).ok()).collect();
            let flags = cctx.lua_registry.exists(&shas);
            out.push(b'*');
            write_usize_out(out, flags.len());
            out.extend_from_slice(b"\r\n");
            for exists in flags {
                write_int_out(out, i64::from(exists));
            }
        } else if sub.eq_ignore_ascii_case(b"FLUSH") {
            cctx.lua_registry.flush();
            out.extend_from_slice(RESP_OK);
        } else {
            out.extend_from_slice(b"-ERR unknown SCRIPT subcommand\r\n");
        }
    } else if cmd.eq_ignore_ascii_case(b"EVAL") || cmd.eq_ignore_ascii_case(b"EVALSHA") {
        thread_local! {
            static LUA_DEPTH: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
        }
        if LUA_DEPTH.with(|d| d.get()) > 0 {
            out.extend_from_slice(b"-ERR Nested EVAL calls are not permitted\r\n");
            return SyncExecOutcome::Continue;
        }
        let Some(cctx) = ctx else {
            out.extend_from_slice(b"-ERR Lua scripting requires ServerContext\r\n");
            return SyncExecOutcome::Continue;
        };
        let is_sha = cmd.eq_ignore_ascii_case(b"EVALSHA");
        let (Some(script_or_sha), Some(numkeys_raw)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for EVAL command\r\n");
            return SyncExecOutcome::Continue;
        };
        let Some(numkeys) = parse_u64_slice(numkeys_raw).map(|n| n as usize) else {
            out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
            return SyncExecOutcome::Continue;
        };
        let rest: Vec<&[u8]> = args.collect();
        if numkeys > rest.len() {
            out.extend_from_slice(b"-ERR Number of keys can't be greater than number of args\r\n");
            return SyncExecOutcome::Continue;
        }
        let keys_slice = &rest[..numkeys];
        let argv_slice = &rest[numkeys..];
        let script_src: String = if is_sha {
            let sha = String::from_utf8_lossy(script_or_sha);
            match cctx.lua_registry.get(&sha) {
                Some(s) => s,
                None => {
                    out.extend_from_slice(b"-NOSCRIPT No matching script. Please use EVAL.\r\n");
                    return SyncExecOutcome::Continue;
                }
            }
        } else {
            let Ok(src) = std::str::from_utf8(script_or_sha) else {
                out.extend_from_slice(b"-ERR script must be valid UTF-8\r\n");
                return SyncExecOutcome::Continue;
            };
            let _ = cctx.lua_registry.load(src);
            src.to_string()
        };

        LUA_DEPTH.with(|d| d.set(d.get() + 1));
        let eval_res = crate::lua_engine::eval_lua_script(
            &script_src,
            keys_slice,
            argv_slice,
            |call_args, call_out| {
                let mut raw = Vec::with_capacity(64);
                raw.push(b'*');
                raw.extend_from_slice(call_args.len().to_string().as_bytes());
                raw.extend_from_slice(b"\r\n");
                for a in call_args {
                    write_bulk_out(&mut raw, a);
                }
                if let Ok((frame, _)) = parser::parse(&raw) {
                    let mut dummy_txn = TransactionState::default();
                    let mut dummy_acl = conn_acl.clone();
                    let _ = execute_sync_shared(
                        &frame,
                        cache,
                        aof,
                        acl_engine,
                        &mut dummy_acl,
                        &mut dummy_txn,
                        Some(cctx),
                        call_out,
                    );
                }
            },
            out,
        );
        LUA_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
        if let Err(err_msg) = eval_res {
            out.push(b'-');
            out.extend_from_slice(err_msg.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    } else if cmd.eq_ignore_ascii_case(b"VADD") {
        let Some(cctx) = ctx else {
            out.extend_from_slice(b"-ERR Vector engine requires ServerContext\r\n");
            return SyncExecOutcome::Continue;
        };
        let (Some(idx), Some(doc_id), Some(vec_raw)) = (args.next(), args.next(), args.next())
        else {
            out.extend_from_slice(
                b"-ERR usage: VADD <index> <doc_id> <v1,v2,...> [META <json>] [METRIC cosine|l2|ip] [M <n>] [EF <n>]\r\n",
            );
            return SyncExecOutcome::Continue;
        };
        let vec = match crate::vector::SharedVectorEngine::parse_vector(vec_raw) {
            Ok(v) => v,
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
                return SyncExecOutcome::Continue;
            }
        };
        let mut meta: Option<Vec<u8>> = None;
        let mut metric = crate::vector::VectorMetric::Cosine;
        let mut params = crate::vector::HnswParams::default();
        while let Some(opt) = args.next() {
            if opt.eq_ignore_ascii_case(b"META") {
                if let Some(m) = args.next() {
                    meta = Some(m.to_vec());
                }
            } else if opt.eq_ignore_ascii_case(b"METRIC") {
                if let Some(m) = args.next().and_then(crate::vector::VectorMetric::parse) {
                    metric = m;
                } else {
                    out.extend_from_slice(b"-ERR Invalid vector metric\r\n");
                    return SyncExecOutcome::Continue;
                }
            } else if opt.eq_ignore_ascii_case(b"M") {
                if let Some(mv) = args.next().and_then(parse_i64_slice) {
                    if (4..=256).contains(&mv) {
                        params.m = mv as usize;
                    } else {
                        out.extend_from_slice(b"-ERR HNSW M must be between 4 and 256\r\n");
                        return SyncExecOutcome::Continue;
                    }
                } else {
                    out.extend_from_slice(b"-ERR Invalid HNSW M value\r\n");
                    return SyncExecOutcome::Continue;
                }
            } else if opt.eq_ignore_ascii_case(b"EF") {
                if let Some(ev) = args.next().and_then(parse_i64_slice) {
                    if (8..=4096).contains(&ev) {
                        params.ef_construction = ev as usize;
                        params.ef_search = ev as usize;
                    } else {
                        out.extend_from_slice(b"-ERR HNSW EF must be between 8 and 4096\r\n");
                        return SyncExecOutcome::Continue;
                    }
                } else {
                    out.extend_from_slice(b"-ERR Invalid HNSW EF value\r\n");
                    return SyncExecOutcome::Continue;
                }
            } else {
                out.extend_from_slice(b"-ERR syntax error in VADD options\r\n");
                return SyncExecOutcome::Continue;
            }
        }
        match cctx
            .vector_engine
            .add_with_params(idx, doc_id, vec, metric, params, meta.clone())
        {
            Ok(added) => {
                let m_str = params.m.to_string();
                let ef_str = params.ef_construction.to_string();
                let metric_b = metric.as_str().as_bytes();
                let mut cmd_parts: Vec<&[u8]> = Vec::with_capacity(12);
                cmd_parts.extend_from_slice(&[
                    b"VADD",
                    idx,
                    doc_id,
                    vec_raw,
                    b"METRIC",
                    metric_b,
                    b"M",
                    m_str.as_bytes(),
                    b"EF",
                    ef_str.as_bytes(),
                ]);
                if let Some(ref m) = meta {
                    cmd_parts.push(b"META");
                    cmd_parts.push(m.as_slice());
                }
                log_write_cmd(aof, Some(cctx), &cmd_parts);
                write_int_out(out, i64::from(added));
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"VSEARCH") {
        let Some(cctx) = ctx else {
            out.extend_from_slice(b"-ERR Vector engine requires ServerContext\r\n");
            return SyncExecOutcome::Continue;
        };
        let (Some(idx), Some(k), Some(q_raw)) = (
            args.next(),
            args.next().and_then(parse_u64_slice),
            args.next(),
        ) else {
            out.extend_from_slice(
                b"-ERR usage: VSEARCH <index> <k> <v1,v2,...> [WITHSCORES] [WITHMETA]\r\n",
            );
            return SyncExecOutcome::Continue;
        };
        let query = match crate::vector::SharedVectorEngine::parse_vector(q_raw) {
            Ok(v) => v,
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
                return SyncExecOutcome::Continue;
            }
        };
        let mut with_scores = false;
        let mut with_meta = false;
        for opt in args {
            if opt.eq_ignore_ascii_case(b"WITHSCORES") {
                with_scores = true;
            } else if opt.eq_ignore_ascii_case(b"WITHMETA") {
                with_meta = true;
            }
        }
        match cctx.vector_engine.search(idx, k as usize, &query) {
            Ok(hits) => {
                let stride = 1 + usize::from(with_scores) + usize::from(with_meta);
                out.push(b'*');
                write_usize_out(out, hits.len() * stride);
                out.extend_from_slice(b"\r\n");
                for (doc_id, score, meta) in hits {
                    write_bulk_out(out, &doc_id);
                    if with_scores {
                        write_bulk_out(out, format!("{score:.6}").as_bytes());
                    }
                    if with_meta {
                        match meta {
                            Some(m) => write_bulk_out(out, &m),
                            None => out.extend_from_slice(RESP_NULL),
                        }
                    }
                }
            }
            Err(e) => {
                out.push(b'-');
                out.extend_from_slice(e.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    } else if cmd.eq_ignore_ascii_case(b"VDEL") {
        let Some(cctx) = ctx else {
            out.extend_from_slice(b"-ERR Vector engine requires ServerContext\r\n");
            return SyncExecOutcome::Continue;
        };
        let (Some(idx), Some(doc_id)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'vdel' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let deleted = cctx.vector_engine.del(idx, doc_id);
        if deleted {
            log_write_cmd(aof, Some(cctx), &[b"VDEL", idx, doc_id]);
        }
        write_int_out(out, i64::from(deleted));
    } else if cmd.eq_ignore_ascii_case(b"VDROP") {
        let Some(cctx) = ctx else {
            out.extend_from_slice(b"-ERR Vector engine requires ServerContext\r\n");
            return SyncExecOutcome::Continue;
        };
        let Some(idx) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'vdrop' command\r\n");
            return SyncExecOutcome::Continue;
        };
        let dropped = cctx.vector_engine.drop_index(idx);
        if dropped {
            log_write_cmd(aof, Some(cctx), &[b"VDROP", idx]);
        }
        write_int_out(out, i64::from(dropped));
    } else if cmd.eq_ignore_ascii_case(b"VLEN") {
        let Some(cctx) = ctx else {
            out.extend_from_slice(b"-ERR Vector engine requires ServerContext\r\n");
            return SyncExecOutcome::Continue;
        };
        let Some(idx) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'vlen' command\r\n");
            return SyncExecOutcome::Continue;
        };
        write_int_out(out, cctx.vector_engine.len(idx) as i64);
    } else if cmd.eq_ignore_ascii_case(b"VINFO") {
        let Some(cctx) = ctx else {
            out.extend_from_slice(b"-ERR Vector engine requires ServerContext\r\n");
            return SyncExecOutcome::Continue;
        };
        let Some(idx) = args.next() else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'vinfo' command\r\n");
            return SyncExecOutcome::Continue;
        };
        match cctx.vector_engine.info(idx) {
            Some((cnt, dim, metric)) => {
                out.extend_from_slice(b"*6\r\n$5\r\ncount\r\n");
                write_int_out(out, cnt as i64);
                out.extend_from_slice(b"$3\r\ndim\r\n");
                write_int_out(out, dim as i64);
                out.extend_from_slice(b"$6\r\nmetric\r\n");
                write_bulk_out(out, metric.as_bytes());
            }
            None => out.extend_from_slice(RESP_NULL),
        }
    } else if cmd.eq_ignore_ascii_case(b"REPLICAOF") || cmd.eq_ignore_ascii_case(b"SLAVEOF") {
        let Some(cctx) = ctx else {
            out.extend_from_slice(b"-ERR REPLICAOF requires ServerContext\r\n");
            return SyncExecOutcome::Continue;
        };
        let (Some(arg1), Some(arg2)) = (args.next(), args.next()) else {
            out.extend_from_slice(b"-ERR wrong number of arguments for 'replicaof' command\r\n");
            return SyncExecOutcome::Continue;
        };
        if arg1.eq_ignore_ascii_case(b"NO") && arg2.eq_ignore_ascii_case(b"ONE") {
            cctx.repl_hub.promote_to_master();
            out.extend_from_slice(RESP_OK);
        } else {
            let Ok(host) = std::str::from_utf8(arg1) else {
                out.extend_from_slice(b"-ERR invalid host\r\n");
                return SyncExecOutcome::Continue;
            };
            let Some(port) = parse_u64_slice(arg2).filter(|&p| p > 0 && p <= 65535) else {
                out.extend_from_slice(b"-ERR invalid port\r\n");
                return SyncExecOutcome::Continue;
            };
            cctx.repl_hub.set_replica_of(host.to_string(), port as u16);
            out.extend_from_slice(RESP_OK);
        }
    } else if cmd.eq_ignore_ascii_case(b"CONFIG") {
        let sub = args.next().unwrap_or(b"");
        if sub.eq_ignore_ascii_case(b"GET") {
            let pat = String::from_utf8_lossy(args.next().unwrap_or(b"*")).to_ascii_lowercase();
            let mut pairs: Vec<(&str, String)> = Vec::new();
            let max_mem = cache.max_memory().to_string();
            let policy = match cache.eviction_policy() {
                crate::db::EvictionPolicy::AllKeysLru => "allkeys-lru",
                crate::db::EvictionPolicy::AllKeysLfu => "allkeys-lfu",
                crate::db::EvictionPolicy::VolatileLru => "volatile-lru",
                crate::db::EvictionPolicy::VolatileLfu => "volatile-lfu",
                crate::db::EvictionPolicy::NoEviction => "noeviction",
            }
            .to_string();
            let appendonly = if aof.is_enabled() { "yes" } else { "no" }.to_string();
            for (k, v) in [
                ("maxmemory", max_mem),
                ("maxmemory-policy", policy),
                ("appendonly", appendonly),
                ("save", String::new()),
            ] {
                if pat == "*" || crate::db::match_glob(pat.as_bytes(), k.as_bytes()) {
                    pairs.push((k, v));
                }
            }
            out.push(b'*');
            write_usize_out(out, pairs.len() * 2);
            out.extend_from_slice(b"\r\n");
            for (k, v) in pairs {
                write_bulk_out(out, k.as_bytes());
                write_bulk_out(out, v.as_bytes());
            }
        } else if sub.eq_ignore_ascii_case(b"SET") {
            let (Some(param), Some(val)) = (args.next(), args.next()) else {
                out.extend_from_slice(b"-ERR wrong number of arguments for 'config|set'\r\n");
                return SyncExecOutcome::Continue;
            };
            let val_str = String::from_utf8_lossy(val);
            if param.eq_ignore_ascii_case(b"maxmemory") {
                if let Some(bytes) = parse_memory_limit(&val_str) {
                    cache.set_max_memory(bytes);
                    out.extend_from_slice(RESP_OK);
                } else {
                    out.extend_from_slice(b"-ERR Invalid argument for CONFIG SET maxmemory\r\n");
                }
            } else if param.eq_ignore_ascii_case(b"maxmemory-policy") {
                cache.set_eviction_policy(parse_eviction_policy(&val_str));
                out.extend_from_slice(RESP_OK);
            } else {
                out.extend_from_slice(RESP_OK);
            }
        } else {
            out.extend_from_slice(b"-ERR unknown CONFIG subcommand\r\n");
        }
    } else if cmd.eq_ignore_ascii_case(b"ROLE") {
        if let Some(cctx) = ctx {
            out.extend_from_slice(&cctx.repl_hub.generate_role_resp());
        } else {
            out.extend_from_slice(b"*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");
        }
    } else if cmd.eq_ignore_ascii_case(b"INFO") {
        let total_ops = GLOBAL_TOTAL_OPS.load(std::sync::atomic::Ordering::Relaxed);
        let active_conns = GLOBAL_ACTIVE_CONNS.load(std::sync::atomic::Ordering::Relaxed);
        let used_mem = cache.memory_usage();
        let max_mem = cache.max_memory();
        let keys = cache.len();
        let evictions = cache.evictions_count();
        let expired = cache.expired_count();
        let hits = cache.hits_count();
        let misses = cache.misses_count();
        let uptime = ctx.map(|c| c.start_time.elapsed().as_secs()).unwrap_or(0);
        let port = ctx.map(|c| c.client_port).unwrap_or(DEFAULT_PORT);
        let io_api = ctx.map(|c| c.config.io_engine.as_str()).unwrap_or("epoll");
        let lua_scripts = ctx.map(|c| c.lua_registry.count()).unwrap_or(0);
        let vector_indexes = ctx.map(|c| c.vector_engine.index_count()).unwrap_or(0);
        let total_vectors = ctx.map(|c| c.vector_engine.total_vectors()).unwrap_or(0);
        let vector_mem = ctx
            .map(|c| c.vector_engine.estimated_memory_bytes())
            .unwrap_or(0);
        let aof_enabled = u8::from(aof.is_enabled());
        let aof_size = aof.total_bytes_written();
        let aof_err = aof.append_errors();
        let aof_us = aof.last_write_micros();
        let repl_section = ctx
            .map(|c| c.repl_hub.generate_info_replication())
            .unwrap_or_else(|| {
                "# Replication\r\nrole:master\r\nconnected_slaves:0\r\n".to_string()
            });
        let info = format!(
            "# Server\r\nveldis_version:2.1.0\r\nmultiplexing_api:{io_api}\r\nprocess_id:{}\r\ntcp_port:{port}\r\nuptime_in_seconds:{uptime}\r\n\r\n\
             # Clients\r\nconnected_clients:{active_conns}\r\n\r\n\
             # Memory\r\nused_memory:{used_mem}\r\nmaxmemory:{max_mem}\r\nmem_allocator:mimalloc\r\n\r\n\
             # Persistence\r\naof_enabled:{aof_enabled}\r\naof_current_size:{aof_size}\r\naof_write_errors:{aof_err}\r\naof_last_write_micros:{aof_us}\r\n\r\n\
             # Stats\r\ntotal_commands_processed:{total_ops}\r\nkeyspace_hits:{hits}\r\nkeyspace_misses:{misses}\r\nevicted_keys:{evictions}\r\nexpired_keys:{expired}\r\n\r\n\
             # Scripting & Vector\r\nlua_scripts:{lua_scripts}\r\nvector_indexes:{vector_indexes}\r\ntotal_vectors:{total_vectors}\r\nvector_memory_bytes:{vector_mem}\r\n\r\n\
             {repl_section}\r\n\
             # Keyspace\r\ndb0:keys={keys},expires=0,avg_ttl=0\r\n",
            std::process::id(),
        );
        write_bulk_out(out, info.as_bytes());
    } else {
        let cmd_str = String::from_utf8_lossy(cmd);
        let err = format!("-ERR unknown command '{cmd_str}'\r\n");
        out.extend_from_slice(err.as_bytes());
    }

    SyncExecOutcome::Continue
}

/// Executes a single inline CLI string (e.g. from Studio WebTerminal `/api/exec`) and returns a human-readable response string.
pub fn execute_resp_line_for_studio(
    command_line: &str,
    ctx: &ServerContext,
) -> Result<String, String> {
    let trimmed = command_line.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    // Split respecting simple double/single quotes into RESP bulk array so values with spaces work cleanly
    let mut tokens: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    for ch in trimmed.chars() {
        match quote {
            Some(q) if ch == q => quote = None,
            Some(_) => cur.push(ch),
            None if ch == '"' || ch == '\'' => quote = Some(ch),
            None if ch.is_whitespace() => {
                if !cur.is_empty() {
                    tokens.push(std::mem::take(&mut cur));
                }
            }
            None => cur.push(ch),
        }
    }
    if !cur.is_empty() {
        tokens.push(cur);
    }
    if tokens.is_empty() {
        return Ok(String::new());
    }

    let mut raw_resp = format!("*{}\r\n", tokens.len()).into_bytes();
    for tok in &tokens {
        raw_resp.extend_from_slice(format!("${}\r\n{}\r\n", tok.len(), tok).as_bytes());
    }

    let (frame, _) = parser::parse(&raw_resp).map_err(|e| format!("Parse error: {e}"))?;
    let mut conn_acl = ctx.acl.new_connection_state();
    // Studio REST layer enforces its own bearer auth when enabled; allow local administrative inspection
    conn_acl.authenticated = true;
    let mut txn_state = TransactionState::new();
    let mut out = Vec::with_capacity(256);

    let t0 = std::time::Instant::now();
    match execute_sync_shared(
        &frame,
        &ctx.cache,
        &ctx.aof,
        &ctx.acl,
        &mut conn_acl,
        &mut txn_state,
        Some(ctx),
        &mut out,
    ) {
        SyncExecOutcome::FallbackAsync => {
            return Ok(
                "(info) Pub/Sub and Replication streaming commands run over RESP TCP port."
                    .to_string(),
            );
        }
        SyncExecOutcome::Continue | SyncExecOutcome::Quit => {}
    }
    GLOBAL_TOTAL_OPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    ctx.latency
        .record_micros(t0.elapsed().as_micros().max(1) as u64);

    format_resp_bytes_for_display(&out)
}

fn format_resp_bytes_for_display(bytes: &[u8]) -> Result<String, String> {
    let (frame, _) =
        parser::parse(bytes).map_err(|_| String::from_utf8_lossy(bytes).trim_end().to_string())?;
    Ok(format_resp_frame_pretty(&frame, 0))
}

fn format_resp_frame_pretty(frame: &RespFrame<'_>, indent: usize) -> String {
    match frame {
        RespFrame::SimpleString(s) => String::from_utf8_lossy(s).into_owned(),
        RespFrame::Error(e) => format!("-{}", String::from_utf8_lossy(e)),
        RespFrame::Integer(n) => format!("(integer) {n}"),
        RespFrame::Null => "(nil)".to_string(),
        RespFrame::BulkString(b) => {
            let s = String::from_utf8_lossy(b);
            if s.contains('\n') {
                s.into_owned()
            } else {
                format!("\"{s}\"")
            }
        }
        RespFrame::Array(iter) => {
            let items: Vec<RespFrame<'_>> = iter.clone().collect();
            if items.is_empty() {
                return "(empty array)".to_string();
            }
            let pad = " ".repeat(indent);
            items
                .iter()
                .enumerate()
                .map(|(i, item)| {
                    format!(
                        "{pad}{}) {}",
                        i + 1,
                        format_resp_frame_pretty(item, indent + 3)
                    )
                })
                .collect::<Vec<_>>()
                .join("\n")
        }
        RespFrame::Inline(iter) => iter
            .clone()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect::<Vec<_>>()
            .join(" "),
    }
}

#[cfg(target_os = "linux")]
pub use linux::*;

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use crate::aof::{AlignedBuffer, AofSyncMode, DEFAULT_AOF_BUFFER_CAPACITY};
    use futures_lite::io::AsyncReadExt;
    use glommio::{
        net::{TcpListener, TcpStream},
        CpuSet, LocalExecutorBuilder, LocalExecutorPoolBuilder, Placement, PoolPlacement,
    };
    use rustls::ServerConnection;

    /// Handles a single client TCP connection on the local CPU core with aggressive batching, pub/sub, replication, and TLS/ACL.
    #[allow(clippy::too_many_arguments)]
    pub async fn handle_connection(
        raw_stream: TcpStream,
        cache: LocalCache,
        pubsub_hub: PubSubHub,
        aof: AofEngine,
        repl_hub: ReplicationHub,
        acl_engine: AclEngine,
        tls_config: Option<Arc<ServerConfig>>,
        client_id: u64,
    ) -> std::io::Result<()> {
        let core_id = glommio::executor().id();
        let (tx, mut rx) = pubsub::local_channel::<PubSubMessage>(1024);
        let (repl_tx, mut repl_rx) = replication::replica_channel(16384);
        let mut conn_acl = acl_engine.new_connection_state();
        let mut txn_state = TransactionState::new();

        let raw_fd = {
            use std::os::unix::io::AsRawFd;
            raw_stream.as_raw_fd()
        };

        // Disable Nagle's algorithm and enable TCP_QUICKACK to permanently eliminate 200ms Delayed ACK stall
        unsafe {
            let opt: libc::c_int = 1;
            libc::setsockopt(
                raw_fd,
                libc::IPPROTO_TCP,
                libc::TCP_NODELAY,
                &opt as *const _ as *const libc::c_void,
                std::mem::size_of_val(&opt) as libc::socklen_t,
            );
            libc::setsockopt(
                raw_fd,
                libc::IPPROTO_TCP,
                libc::TCP_QUICKACK,
                &opt as *const _ as *const libc::c_void,
                std::mem::size_of_val(&opt) as libc::socklen_t,
            );
        }

        let mut stream = match tls_config {
            Some(tls_cfg) => {
                let server_conn = ServerConnection::new(tls_cfg)
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                let tls_stream = AsyncTlsStream::handshake(raw_stream, server_conn).await?;
                StreamWrapper::Tls(Box::new(tls_stream))
            }
            None => StreamWrapper::Plain(raw_stream),
        };

        let mut buf = [0u8; STACK_BUFFER_SIZE];
        let mut read_pos = 0;

        loop {
            let is_subscribed = pubsub_hub.subscriber_channels_count(client_id) > 0;
            let is_replica = repl_hub.is_replica(client_id);

            let n = if is_replica {
                enum ReplEvent {
                    Socket(std::io::Result<usize>),
                    Chunk(Option<Rc<[u8]>>),
                }

                while let Some(chunk) = repl_rx.try_recv() {
                    stream.write_all(&chunk).await?;
                }
                stream.flush().await?;

                let event = futures_lite::future::race(
                    async { ReplEvent::Socket(stream.read(&mut buf[read_pos..]).await) },
                    async { ReplEvent::Chunk(repl_rx.recv().await) },
                )
                .await;

                match event {
                    ReplEvent::Socket(res) => res?,
                    ReplEvent::Chunk(Some(chunk)) => {
                        stream.write_all(&chunk).await?;
                        while let Some(extra) = repl_rx.try_recv() {
                            stream.write_all(&extra).await?;
                        }
                        stream.flush().await?;
                        continue;
                    }
                    ReplEvent::Chunk(None) => break,
                }
            } else if is_subscribed {
                enum ConnEvent {
                    Socket(std::io::Result<usize>),
                    Message(Option<PubSubMessage>),
                }

                // Drain any already queued messages first
                while let Some(msg) = rx.try_recv() {
                    let mut writer = BatchWriter::new(&mut stream);
                    writer
                        .write_pubsub_message(&msg.channel, &msg.payload)
                        .await?;
                    writer.flush_all().await?;
                }

                let event = futures_lite::future::race(
                    async { ConnEvent::Socket(stream.read(&mut buf[read_pos..]).await) },
                    async { ConnEvent::Message(rx.recv().await) },
                )
                .await;

                match event {
                    ConnEvent::Socket(res) => res?,
                    ConnEvent::Message(Some(msg)) => {
                        let mut writer = BatchWriter::new(&mut stream);
                        writer
                            .write_pubsub_message(&msg.channel, &msg.payload)
                            .await?;
                        while let Some(extra_msg) = rx.try_recv() {
                            writer
                                .write_pubsub_message(&extra_msg.channel, &extra_msg.payload)
                                .await?;
                        }
                        writer.flush_all().await?;
                        continue;
                    }
                    ConnEvent::Message(None) => break,
                }
            } else {
                stream.read(&mut buf[read_pos..]).await?
            };

            if n == 0 {
                break; // Connection closed by client
            }

            read_pos += n;

            // Re-arm TCP_QUICKACK on each incoming read (Linux resets quickack after sending an ACK)
            unsafe {
                let opt: libc::c_int = 1;
                libc::setsockopt(
                    raw_fd,
                    libc::IPPROTO_TCP,
                    libc::TCP_QUICKACK,
                    &opt as *const _ as *const libc::c_void,
                    std::mem::size_of_val(&opt) as libc::socklen_t,
                );
            }
            let mut batch_writer = BatchWriter::new(&mut stream);
            let mut pipeline = parser::parse_pipeline(&buf[..read_pos]);
            let mut commands_in_batch = 0;

            // Parse all available commands in the TCP buffer and batch their execution
            for res in pipeline.by_ref() {
                match res {
                    Ok(frame) => {
                        execute_command_with_repl(
                            frame,
                            &cache,
                            &pubsub_hub,
                            &aof,
                            &repl_hub,
                            &acl_engine,
                            &mut conn_acl,
                            &mut txn_state,
                            client_id,
                            &tx,
                            &repl_tx,
                            &mut batch_writer,
                        )
                        .await?;
                        commands_in_batch += 1;
                    }
                    Err(parser::ParseError::Incomplete) => {
                        // Incomplete frame at the end of buffer: wait for next read
                        break;
                    }
                    Err(e) => {
                        eprintln!("[Core {core_id}] Protocol parse error: {e}");
                        batch_writer.write_slice(b"-ERR Protocol error\r\n").await?;
                        batch_writer.flush_all().await?;
                        pubsub_hub.unsubscribe_all(client_id);
                        repl_hub.unregister_replica(client_id);
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            e.to_string(),
                        ));
                    }
                }
            }

            // Flush all batched responses in a SINGLE socket write syscall
            if commands_in_batch > 0 || batch_writer.pending_bytes() > 0 {
                batch_writer.flush_all().await?;
                if commands_in_batch > 0 {
                    GLOBAL_TOTAL_OPS.fetch_add(commands_in_batch as u64, Ordering::Relaxed);
                }
            }

            let start = pipeline.consumed();

            // Shift unparsed partial frame bytes to the beginning of the buffer
            if start > 0 {
                buf.copy_within(start..read_pos, 0);
                read_pos -= start;
            } else if read_pos == buf.len() {
                eprintln!("[Core {core_id}] Command exceeds stack buffer capacity");
                stream.write_all(b"-ERR command too large\r\n").await?;
                stream.flush().await?;
                pubsub_hub.unsubscribe_all(client_id);
                repl_hub.unregister_replica(client_id);
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "Command frame exceeds buffer capacity",
                ));
            }
        }

        pubsub_hub.unsubscribe_all(client_id);
        repl_hub.unregister_replica(client_id);
        Ok(())
    }

    /// Serves incoming connections for an individual shard (core) via `io_uring`.
    #[allow(clippy::while_let_loop)]
    pub async fn serve_shard(bind_addr: &str) -> std::io::Result<()> {
        let core_id = glommio::executor().id();
        let cache = LocalCache::new(); // Isolated local database per core
        let hub = PubSubHub::new(); // Isolated local pub/sub registry per core
        let repl_hub = ReplicationHub::new(replication::DEFAULT_REPL_BACKLOG_SIZE);
        let acl_engine = AclEngine::new();
        let aof_path = format!("veldis_shard_{core_id}.aof");
        let aof = AofEngine::new(&aof_path, AofSyncMode::EverySec);

        // Replay existing AOF data on shard boot
        let _ = aof.replay(&cache);

        // Spawn zero-blocking direct I/O background worker fiber
        let aof_worker = aof.clone();
        let aof_buffer = AlignedBuffer::new(DEFAULT_AOF_BUFFER_CAPACITY);
        glommio::spawn_local(async move {
            if let Err(e) = aof::run_aof_background_fiber(aof_worker, aof_buffer).await {
                eprintln!("[Core {core_id}] AOF worker fiber error: {e}");
            }
        })
        .detach();

        let listener = TcpListener::bind(bind_addr)?;
        println!("[Core {core_id}] Veldis shard online at {bind_addr} via io_uring");

        // Core 0 hosts the asynchronous cluster bus on (client_port + 10000)
        if core_id == 0 {
            if let Ok(client_port) = bind_addr
                .split(':')
                .next_back()
                .unwrap_or("6379")
                .parse::<u16>()
            {
                let bus_addr = format!(
                    "0.0.0.0:{}",
                    client_port + crate::cluster::CLUSTER_BUS_PORT_OFFSET
                );
                glommio::spawn_local(async move {
                    if let Ok(bus_listener) = TcpListener::bind(&bus_addr) {
                        println!("[Core 0] Cluster bus online at {bus_addr} via io_uring");
                        loop {
                            match bus_listener.accept().await {
                                Ok(stream) => {
                                    glommio::spawn_local(async move {
                                        let _ =
                                            crate::cluster::handle_cluster_bus_stream(stream).await;
                                    })
                                    .detach();
                                }
                                Err(_) => break,
                            }
                        }
                    }
                })
                .detach();
            }
        }
        let mut next_client_id: u64 = 1;

        loop {
            match listener.accept().await {
                Ok(stream) => {
                    {
                        use std::os::unix::io::AsRawFd;
                        let fd = stream.as_raw_fd();
                        unsafe {
                            let opt: libc::c_int = 1;
                            libc::setsockopt(
                                fd,
                                libc::IPPROTO_TCP,
                                libc::TCP_NODELAY,
                                &opt as *const _ as *const libc::c_void,
                                std::mem::size_of_val(&opt) as libc::socklen_t,
                            );
                            libc::setsockopt(
                                fd,
                                libc::IPPROTO_TCP,
                                libc::TCP_QUICKACK,
                                &opt as *const _ as *const libc::c_void,
                                std::mem::size_of_val(&opt) as libc::socklen_t,
                            );
                        }
                    }
                    let local_cache = cache.clone();
                    let local_hub = hub.clone();
                    let local_aof = aof.clone();
                    let local_repl = repl_hub.clone();
                    let local_acl = acl_engine.clone();
                    let client_id = next_client_id;
                    next_client_id = next_client_id.wrapping_add(1);
                    glommio::spawn_local(async move {
                        if let Err(e) = handle_connection(
                            stream,
                            local_cache,
                            local_hub,
                            local_aof,
                            local_repl,
                            local_acl,
                            None,
                            client_id,
                        )
                        .await
                        {
                            eprintln!("[Core {core_id}] Client connection error: {e}");
                        }
                    })
                    .detach();
                }
                Err(e) => {
                    eprintln!("[Core {core_id}] Accept error: {e}");
                }
            }
        }
    }

    /// Spawns a dedicated `LocalExecutor` pinned to a specific CPU core.
    pub fn spawn_pinned_core<F, Fut>(
        core_id: usize,
        fut_gen: F,
    ) -> std::io::Result<glommio::ExecutorJoinHandle<()>>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + 'static,
    {
        LocalExecutorBuilder::new(Placement::Fixed(core_id))
            .name(&format!("veldis-core-{core_id}"))
            .spawn(fut_gen)
            .map_err(|e| std::io::Error::other(e.to_string()))
    }

    /// Handles a single client connection against the global `SharedCache` + `SharedAofEngine`
    /// with zero per-read memsets, zero per-read syscalls, and synchronous pipeline batching.
    pub async fn handle_connection_shared(
        raw_stream: TcpStream,
        ctx: ServerContext,
        pubsub_hub: PubSubHub,
        repl_hub: ReplicationHub,
        core_id: usize,
        client_id: u64,
    ) -> std::io::Result<()> {
        let prev_conns = GLOBAL_ACTIVE_CONNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        struct ConnGuard;
        impl Drop for ConnGuard {
            fn drop(&mut self) {
                GLOBAL_ACTIVE_CONNS.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let _conn_guard = ConnGuard;

        if prev_conns >= ctx.config.max_connections {
            let mut s = raw_stream;
            let _ = s.write_all(b"-ERR max number of clients reached\r\n").await;
            return Ok(());
        }

        let raw_fd = {
            use std::os::unix::io::AsRawFd;
            raw_stream.as_raw_fd()
        };
        unsafe {
            let opt: libc::c_int = 1;
            libc::setsockopt(
                raw_fd,
                libc::IPPROTO_TCP,
                libc::TCP_NODELAY,
                &opt as *const _ as *const libc::c_void,
                std::mem::size_of_val(&opt) as libc::socklen_t,
            );
            libc::setsockopt(
                raw_fd,
                libc::IPPROTO_TCP,
                libc::TCP_QUICKACK,
                &opt as *const _ as *const libc::c_void,
                std::mem::size_of_val(&opt) as libc::socklen_t,
            );
        }

        let is_tls = ctx.config.tls_config.is_some();
        let mut stream = match ctx.config.tls_config.clone() {
            Some(tls_cfg) => {
                let server_conn = ServerConnection::new(tls_cfg)
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                let tls_stream = AsyncTlsStream::handshake(raw_stream, server_conn).await?;
                StreamWrapper::Tls(Box::new(tls_stream))
            }
            None => StreamWrapper::Plain(raw_stream),
        };

        let (pubsub_tx, mut pubsub_rx) = pubsub::local_channel::<PubSubMessage>(1024);
        let (repl_tx, _repl_rx) = replication::replica_channel(4096);
        let mut conn_acl = ctx.acl.new_connection_state();
        let mut txn_state = TransactionState::new();
        let mut subscribed_mode = false;

        let mut read_buf = vec![0u8; 65_536];
        let mut read_pos = 0usize;
        let mut write_buf: Vec<u8> = Vec::with_capacity(65_536);
        let mut pending_global_ops: u64 = 0;
        let mut pending_core_ops: u64 = 0;
        let mut batch_seq: u64 = 0;

        loop {
            if read_pos == read_buf.len() {
                if read_buf.len() >= ctx.config.max_frame_bytes {
                    let _ = stream
                        .write_all(b"-ERR Protocol error: request exceeds max frame limit\r\n")
                        .await;
                    break;
                }
                let next_cap = (read_buf.len() * 2).min(ctx.config.max_frame_bytes);
                read_buf.resize(next_cap, 0);
            }

            let bytes_read = if subscribed_mode {
                let read_fut = async { stream.read(&mut read_buf[read_pos..]).await };
                let msg_fut = pubsub_rx.recv();
                match futures_lite::future::or(
                    async { Ok::<_, ()>(Either::Left(read_fut.await)) },
                    async { Ok::<_, ()>(Either::Right(msg_fut.await)) },
                )
                .await
                {
                    Ok(Either::Left(res)) => match res {
                        Ok(0) => break,
                        Ok(n) => n,
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                        Err(_) => break,
                    },
                    Ok(Either::Right(Some(msg))) => {
                        write_buf.clear();
                        let ch_len = msg.channel.len();
                        let pl_len = msg.payload.len();
                        write_buf.extend_from_slice(b"*3\r\n$7\r\nmessage\r\n$");
                        write_usize_out(&mut write_buf, ch_len);
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(&msg.channel);
                        write_buf.extend_from_slice(b"\r\n$");
                        write_usize_out(&mut write_buf, pl_len);
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(&msg.payload);
                        write_buf.extend_from_slice(b"\r\n");
                        if stream.write_all(&write_buf).await.is_err() {
                            break;
                        }
                        if is_tls && stream.flush().await.is_err() {
                            break;
                        }
                        continue;
                    }
                    Ok(Either::Right(None)) | Err(_) => continue,
                }
            } else if !is_tls {
                let n = unsafe {
                    libc::recv(
                        raw_fd,
                        read_buf.as_mut_ptr().add(read_pos) as *mut libc::c_void,
                        read_buf.len() - read_pos,
                        libc::MSG_DONTWAIT,
                    )
                };
                if n > 0 {
                    n as usize
                } else if n == 0 {
                    break;
                } else {
                    let err = std::io::Error::last_os_error();
                    if err.kind() == std::io::ErrorKind::WouldBlock {
                        match stream.read(&mut read_buf[read_pos..]).await {
                            Ok(0) => break,
                            Ok(nr) => nr,
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                            Err(_) => break,
                        }
                    } else {
                        break;
                    }
                }
            } else {
                match stream.read(&mut read_buf[read_pos..]).await {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(_) => break,
                }
            };

            read_pos += bytes_read;
            batch_seq = batch_seq.wrapping_add(1);
            let sample_latency = (batch_seq & 15) == 1;
            let batch_start = if sample_latency {
                Some(std::time::Instant::now())
            } else {
                None
            };
            write_buf.clear();

            let mut pipeline = parser::parse_pipeline(&read_buf[..read_pos]);
            let mut commands_in_batch = 0u64;
            let mut should_quit = false;
            let mut protocol_error = false;
            let mut fallback_frame_bytes: Option<Vec<u8>> = None;

            for res in pipeline.by_ref() {
                match res {
                    Ok(frame) => {
                        commands_in_batch += 1;
                        match execute_sync_shared(
                            &frame,
                            &ctx.cache,
                            &ctx.aof,
                            &ctx.acl,
                            &mut conn_acl,
                            &mut txn_state,
                            Some(&ctx),
                            &mut write_buf,
                        ) {
                            SyncExecOutcome::Continue => {}
                            SyncExecOutcome::Quit => {
                                should_quit = true;
                                break;
                            }
                            SyncExecOutcome::FallbackAsync => {
                                fallback_frame_bytes = Some(serialize_frame_to_bytes(&frame));
                                break;
                            }
                        }
                    }
                    Err(parser::ParseError::Incomplete) => break,
                    Err(_) => {
                        write_buf.extend_from_slice(b"-ERR Protocol error: invalid RESP frame\r\n");
                        protocol_error = true;
                        break;
                    }
                }
            }

            let consumed = pipeline.consumed();
            if consumed < read_pos {
                read_buf.copy_within(consumed..read_pos, 0);
                read_pos -= consumed;
            } else {
                read_pos = 0;
            }

            if !write_buf.is_empty() {
                if !is_tls {
                    let sent = unsafe {
                        libc::send(
                            raw_fd,
                            write_buf.as_ptr() as *const libc::c_void,
                            write_buf.len(),
                            libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                        )
                    };
                    if sent >= 0 {
                        let sent_usize = sent as usize;
                        if sent_usize < write_buf.len()
                            && stream.write_all(&write_buf[sent_usize..]).await.is_err()
                        {
                            break;
                        }
                    } else {
                        let err = std::io::Error::last_os_error();
                        if err.kind() == std::io::ErrorKind::WouldBlock {
                            if stream.write_all(&write_buf).await.is_err() {
                                break;
                            }
                        } else {
                            break;
                        }
                    }
                } else {
                    if stream.write_all(&write_buf).await.is_err() {
                        break;
                    }
                    if stream.flush().await.is_err() {
                        break;
                    }
                }
            }

            if let Some(fb_bytes) = fallback_frame_bytes {
                if let Ok((fb_frame, _)) = parser::parse(&fb_bytes) {
                    let mut args = fb_frame.clone().args();
                    if let Some(cmd) = args.next() {
                        if cmd.eq_ignore_ascii_case(b"SUBSCRIBE") {
                            subscribed_mode = true;
                            write_buf.clear();
                            for ch in args {
                                let count = pubsub_hub.subscribe(ch, client_id, pubsub_tx.clone());
                                write_buf.extend_from_slice(b"*3\r\n$9\r\nsubscribe\r\n");
                                write_bulk_out(&mut write_buf, ch);
                                write_int_out(&mut write_buf, count as i64);
                            }
                            if stream.write_all(&write_buf).await.is_err() {
                                break;
                            }
                            if is_tls && stream.flush().await.is_err() {
                                break;
                            }
                        } else if cmd.eq_ignore_ascii_case(b"UNSUBSCRIBE") {
                            write_buf.clear();
                            let channels: Vec<&[u8]> = args.collect();
                            for ch in channels {
                                let rem = pubsub_hub.unsubscribe(ch, client_id);
                                if rem == 0 {
                                    subscribed_mode = false;
                                }
                                write_buf.extend_from_slice(b"*3\r\n$11\r\nunsubscribe\r\n");
                                write_bulk_out(&mut write_buf, ch);
                                write_int_out(&mut write_buf, rem as i64);
                            }
                            if stream.write_all(&write_buf).await.is_err() {
                                break;
                            }
                        } else if cmd.eq_ignore_ascii_case(b"PUBLISH") {
                            let (Some(ch), Some(msg)) = (args.next(), args.next()) else {
                                let _ = stream
                                    .write_all(
                                        b"-ERR wrong number of arguments for 'publish' command\r\n",
                                    )
                                    .await;
                                continue;
                            };
                            let delivered = pubsub_hub.publish(ch, msg);
                            write_buf.clear();
                            write_int_out(&mut write_buf, delivered as i64);
                            if stream.write_all(&write_buf).await.is_err() {
                                break;
                            }
                        } else {
                            let local_cache = LocalCache::new();
                            let local_aof = AofEngine::new("", AofSyncMode::No);
                            let mut bw = BatchWriter::new(&mut stream);
                            let _ = execute_command_with_repl(
                                fb_frame,
                                &local_cache,
                                &pubsub_hub,
                                &local_aof,
                                &repl_hub,
                                &ctx.acl,
                                &mut conn_acl,
                                &mut txn_state,
                                client_id,
                                &pubsub_tx,
                                &repl_tx,
                                &mut bw,
                            )
                            .await;
                            let _ = bw.flush_all().await;
                        }
                    }
                }
            }

            if commands_in_batch > 0 {
                pending_core_ops += commands_in_batch;
                pending_global_ops += commands_in_batch;
                if pending_core_ops >= 8 {
                    if let Some(counter) = ctx.core_ops.get(core_id) {
                        counter
                            .0
                            .fetch_add(pending_core_ops, std::sync::atomic::Ordering::Relaxed);
                    }
                    pending_core_ops = 0;
                }
                if pending_global_ops >= 64 {
                    GLOBAL_TOTAL_OPS
                        .fetch_add(pending_global_ops, std::sync::atomic::Ordering::Relaxed);
                    pending_global_ops = 0;
                }
                if let Some(t0) = batch_start {
                    let elapsed_us = t0.elapsed().as_micros().max(1) as u64;
                    let per_cmd_us = (elapsed_us / commands_in_batch).max(1);
                    ctx.latency.record_micros(per_cmd_us);
                }
            }

            if should_quit || protocol_error {
                break;
            }
        }

        if pending_core_ops > 0 {
            if let Some(counter) = ctx.core_ops.get(core_id) {
                counter
                    .0
                    .fetch_add(pending_core_ops, std::sync::atomic::Ordering::Relaxed);
            }
        }
        if pending_global_ops > 0 {
            GLOBAL_TOTAL_OPS.fetch_add(pending_global_ops, std::sync::atomic::Ordering::Relaxed);
        }
        pubsub_hub.unsubscribe_all(client_id);
        Ok(())
    }

    enum Either<L, R> {
        Left(L),
        Right(R),
    }

    /// Serves incoming connections for an individual shard (core) via `io_uring` using `ServerContext`.
    pub async fn serve_shard_with_context(ctx: ServerContext) -> std::io::Result<()> {
        let core_id = glommio::executor().id();
        let pubsub_hub = PubSubHub::new();
        let repl_hub = ReplicationHub::new(replication::DEFAULT_REPL_BACKLOG_SIZE);

        // Active TTL reaper runs periodically on Core 0 without blocking hot I/O paths
        if core_id == 0 {
            let ttl_cache = ctx.cache.clone();
            glommio::spawn_local(async move {
                loop {
                    glommio::timer::sleep(std::time::Duration::from_millis(500)).await;
                    let _ = ttl_cache.purge_expired();
                }
            })
            .detach();

            let bus_port = ctx
                .client_port
                .saturating_add(crate::cluster::CLUSTER_BUS_PORT_OFFSET);
            let bus_addr = format!("0.0.0.0:{bus_port}");
            glommio::spawn_local(async move {
                if let Ok(bus_listener) = TcpListener::bind(&bus_addr) {
                    while let Ok(stream) = bus_listener.accept().await {
                        glommio::spawn_local(async move {
                            let _ = crate::cluster::handle_cluster_bus_stream(stream).await;
                        })
                        .detach();
                    }
                }
            })
            .detach();
        }

        let listener = TcpListener::bind(&ctx.config.bind_addr)?;
        let mut next_client_id = (core_id as u64) << 40;

        loop {
            match listener.accept().await {
                Ok(stream) => {
                    next_client_id += 1;
                    let client_id = next_client_id;
                    let conn_ctx = ctx.clone();
                    let conn_hub = pubsub_hub.clone();
                    let conn_repl = repl_hub.clone();

                    glommio::spawn_local(async move {
                        let _ = handle_connection_shared(
                            stream, conn_ctx, conn_hub, conn_repl, core_id, client_id,
                        )
                        .await;
                    })
                    .detach();
                }
                Err(e) => {
                    eprintln!("Core {core_id} accept error: {e}");
                    glommio::timer::sleep(std::time::Duration::from_millis(1)).await;
                }
            }
        }
    }

    fn run_io_uring_pool(ctx: ServerContext) -> Result<(), Box<dyn std::error::Error>> {
        let nr_cpus = std::env::var("VELDIS_SHARDS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1)
            });

        let online_cpus = CpuSet::online().ok();
        println!(
            "Initializing Veldis server (io_uring) on {} across {nr_cpus} pinned CPU cores (TLS={}, AOF={:?})...",
            ctx.config.bind_addr,
            ctx.config.tls_config.is_some(),
            ctx.config.aof_sync_mode
        );

        let spin_us = std::env::var("VELDIS_SPIN_US")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);

        let mut builder =
            LocalExecutorPoolBuilder::new(PoolPlacement::MaxSpread(nr_cpus, online_cpus))
                .ring_depth(1024);
        if spin_us > 0 {
            builder = builder.spin_before_park(std::time::Duration::from_micros(spin_us));
        }

        let pool = builder
            .on_all_shards(move || {
                let shard_ctx = ctx.clone();
                async move {
                    if let Err(e) = serve_shard_with_context(shard_ctx).await {
                        eprintln!("Shard failed on core: {e}");
                    }
                }
            })
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)?;

        pool.join_all();
        Ok(())
    }

    type PubSubSender = tokio::sync::mpsc::UnboundedSender<(Vec<u8>, Vec<u8>)>;
    type PubSubChannelMap = std::collections::HashMap<Vec<u8>, Vec<(u64, PubSubSender)>>;

    #[derive(Clone, Default)]
    struct SharedPubSubHub {
        channels: Arc<std::sync::RwLock<PubSubChannelMap>>,
    }

    impl SharedPubSubHub {
        fn subscribe(
            &self,
            channel: &[u8],
            client_id: u64,
            tx: &tokio::sync::mpsc::UnboundedSender<(Vec<u8>, Vec<u8>)>,
            active_subs: &mut std::collections::HashSet<Vec<u8>>,
        ) -> usize {
            if active_subs.insert(channel.to_vec()) {
                let mut map = self.channels.write().unwrap();
                let list = map.entry(channel.to_vec()).or_default();
                if !list.iter().any(|(id, _)| *id == client_id) {
                    list.push((client_id, tx.clone()));
                }
            }
            active_subs.len()
        }

        fn unsubscribe(
            &self,
            channel: &[u8],
            client_id: u64,
            active_subs: &mut std::collections::HashSet<Vec<u8>>,
        ) -> usize {
            if active_subs.remove(channel) {
                let mut map = self.channels.write().unwrap();
                if let Some(list) = map.get_mut(channel) {
                    list.retain(|(id, _)| *id != client_id);
                    if list.is_empty() {
                        map.remove(channel);
                    }
                }
            }
            active_subs.len()
        }

        fn unsubscribe_all(
            &self,
            client_id: u64,
            active_subs: &mut std::collections::HashSet<Vec<u8>>,
        ) {
            if active_subs.is_empty() {
                return;
            }
            let mut map = self.channels.write().unwrap();
            for ch in active_subs.drain() {
                if let Some(list) = map.get_mut(&ch) {
                    list.retain(|(id, _)| *id != client_id);
                    if list.is_empty() {
                        map.remove(&ch);
                    }
                }
            }
        }

        fn publish(&self, channel: &[u8], payload: &[u8]) -> usize {
            let map = self.channels.read().unwrap();
            let Some(list) = map.get(channel) else {
                return 0;
            };
            let mut sent = 0usize;
            for (_, tx) in list {
                if tx.send((channel.to_vec(), payload.to_vec())).is_ok() {
                    sent += 1;
                }
            }
            sent
        }
    }

    struct RawFdIo(std::os::unix::io::RawFd);

    impl std::io::Read for RawFdIo {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = unsafe {
                libc::recv(
                    self.0,
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n >= 0 {
                Ok(n as usize)
            } else {
                Err(std::io::Error::last_os_error())
            }
        }
    }

    impl std::io::Write for RawFdIo {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let n = unsafe {
                libc::send(
                    self.0,
                    buf.as_ptr() as *const libc::c_void,
                    buf.len(),
                    libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                )
            };
            if n >= 0 {
                Ok(n as usize)
            } else {
                Err(std::io::Error::last_os_error())
            }
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    async fn flush_tokio_plain(
        stream: &tokio::net::TcpStream,
        mut data: &[u8],
    ) -> std::io::Result<()> {
        while !data.is_empty() {
            match stream.try_write(data) {
                Ok(0) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "socket write zero",
                    ));
                }
                Ok(n) => data = &data[n..],
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    stream.writable().await?;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    async fn handle_tokio_tls_connection(
        stream: tokio::net::TcpStream,
        raw_fd: std::os::unix::io::RawFd,
        tls_cfg: Arc<ServerConfig>,
        ctx: ServerContext,
        pubsub: SharedPubSubHub,
        client_id: u64,
    ) -> std::io::Result<()> {
        use std::io::{Read, Write};
        let mut conn =
            ServerConnection::new(tls_cfg).map_err(|e| std::io::Error::other(e.to_string()))?;
        let mut fd_io = RawFdIo(raw_fd);

        // Complete TLS handshake
        while conn.is_handshaking() {
            if conn.wants_write() {
                let res =
                    stream.try_io(tokio::io::Interest::WRITABLE, || conn.write_tls(&mut fd_io));
                match res {
                    Ok(0) => return Ok(()),
                    Ok(_) => continue,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        stream.writable().await?;
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            if conn.wants_read() {
                let res =
                    stream.try_io(tokio::io::Interest::READABLE, || conn.read_tls(&mut fd_io));
                match res {
                    Ok(0) => return Ok(()),
                    Ok(_) => {
                        conn.process_new_packets()
                            .map_err(|e| std::io::Error::other(e.to_string()))?;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        stream.readable().await?;
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        let core_idx = (client_id as usize) % ctx.core_ops.len().max(1);
        let mut conn_acl = ctx.acl.new_connection_state();
        let mut txn_state = TransactionState::new();
        let mut read_buf = vec![0u8; 65_536];
        let mut read_pos = 0usize;
        let mut write_buf: Vec<u8> = Vec::with_capacity(65_536);
        let mut plain_chunk = [0u8; 16_384];
        let (ps_tx, _ps_rx) = tokio::sync::mpsc::unbounded_channel();
        let mut active_subs = std::collections::HashSet::new();

        loop {
            while conn.wants_write() {
                match stream.try_io(tokio::io::Interest::WRITABLE, || conn.write_tls(&mut fd_io)) {
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        stream.writable().await?;
                    }
                    Err(e) => return Err(e),
                }
            }

            if read_pos == read_buf.len() {
                if read_buf.len() >= ctx.config.max_frame_bytes {
                    break;
                }
                let next_cap = (read_buf.len() * 2).min(ctx.config.max_frame_bytes);
                read_buf.resize(next_cap, 0);
            }

            // Read TLS bytes from socket
            let tls_n = loop {
                match stream.try_io(tokio::io::Interest::READABLE, || conn.read_tls(&mut fd_io)) {
                    Ok(n) => break n,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        stream.readable().await?;
                    }
                    Err(e) => return Err(e),
                }
            };
            if tls_n == 0 {
                break;
            }
            conn.process_new_packets()
                .map_err(|e| std::io::Error::other(e.to_string()))?;

            loop {
                match conn.reader().read(&mut plain_chunk) {
                    Ok(0) => break,
                    Ok(n) => {
                        if read_pos + n > read_buf.len() {
                            if read_pos + n > ctx.config.max_frame_bytes {
                                pubsub.unsubscribe_all(client_id, &mut active_subs);
                                return Ok(());
                            }
                            read_buf.resize((read_pos + n).next_power_of_two(), 0);
                        }
                        read_buf[read_pos..read_pos + n].copy_from_slice(&plain_chunk[..n]);
                        read_pos += n;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(_) => break,
                }
            }

            if read_pos == 0 {
                continue;
            }

            let t0 = std::time::Instant::now();
            write_buf.clear();
            let mut pipeline = parser::parse_pipeline(&read_buf[..read_pos]);
            let mut cmds = 0u64;
            let mut quit = false;
            for res in pipeline.by_ref() {
                match res {
                    Ok(frame) => {
                        cmds += 1;
                        match execute_sync_shared(
                            &frame,
                            &ctx.cache,
                            &ctx.aof,
                            &ctx.acl,
                            &mut conn_acl,
                            &mut txn_state,
                            Some(&ctx),
                            &mut write_buf,
                        ) {
                            SyncExecOutcome::Continue => {}
                            SyncExecOutcome::Quit => {
                                quit = true;
                                break;
                            }
                            SyncExecOutcome::FallbackAsync => {
                                let mut a = frame.clone().args();
                                if let Some(cmd) = a.next() {
                                    if cmd.eq_ignore_ascii_case(b"SUBSCRIBE") {
                                        for ch in a {
                                            let cnt = pubsub.subscribe(
                                                ch,
                                                client_id,
                                                &ps_tx,
                                                &mut active_subs,
                                            );
                                            write_buf
                                                .extend_from_slice(b"*3\r\n$9\r\nsubscribe\r\n");
                                            write_bulk_out(&mut write_buf, ch);
                                            write_int_out(&mut write_buf, cnt as i64);
                                        }
                                    } else if cmd.eq_ignore_ascii_case(b"UNSUBSCRIBE") {
                                        let chs: Vec<&[u8]> = a.collect();
                                        for ch in chs {
                                            let rem =
                                                pubsub.unsubscribe(ch, client_id, &mut active_subs);
                                            write_buf
                                                .extend_from_slice(b"*3\r\n$11\r\nunsubscribe\r\n");
                                            write_bulk_out(&mut write_buf, ch);
                                            write_int_out(&mut write_buf, rem as i64);
                                        }
                                    } else if cmd.eq_ignore_ascii_case(b"PUBLISH") {
                                        if let (Some(ch), Some(msg)) = (a.next(), a.next()) {
                                            let d = pubsub.publish(ch, msg);
                                            write_int_out(&mut write_buf, d as i64);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(parser::ParseError::Incomplete) => break,
                    Err(_) => {
                        write_buf.extend_from_slice(b"-ERR Protocol error\r\n");
                        quit = true;
                        break;
                    }
                }
            }
            let consumed = pipeline.consumed();
            if consumed < read_pos {
                read_buf.copy_within(consumed..read_pos, 0);
                read_pos -= consumed;
            } else {
                read_pos = 0;
            }

            if !write_buf.is_empty() {
                GLOBAL_NET_TX_BYTES
                    .fetch_add(write_buf.len() as u64, std::sync::atomic::Ordering::Relaxed);
                conn.writer().write_all(&write_buf)?;
                while conn.wants_write() {
                    match stream
                        .try_io(tokio::io::Interest::WRITABLE, || conn.write_tls(&mut fd_io))
                    {
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            stream.writable().await?;
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            if cmds > 0 {
                GLOBAL_TOTAL_OPS.fetch_add(cmds, std::sync::atomic::Ordering::Relaxed);
                if let Some(c) = ctx.core_ops.get(core_idx) {
                    c.0.fetch_add(cmds, std::sync::atomic::Ordering::Relaxed);
                }
                ctx.latency
                    .record_micros((t0.elapsed().as_micros().max(1) as u64 / cmds).max(1));
            }
            if quit {
                break;
            }
        }
        pubsub.unsubscribe_all(client_id, &mut active_subs);
        Ok(())
    }

    async fn handle_tokio_connection(
        stream: tokio::net::TcpStream,
        ctx: ServerContext,
        pubsub: SharedPubSubHub,
        client_id: u64,
    ) -> std::io::Result<()> {
        let prev_conns = GLOBAL_ACTIVE_CONNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        struct ConnGuard;
        impl Drop for ConnGuard {
            fn drop(&mut self) {
                GLOBAL_ACTIVE_CONNS.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let _conn_guard = ConnGuard;

        if prev_conns >= ctx.config.max_connections {
            let _ = flush_tokio_plain(&stream, b"-ERR max number of clients reached\r\n").await;
            return Ok(());
        }

        let peer_ip = stream
            .peer_addr()
            .map(|a| a.ip().to_string())
            .unwrap_or_else(|_| "127.0.0.1".to_string());

        let _ = stream.set_nodelay(true);
        let raw_fd = {
            use std::os::unix::io::AsRawFd;
            stream.as_raw_fd()
        };
        unsafe {
            let opt: libc::c_int = 1;
            libc::setsockopt(
                raw_fd,
                libc::IPPROTO_TCP,
                libc::TCP_QUICKACK,
                &opt as *const _ as *const libc::c_void,
                std::mem::size_of_val(&opt) as libc::socklen_t,
            );
        }

        if let Some(tls_cfg) = ctx.config.tls_config.clone() {
            return handle_tokio_tls_connection(stream, raw_fd, tls_cfg, ctx, pubsub, client_id)
                .await;
        }

        let core_idx = (client_id as usize) % ctx.core_ops.len().max(1);
        let mut conn_acl = ctx.acl.new_connection_state();
        let mut txn_state = TransactionState::new();
        let mut read_buf = vec![0u8; 65_536];
        let mut read_pos = 0usize;
        let mut write_buf: Vec<u8> = Vec::with_capacity(65_536);
        let mut pending_global_ops: u64 = 0;
        let mut pending_core_ops: u64 = 0;
        let mut batch_seq: u64 = 0;

        let (ps_tx, mut ps_rx) = tokio::sync::mpsc::unbounded_channel::<(Vec<u8>, Vec<u8>)>();
        let mut active_subs = std::collections::HashSet::new();
        let (repl_tx, mut repl_rx) = tokio::sync::mpsc::unbounded_channel::<Arc<[u8]>>();
        let mut is_replica_conn = false;

        loop {
            if read_pos == read_buf.len() {
                if read_buf.len() >= ctx.config.max_frame_bytes {
                    let _ = flush_tokio_plain(
                        &stream,
                        b"-ERR Protocol error: request exceeds max frame limit\r\n",
                    )
                    .await;
                    break;
                }
                let next_cap = (read_buf.len() * 2).min(ctx.config.max_frame_bytes);
                read_buf.resize(next_cap, 0);
            }

            let bytes_read = if !active_subs.is_empty() || is_replica_conn {
                tokio::select! {
                    msg = ps_rx.recv(), if !active_subs.is_empty() => {
                        if let Some((ch, pl)) = msg {
                            write_buf.clear();
                            write_buf.extend_from_slice(b"*3\r\n$7\r\nmessage\r\n");
                            write_bulk_out(&mut write_buf, &ch);
                            write_bulk_out(&mut write_buf, &pl);
                            GLOBAL_NET_TX_BYTES.fetch_add(write_buf.len() as u64, std::sync::atomic::Ordering::Relaxed);
                            if flush_tokio_plain(&stream, &write_buf).await.is_err() {
                                break;
                            }
                        }
                        continue;
                    }
                    chunk = repl_rx.recv(), if is_replica_conn => {
                        if let Some(data) = chunk {
                            GLOBAL_NET_TX_BYTES.fetch_add(data.len() as u64, std::sync::atomic::Ordering::Relaxed);
                            if flush_tokio_plain(&stream, &data).await.is_err() {
                                break;
                            }
                        }
                        continue;
                    }
                    r = stream.readable() => {
                        if r.is_err() {
                            break;
                        }
                        match stream.try_read(&mut read_buf[read_pos..]) {
                            Ok(0) => break,
                            Ok(n) => n,
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                            Err(_) => break,
                        }
                    }
                }
            } else {
                match stream.try_read(&mut read_buf[read_pos..]) {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        if stream.readable().await.is_err() {
                            break;
                        }
                        match stream.try_read(&mut read_buf[read_pos..]) {
                            Ok(0) => break,
                            Ok(n) => n,
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                            Err(_) => break,
                        }
                    }
                    Err(_) => break,
                }
            };

            GLOBAL_NET_RX_BYTES.fetch_add(bytes_read as u64, std::sync::atomic::Ordering::Relaxed);
            read_pos += bytes_read;
            batch_seq = batch_seq.wrapping_add(1);
            let batch_start = if (batch_seq & 15) == 1 {
                Some(std::time::Instant::now())
            } else {
                None
            };
            write_buf.clear();

            let mut pipeline = parser::parse_pipeline(&read_buf[..read_pos]);
            let mut commands_in_batch = 0u64;
            let mut should_quit = false;
            let mut protocol_error = false;

            for res in pipeline.by_ref() {
                match res {
                    Ok(frame) => {
                        commands_in_batch += 1;
                        match execute_sync_shared(
                            &frame,
                            &ctx.cache,
                            &ctx.aof,
                            &ctx.acl,
                            &mut conn_acl,
                            &mut txn_state,
                            Some(&ctx),
                            &mut write_buf,
                        ) {
                            SyncExecOutcome::Continue => {}
                            SyncExecOutcome::Quit => {
                                should_quit = true;
                                break;
                            }
                            SyncExecOutcome::FallbackAsync => {
                                let mut a = frame.clone().args();
                                if let Some(cmd) = a.next() {
                                    if cmd.eq_ignore_ascii_case(b"SUBSCRIBE") {
                                        for ch in a {
                                            let cnt = pubsub.subscribe(
                                                ch,
                                                client_id,
                                                &ps_tx,
                                                &mut active_subs,
                                            );
                                            write_buf
                                                .extend_from_slice(b"*3\r\n$9\r\nsubscribe\r\n");
                                            write_bulk_out(&mut write_buf, ch);
                                            write_int_out(&mut write_buf, cnt as i64);
                                        }
                                    } else if cmd.eq_ignore_ascii_case(b"UNSUBSCRIBE") {
                                        let chs: Vec<&[u8]> = a.collect();
                                        for ch in chs {
                                            let rem =
                                                pubsub.unsubscribe(ch, client_id, &mut active_subs);
                                            write_buf
                                                .extend_from_slice(b"*3\r\n$11\r\nunsubscribe\r\n");
                                            write_bulk_out(&mut write_buf, ch);
                                            write_int_out(&mut write_buf, rem as i64);
                                        }
                                    } else if cmd.eq_ignore_ascii_case(b"PUBLISH") {
                                        if let (Some(ch), Some(msg)) = (a.next(), a.next()) {
                                            let d = pubsub.publish(ch, msg);
                                            write_int_out(&mut write_buf, d as i64);
                                        } else {
                                            write_buf.extend_from_slice(
                                                b"-ERR wrong number of arguments for 'publish' command\r\n",
                                            );
                                        }
                                    } else if cmd.eq_ignore_ascii_case(b"REPLCONF") {
                                        if !is_replica_conn {
                                            is_replica_conn = true;
                                            ctx.repl_hub.register_replica(
                                                client_id,
                                                peer_ip.clone(),
                                                repl_tx.clone(),
                                            );
                                        }
                                        let sub = a.next().unwrap_or(b"");
                                        if sub.eq_ignore_ascii_case(b"listening-port") {
                                            if let Some(p) = a.next().and_then(parse_i64_slice) {
                                                ctx.repl_hub.set_replica_listening_port(
                                                    client_id, p as u16,
                                                );
                                            }
                                            write_buf.extend_from_slice(RESP_OK);
                                        } else if sub.eq_ignore_ascii_case(b"capa") {
                                            ctx.repl_hub.set_replica_psync2(client_id);
                                            write_buf.extend_from_slice(RESP_OK);
                                        } else if sub.eq_ignore_ascii_case(b"ACK") {
                                            if let Some(off) = a.next().and_then(parse_i64_slice) {
                                                ctx.repl_hub.update_replica_ack(client_id, off);
                                            }
                                        } else if sub.eq_ignore_ascii_case(b"GETACK") {
                                            let off_s =
                                                ctx.repl_hub.master_repl_offset().to_string();
                                            write_buf.extend_from_slice(
                                                b"*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n",
                                            );
                                            write_bulk_out(&mut write_buf, off_s.as_bytes());
                                        } else {
                                            write_buf.extend_from_slice(RESP_OK);
                                        }
                                    } else if cmd.eq_ignore_ascii_case(b"PSYNC")
                                        || cmd.eq_ignore_ascii_case(b"SYNC")
                                    {
                                        if !is_replica_conn {
                                            is_replica_conn = true;
                                            ctx.repl_hub.register_replica(
                                                client_id,
                                                peer_ip.clone(),
                                                repl_tx.clone(),
                                            );
                                        }
                                        let res = if cmd.eq_ignore_ascii_case(b"PSYNC") {
                                            let rid = a.next().unwrap_or(b"?");
                                            let off =
                                                a.next().and_then(parse_i64_slice).unwrap_or(-1);
                                            ctx.repl_hub.handle_psync(
                                                client_id,
                                                rid,
                                                off,
                                                &ctx.cache,
                                                Some(&ctx.vector_engine),
                                            )
                                        } else {
                                            ctx.repl_hub.handle_sync(
                                                client_id,
                                                &ctx.cache,
                                                Some(&ctx.vector_engine),
                                            )
                                        };
                                        match res {
                                            PsyncResult::Continue {
                                                replid,
                                                backlog_bytes,
                                            } => {
                                                write_buf.extend_from_slice(
                                                    format!("+CONTINUE {replid}\r\n").as_bytes(),
                                                );
                                                if !backlog_bytes.is_empty() {
                                                    write_buf.extend_from_slice(&backlog_bytes);
                                                }
                                            }
                                            PsyncResult::FullResync {
                                                replid,
                                                offset,
                                                snapshot_payload,
                                            } => {
                                                write_buf.extend_from_slice(
                                                    format!("+FULLRESYNC {replid} {offset}\r\n")
                                                        .as_bytes(),
                                                );
                                                write_bulk_out(&mut write_buf, &snapshot_payload);
                                            }
                                        }
                                    } else {
                                        write_buf.extend_from_slice(
                                            b"-ERR command not available on epoll engine\r\n",
                                        );
                                    }
                                }
                            }
                        }
                    }
                    Err(parser::ParseError::Incomplete) => break,
                    Err(_) => {
                        write_buf.extend_from_slice(b"-ERR Protocol error: invalid RESP frame\r\n");
                        protocol_error = true;
                        break;
                    }
                }
            }

            let consumed = pipeline.consumed();
            if consumed < read_pos {
                read_buf.copy_within(consumed..read_pos, 0);
                read_pos -= consumed;
            } else {
                read_pos = 0;
            }

            if !write_buf.is_empty() {
                GLOBAL_NET_TX_BYTES
                    .fetch_add(write_buf.len() as u64, std::sync::atomic::Ordering::Relaxed);
                if flush_tokio_plain(&stream, &write_buf).await.is_err() {
                    break;
                }
            }

            if commands_in_batch > 0 {
                pending_core_ops += commands_in_batch;
                pending_global_ops += commands_in_batch;
                if pending_core_ops >= 8 {
                    if let Some(counter) = ctx.core_ops.get(core_idx) {
                        counter
                            .0
                            .fetch_add(pending_core_ops, std::sync::atomic::Ordering::Relaxed);
                    }
                    pending_core_ops = 0;
                }
                if pending_global_ops >= 64 {
                    GLOBAL_TOTAL_OPS
                        .fetch_add(pending_global_ops, std::sync::atomic::Ordering::Relaxed);
                    pending_global_ops = 0;
                }
                if let Some(t0) = batch_start {
                    let per_cmd_us =
                        (t0.elapsed().as_micros().max(1) as u64 / commands_in_batch).max(1);
                    ctx.latency.record_micros(per_cmd_us);
                }
            }

            if should_quit || protocol_error {
                break;
            }
        }

        if pending_core_ops > 0 {
            if let Some(counter) = ctx.core_ops.get(core_idx) {
                counter
                    .0
                    .fetch_add(pending_core_ops, std::sync::atomic::Ordering::Relaxed);
            }
        }
        if pending_global_ops > 0 {
            GLOBAL_TOTAL_OPS.fetch_add(pending_global_ops, std::sync::atomic::Ordering::Relaxed);
        }
        pubsub.unsubscribe_all(client_id, &mut active_subs);
        if is_replica_conn {
            ctx.repl_hub.unregister_replica(client_id);
        }
        Ok(())
    }

    /// Launches the multi-threaded `epoll` TCP server backed by `SharedCache` + `SharedAofEngine`.
    pub fn run_epoll_server_with_context(
        ctx: ServerContext,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let nr_cpus = std::env::var("VELDIS_SHARDS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1)
            });

        println!(
            "Initializing Veldis server (epoll) on {} across {nr_cpus} worker threads (TLS={}, AOF={:?})...",
            ctx.config.bind_addr,
            ctx.config.tls_config.is_some(),
            ctx.config.aof_sync_mode
        );

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(nr_cpus)
            .enable_all()
            .build()?;

        rt.block_on(async move {
            let pubsub = SharedPubSubHub::default();

            crate::replication::spawn_replica_sync_loop(
                ctx.repl_hub.clone(),
                ctx.cache.clone(),
                Arc::new(ctx.aof.clone()),
                Arc::new(ctx.vector_engine.clone()),
            );

            let ttl_cache = ctx.cache.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(std::time::Duration::from_millis(500));
                loop {
                    ticker.tick().await;
                    let _ = ttl_cache.purge_expired();
                }
            });

            // Use per-worker SO_REUSEPORT acceptors on non-ephemeral ports for multi-core scaling
            let mut listeners: Vec<tokio::net::TcpListener> = Vec::new();
            if let Ok(sock_addr) = ctx.config.bind_addr.parse::<std::net::SocketAddr>() {
                if sock_addr.port() != 0 && nr_cpus > 1 {
                    let mut all_ok = true;
                    for _ in 0..nr_cpus {
                        let domain = if sock_addr.is_ipv4() {
                            socket2::Domain::IPV4
                        } else {
                            socket2::Domain::IPV6
                        };
                        if let Ok(sock) = socket2::Socket::new(
                            domain,
                            socket2::Type::STREAM,
                            Some(socket2::Protocol::TCP),
                        ) {
                            let _ = sock.set_reuse_address(true);
                            let _ = sock.set_reuse_port(true);
                            let _ = sock.set_nodelay(true);
                            if sock.set_nonblocking(true).is_ok()
                                && sock.bind(&sock_addr.into()).is_ok()
                                && sock.listen(4096).is_ok()
                            {
                                let std_listener: std::net::TcpListener = sock.into();
                                if let Ok(tl) = tokio::net::TcpListener::from_std(std_listener) {
                                    listeners.push(tl);
                                    continue;
                                }
                            }
                        }
                        all_ok = false;
                        break;
                    }
                    if !all_ok {
                        listeners.clear();
                    }
                }
            }

            if listeners.is_empty() {
                listeners.push(tokio::net::TcpListener::bind(&ctx.config.bind_addr).await?);
            }

            let next_client_id = Arc::new(std::sync::atomic::AtomicU64::new(1));
            let mut handles = Vec::with_capacity(listeners.len());
            for listener in listeners {
                let l_ctx = ctx.clone();
                let l_ps = pubsub.clone();
                let l_cid = next_client_id.clone();
                handles.push(tokio::spawn(async move {
                    loop {
                        match listener.accept().await {
                            Ok((stream, _)) => {
                                let cid = l_cid.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                let cctx = l_ctx.clone();
                                let cps = l_ps.clone();
                                tokio::spawn(async move {
                                    let _ = handle_tokio_connection(stream, cctx, cps, cid).await;
                                });
                            }
                            Err(e) => {
                                eprintln!("Accept error: {e}");
                                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                            }
                        }
                    }
                }));
            }
            for h in handles {
                let _ = h.await;
            }
            Ok(())
        })
    }

    /// Launches the full Thread-per-Core TCP server (`io_uring` or `epoll`, controlled via `VELDIS_IO_ENGINE`).
    pub fn run_server_with_context(ctx: ServerContext) -> Result<(), Box<dyn std::error::Error>> {
        let engine = ctx.config.io_engine.trim().to_ascii_lowercase();
        if engine == "io_uring" || engine == "glommio" {
            run_io_uring_pool(ctx)
        } else {
            run_epoll_server_with_context(ctx)
        }
    }

    /// Launches the full TCP server across all available online CPU cores.
    pub fn run_server(bind_addr: &str) -> Result<(), Box<dyn std::error::Error>> {
        let config = ServerRuntimeConfig::from_env(bind_addr);
        let ctx = ServerContext::new(config)?;
        run_server_with_context(ctx)
    }
}

#[cfg(not(target_os = "linux"))]
pub use non_linux::*;

#[cfg(not(target_os = "linux"))]
mod non_linux {
    use super::*;

    pub fn run_server_with_context(ctx: ServerContext) -> Result<(), Box<dyn std::error::Error>> {
        run_server(&ctx.config.bind_addr)
    }

    pub fn run_server(bind_addr: &str) -> Result<(), Box<dyn std::error::Error>> {
        println!(
            "Veldis production network engine uses glommio (io_uring) and requires Linux (kernel >= 5.8). \
             Requested bind on: {bind_addr} with stack buffer: {STACK_BUFFER_SIZE} bytes."
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aof::{AlignedBuffer, DEFAULT_AOF_BUFFER_CAPACITY};
    use futures_lite::io::Cursor;

    #[test]
    fn test_network_constants() {
        assert_eq!(DEFAULT_PORT, 6379);
        assert_eq!(DEFAULT_BIND_ADDR, "127.0.0.1:6379");
        assert_eq!(STACK_BUFFER_SIZE, 16384);
        assert_eq!(OUTPUT_BUFFER_SIZE, 16384);
        assert_eq!(RESP_OK, b"+OK\r\n");
        assert_eq!(RESP_PONG, b"+PONG\r\n");
        assert_eq!(RESP_NULL, b"$-1\r\n");
    }

    #[test]
    fn test_write_numbers() {
        let mut buf = [0u8; 32];
        let len1 = write_usize_to_buf(0, &mut buf);
        assert_eq!(&buf[..len1], b"0");

        let len2 = write_usize_to_buf(42, &mut buf);
        assert_eq!(&buf[..len2], b"42");

        let len3 = write_i64_to_buf(-100, &mut buf);
        assert_eq!(&buf[..len3], b"-100");
    }

    #[test]
    fn test_format_bulk_string() {
        let mut buf = [0u8; 64];
        let len = format_bulk_string_to_slice(b"hello", &mut buf).expect("format bulk");
        assert_eq!(&buf[..len], b"$5\r\nhello\r\n");
    }

    #[test]
    fn test_format_integer() {
        let mut buf = [0u8; 32];
        let len = format_integer_to_slice(1, &mut buf);
        assert_eq!(&buf[..len], b":1\r\n");

        let len2 = format_integer_to_slice(0, &mut buf);
        assert_eq!(&buf[..len2], b":0\r\n");
    }

    #[test]
    fn test_50_pipelined_commands_batching() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();

            // Build a continuous buffer containing exactly 50 pipelined PING commands
            let mut input = Vec::with_capacity(50 * 6);
            for _ in 0..50 {
                input.extend_from_slice(b"PING\r\n");
            }

            let mut out = Cursor::new(Vec::new());
            let mut batch_writer = BatchWriter::new(&mut out);

            let mut pipeline = parser::parse_pipeline(&input);
            let mut count = 0;

            while let Some(Ok(frame)) = pipeline.next() {
                execute_command_batched(frame, &cache, &mut batch_writer)
                    .await
                    .expect("execute batched ping");
                count += 1;
            }

            assert_eq!(count, 50);
            assert_eq!(pipeline.consumed(), input.len());

            // Prior to flush_all, all 50 * 7 = 350 bytes reside in the batch buffer
            assert_eq!(batch_writer.pending_bytes(), 50 * 7);

            // Single batch flush commits all 50 responses simultaneously
            batch_writer.flush_all().await.expect("flush batch");
            assert_eq!(batch_writer.pending_bytes(), 0);

            let result = out.into_inner();
            let mut expected = Vec::with_capacity(50 * 7);
            for _ in 0..50 {
                expected.extend_from_slice(b"+PONG\r\n");
            }
            assert_eq!(result, expected);
        });
    }

    #[test]
    fn test_mixed_pipelined_commands_batching() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let input = b"SET alpha 100\r\nGET alpha\r\nDEL alpha\r\nGET alpha\r\n";

            let mut out = Cursor::new(Vec::new());
            let mut batch_writer = BatchWriter::new(&mut out);

            let mut pipeline = parser::parse_pipeline(input);
            while let Some(Ok(frame)) = pipeline.next() {
                execute_command_batched(frame, &cache, &mut batch_writer)
                    .await
                    .expect("execute command");
            }

            batch_writer.flush_all().await.expect("flush batch");
            assert_eq!(out.into_inner(), b"+OK\r\n$3\r\n100\r\n:1\r\n$-1\r\n");
        });
    }

    #[test]
    fn test_execute_set_with_ttl() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let mut out = Cursor::new(Vec::new());
            let mut batch_writer = BatchWriter::new(&mut out);

            let (frame, _) = parser::parse(b"SET temp val EX 60\r\n").expect("parse set ex");
            execute_command_batched(frame, &cache, &mut batch_writer)
                .await
                .expect("exec set ex");
            batch_writer.flush_all().await.expect("flush");

            assert_eq!(out.into_inner(), b"+OK\r\n");
            assert!(cache.ttl(b"temp").expect("ttl").is_some());
        });
    }

    #[test]
    fn test_batch_writer_pubsub_formatting() {
        futures_lite::future::block_on(async {
            let mut out = Cursor::new(Vec::new());
            let mut writer = BatchWriter::new(&mut out);

            writer.write_pubsub_subscribe(b"sports", 1).await.unwrap();
            writer
                .write_pubsub_unsubscribe(Some(b"sports"), 0)
                .await
                .unwrap();
            writer
                .write_pubsub_message(b"sports", b"goal!")
                .await
                .unwrap();
            writer.flush_all().await.unwrap();

            let bytes = out.into_inner();
            let expected = b"*3\r\n$9\r\nsubscribe\r\n$6\r\nsports\r\n:1\r\n\
                             *3\r\n$11\r\nunsubscribe\r\n$6\r\nsports\r\n:0\r\n\
                             *3\r\n$7\r\nmessage\r\n$6\r\nsports\r\n$5\r\ngoal!\r\n";
            assert_eq!(bytes, expected);
        });
    }

    #[test]
    fn test_pubsub_subscribe_and_publish_execution() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let hub = PubSubHub::new();
            let (tx1, mut rx1) = pubsub::local_channel(16);

            // Client 1: SUBSCRIBE channel_a channel_b
            let mut out1 = Cursor::new(Vec::new());
            let mut writer1 = BatchWriter::new(&mut out1);
            let (f1, _) = parser::parse(b"SUBSCRIBE channel_a channel_b\r\n").unwrap();
            execute_command_full(f1, &cache, &hub, 100, &tx1, &mut writer1)
                .await
                .unwrap();
            writer1.flush_all().await.unwrap();

            let expected_sub = b"*3\r\n$9\r\nsubscribe\r\n$9\r\nchannel_a\r\n:1\r\n\
                                 *3\r\n$9\r\nsubscribe\r\n$9\r\nchannel_b\r\n:2\r\n";
            assert_eq!(out1.into_inner(), expected_sub);

            // Client 2: PUBLISH channel_a "hello world"
            let (tx2, _rx2) = pubsub::local_channel(16);
            let mut out2 = Cursor::new(Vec::new());
            let mut writer2 = BatchWriter::new(&mut out2);
            let (f2, _) = parser::parse(b"PUBLISH channel_a hello_world\r\n").unwrap();
            execute_command_full(f2, &cache, &hub, 200, &tx2, &mut writer2)
                .await
                .unwrap();
            writer2.flush_all().await.unwrap();

            // Client 2 receives integer response: 1 subscriber reached
            assert_eq!(out2.into_inner(), b":1\r\n");

            // Client 1 receives pubsub message via rx1
            let msg = rx1.try_recv().expect("client 1 must receive message");
            assert_eq!(msg.channel.as_ref(), b"channel_a");
            assert_eq!(msg.payload.as_ref(), b"hello_world");
        });
    }

    #[test]
    fn test_pubsub_unsubscribe_execution() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let hub = PubSubHub::new();
            let (tx, _rx) = pubsub::local_channel(16);

            let mut out = Cursor::new(Vec::new());
            let mut writer = BatchWriter::new(&mut out);

            // SUBSCRIBE
            let (f1, _) = parser::parse(b"SUBSCRIBE ch1\r\n").unwrap();
            execute_command_full(f1, &cache, &hub, 1, &tx, &mut writer)
                .await
                .unwrap();

            // UNSUBSCRIBE ch1
            let (f2, _) = parser::parse(b"UNSUBSCRIBE ch1\r\n").unwrap();
            execute_command_full(f2, &cache, &hub, 1, &tx, &mut writer)
                .await
                .unwrap();
            writer.flush_all().await.unwrap();

            let expected = b"*3\r\n$9\r\nsubscribe\r\n$3\r\nch1\r\n:1\r\n\
                             *3\r\n$11\r\nunsubscribe\r\n$3\r\nch1\r\n:0\r\n";
            assert_eq!(out.into_inner(), expected);
            assert_eq!(hub.subscribers_count(b"ch1"), 0);
        });
    }

    #[test]
    fn test_execute_command_with_aof_staging() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let hub = PubSubHub::new();
            let aof = AofEngine::new("test_net_aof.aof", aof::AofSyncMode::No);
            let (tx, _rx) = pubsub::local_channel(16);

            let mut out = Cursor::new(Vec::new());
            let mut writer = BatchWriter::new(&mut out);

            // Execute SET
            let (f1, _) = parser::parse(b"SET persistent_key val123\r\n").unwrap();
            execute_command_with_aof(f1, &cache, &hub, &aof, 1, &tx, &mut writer)
                .await
                .unwrap();
            writer.flush_all().await.unwrap();

            assert_eq!(out.into_inner(), b"+OK\r\n");
            assert_eq!(cache.get(b"persistent_key"), Some(b"val123".to_vec()));
            assert_eq!(aof.pending_records(), 1);

            // Drain into aligned buffer
            let mut buf = AlignedBuffer::new(DEFAULT_AOF_BUFFER_CAPACITY);
            let count = aof.drain_to_aligned_buffer(&mut buf);
            assert_eq!(count, 1);
            assert_eq!(
                buf.len(),
                b"*3\r\n$3\r\nSET\r\n$14\r\npersistent_key\r\n$6\r\nval123\r\n".len()
            );
        });
    }

    #[test]
    fn test_replication_psync_fullresync_and_continue() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            cache.set(b"init_key", b"init_val");
            let pubsub_hub = PubSubHub::new();
            let aof = AofEngine::new("test_repl.aof", aof::AofSyncMode::No);
            let repl_hub = ReplicationHub::new(1024);
            let acl_engine = AclEngine::new();
            let mut conn_acl = ConnectionAcl::default();
            let mut txn_state = TransactionState::new();
            let (tx, _rx) = pubsub::local_channel(16);
            let (repl_tx, mut repl_rx) = replication::replica_channel(16);
            let client_id = 99;

            let mut out = Cursor::new(Vec::new());
            let mut writer = BatchWriter::new(&mut out);

            // 1. Replica sends PSYNC ? -1 -> must trigger FULLRESYNC
            let (f1, _) = parser::parse(b"PSYNC ? -1\r\n").unwrap();
            execute_command_with_repl(
                f1,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut writer,
            )
            .await
            .unwrap();
            writer.flush_all().await.unwrap();

            let resp1 = String::from_utf8_lossy(&out.into_inner()).into_owned();
            assert!(resp1.contains("+FULLRESYNC"));
            assert!(resp1.contains("init_key"));
            assert!(resp1.contains("init_val"));

            // Replica is now online
            assert!(repl_hub.is_replica(client_id));

            // 2. Execute a mutating SET command on Master
            let mut out2 = Cursor::new(Vec::new());
            let mut writer2 = BatchWriter::new(&mut out2);
            let (f2, _) = parser::parse(b"SET live_user bob\r\n").unwrap();
            execute_command_with_repl(
                f2,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut writer2,
            )
            .await
            .unwrap();
            writer2.flush_all().await.unwrap();
            assert_eq!(out2.into_inner(), b"+OK\r\n");

            // Verify replica channel received the live broadcast chunk
            let chunk = repl_rx.try_recv().expect("replica received live stream");
            assert_eq!(
                chunk.as_ref(),
                b"*3\r\n$3\r\nSET\r\n$9\r\nlive_user\r\n$3\r\nbob\r\n"
            );

            // 3. New replica connects and requests Partial Resync at offset 0
            let (repl_tx2, _repl_rx2) = replication::replica_channel(16);
            let client_id2 = 101;
            let mut conn_acl2 = ConnectionAcl::default();
            let mut txn_state2 = TransactionState::new();
            let mut out3 = Cursor::new(Vec::new());
            let mut writer3 = BatchWriter::new(&mut out3);

            let replid = repl_hub.master_replid_str();
            let psync_cmd = format!("PSYNC {} 0\r\n", replid);
            let (f3, _) = parser::parse(psync_cmd.as_bytes()).unwrap();
            execute_command_with_repl(
                f3,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl2,
                &mut txn_state2,
                client_id2,
                &tx,
                &repl_tx2,
                &mut writer3,
            )
            .await
            .unwrap();
            writer3.flush_all().await.unwrap();

            let resp3 = String::from_utf8_lossy(&out3.into_inner()).into_owned();
            assert!(resp3.contains("+CONTINUE"));
            assert!(resp3.contains("live_user"));
        });
    }

    #[test]
    fn test_replication_replconf_and_role() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let pubsub_hub = PubSubHub::new();
            let aof = AofEngine::new("test_replconf.aof", aof::AofSyncMode::No);
            let repl_hub = ReplicationHub::new(1024);
            let acl_engine = AclEngine::new();
            let mut conn_acl = ConnectionAcl::default();
            let mut txn_state = TransactionState::new();
            let (tx, _rx) = pubsub::local_channel(16);
            let (repl_tx, _repl_rx) = replication::replica_channel(16);
            let client_id = 77;

            let mut out = Cursor::new(Vec::new());
            let mut writer = BatchWriter::new(&mut out);

            // REPLCONF listening-port 6388
            let (f1, _) = parser::parse(b"REPLCONF listening-port 6388\r\n").unwrap();
            execute_command_with_repl(
                f1,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut writer,
            )
            .await
            .unwrap();

            // REPLCONF capa psync2
            let (f2, _) = parser::parse(b"REPLCONF capa psync2\r\n").unwrap();
            execute_command_with_repl(
                f2,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut writer,
            )
            .await
            .unwrap();

            // REPLCONF ACK 1234
            let (f3, _) = parser::parse(b"REPLCONF ACK 1234\r\n").unwrap();
            execute_command_with_repl(
                f3,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut writer,
            )
            .await
            .unwrap();

            // ROLE command
            let (f4, _) = parser::parse(b"ROLE\r\n").unwrap();
            execute_command_with_repl(
                f4,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut writer,
            )
            .await
            .unwrap();

            // INFO replication
            let (f5, _) = parser::parse(b"INFO replication\r\n").unwrap();
            execute_command_with_repl(
                f5,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut writer,
            )
            .await
            .unwrap();

            writer.flush_all().await.unwrap();

            let out_str = String::from_utf8_lossy(&out.into_inner()).into_owned();
            assert!(out_str.contains("+OK\r\n"));
            assert!(out_str.contains("master"));
            assert!(out_str.contains("6388"));
            assert!(out_str.contains("role:master"));
            assert!(out_str.contains("connected_slaves:1"));
        });
    }

    #[test]
    fn test_acl_authentication_and_authorization_flow() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let pubsub_hub = PubSubHub::new();
            let aof = AofEngine::new("test_acl.aof", aof::AofSyncMode::No);
            let repl_hub = ReplicationHub::new(1024);
            let acl_engine = AclEngine::with_test_roles();
            let mut txn_state = TransactionState::new();
            let (tx, _rx) = pubsub::local_channel(16);
            let (repl_tx, _repl_rx) = replication::replica_channel(16);
            let client_id = 1;

            // Start with unauthenticated connection
            let mut conn_acl = ConnectionAcl::unauthenticated();

            // 1. Attempt GET without auth -> must fail with -NOAUTH
            let mut out1 = Cursor::new(Vec::new());
            let mut w1 = BatchWriter::new(&mut out1);
            let (f1, _) = parser::parse(b"GET account:123\r\n").unwrap();
            execute_command_with_repl(
                f1,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w1,
            )
            .await
            .unwrap();
            w1.flush_all().await.unwrap();
            assert_eq!(out1.into_inner(), b"-NOAUTH Authentication required.\r\n");

            // 2. PING is a CAT_CONNECTION command -> must succeed even before auth
            let mut out2 = Cursor::new(Vec::new());
            let mut w2 = BatchWriter::new(&mut out2);
            let (f2, _) = parser::parse(b"PING\r\n").unwrap();
            execute_command_with_repl(
                f2,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w2,
            )
            .await
            .unwrap();
            w2.flush_all().await.unwrap();
            assert_eq!(out2.into_inner(), b"+PONG\r\n");

            // 3. Authenticate with bad password -> -WRONGPASS
            let mut out3 = Cursor::new(Vec::new());
            let mut w3 = BatchWriter::new(&mut out3);
            let (f3, _) = parser::parse(b"AUTH fintech_auditor wrong_password\r\n").unwrap();
            execute_command_with_repl(
                f3,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w3,
            )
            .await
            .unwrap();
            w3.flush_all().await.unwrap();
            assert!(out3.into_inner().starts_with(b"-WRONGPASS"));

            // 4. Authenticate as fintech_auditor (read-only) -> +OK
            let mut out4 = Cursor::new(Vec::new());
            let mut w4 = BatchWriter::new(&mut out4);
            let (f4, _) = parser::parse(b"AUTH fintech_auditor TestAuditor#2026\r\n").unwrap();
            execute_command_with_repl(
                f4,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w4,
            )
            .await
            .unwrap();
            w4.flush_all().await.unwrap();
            assert_eq!(out4.into_inner(), b"+OK\r\n");
            assert_eq!(conn_acl.username, "fintech_auditor");

            // 5. Check WHOAMI
            let mut out5 = Cursor::new(Vec::new());
            let mut w5 = BatchWriter::new(&mut out5);
            let (f5, _) = parser::parse(b"ACL WHOAMI\r\n").unwrap();
            execute_command_with_repl(
                f5,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w5,
            )
            .await
            .unwrap();
            w5.flush_all().await.unwrap();
            assert_eq!(out5.into_inner(), b"$15\r\nfintech_auditor\r\n");

            // 6. Auditor attempts SET (write) -> -NOPERM
            let mut out6 = Cursor::new(Vec::new());
            let mut w6 = BatchWriter::new(&mut out6);
            let (f6, _) = parser::parse(b"SET balance 1000000\r\n").unwrap();
            execute_command_with_repl(
                f6,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w6,
            )
            .await
            .unwrap();
            w6.flush_all().await.unwrap();
            assert_eq!(
                out6.into_inner(),
                b"-NOPERM this user has no permissions to run the command\r\n"
            );

            // 7. Authenticate as fintech_admin -> +OK
            let mut out7 = Cursor::new(Vec::new());
            let mut w7 = BatchWriter::new(&mut out7);
            let (f7, _) = parser::parse(b"AUTH fintech_admin TestAdmin#2026\r\n").unwrap();
            execute_command_with_repl(
                f7,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w7,
            )
            .await
            .unwrap();
            w7.flush_all().await.unwrap();
            assert_eq!(out7.into_inner(), b"+OK\r\n");

            // 8. Admin executes SET balance -> +OK
            let mut out8 = Cursor::new(Vec::new());
            let mut w8 = BatchWriter::new(&mut out8);
            let (f8, _) = parser::parse(b"SET balance 1000000\r\n").unwrap();
            execute_command_with_repl(
                f8,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w8,
            )
            .await
            .unwrap();
            w8.flush_all().await.unwrap();
            assert_eq!(out8.into_inner(), b"+OK\r\n");

            // 9. Admin creates a new custom role via ACL SETUSER
            let mut out9 = Cursor::new(Vec::new());
            let mut w9 = BatchWriter::new(&mut out9);
            let (f9, _) =
                parser::parse(b"ACL SETUSER risk_engine >SafeRisk#99 +@read +@write\r\n").unwrap();
            execute_command_with_repl(
                f9,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w9,
            )
            .await
            .unwrap();
            w9.flush_all().await.unwrap();
            assert_eq!(out9.into_inner(), b"+OK\r\n");

            // 10. Query ACL USERS -> contains risk_engine
            let mut out10 = Cursor::new(Vec::new());
            let mut w10 = BatchWriter::new(&mut out10);
            let (f10, _) = parser::parse(b"ACL USERS\r\n").unwrap();
            execute_command_with_repl(
                f10,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w10,
            )
            .await
            .unwrap();
            w10.flush_all().await.unwrap();
            let users_resp = String::from_utf8_lossy(&out10.into_inner()).into_owned();
            assert!(users_resp.contains("risk_engine"));

            // 11. Delete user via ACL DELUSER
            let mut out11 = Cursor::new(Vec::new());
            let mut w11 = BatchWriter::new(&mut out11);
            let (f11, _) = parser::parse(b"ACL DELUSER risk_engine\r\n").unwrap();
            execute_command_with_repl(
                f11,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w11,
            )
            .await
            .unwrap();
            w11.flush_all().await.unwrap();
            assert_eq!(out11.into_inner(), b":1\r\n");
        });
    }

    #[test]
    fn test_tls_configuration_and_stream_wrapper() {
        futures_lite::future::block_on(async {
            // Verify TLS config generation with Ring crypto and self-signed cert
            let tls_config = create_test_tls_config().expect("TLS config generation must succeed");
            assert!(tls_config.alpn_protocols.is_empty());

            // Verify StreamWrapper::Plain with in-memory AsyncRead/AsyncWrite Cursor
            let mut inner = Cursor::new(Vec::new());
            let mut plain_wrapper = StreamWrapper::Plain(&mut inner);

            plain_wrapper.write_all(b"+PONG\r\n").await.unwrap();
            plain_wrapper.flush().await.unwrap();

            assert_eq!(inner.into_inner(), b"+PONG\r\n");
        });
    }

    #[test]
    fn test_bitmaps_setbit_getbit_bitcount() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let pubsub_hub = PubSubHub::new();
            let aof = AofEngine::new("test_bitmap.aof", aof::AofSyncMode::No);
            let repl_hub = ReplicationHub::new(1024);
            let acl_engine = AclEngine::new();
            let mut conn_acl = ConnectionAcl::default();
            let mut txn_state = TransactionState::new();
            let (tx, _rx) = pubsub::local_channel(16);
            let (repl_tx, _repl_rx) = replication::replica_channel(16);

            // SETBIT flags 0 1 -> 0
            let mut out1 = Cursor::new(Vec::new());
            let mut w1 = BatchWriter::new(&mut out1);
            let (f1, _) = parser::parse(b"SETBIT flags 0 1\r\n").unwrap();
            execute_command_with_repl(
                f1,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w1,
            )
            .await
            .unwrap();
            w1.flush_all().await.unwrap();
            assert_eq!(out1.into_inner(), b":0\r\n");

            // GETBIT flags 0 -> 1
            let mut out2 = Cursor::new(Vec::new());
            let mut w2 = BatchWriter::new(&mut out2);
            let (f2, _) = parser::parse(b"GETBIT flags 0\r\n").unwrap();
            execute_command_with_repl(
                f2,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w2,
            )
            .await
            .unwrap();
            w2.flush_all().await.unwrap();
            assert_eq!(out2.into_inner(), b":1\r\n");

            // GETBIT flags 1 -> 0
            let mut out3 = Cursor::new(Vec::new());
            let mut w3 = BatchWriter::new(&mut out3);
            let (f3, _) = parser::parse(b"GETBIT flags 1\r\n").unwrap();
            execute_command_with_repl(
                f3,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w3,
            )
            .await
            .unwrap();
            w3.flush_all().await.unwrap();
            assert_eq!(out3.into_inner(), b":0\r\n");

            // SETBIT flags 7 1 -> 0, SETBIT flags 15 1 -> 0
            let (f4, _) = parser::parse(b"SETBIT flags 7 1\r\n").unwrap();
            let mut out4 = Cursor::new(Vec::new());
            let mut w4 = BatchWriter::new(&mut out4);
            execute_command_with_repl(
                f4,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w4,
            )
            .await
            .unwrap();
            w4.flush_all().await.unwrap();

            let (f5, _) = parser::parse(b"SETBIT flags 15 1\r\n").unwrap();
            let mut out5 = Cursor::new(Vec::new());
            let mut w5 = BatchWriter::new(&mut out5);
            execute_command_with_repl(
                f5,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w5,
            )
            .await
            .unwrap();
            w5.flush_all().await.unwrap();

            // BITCOUNT flags -> 3
            let mut out6 = Cursor::new(Vec::new());
            let mut w6 = BatchWriter::new(&mut out6);
            let (f6, _) = parser::parse(b"BITCOUNT flags\r\n").unwrap();
            execute_command_with_repl(
                f6,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w6,
            )
            .await
            .unwrap();
            w6.flush_all().await.unwrap();
            assert_eq!(out6.into_inner(), b":3\r\n");

            // Clear bit 0: SETBIT flags 0 0 -> returns previous value 1
            let mut out7 = Cursor::new(Vec::new());
            let mut w7 = BatchWriter::new(&mut out7);
            let (f7, _) = parser::parse(b"SETBIT flags 0 0\r\n").unwrap();
            execute_command_with_repl(
                f7,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w7,
            )
            .await
            .unwrap();
            w7.flush_all().await.unwrap();
            assert_eq!(out7.into_inner(), b":1\r\n");

            // BITCOUNT flags -> 2
            let mut out8 = Cursor::new(Vec::new());
            let mut w8 = BatchWriter::new(&mut out8);
            let (f8, _) = parser::parse(b"BITCOUNT flags\r\n").unwrap();
            execute_command_with_repl(
                f8,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w8,
            )
            .await
            .unwrap();
            w8.flush_all().await.unwrap();
            assert_eq!(out8.into_inner(), b":2\r\n");
        });
    }

    #[test]
    fn test_streams_xadd_xread_xlen_xrange() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let pubsub_hub = PubSubHub::new();
            let aof = AofEngine::new("test_stream.aof", aof::AofSyncMode::No);
            let repl_hub = ReplicationHub::new(1024);
            let acl_engine = AclEngine::new();
            let mut conn_acl = ConnectionAcl::default();
            let mut txn_state = TransactionState::new();
            let (tx, _rx) = pubsub::local_channel(16);
            let (repl_tx, _repl_rx) = replication::replica_channel(16);

            // 1. XADD events 1000-0 sensor temp
            let mut out1 = Cursor::new(Vec::new());
            let mut w1 = BatchWriter::new(&mut out1);
            let (f1, _) = parser::parse(b"XADD events 1000-0 sensor temp\r\n").unwrap();
            execute_command_with_repl(
                f1,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w1,
            )
            .await
            .unwrap();
            w1.flush_all().await.unwrap();
            assert_eq!(out1.into_inner(), b"$6\r\n1000-0\r\n");

            // 2. XADD events 1000-1 sensor humidity
            let mut out2 = Cursor::new(Vec::new());
            let mut w2 = BatchWriter::new(&mut out2);
            let (f2, _) = parser::parse(b"XADD events 1000-1 sensor humidity\r\n").unwrap();
            execute_command_with_repl(
                f2,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w2,
            )
            .await
            .unwrap();
            w2.flush_all().await.unwrap();
            assert_eq!(out2.into_inner(), b"$6\r\n1000-1\r\n");

            // 3. XLEN events -> 2
            let mut out3 = Cursor::new(Vec::new());
            let mut w3 = BatchWriter::new(&mut out3);
            let (f3, _) = parser::parse(b"XLEN events\r\n").unwrap();
            execute_command_with_repl(
                f3,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w3,
            )
            .await
            .unwrap();
            w3.flush_all().await.unwrap();
            assert_eq!(out3.into_inner(), b":2\r\n");

            // 4. Invalid smaller ID -> must return error
            let mut out4 = Cursor::new(Vec::new());
            let mut w4 = BatchWriter::new(&mut out4);
            let (f4, _) = parser::parse(b"XADD events 1000-0 sensor temp\r\n").unwrap();
            execute_command_with_repl(
                f4,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w4,
            )
            .await
            .unwrap();
            w4.flush_all().await.unwrap();
            let err_resp = String::from_utf8_lossy(&out4.into_inner()).into_owned();
            assert!(err_resp.contains("-ERR The ID specified in XADD is equal or smaller"));

            // 5. XREAD STREAMS events 0-0 -> reads both entries
            let mut out5 = Cursor::new(Vec::new());
            let mut w5 = BatchWriter::new(&mut out5);
            let (f5, _) = parser::parse(b"XREAD STREAMS events 0-0\r\n").unwrap();
            execute_command_with_repl(
                f5,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w5,
            )
            .await
            .unwrap();
            w5.flush_all().await.unwrap();
            let xread_resp = String::from_utf8_lossy(&out5.into_inner()).into_owned();
            assert!(xread_resp.contains("events"));
            assert!(xread_resp.contains("1000-0"));
            assert!(xread_resp.contains("1000-1"));

            // 6. XRANGE events - + -> returns entries
            let mut out6 = Cursor::new(Vec::new());
            let mut w6 = BatchWriter::new(&mut out6);
            let (f6, _) = parser::parse(b"XRANGE events - +\r\n").unwrap();
            execute_command_with_repl(
                f6,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                1,
                &tx,
                &repl_tx,
                &mut w6,
            )
            .await
            .unwrap();
            w6.flush_all().await.unwrap();
            let xrange_resp = String::from_utf8_lossy(&out6.into_inner()).into_owned();
            assert!(xrange_resp.contains("1000-0"));
            assert!(xrange_resp.contains("1000-1"));
        });
    }

    #[test]
    fn test_multi_exec_deterministic_transactions_with_hash_tagging() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let pubsub_hub = PubSubHub::new();
            let aof = AofEngine::new("test_txn.aof", aof::AofSyncMode::No);
            let repl_hub = ReplicationHub::new(1024);
            let acl_engine = AclEngine::new();
            let mut conn_acl = ConnectionAcl::default();
            let mut txn_state = TransactionState::new();
            let (tx, _rx) = pubsub::local_channel(16);
            let (repl_tx, _repl_rx) = replication::replica_channel(16);
            let client_id = 1;

            // Pipeline: MULTI, SET {user1}name Alice, GET {user1}name, SETBIT {user1}active 0 1, EXEC
            let pipeline_bytes = b"MULTI\r\nSET {user1}name Alice\r\nGET {user1}name\r\nSETBIT {user1}active 0 1\r\nEXEC\r\n";
            let mut out = Cursor::new(Vec::new());
            let mut writer = BatchWriter::new(&mut out);

            let pipeline = parser::parse_pipeline(pipeline_bytes);
            for res in pipeline {
                let frame = res.unwrap();
                execute_command_with_repl(
                    frame,
                    &cache,
                    &pubsub_hub,
                    &aof,
                    &repl_hub,
                    &acl_engine,
                    &mut conn_acl,
                    &mut txn_state,
                    client_id,
                    &tx,
                    &repl_tx,
                    &mut writer,
                )
                .await
                .unwrap();
            }
            writer.flush_all().await.unwrap();

            let resp = String::from_utf8_lossy(&out.into_inner()).into_owned();
            // Responses: +OK (MULTI), +QUEUED, +QUEUED, +QUEUED, *3\r\n+OK\r\n$5\r\nAlice\r\n:0\r\n (EXEC)
            assert!(resp.contains("+OK\r\n"));
            assert!(resp.contains("+QUEUED\r\n"));
            assert!(resp.contains("*3\r\n"));
            assert!(resp.contains("Alice"));
            assert_eq!(cache.get(b"{user1}name"), Some(b"Alice".to_vec()));
            assert_eq!(cache.getbit(b"{user1}active", 0), 1);
        });
    }

    #[test]
    fn test_multi_exec_cross_core_rejection_with_hash_tagging() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let pubsub_hub = PubSubHub::new();
            let aof = AofEngine::new("test_crossslot.aof", aof::AofSyncMode::No);
            let repl_hub = ReplicationHub::new(1024);
            let acl_engine = AclEngine::new();
            let mut conn_acl = ConnectionAcl::default();
            let mut txn_state = TransactionState::new();
            let (tx, _rx) = pubsub::local_channel(16);
            let (repl_tx, _repl_rx) = replication::replica_channel(16);
            let client_id = 1;

            // MULTI
            let mut out1 = Cursor::new(Vec::new());
            let mut w1 = BatchWriter::new(&mut out1);
            let (f1, _) = parser::parse(b"MULTI\r\n").unwrap();
            execute_command_with_repl(
                f1,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w1,
            )
            .await
            .unwrap();
            w1.flush_all().await.unwrap();
            assert_eq!(out1.into_inner(), b"+OK\r\n");

            // SET {user1}account 1000 -> Queued with tag user1
            let mut out2 = Cursor::new(Vec::new());
            let mut w2 = BatchWriter::new(&mut out2);
            let (f2, _) = parser::parse(b"SET {user1}account 1000\r\n").unwrap();
            execute_command_with_repl(
                f2,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w2,
            )
            .await
            .unwrap();
            w2.flush_all().await.unwrap();
            assert_eq!(out2.into_inner(), b"+QUEUED\r\n");

            // SET {user2}account 2000 -> Keys hash to different cores! MUST REJECT IMMEDIATELY
            let mut out3 = Cursor::new(Vec::new());
            let mut w3 = BatchWriter::new(&mut out3);
            let (f3, _) = parser::parse(b"SET {user2}account 2000\r\n").unwrap();
            execute_command_with_repl(
                f3,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w3,
            )
            .await
            .unwrap();
            w3.flush_all().await.unwrap();
            assert_eq!(
                out3.into_inner(),
                b"-CROSSSLOT Keys in MULTI block hash to different cores\r\n"
            );

            // EXEC -> Must abort with -EXECABORT
            let mut out4 = Cursor::new(Vec::new());
            let mut w4 = BatchWriter::new(&mut out4);
            let (f4, _) = parser::parse(b"EXEC\r\n").unwrap();
            execute_command_with_repl(
                f4,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w4,
            )
            .await
            .unwrap();
            w4.flush_all().await.unwrap();
            assert_eq!(
                out4.into_inner(),
                b"-EXECABORT Transaction discarded because of cross-slot keys\r\n"
            );

            // Verify neither key was modified
            assert_eq!(cache.get(b"{user1}account"), None);
            assert_eq!(cache.get(b"{user2}account"), None);
        });
    }

    #[test]
    fn test_multi_discard() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let pubsub_hub = PubSubHub::new();
            let aof = AofEngine::new("test_discard.aof", aof::AofSyncMode::No);
            let repl_hub = ReplicationHub::new(1024);
            let acl_engine = AclEngine::new();
            let mut conn_acl = ConnectionAcl::default();
            let mut txn_state = TransactionState::new();
            let (tx, _rx) = pubsub::local_channel(16);
            let (repl_tx, _repl_rx) = replication::replica_channel(16);
            let client_id = 1;

            // MULTI
            let mut out1 = Cursor::new(Vec::new());
            let mut w1 = BatchWriter::new(&mut out1);
            let (f1, _) = parser::parse(b"MULTI\r\n").unwrap();
            execute_command_with_repl(
                f1,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w1,
            )
            .await
            .unwrap();
            w1.flush_all().await.unwrap();
            assert_eq!(out1.into_inner(), b"+OK\r\n");

            // SET {u}k 123
            let mut out2 = Cursor::new(Vec::new());
            let mut w2 = BatchWriter::new(&mut out2);
            let (f2, _) = parser::parse(b"SET {u}k 123\r\n").unwrap();
            execute_command_with_repl(
                f2,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w2,
            )
            .await
            .unwrap();
            w2.flush_all().await.unwrap();
            assert_eq!(out2.into_inner(), b"+QUEUED\r\n");

            // DISCARD
            let mut out3 = Cursor::new(Vec::new());
            let mut w3 = BatchWriter::new(&mut out3);
            let (f3, _) = parser::parse(b"DISCARD\r\n").unwrap();
            execute_command_with_repl(
                f3,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w3,
            )
            .await
            .unwrap();
            w3.flush_all().await.unwrap();
            assert_eq!(out3.into_inner(), b"+OK\r\n");

            // State is back to normal
            assert!(!txn_state.in_multi);
            assert_eq!(cache.get(b"{u}k"), None);
        });
    }

    #[test]
    fn test_cluster_moved_redirection_and_local() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let pubsub_hub = PubSubHub::new();
            let aof = AofEngine::new("test_cluster_moved.aof", aof::AofSyncMode::No);
            let repl_hub = ReplicationHub::new(1024);
            let acl_engine = AclEngine::new();
            let mut conn_acl = ConnectionAcl::default();
            let mut txn_state = TransactionState::new();
            let (tx, _rx) = pubsub::local_channel(16);
            let (repl_tx, _repl_rx) = replication::replica_channel(16);
            let client_id = 1;

            crate::cluster::set_cluster_enabled(true);
            crate::cluster::with_topology_mut(|top| {
                top.my_port = 7000;
                top.add_slots(&(0..=5460).collect::<Vec<u16>>());
                let p_id = top.meet_peer("127.0.0.1", 7001, 17001);
                for s in 5461..=10922 {
                    top.set_slot_node(s, &p_id);
                }
            });

            let mut node1_key = Vec::new();
            let mut node2_key = Vec::new();
            for i in 0..1000 {
                let candidate = format!("key_{i}").into_bytes();
                let slot = crate::db::key_slot(&candidate);
                if slot <= 5460 && node1_key.is_empty() {
                    node1_key = candidate;
                } else if (5461..=10922).contains(&slot) && node2_key.is_empty() {
                    node2_key = candidate;
                }
                if !node1_key.is_empty() && !node2_key.is_empty() {
                    break;
                }
            }

            let slot2 = crate::db::key_slot(&node2_key);

            // 1. Query key on Node 2 -> MUST RETURN -MOVED <slot2> 127.0.0.1:7001\r\n
            let cmd2 = format!("GET {}\r\n", String::from_utf8_lossy(&node2_key));
            let mut out1 = Cursor::new(Vec::new());
            let mut w1 = BatchWriter::new(&mut out1);
            let (f1, _) = parser::parse(cmd2.as_bytes()).unwrap();
            execute_command_with_repl(
                f1,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w1,
            )
            .await
            .unwrap();
            w1.flush_all().await.unwrap();
            let resp1 = String::from_utf8_lossy(&out1.into_inner()).into_owned();
            assert_eq!(resp1, format!("-MOVED {slot2} 127.0.0.1:7001\r\n"));

            // 2. Query key on Node 1 -> MUST EXECUTE LOCALLY (returns nil for missing key)
            let cmd1 = format!("GET {}\r\n", String::from_utf8_lossy(&node1_key));
            let mut out2 = Cursor::new(Vec::new());
            let mut w2 = BatchWriter::new(&mut out2);
            let (f2, _) = parser::parse(cmd1.as_bytes()).unwrap();
            execute_command_with_repl(
                f2,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w2,
            )
            .await
            .unwrap();
            w2.flush_all().await.unwrap();
            assert_eq!(out2.into_inner(), b"$-1\r\n");

            crate::cluster::set_cluster_enabled(false);
        });
    }

    #[test]
    fn test_cluster_ask_and_asking_redirection() {
        futures_lite::future::block_on(async {
            let cache = LocalCache::new();
            let pubsub_hub = PubSubHub::new();
            let aof = AofEngine::new("test_cluster_ask.aof", aof::AofSyncMode::No);
            let repl_hub = ReplicationHub::new(1024);
            let acl_engine = AclEngine::new();
            let mut conn_acl = ConnectionAcl::default();
            let mut txn_state = TransactionState::new();
            let (tx, _rx) = pubsub::local_channel(16);
            let (repl_tx, _repl_rx) = replication::replica_channel(16);
            let client_id = 1;

            crate::cluster::set_cluster_enabled(true);
            let node2_id = crate::cluster::with_topology_mut(|top| {
                top.add_slots(&[300]);
                let p_id = top.meet_peer("127.0.0.1", 7001, 17001);
                top.set_slot_migrating(300, &p_id);
                p_id
            });

            let mut key300 = Vec::new();
            for i in 0..10000 {
                let candidate = format!("slot300_key_{i}").into_bytes();
                if crate::db::key_slot(&candidate) == 300 {
                    key300 = candidate;
                    break;
                }
            }
            assert!(!key300.is_empty());

            // 1. Key not present locally in migrating slot 300 -> MUST RETURN -ASK 300 127.0.0.1:7001\r\n
            let cmd_ask = format!("GET {}\r\n", String::from_utf8_lossy(&key300));
            let mut out1 = Cursor::new(Vec::new());
            let mut w1 = BatchWriter::new(&mut out1);
            let (f1, _) = parser::parse(cmd_ask.as_bytes()).unwrap();
            execute_command_with_repl(
                f1,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w1,
            )
            .await
            .unwrap();
            w1.flush_all().await.unwrap();
            let resp1 = String::from_utf8_lossy(&out1.into_inner()).into_owned();
            assert_eq!(resp1, "-ASK 300 127.0.0.1:7001\r\n");

            // 2. Set key locally -> now present, must execute locally
            cache.set(&key300, b"local_val");
            let mut out2 = Cursor::new(Vec::new());
            let mut w2 = BatchWriter::new(&mut out2);
            let (f2, _) = parser::parse(cmd_ask.as_bytes()).unwrap();
            execute_command_with_repl(
                f2,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w2,
            )
            .await
            .unwrap();
            w2.flush_all().await.unwrap();
            assert_eq!(out2.into_inner(), b"$9\r\nlocal_val\r\n");

            // 3. Test ASKING on importing slot 400
            let mut key400 = Vec::new();
            for i in 0..10000 {
                let candidate = format!("slot400_key_{i}").into_bytes();
                if crate::db::key_slot(&candidate) == 400 {
                    key400 = candidate;
                    break;
                }
            }
            crate::cluster::with_topology_mut(|top| {
                top.set_slot_node(400, &node2_id);
                top.set_slot_importing(400, &node2_id);
            });

            // 3a. Without ASKING -> returns -MOVED
            let cmd400 = format!("SET {} 999\r\n", String::from_utf8_lossy(&key400));
            let mut out3 = Cursor::new(Vec::new());
            let mut w3 = BatchWriter::new(&mut out3);
            let (f3, _) = parser::parse(cmd400.as_bytes()).unwrap();
            execute_command_with_repl(
                f3,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w3,
            )
            .await
            .unwrap();
            w3.flush_all().await.unwrap();
            let resp3 = String::from_utf8_lossy(&out3.into_inner()).into_owned();
            assert_eq!(resp3, "-MOVED 400 127.0.0.1:7001\r\n");

            // 3b. Send ASKING first
            let mut out_asking = Cursor::new(Vec::new());
            let mut w_asking = BatchWriter::new(&mut out_asking);
            let (f_asking, _) = parser::parse(b"ASKING\r\n").unwrap();
            execute_command_with_repl(
                f_asking,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w_asking,
            )
            .await
            .unwrap();
            w_asking.flush_all().await.unwrap();
            assert_eq!(out_asking.into_inner(), b"+OK\r\n");
            assert!(txn_state.asking);

            // 3c. Send command on importing slot -> MUST EXECUTE LOCALLY!
            let mut out4 = Cursor::new(Vec::new());
            let mut w4 = BatchWriter::new(&mut out4);
            let (f4, _) = parser::parse(cmd400.as_bytes()).unwrap();
            execute_command_with_repl(
                f4,
                &cache,
                &pubsub_hub,
                &aof,
                &repl_hub,
                &acl_engine,
                &mut conn_acl,
                &mut txn_state,
                client_id,
                &tx,
                &repl_tx,
                &mut w4,
            )
            .await
            .unwrap();
            w4.flush_all().await.unwrap();
            assert_eq!(out4.into_inner(), b"+OK\r\n");
            assert!(!txn_state.asking);

            crate::cluster::set_cluster_enabled(false);
        });
    }

    #[test]
    fn test_v2_resp_commands_lua_vector_acl_and_hello3() {
        let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:0");
        cfg.aof_enabled = false;
        cfg.aof_sync_mode = aof::AofSyncMode::No;
        let ctx = ServerContext::new(cfg).expect("server context");
        let mut conn_acl = ConnectionAcl::default();
        let mut txn = TransactionState::new();

        let run = |cmd: &str, conn_acl: &mut ConnectionAcl, txn: &mut TransactionState| -> String {
            let wire = format!("{cmd}\r\n");
            let (frame, _) = parser::parse(wire.as_bytes()).expect("parse cmd");
            let mut out = Vec::new();
            execute_sync_shared(
                &frame,
                &ctx.cache,
                &ctx.aof,
                &ctx.acl,
                conn_acl,
                txn,
                Some(&ctx),
                &mut out,
            );
            String::from_utf8_lossy(&out).into_owned()
        };

        // 1. HELLO 3 -> RESP3 %7 map including current package version
        let h3 = run("HELLO 3", &mut conn_acl, &mut txn);
        assert!(h3.starts_with("%7\r\n"), "HELLO 3 unexpected: {h3}");
        assert!(h3.contains("veldis"));
        assert!(h3.contains(env!("CARGO_PKG_VERSION")));

        // 2. Extended Strings + Keyspace: SET EX -> PERSIST -> RENAME -> UNLINK
        assert_eq!(
            run("SET k_old hello EX 60", &mut conn_acl, &mut txn),
            "+OK\r\n"
        );
        assert_eq!(run("PERSIST k_old", &mut conn_acl, &mut txn), ":1\r\n");
        assert_eq!(run("TTL k_old", &mut conn_acl, &mut txn), ":-1\r\n");
        assert_eq!(
            run("RENAME k_old k_new", &mut conn_acl, &mut txn),
            "+OK\r\n"
        );
        assert_eq!(run("GET k_new", &mut conn_acl, &mut txn), "$5\r\nhello\r\n");
        let mem = run("MEMORY USAGE k_new", &mut conn_acl, &mut txn);
        assert!(
            mem.starts_with(':'),
            "MEMORY USAGE should return integer: {mem}"
        );
        assert_eq!(run("UNLINK k_new", &mut conn_acl, &mut txn), ":1\r\n");

        // 3. Sets: SADD / SMEMBERS / SISMEMBER / SREM / SCARD
        assert_eq!(
            run("SADD myset alpha beta gamma", &mut conn_acl, &mut txn),
            ":3\r\n"
        );
        assert_eq!(
            run("SISMEMBER myset beta", &mut conn_acl, &mut txn),
            ":1\r\n"
        );
        assert_eq!(run("SREM myset beta", &mut conn_acl, &mut txn), ":1\r\n");
        assert_eq!(run("SCARD myset", &mut conn_acl, &mut txn), ":2\r\n");
        let members = run("SMEMBERS myset", &mut conn_acl, &mut txn);
        assert!(members.contains("alpha") && members.contains("gamma"));

        // 4. Hashes: HMGET / HKEYS / HVALS / HINCRBY
        assert_eq!(
            run("HSET myhash a 1 b 2", &mut conn_acl, &mut txn),
            ":2\r\n"
        );
        let hmget = run("HMGET myhash a missing b", &mut conn_acl, &mut txn);
        assert!(hmget.starts_with("*3\r\n") && hmget.contains("$-1\r\n"));
        assert!(run("HKEYS myhash", &mut conn_acl, &mut txn).contains("a"));
        assert!(run("HVALS myhash", &mut conn_acl, &mut txn).contains("2"));
        assert_eq!(
            run("HINCRBY myhash a 9", &mut conn_acl, &mut txn),
            ":10\r\n"
        );

        // 5. Dynamic ACL: ACL SETUSER -> AUTH -> ACL DELUSER
        assert_eq!(
            run(
                "ACL SETUSER svc >secret +GET +PING",
                &mut conn_acl,
                &mut txn
            ),
            "+OK\r\n"
        );
        let mut svc_acl = ConnectionAcl::default();
        assert_eq!(run("AUTH svc secret", &mut svc_acl, &mut txn), "+OK\r\n");
        assert_eq!(run("PING", &mut svc_acl, &mut txn), "+PONG\r\n");
        assert!(run("SET forbidden x", &mut svc_acl, &mut txn).starts_with("-NOPERM"));
        assert_eq!(run("ACL DELUSER svc", &mut conn_acl, &mut txn), ":1\r\n");

        // 6. Embedded Lua 5.4 SCRIPT LOAD / SCRIPT EXISTS / EVALSHA / SCRIPT FLUSH
        let script = b"return redis.call('SET', KEYS[1], ARGV[1])";
        let load_wire = format!(
            "*3\r\n$6\r\nSCRIPT\r\n$4\r\nLOAD\r\n${}\r\n{}\r\n",
            script.len(),
            std::str::from_utf8(script).unwrap()
        );
        let (f_load, _) = parser::parse(load_wire.as_bytes()).unwrap();
        let mut out_load = Vec::new();
        execute_sync_shared(
            &f_load,
            &ctx.cache,
            &ctx.aof,
            &ctx.acl,
            &mut conn_acl,
            &mut txn,
            Some(&ctx),
            &mut out_load,
        );
        let load_resp = String::from_utf8_lossy(&out_load);
        let sha = load_resp
            .lines()
            .nth(1)
            .expect("sha1 bulk string")
            .to_string();
        assert_eq!(sha.len(), 40);
        assert_eq!(
            run(
                &format!("SCRIPT EXISTS {sha} deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"),
                &mut conn_acl,
                &mut txn
            ),
            "*2\r\n:1\r\n:0\r\n"
        );
        assert_eq!(
            run(
                &format!("EVALSHA {sha} 1 lua_key lua_val"),
                &mut conn_acl,
                &mut txn
            ),
            "+OK\r\n"
        );
        assert_eq!(
            run("GET lua_key", &mut conn_acl, &mut txn),
            "$7\r\nlua_val\r\n"
        );
        assert_eq!(run("SCRIPT FLUSH", &mut conn_acl, &mut txn), "+OK\r\n");

        // 7. HNSW Vector engine: VADD / VSEARCH / VLEN / VINFO / VDEL
        assert_eq!(
            run(
                "VADD embeddings doc_a [1.0,0.0,0.0]",
                &mut conn_acl,
                &mut txn
            ),
            ":1\r\n"
        );
        assert_eq!(
            run(
                "VADD embeddings doc_b [0.0,1.0,0.0]",
                &mut conn_acl,
                &mut txn
            ),
            ":1\r\n"
        );
        assert_eq!(run("VLEN embeddings", &mut conn_acl, &mut txn), ":2\r\n");
        let vinfo = run("VINFO embeddings", &mut conn_acl, &mut txn);
        assert!(
            vinfo.contains("dim") && vinfo.contains("cosine"),
            "VINFO: {vinfo}"
        );
        let vsearch = run(
            "VSEARCH embeddings 1 [0.99,0.01,0.0] WITHSCORES",
            &mut conn_acl,
            &mut txn,
        );
        assert!(vsearch.contains("doc_a"), "VSEARCH: {vsearch}");
        assert_eq!(
            run("VDEL embeddings doc_b", &mut conn_acl, &mut txn),
            ":1\r\n"
        );
        assert_eq!(run("VLEN embeddings", &mut conn_acl, &mut txn), ":1\r\n");
    }
}
