//! Binary Point-in-Time Snapshot Engine (`.vdb` / `SAVE` & `BGSAVE`) for Veldis v2.0.
//!
//! Format layout (little-endian):
//! - Magic: `VELDIS02` (8 bytes)
//! - Record stream of active non-expired keys:
//!   - Tag (`u8`): 1=String, 2=Hash, 3=List, 4=Set, 5=ZSet, 6=Stream, 0xFF=EOF
//!   - `ttl_ms` (`u64`, 0 = persistent)
//!   - `key_len` (`u32`) + `key_bytes`
//!   - Type-specific payload
//! - Footer: CRC32 (`u32`) covering all bytes preceding the checksum.

use crate::db::{CacheValue, SharedCache, StreamData, StreamEntry, StreamId, ZSetData};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{Read, Write};
use std::path::Path;
use std::time::Duration;

const SNAPSHOT_MAGIC: &[u8; 8] = b"VELDIS02";
const TAG_STRING: u8 = 1;
const TAG_HASH: u8 = 2;
const TAG_LIST: u8 = 3;
const TAG_SET: u8 = 4;
const TAG_ZSET: u8 = 5;
const TAG_STREAM: u8 = 6;
const TAG_EOF: u8 = 0xFF;

#[inline]
fn crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

#[inline]
fn write_bytes(buf: &mut Vec<u8>, b: &[u8]) {
    buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
    buf.extend_from_slice(b);
}

fn read_bytes<'a>(data: &'a [u8], pos: &mut usize) -> std::io::Result<&'a [u8]> {
    if *pos + 4 > data.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "Truncated snapshot length prefix",
        ));
    }
    let len = u32::from_le_bytes(data[*pos..*pos + 4].try_into().unwrap()) as usize;
    *pos += 4;
    if *pos + len > data.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "Truncated snapshot payload",
        ));
    }
    let slice = &data[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

#[inline]
fn read_u64(data: &[u8], pos: &mut usize) -> std::io::Result<u64> {
    if *pos + 8 > data.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "Truncated u64 in snapshot",
        ));
    }
    let v = u64::from_le_bytes(data[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    Ok(v)
}

#[inline]
fn read_u32(data: &[u8], pos: &mut usize) -> std::io::Result<u32> {
    if *pos + 4 > data.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "Truncated u32 in snapshot",
        ));
    }
    let v = u32::from_le_bytes(data[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(v)
}

#[inline]
fn read_f64(data: &[u8], pos: &mut usize) -> std::io::Result<f64> {
    if *pos + 8 > data.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "Truncated f64 in snapshot",
        ));
    }
    let v = f64::from_le_bytes(data[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    Ok(v)
}

/// Atomically dumps all active keys & remaining TTLs from `cache` to `path` with CRC32 verification.
pub fn save_snapshot(cache: &SharedCache, path: &str) -> std::io::Result<usize> {
    let target = Path::new(path);
    if let Some(parent) = target.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }

    let mut buf = Vec::with_capacity(256 * 1024);
    buf.extend_from_slice(SNAPSHOT_MAGIC);

    let mut count = 0usize;
    cache.for_each(|key, value, ttl| {
        count += 1;
        let ttl_ms = ttl.map(|d| d.as_millis().max(1) as u64).unwrap_or(0);
        match value {
            CacheValue::String(v) => {
                buf.push(TAG_STRING);
                buf.extend_from_slice(&ttl_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                write_bytes(&mut buf, v);
            }
            CacheValue::Hash(h) => {
                buf.push(TAG_HASH);
                buf.extend_from_slice(&ttl_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                buf.extend_from_slice(&(h.len() as u32).to_le_bytes());
                for (f, v) in h {
                    write_bytes(&mut buf, f);
                    write_bytes(&mut buf, v);
                }
            }
            CacheValue::List(l) => {
                buf.push(TAG_LIST);
                buf.extend_from_slice(&ttl_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                buf.extend_from_slice(&(l.len() as u32).to_le_bytes());
                for item in l {
                    write_bytes(&mut buf, item);
                }
            }
            CacheValue::Set(s) => {
                buf.push(TAG_SET);
                buf.extend_from_slice(&ttl_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
                for member in s {
                    write_bytes(&mut buf, member);
                }
            }
            CacheValue::ZSet(z) => {
                buf.push(TAG_ZSET);
                buf.extend_from_slice(&ttl_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                buf.extend_from_slice(&(z.len() as u32).to_le_bytes());
                for (sc, m) in &z.tree {
                    buf.extend_from_slice(&sc.0.to_le_bytes());
                    write_bytes(&mut buf, m);
                }
            }
            CacheValue::Stream(st) => {
                buf.push(TAG_STREAM);
                buf.extend_from_slice(&ttl_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                buf.extend_from_slice(&(st.entries.len() as u32).to_le_bytes());
                for entry in &st.entries {
                    buf.extend_from_slice(&entry.id.ms.to_le_bytes());
                    buf.extend_from_slice(&entry.id.seq.to_le_bytes());
                    buf.extend_from_slice(&(entry.fields.len() as u32).to_le_bytes());
                    for (f, v) in &entry.fields {
                        write_bytes(&mut buf, f);
                        write_bytes(&mut buf, v);
                    }
                }
            }
        }
    });

    buf.push(TAG_EOF);
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());

    let tmp_path = format!("{path}.tmp");
    {
        let mut file = std::fs::File::create(&tmp_path)?;
        file.write_all(&buf)?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp_path, path)?;
    Ok(count)
}

/// Validates CRC32 checksum and restores keys from a `.vdb` snapshot file into `cache`.
pub fn load_snapshot(cache: &SharedCache, path: &str) -> std::io::Result<usize> {
    let p = Path::new(path);
    if !p.exists() {
        return Ok(0);
    }
    let mut data = Vec::new();
    std::fs::File::open(p)?.read_to_end(&mut data)?;

    if data.len() < SNAPSHOT_MAGIC.len() + 5 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Snapshot file too small or corrupt",
        ));
    }
    if &data[..8] != SNAPSHOT_MAGIC {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Invalid Veldis snapshot magic header",
        ));
    }

    let payload_end = data.len() - 4;
    let stored_crc = u32::from_le_bytes(data[payload_end..].try_into().unwrap());
    let computed_crc = crc32(&data[..payload_end]);
    if stored_crc != computed_crc {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "Snapshot CRC32 mismatch (stored={stored_crc:#x}, computed={computed_crc:#x})"
            ),
        ));
    }

    let body = &data[..payload_end];
    let mut pos = 8usize;
    let mut restored = 0usize;

    while pos < body.len() {
        let tag = body[pos];
        pos += 1;
        if tag == TAG_EOF {
            break;
        }
        let ttl_ms = read_u64(body, &mut pos)?;
        let ttl = if ttl_ms > 0 {
            Some(Duration::from_millis(ttl_ms))
        } else {
            None
        };
        let key = read_bytes(body, &mut pos)?.to_vec();

        let value = match tag {
            TAG_STRING => CacheValue::String(read_bytes(body, &mut pos)?.to_vec()),
            TAG_HASH => {
                let len = read_u32(body, &mut pos)? as usize;
                let mut h = HashMap::with_capacity(len);
                for _ in 0..len {
                    let f = read_bytes(body, &mut pos)?.to_vec();
                    let v = read_bytes(body, &mut pos)?.to_vec();
                    h.insert(f, v);
                }
                CacheValue::Hash(h)
            }
            TAG_LIST => {
                let len = read_u32(body, &mut pos)? as usize;
                let mut l = VecDeque::with_capacity(len);
                for _ in 0..len {
                    l.push_back(read_bytes(body, &mut pos)?.to_vec());
                }
                CacheValue::List(l)
            }
            TAG_SET => {
                let len = read_u32(body, &mut pos)? as usize;
                let mut s = HashSet::with_capacity(len);
                for _ in 0..len {
                    s.insert(read_bytes(body, &mut pos)?.to_vec());
                }
                CacheValue::Set(s)
            }
            TAG_ZSET => {
                let len = read_u32(body, &mut pos)? as usize;
                let mut z = ZSetData::new();
                for _ in 0..len {
                    let score = read_f64(body, &mut pos)?;
                    let member = read_bytes(body, &mut pos)?;
                    z.add(score, member);
                }
                CacheValue::ZSet(z)
            }
            TAG_STREAM => {
                let len = read_u32(body, &mut pos)? as usize;
                let mut st = StreamData::new();
                for _ in 0..len {
                    let ms = read_u64(body, &mut pos)?;
                    let seq = read_u64(body, &mut pos)?;
                    let id = StreamId::new(ms, seq);
                    let fcount = read_u32(body, &mut pos)? as usize;
                    let mut fields = Vec::with_capacity(fcount);
                    for _ in 0..fcount {
                        let f = read_bytes(body, &mut pos)?.to_vec();
                        let v = read_bytes(body, &mut pos)?.to_vec();
                        fields.push((f, v));
                    }
                    st.last_id = Some(id);
                    st.entries.push(StreamEntry { id, fields });
                }
                CacheValue::Stream(st)
            }
            other => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Unknown snapshot record tag: {other}"),
                ));
            }
        };

        cache.insert_entry_with_ttl(&key, value, ttl);
        restored += 1;
    }

    Ok(restored)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snapshot_roundtrip_all_types_and_crc_verification() {
        let dir = std::env::temp_dir().join(format!(
            "veldis_snap_test_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let snap_path = dir.join("veldis.vdb").to_string_lossy().to_string();

        let src = SharedCache::new();
        src.set_with_ttl(b"k_str", b"hello-v2", Duration::from_secs(120));
        src.hset(b"k_hash", b"f1", b"v1");
        src.rpush(b"k_list", b"item1");
        src.rpush(b"k_list", b"item2");
        let _ = src.sadd(b"k_set", b"alpha");
        let _ = src.sadd(b"k_set", b"beta");
        src.zadd(b"k_zset", 42.5, b"player1");
        let _ = src.xadd(b"k_stream", None, vec![(b"evt".to_vec(), b"ok".to_vec())]);

        let saved = save_snapshot(&src, &snap_path).expect("save failed");
        assert_eq!(saved, 6);

        let dst = SharedCache::new();
        let loaded = load_snapshot(&dst, &snap_path).expect("load failed");
        assert_eq!(loaded, 6);
        assert_eq!(dst.get(b"k_str"), Some(b"hello-v2".to_vec()));
        assert!(dst.ttl(b"k_str").unwrap().is_some());
        assert_eq!(dst.hget(b"k_hash", b"f1"), Some(b"v1".to_vec()));
        assert_eq!(dst.lrange(b"k_list", 0, -1), vec![b"item1".to_vec(), b"item2".to_vec()]);
        assert_eq!(dst.scard(b"k_set").unwrap(), 2);
        assert_eq!(dst.zscore(b"k_zset", b"player1"), Some(42.5));
        assert_eq!(dst.xlen(b"k_stream"), 1);

        // Corrupt a byte and verify CRC32 rejection
        let mut bytes = std::fs::read(&snap_path).unwrap();
        bytes[12] ^= 0xFF;
        std::fs::write(&snap_path, bytes).unwrap();
        let corrupt_dst = SharedCache::new();
        assert!(load_snapshot(&corrupt_dst, &snap_path).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
