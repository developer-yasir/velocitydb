//! Binary Point-in-Time Snapshot Engine (`.vdb` / `SAVE` & `BGSAVE`) for Veldis v2.1.
//!
//! Supports:
//! - Format `VELDIS03` (current): absolute epoch-ms expirations (`expires_at_epoch_ms`), all 6 Redis
//!   types (`String`, `Hash`, `List`, `Set`, `ZSet`, `Stream`), and full HNSW Vector indexes
//!   (`dim`, `metric`, `M`, `ef_construction`, `ef_search`, doc IDs, vectors, metadata).
//! - Backward-compatible reader for `VELDIS02` relative-TTL snapshots.
//! - Trailing CRC32 checksum covering the entire header + payload.

use crate::db::{CacheValue, SharedCache, StreamData, StreamEntry, StreamId, ZSetData};
use crate::vector::{
    HnswParams, SharedVectorEngine, VectorDocSnapshot, VectorIndexSnapshot, VectorMetric,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{Read, Write};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const SNAPSHOT_MAGIC_V2: &[u8; 8] = b"VELDIS02";
const SNAPSHOT_MAGIC_V3: &[u8; 8] = b"VELDIS03";
const TAG_STRING: u8 = 1;
const TAG_HASH: u8 = 2;
const TAG_LIST: u8 = 3;
const TAG_SET: u8 = 4;
const TAG_ZSET: u8 = 5;
const TAG_STREAM: u8 = 6;
const TAG_VECTOR_INDEX: u8 = 7;
const TAG_EOF: u8 = 0xFF;

#[inline]
fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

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

#[inline]
fn read_f32(data: &[u8], pos: &mut usize) -> std::io::Result<f32> {
    if *pos + 4 > data.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "Truncated f32 in snapshot",
        ));
    }
    let v = f32::from_le_bytes(data[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(v)
}

/// Encodes cache entries and optional vector indexes into a CRC32-verified binary V3 buffer.
pub fn encode_snapshot_bytes(
    cache: &SharedCache,
    vectors: Option<&SharedVectorEngine>,
) -> (Vec<u8>, usize, usize) {
    let mut buf = Vec::with_capacity(256 * 1024);
    buf.extend_from_slice(SNAPSHOT_MAGIC_V3);

    let base_epoch_ms = now_epoch_ms();
    let mut key_count = 0usize;
    cache.for_each(|key, value, ttl| {
        key_count += 1;
        let abs_deadline_ms = ttl
            .map(|d| base_epoch_ms.saturating_add(d.as_millis().max(1) as u64))
            .unwrap_or(0);
        match value {
            CacheValue::String(v) => {
                buf.push(TAG_STRING);
                buf.extend_from_slice(&abs_deadline_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                write_bytes(&mut buf, v);
            }
            CacheValue::Hash(h) => {
                buf.push(TAG_HASH);
                buf.extend_from_slice(&abs_deadline_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                buf.extend_from_slice(&(h.len() as u32).to_le_bytes());
                for (f, v) in h {
                    write_bytes(&mut buf, f);
                    write_bytes(&mut buf, v);
                }
            }
            CacheValue::List(l) => {
                buf.push(TAG_LIST);
                buf.extend_from_slice(&abs_deadline_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                buf.extend_from_slice(&(l.len() as u32).to_le_bytes());
                for item in l {
                    write_bytes(&mut buf, item);
                }
            }
            CacheValue::Set(s) => {
                buf.push(TAG_SET);
                buf.extend_from_slice(&abs_deadline_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
                for member in s {
                    write_bytes(&mut buf, member);
                }
            }
            CacheValue::ZSet(z) => {
                buf.push(TAG_ZSET);
                buf.extend_from_slice(&abs_deadline_ms.to_le_bytes());
                write_bytes(&mut buf, key);
                buf.extend_from_slice(&(z.len() as u32).to_le_bytes());
                for (sc, m) in &z.tree {
                    buf.extend_from_slice(&sc.0.to_le_bytes());
                    write_bytes(&mut buf, m);
                }
            }
            CacheValue::Stream(st) => {
                buf.push(TAG_STREAM);
                buf.extend_from_slice(&abs_deadline_ms.to_le_bytes());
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

    let mut vec_docs_count = 0usize;
    if let Some(ve) = vectors {
        for idx_snap in ve.export_snapshots() {
            buf.push(TAG_VECTOR_INDEX);
            write_bytes(&mut buf, &idx_snap.name);
            buf.extend_from_slice(&(idx_snap.dim as u32).to_le_bytes());
            buf.push(idx_snap.metric.to_u8());
            buf.extend_from_slice(&(idx_snap.params.m as u32).to_le_bytes());
            buf.extend_from_slice(&(idx_snap.params.ef_construction as u32).to_le_bytes());
            buf.extend_from_slice(&(idx_snap.params.ef_search as u32).to_le_bytes());
            buf.extend_from_slice(&(idx_snap.docs.len() as u32).to_le_bytes());
            for doc in &idx_snap.docs {
                vec_docs_count += 1;
                write_bytes(&mut buf, &doc.doc_id);
                buf.extend_from_slice(&(doc.vec.len() as u32).to_le_bytes());
                for &v in &doc.vec {
                    buf.extend_from_slice(&v.to_le_bytes());
                }
                match &doc.meta {
                    Some(m) => {
                        buf.push(1);
                        write_bytes(&mut buf, m);
                    }
                    None => buf.push(0),
                }
            }
        }
    }

    buf.push(TAG_EOF);
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    (buf, key_count, vec_docs_count)
}

/// Validates CRC32 checksum and decodes a binary V2/V3 snapshot into `cache` and optional `vectors`.
pub fn decode_snapshot_bytes(
    data: &[u8],
    cache: &SharedCache,
    vectors: Option<&SharedVectorEngine>,
) -> std::io::Result<(usize, usize)> {
    if data.len() < SNAPSHOT_MAGIC_V3.len() + 5 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Snapshot file too small or corrupt",
        ));
    }

    let is_v3 = if &data[..8] == SNAPSHOT_MAGIC_V3 {
        true
    } else if &data[..8] == SNAPSHOT_MAGIC_V2 {
        false
    } else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Invalid Veldis snapshot magic header",
        ));
    };

    let payload_end = data.len() - 4;
    let stored_crc = u32::from_le_bytes(data[payload_end..].try_into().unwrap());
    let computed_crc = crc32(&data[..payload_end]);
    if stored_crc != computed_crc {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Snapshot CRC32 mismatch (stored={stored_crc:#x}, computed={computed_crc:#x})"),
        ));
    }

    let body = &data[..payload_end];
    let mut pos = 8usize;
    let mut restored_keys = 0usize;
    let mut restored_vecs = 0usize;
    let cur_epoch_ms = now_epoch_ms();

    while pos < body.len() {
        let tag = body[pos];
        pos += 1;
        if tag == TAG_EOF {
            break;
        }
        if tag == TAG_VECTOR_INDEX {
            let name = read_bytes(body, &mut pos)?.to_vec();
            let dim = read_u32(body, &mut pos)? as usize;
            if pos >= body.len() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "Truncated vector metric",
                ));
            }
            let metric = VectorMetric::from_u8(body[pos]).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "Invalid vector metric tag")
            })?;
            pos += 1;
            let m = read_u32(body, &mut pos)? as usize;
            let ef_construction = read_u32(body, &mut pos)? as usize;
            let ef_search = read_u32(body, &mut pos)? as usize;
            let doc_count = read_u32(body, &mut pos)? as usize;
            let mut docs = Vec::with_capacity(doc_count);
            for _ in 0..doc_count {
                let doc_id = read_bytes(body, &mut pos)?.to_vec();
                let vlen = read_u32(body, &mut pos)? as usize;
                let mut vec = Vec::with_capacity(vlen);
                for _ in 0..vlen {
                    let f = read_f32(body, &mut pos)?;
                    if !f.is_finite() {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "Non-finite vector component in snapshot",
                        ));
                    }
                    vec.push(f);
                }
                if pos >= body.len() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "Truncated vector metadata flag",
                    ));
                }
                let has_meta = body[pos] != 0;
                pos += 1;
                let meta = if has_meta {
                    Some(read_bytes(body, &mut pos)?.to_vec())
                } else {
                    None
                };
                docs.push(VectorDocSnapshot { doc_id, vec, meta });
                restored_vecs += 1;
            }
            if let Some(ve) = vectors {
                ve.restore_snapshot(VectorIndexSnapshot {
                    name,
                    dim,
                    metric,
                    params: HnswParams {
                        m,
                        ef_construction,
                        ef_search,
                    },
                    docs,
                });
            }
            continue;
        }

        let raw_ts = read_u64(body, &mut pos)?;
        let (expired_already, ttl) = if raw_ts == 0 {
            (false, None)
        } else if is_v3 {
            if raw_ts <= cur_epoch_ms {
                (true, None)
            } else {
                (false, Some(Duration::from_millis(raw_ts - cur_epoch_ms)))
            }
        } else {
            (false, Some(Duration::from_millis(raw_ts)))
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

        if !expired_already {
            cache.insert_entry_with_ttl(&key, value, ttl);
            restored_keys += 1;
        }
    }

    Ok((restored_keys, restored_vecs))
}

/// Atomically dumps all active keys, absolute expirations, and vector indexes to `path`.
pub fn save_snapshot_with_vectors(
    cache: &SharedCache,
    vectors: &SharedVectorEngine,
    path: &str,
) -> std::io::Result<(usize, usize)> {
    let target = Path::new(path);
    if let Some(parent) = target.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }

    let (buf, key_count, vec_count) = encode_snapshot_bytes(cache, Some(vectors));
    let tmp_path = format!("{path}.tmp");
    {
        let mut file = std::fs::File::create(&tmp_path)?;
        file.write_all(&buf)?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp_path, path)?;
    Ok((key_count, vec_count))
}

/// Atomically dumps all active keys from `cache` to `path` with CRC32 verification.
pub fn save_snapshot(cache: &SharedCache, path: &str) -> std::io::Result<usize> {
    let target = Path::new(path);
    if let Some(parent) = target.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }

    let (buf, key_count, _) = encode_snapshot_bytes(cache, None);
    let tmp_path = format!("{path}.tmp");
    {
        let mut file = std::fs::File::create(&tmp_path)?;
        file.write_all(&buf)?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp_path, path)?;
    Ok(key_count)
}

/// Validates CRC32 checksum and restores keys + vector indexes from `path`.
pub fn load_snapshot_with_vectors(
    cache: &SharedCache,
    vectors: &SharedVectorEngine,
    path: &str,
) -> std::io::Result<(usize, usize)> {
    let p = Path::new(path);
    if !p.exists() {
        return Ok((0, 0));
    }
    let mut data = Vec::new();
    std::fs::File::open(p)?.read_to_end(&mut data)?;
    decode_snapshot_bytes(&data, cache, Some(vectors))
}

/// Validates CRC32 checksum and restores keys from a `.vdb` snapshot file into `cache`.
pub fn load_snapshot(cache: &SharedCache, path: &str) -> std::io::Result<usize> {
    let p = Path::new(path);
    if !p.exists() {
        return Ok(0);
    }
    let mut data = Vec::new();
    std::fs::File::open(p)?.read_to_end(&mut data)?;
    let (keys, _) = decode_snapshot_bytes(&data, cache, None)?;
    Ok(keys)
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
        let src_vec = SharedVectorEngine::new();
        src.set_with_ttl(b"k_str", b"hello-v2", Duration::from_secs(120));
        src.hset(b"k_hash", b"f1", b"v1");
        src.rpush(b"k_list", b"item1");
        src.rpush(b"k_list", b"item2");
        let _ = src.sadd(b"k_set", b"alpha");
        let _ = src.sadd(b"k_set", b"beta");
        src.zadd(b"k_zset", 42.5, b"player1");
        let _ = src.xadd(b"k_stream", None, vec![(b"evt".to_vec(), b"ok".to_vec())]);
        src_vec
            .add(
                b"emb",
                b"vec1",
                vec![1.0, 0.0, 0.0],
                VectorMetric::Cosine,
                Some(br#"{"src":"snap"}"#.to_vec()),
            )
            .unwrap();

        let (saved_k, saved_v) =
            save_snapshot_with_vectors(&src, &src_vec, &snap_path).expect("save failed");
        assert_eq!(saved_k, 6);
        assert_eq!(saved_v, 1);

        let dst = SharedCache::new();
        let dst_vec = SharedVectorEngine::new();
        let (loaded_k, loaded_v) =
            load_snapshot_with_vectors(&dst, &dst_vec, &snap_path).expect("load failed");
        assert_eq!(loaded_k, 6);
        assert_eq!(loaded_v, 1);
        assert_eq!(dst.get(b"k_str"), Some(b"hello-v2".to_vec()));
        assert!(dst.ttl(b"k_str").unwrap().is_some());
        assert_eq!(dst.hget(b"k_hash", b"f1"), Some(b"v1".to_vec()));
        assert_eq!(
            dst.lrange(b"k_list", 0, -1),
            vec![b"item1".to_vec(), b"item2".to_vec()]
        );
        assert_eq!(dst.scard(b"k_set").unwrap(), 2);
        assert_eq!(dst.zscore(b"k_zset", b"player1"), Some(42.5));
        assert_eq!(dst.xlen(b"k_stream"), 1);
        let vec_hits = dst_vec.search(b"emb", 1, &[0.99, 0.01, 0.0]).unwrap();
        assert_eq!(vec_hits[0].0, b"vec1");
        assert_eq!(
            vec_hits[0].2.as_deref(),
            Some(br#"{"src":"snap"}"#.as_slice())
        );

        // Corrupt a byte and verify CRC32 rejection
        let mut bytes = std::fs::read(&snap_path).unwrap();
        bytes[12] ^= 0xFF;
        std::fs::write(&snap_path, bytes).unwrap();
        let corrupt_dst = SharedCache::new();
        assert!(load_snapshot(&corrupt_dst, &snap_path).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_snapshot_skips_already_expired_keys_after_downtime() {
        let dir = std::env::temp_dir().join(format!(
            "veldis_snap_ttl_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let snap_path = dir.join("ttl.vdb").to_string_lossy().to_string();

        let src = SharedCache::new();
        src.set_with_ttl(b"short_key", b"gone", Duration::from_millis(25));
        src.set_with_ttl(b"long_key", b"stays", Duration::from_secs(60));
        save_snapshot(&src, &snap_path).unwrap();

        std::thread::sleep(Duration::from_millis(45));

        let dst = SharedCache::new();
        let restored = load_snapshot(&dst, &snap_path).unwrap();
        assert_eq!(restored, 1);
        assert_eq!(dst.get(b"short_key"), None);
        assert_eq!(dst.get(b"long_key"), Some(b"stays".to_vec()));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
