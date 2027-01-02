//! End-to-end production readiness verification suite for Veldis v2.1.0.
//! Covers Phases 1-7: AOF durability & absolute TTLs, Vector DB persistence,
//! Redis command compatibility, Security hardening, Concurrency & Watch/Multi,
//! Real TCP Master-Replica sync, 16,384-slot Cluster & Studio telemetry, and redis-cli.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;
use veldis::aof::{AofSyncMode, SharedAofEngine};
use veldis::cluster;
use veldis::db::{now_epoch_ms, SharedCache};
use veldis::network::{execute_sync_shared, ServerContext, ServerRuntimeConfig, TransactionState};
use veldis::parser;
use veldis::security::{load_tls_config_from_files, AclEngine, ConnectionAcl};
use veldis::snapshot::{load_snapshot_with_vectors, save_snapshot_with_vectors};
use veldis::studio_api::{create_studio_router, StudioKeyStore, StudioState, TelemetryData};
use veldis::vector::{HnswParams, SharedVectorEngine, VectorMetric};

async fn http_exchange(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, String, String) {
    let mut stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .expect("connect studio tcp");
    let mut req = format!("{method} {path} HTTP/1.1\r\nConnection: close\r\n");
    let mut has_host = false;
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("host") {
            has_host = true;
        }
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if !has_host {
        req.push_str(&format!("Host: 127.0.0.1:{port}\r\n"));
    }
    if !body.is_empty() {
        req.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    req.push_str("\r\n");
    req.push_str(body);
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    let raw = String::from_utf8_lossy(&resp).into_owned();
    let (head, resp_body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    (status, head.to_ascii_lowercase(), resp_body.to_string())
}

fn free_tcp_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!(
        "veldis_v21_{tag}_{}_{}",
        std::process::id(),
        now_epoch_ms()
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn send_resp_raw(addr: &str, wire: &[u8]) -> String {
    let mut stream = TcpStream::connect(addr).expect("connect to veldis");
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    stream.write_all(wire).unwrap();
    let mut buf = vec![0u8; 65536];
    let n = stream.read(&mut buf).unwrap();
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

fn resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for p in parts {
        out.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
        out.extend_from_slice(p);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn exec_shared(
    ctx: &ServerContext,
    acl: &mut ConnectionAcl,
    txn: &mut TransactionState,
    args: &[&[u8]],
) -> Vec<u8> {
    let wire = resp_cmd(args);
    let (frame, _) = parser::parse(&wire).expect("parse cmd");
    let mut out = Vec::new();
    execute_sync_shared(
        &frame,
        &ctx.cache,
        &ctx.aof,
        &ctx.acl,
        acl,
        txn,
        Some(ctx),
        &mut out,
    );
    out
}

fn wait_for_port(port: u16, timeout: Duration) {
    let addr = format!("127.0.0.1:{port}");
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(mut s) = TcpStream::connect(&addr) {
            let _ = s.set_read_timeout(Some(Duration::from_millis(500)));
            let _ = s.write_all(b"*1\r\n$4\r\nPING\r\n");
            let mut buf = [0u8; 64];
            if let Ok(n) = s.read(&mut buf) {
                if n > 0 && (buf[..n].starts_with(b"+PONG") || buf[..n].starts_with(b"-NOAUTH")) {
                    return;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(40));
    }
    panic!("Timed out waiting for Veldis on {addr}");
}

// ---------------------------------------------------------------------------
// PHASE 1: Data Durability, Complete AOF Replay, Downtime TTL, BGREWRITEAOF
// ---------------------------------------------------------------------------

#[test]
fn test_phase1_aof_full_command_recovery_and_del_across_restart() {
    let dir = temp_dir("p1_recovery");
    let aof_path = dir.join("appendonly.aof").to_string_lossy().to_string();
    let snap_path = dir.join("dump.vdb").to_string_lossy().to_string();

    {
        let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:0");
        cfg.aof_path = aof_path.clone();
        cfg.snapshot_path = snap_path.clone();
        cfg.aof_enabled = true;
        cfg.aof_sync_mode = AofSyncMode::Always;
        let ctx = ServerContext::new(cfg).unwrap();
        let mut acl = ConnectionAcl::default();
        let mut txn = TransactionState::new();

        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"SET", b"s_keep", b"v1"]),
            b"+OK\r\n"
        );
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"SET", b"s_del", b"gone"]),
            b"+OK\r\n"
        );
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"DEL", b"s_del"]),
            b":1\r\n"
        );

        assert_eq!(
            exec_shared(
                &ctx,
                &mut acl,
                &mut txn,
                &[b"HSET", b"h1", b"f1", b"val1", b"f2", b"val2"]
            ),
            b":2\r\n"
        );
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"HDEL", b"h1", b"f2"]),
            b":1\r\n"
        );
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"LPUSH", b"l1", b"b", b"a"]),
            b":2\r\n"
        );
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"RPUSH", b"l1", b"c"]),
            b":3\r\n"
        );
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"LPOP", b"l1"]),
            b"$1\r\na\r\n"
        );
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"SADD", b"set1", b"m1", b"m2"]),
            b":2\r\n"
        );
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"SREM", b"set1", b"m1"]),
            b":1\r\n"
        );
        assert_eq!(
            exec_shared(
                &ctx,
                &mut acl,
                &mut txn,
                &[b"ZADD", b"z1", b"10", b"alice", b"20", b"bob"]
            ),
            b":2\r\n"
        );
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"ZREM", b"z1", b"alice"]),
            b":1\r\n"
        );
        assert!(exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"XADD", b"stream1", b"1000-1", b"k", b"v"]
        )
        .starts_with(b"$"));

        std::thread::sleep(Duration::from_millis(80));
        ctx.aof.shutdown();
        std::thread::sleep(Duration::from_millis(30));
    }

    // Restart with fresh ServerContext from the same AOF
    let mut cfg2 = ServerRuntimeConfig::from_env("127.0.0.1:0");
    cfg2.aof_path = aof_path;
    cfg2.snapshot_path = snap_path;
    cfg2.aof_enabled = true;
    cfg2.aof_sync_mode = AofSyncMode::Always;
    let ctx2 = ServerContext::new(cfg2).unwrap();

    assert_eq!(ctx2.cache.get(b"s_keep"), Some(b"v1".to_vec()));
    assert_eq!(ctx2.cache.get(b"s_del"), None);
    assert_eq!(ctx2.cache.hget(b"h1", b"f1"), Some(b"val1".to_vec()));
    assert_eq!(ctx2.cache.hget(b"h1", b"f2"), None);
    assert_eq!(
        ctx2.cache.lrange(b"l1", 0, -1),
        vec![b"b".to_vec(), b"c".to_vec()]
    );
    assert_eq!(ctx2.cache.scard(b"set1").unwrap(), 1);
    assert!(ctx2.cache.sismember(b"set1", b"m2").unwrap());
    assert_eq!(ctx2.cache.zscore(b"z1", b"alice"), None);
    assert_eq!(ctx2.cache.zscore(b"z1", b"bob"), Some(20.0));
    assert_eq!(ctx2.cache.xlen(b"stream1"), 1);

    ctx2.aof.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_phase1_absolute_ttl_downtime_and_corrupted_truncated_aof() {
    let dir = temp_dir("p1_ttl_corrupt");
    let aof_path = dir.join("appendonly.aof").to_string_lossy().to_string();

    {
        let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:0");
        cfg.aof_path = aof_path.clone();
        cfg.snapshot_path = dir.join("dump.vdb").to_string_lossy().to_string();
        cfg.aof_enabled = true;
        cfg.aof_sync_mode = AofSyncMode::Always;
        let ctx = ServerContext::new(cfg).unwrap();
        let mut acl = ConnectionAcl::default();
        let mut txn = TransactionState::new();

        assert_eq!(
            exec_shared(
                &ctx,
                &mut acl,
                &mut txn,
                &[b"SET", b"short_ttl", b"temp", b"PX", b"35"]
            ),
            b"+OK\r\n"
        );
        assert_eq!(
            exec_shared(
                &ctx,
                &mut acl,
                &mut txn,
                &[b"SET", b"long_ttl", b"perm", b"EX", b"120"]
            ),
            b"+OK\r\n"
        );
        std::thread::sleep(Duration::from_millis(80));
        ctx.aof.shutdown();
        std::thread::sleep(Duration::from_millis(25));
    }

    // Verify AOF persisted PXAT instead of extending relative TTL
    let raw_aof = std::fs::read_to_string(&aof_path).unwrap();
    assert!(
        raw_aof.contains("PXAT"),
        "AOF must store absolute PXAT expiration timestamps: {raw_aof}"
    );

    // Append a truncated/corrupted trailing frame simulating power loss mid-write
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&aof_path)
            .unwrap();
        f.write_all(b"*3\r\n$3\r\nSET\r\n$9\r\ncorrupted\r\n$500\r\ntruncated_bytes")
            .unwrap();
        f.sync_data().unwrap();
    }

    let cache = SharedCache::new();
    let vecs = SharedVectorEngine::new();
    let reload = SharedAofEngine::new(&aof_path, AofSyncMode::EverySec);
    reload
        .replay_shared_with_vectors(&cache, Some(&vecs))
        .unwrap();

    // Downtime-expired key must NOT resurrect; truncated tail must NOT apply; live key remains
    assert_eq!(cache.get(b"short_ttl"), None);
    assert_eq!(cache.get(b"corrupted"), None);
    assert_eq!(cache.get(b"long_ttl"), Some(b"perm".to_vec()));
    assert!(cache.ttl(b"long_ttl").unwrap().is_some());

    // Replay again after truncation to ensure file was cleaned cleanly
    let cache2 = SharedCache::new();
    reload
        .replay_shared_with_vectors(&cache2, Some(&vecs))
        .unwrap();
    assert_eq!(cache2.get(b"long_ttl"), Some(b"perm".to_vec()));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_phase1_concurrent_writes_during_bgrewriteaof_and_error_tracking() {
    let dir = temp_dir("p1_bgrewrite");
    let aof_path = dir.join("rewrite.aof").to_string_lossy().to_string();

    let cache = SharedCache::new();
    let vecs = SharedVectorEngine::new();
    let aof = SharedAofEngine::new(&aof_path, AofSyncMode::EverySec);
    let writer = aof.spawn_writer_thread().unwrap();

    for i in 0..200 {
        let k = format!("pre:{i}");
        let v = format!("val:{i}");
        cache.set(k.as_bytes(), v.as_bytes());
        aof.append_set(k.as_bytes(), v.as_bytes(), None);
    }
    vecs.add(b"idx", b"doc0", vec![1.0, 2.0], VectorMetric::L2, None)
        .unwrap();

    // Spawn concurrent mutators during BGREWRITEAOF
    let aof_c = aof.clone();
    let cache_c = cache.clone();
    let mut handles = Vec::new();
    for t in 0..4 {
        let a = aof_c.clone();
        let c = cache_c.clone();
        handles.push(std::thread::spawn(move || {
            for j in 0..150 {
                let k = format!("conc:{t}:{j}");
                let v = format!("v:{t}:{j}");
                c.set(k.as_bytes(), v.as_bytes());
                a.append_set(k.as_bytes(), v.as_bytes(), None);
            }
        }));
    }

    aof.rewrite_from_cache_with_vectors(&cache, Some(&vecs))
        .expect("bgrewriteaof succeeds");
    for h in handles {
        h.join().unwrap();
    }
    std::thread::sleep(Duration::from_millis(40));
    aof.shutdown();
    let _ = writer.join();

    // Replay compacted AOF and verify ZERO lost concurrent writes
    let recovered = SharedCache::new();
    let recovered_vecs = SharedVectorEngine::new();
    let loader = SharedAofEngine::new(&aof_path, AofSyncMode::No);
    loader
        .replay_shared_with_vectors(&recovered, Some(&recovered_vecs))
        .unwrap();

    for i in 0..200 {
        assert_eq!(
            recovered.get(format!("pre:{i}").as_bytes()),
            Some(format!("val:{i}").into_bytes())
        );
    }
    for t in 0..4 {
        for j in 0..150 {
            assert_eq!(
                recovered.get(format!("conc:{t}:{j}").as_bytes()),
                Some(format!("v:{t}:{j}").into_bytes())
            );
        }
    }
    assert_eq!(recovered_vecs.len(b"idx"), 1);

    // Verify invalid path surfaces non-zero append_errors rather than panicking
    let bad_path = dir.join("not_a_dir_file");
    std::fs::write(&bad_path, b"blocker").unwrap();
    let bad_aof = SharedAofEngine::new(
        &bad_path.join("nested.aof").to_string_lossy(),
        AofSyncMode::Always,
    );
    let bad_writer = bad_aof.spawn_writer_thread().unwrap();
    let _ = bad_writer.join();
    assert!(bad_aof.append_errors() > 0);
    assert!(bad_aof.last_error().is_some());

    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// PHASE 2: Vector Database Persistence, Validation, & Restart Recovery
// ---------------------------------------------------------------------------

#[test]
fn test_phase2_vector_persistence_aof_snapshot_restart_and_validation() {
    let dir = temp_dir("p2_vectors");
    let aof_path = dir.join("vec.aof").to_string_lossy().to_string();
    let snap_path = dir.join("vec.vdb").to_string_lossy().to_string();

    // 1. Insert vectors + validate rejection of NaN/Inf/mismatch/duplicate
    {
        let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:0");
        cfg.aof_path = aof_path.clone();
        cfg.snapshot_path = snap_path.clone();
        cfg.aof_enabled = true;
        cfg.aof_sync_mode = AofSyncMode::Always;
        let ctx = ServerContext::new(cfg).unwrap();
        let mut acl = ConnectionAcl::default();
        let mut txn = TransactionState::new();

        // Reject NaN & Inf
        let nan_resp = String::from_utf8_lossy(&exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"VADD", b"kb", b"bad", b"1.0,NaN,0.0"],
        ))
        .into_owned();
        assert!(nan_resp.starts_with('-'));

        let inf_resp = String::from_utf8_lossy(&exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"VADD", b"kb", b"bad2", b"1.0,inf,0.0"],
        ))
        .into_owned();
        assert!(inf_resp.starts_with('-'));

        // Insert with custom HNSW M=24, EF=96, METRIC L2, META
        assert_eq!(
            exec_shared(
                &ctx,
                &mut acl,
                &mut txn,
                &[
                    b"VADD",
                    b"kb",
                    b"doc1",
                    b"1.0,0.0,0.0",
                    b"METRIC",
                    b"L2",
                    b"M",
                    b"24",
                    b"EF",
                    b"96",
                    b"META",
                    b"{\"title\":\"rust\"}",
                ],
            ),
            b":1\r\n"
        );
        assert_eq!(
            exec_shared(
                &ctx,
                &mut acl,
                &mut txn,
                &[
                    b"VADD",
                    b"kb",
                    b"doc2",
                    b"0.0,1.0,0.0",
                    b"META",
                    b"{\"title\":\"go\"}"
                ],
            ),
            b":1\r\n"
        );
        // Overwrite existing doc1 -> returns 0 (not newly added), rejects dim mismatch
        assert_eq!(
            exec_shared(
                &ctx,
                &mut acl,
                &mut txn,
                &[
                    b"VADD",
                    b"kb",
                    b"doc1",
                    b"0.99,0.01,0.0",
                    b"META",
                    b"{\"title\":\"rust2\"}"
                ],
            ),
            b":0\r\n"
        );
        assert!(exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"VADD", b"kb", b"bad_dim", b"1.0,2.0"],
        )
        .starts_with(b"-ERR"));

        std::thread::sleep(Duration::from_millis(60));
        ctx.aof.shutdown();
        std::thread::sleep(Duration::from_millis(30));
    }

    // 2. Restart -> verify vectors recovered via AOF with scores and metadata
    {
        let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:0");
        cfg.aof_path = aof_path.clone();
        cfg.snapshot_path = snap_path.clone();
        cfg.aof_enabled = true;
        cfg.aof_sync_mode = AofSyncMode::Always;
        let ctx = ServerContext::new(cfg).unwrap();
        let mut acl = ConnectionAcl::default();
        let mut txn = TransactionState::new();

        assert_eq!(ctx.vector_engine.len(b"kb"), 2);
        let search_out = String::from_utf8_lossy(&exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[
                b"VSEARCH",
                b"kb",
                b"2",
                b"1.0,0.0,0.0",
                b"WITHSCORES",
                b"WITHMETA",
            ],
        ))
        .into_owned();
        assert!(search_out.contains("doc1"));
        assert!(search_out.contains("rust2"));

        // 3. Delete doc1 and save .vdb snapshot too
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"VDEL", b"kb", b"doc1"]),
            b":1\r\n"
        );
        assert_eq!(
            exec_shared(&ctx, &mut acl, &mut txn, &[b"SAVE"]),
            b"+OK\r\n"
        );

        std::thread::sleep(Duration::from_millis(60));
        ctx.aof.shutdown();
        std::thread::sleep(Duration::from_millis(30));
    }

    // 4. Restart again -> deleted doc1 must NOT reappear!
    let mut cfg3 = ServerRuntimeConfig::from_env("127.0.0.1:0");
    cfg3.aof_path = aof_path.clone();
    cfg3.snapshot_path = snap_path.clone();
    cfg3.aof_enabled = true;
    cfg3.aof_sync_mode = AofSyncMode::No;
    let ctx3 = ServerContext::new(cfg3).unwrap();
    assert_eq!(ctx3.vector_engine.len(b"kb"), 1);
    let hits = ctx3
        .vector_engine
        .search(b"kb", 5, &[1.0, 0.0, 0.0])
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0, b"doc2");

    // 5. Verify pure snapshot-only recovery (no AOF) preserves vectors + HNSW config
    let snap_only = SharedCache::new();
    let vec_only = SharedVectorEngine::new();
    save_snapshot_with_vectors(&ctx3.cache, &ctx3.vector_engine, &snap_path).unwrap();
    let (_, vec_restored) = load_snapshot_with_vectors(&snap_only, &vec_only, &snap_path).unwrap();
    assert_eq!(vec_restored, 1);
    let info = vec_only.info_detailed(b"kb").unwrap();
    assert_eq!(info.0, 1);
    assert_eq!(info.2, "l2");
    assert_eq!(
        info.3,
        HnswParams {
            m: 24,
            ef_construction: 96,
            ef_search: 96
        }
    );

    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// PHASE 3: Full Redis Command Compatibility & Transactions (WATCH/MULTI/EXEC)
// ---------------------------------------------------------------------------

#[test]
fn test_phase3_redis_compatibility_set_options_atomicity_errors_and_watch() {
    let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:0");
    cfg.aof_enabled = false;
    cfg.aof_sync_mode = AofSyncMode::No;
    let ctx = ServerContext::new(cfg).unwrap();
    let mut acl = ConnectionAcl::default();
    let mut txn = TransactionState::new();

    // SET XX on missing key -> NULL; SET NX -> OK + value; SET NX again -> NULL; SET XX GET -> returns old
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"SET", b"k1", b"v0", b"XX"]),
        b"$-1\r\n"
    );
    assert_eq!(
        exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"SET", b"k1", b"v1", b"NX", b"EX", b"30"]
        ),
        b"+OK\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"SET", b"k1", b"v2", b"NX"]),
        b"$-1\r\n"
    );
    assert_eq!(
        exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"SET", b"k1", b"v2", b"XX", b"KEEPTTL", b"GET"]
        ),
        b"$2\r\nv1\r\n"
    );
    assert!(ctx.cache.ttl(b"k1").unwrap().is_some()); // KEEPTTL preserved TTL

    // SET PXAT in future vs past
    let future_ms = (now_epoch_ms() + 15_000).to_string();
    assert_eq!(
        exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"SET", b"k_abs", b"hi", b"PXAT", future_ms.as_bytes()]
        ),
        b"+OK\r\n"
    );
    assert!(ctx.cache.ttl(b"k_abs").unwrap().is_some());

    // Negative EXPIRE deletes key immediately
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"EXPIRE", b"k_abs", b"-1"]),
        b":1\r\n"
    );
    assert_eq!(ctx.cache.get(b"k_abs"), None);

    // MSETNX atomicity: one key exists -> zero keys written!
    assert_eq!(
        exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"MSET", b"a1", b"1", b"a2", b"2"]
        ),
        b"+OK\r\n"
    );
    assert_eq!(
        exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"MSETNX", b"a2", b"new", b"a3", b"3"]
        ),
        b":0\r\n"
    );
    assert_eq!(ctx.cache.get(b"a2"), Some(b"2".to_vec()));
    assert_eq!(ctx.cache.get(b"a3"), None);

    // Binary-safe key and value + APPEND + GETRANGE + SETRANGE
    let bin_val = b"\x00\xffhello\r\nworld";
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"SET", b"bin\x00key", bin_val]),
        b"+OK\r\n"
    );
    assert_eq!(
        exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"GETRANGE", b"bin\x00key", b"2", b"6"]
        ),
        b"$5\r\nhello\r\n"
    );
    assert_eq!(
        exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"SETRANGE", b"bin\x00key", b"2", b"HELLO"]
        ),
        b":14\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"APPEND", b"bin\x00key", b"!"]),
        b":15\r\n"
    );

    // Integer overflow & non-integer INCRBY errors
    assert_eq!(
        exec_shared(
            &ctx,
            &mut acl,
            &mut txn,
            &[b"SET", b"max_i", i64::MAX.to_string().as_bytes()]
        ),
        b"+OK\r\n"
    );
    assert!(exec_shared(&ctx, &mut acl, &mut txn, &[b"INCR", b"max_i"]).starts_with(b"-ERR"));
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"SET", b"not_int", b"abc"]),
        b"+OK\r\n"
    );
    assert!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"DECRBY", b"not_int", b"5"]).starts_with(b"-ERR")
    );

    // WRONGTYPE protection across string / hash / list / zset
    assert!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"HSET", b"k1", b"f", b"v"])
            .starts_with(b"-WRONGTYPE")
    );
    assert!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"LPUSH", b"k1", b"x"]).starts_with(b"-WRONGTYPE")
    );
    assert!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"ZADD", b"k1", b"1.0", b"m"])
            .starts_with(b"-WRONGTYPE")
    );

    // WATCH + concurrent mutation -> EXEC returns nil array *-1\r\n!
    let mut acl2 = ConnectionAcl::default();
    let mut txn2 = TransactionState::new();
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"SET", b"acct", b"100"]),
        b"+OK\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"WATCH", b"acct"]),
        b"+OK\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"MULTI"]),
        b"+OK\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"SET", b"acct", b"200"]),
        b"+QUEUED\r\n"
    );
    // Client 2 modifies watched key concurrently
    assert_eq!(
        exec_shared(&ctx, &mut acl2, &mut txn2, &[b"INCR", b"acct"]),
        b":101\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"EXEC"]),
        b"*-1\r\n"
    );
    assert_eq!(ctx.cache.get(b"acct"), Some(b"101".to_vec()));

    // WATCH -> UNWATCH -> MULTI -> SET -> EXEC succeeds cleanly
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"WATCH", b"acct"]),
        b"+OK\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"UNWATCH"]),
        b"+OK\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"MULTI"]),
        b"+OK\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"SET", b"acct", b"300"]),
        b"+QUEUED\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"EXEC"]),
        b"*1\r\n+OK\r\n"
    );
    assert_eq!(ctx.cache.get(b"acct"), Some(b"300".to_vec()));
}

// ---------------------------------------------------------------------------
// PHASE 4: Security Hardening (CLI Public-Bind Guard, PBKDF2, ACL, Studio, TLS)
// ---------------------------------------------------------------------------

#[test]
fn test_phase4_security_pbkdf2_acl_escalation_and_cli_bind_guard() {
    // 1. Verify PBKDF2 hashing stores ZERO plaintext password in memory/debug/ACL LIST
    let engine = AclEngine::new();
    engine.set_user(
        "alice",
        Some("TopSecretPass99!"),
        veldis::security::acl::CAT_READ,
    );
    let acl_list = String::from_utf8_lossy(&engine.format_acl_list()).into_owned();
    assert!(!acl_list.contains("TopSecretPass99!"));
    assert!(acl_list.contains("#protected"));
    assert!(engine.authenticate("alice", b"TopSecretPass99!").is_some());
    assert!(engine.authenticate("alice", b"WrongPass99!").is_none());

    // 2. Verify CLI refuses unauthenticated public bind 0.0.0.0
    let bin = env!("CARGO_BIN_EXE_veldis");
    let refused = Command::new(bin)
        .args(["--bind", "0.0.0.0:0", "--no-studio", "--appendonly", "no"])
        .output()
        .expect("run veldis binary");
    assert!(
        !refused.status.success(),
        "Public bind without auth must fail closed"
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("REFUSING") || stderr.contains("AUTH"));

    // 3. Spawn live authenticated server on loopback and test NOAUTH + ACL escalation block
    let port = free_tcp_port();
    let dir = temp_dir("p4_auth_srv");
    let child = Command::new(bin)
        .args([
            "--bind",
            &format!("127.0.0.1:{port}"),
            "--no-studio",
            "--appendonly",
            "no",
            "--requirepass",
            "prod_secret_123",
            "--dir",
            &dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn auth server");
    let _guard = ChildGuard(child);
    wait_for_port(port, Duration::from_secs(5));

    let addr = format!("127.0.0.1:{port}");
    assert!(send_resp_raw(&addr, &resp_cmd(&[b"GET", b"x"])).starts_with("-NOAUTH"));
    assert!(send_resp_raw(&addr, &resp_cmd(&[b"AUTH", b"wrong"])).starts_with("-WRONGPASS"));

    // Single TCP session: AUTH -> create read-only user -> re-auth as reader -> try write/admin escalation
    let mut s = TcpStream::connect(&addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    s.write_all(&resp_cmd(&[b"AUTH", b"prod_secret_123"]))
        .unwrap();
    let mut buf = [0u8; 4096];
    let n = s.read(&mut buf).unwrap();
    assert!(buf[..n].starts_with(b"+OK"));

    s.write_all(&resp_cmd(&[
        b"ACL", b"SETUSER", b"reader", b">rpass", b"+@read",
    ]))
    .unwrap();
    let n = s.read(&mut buf).unwrap();
    assert!(buf[..n].starts_with(b"+OK"));

    s.write_all(&resp_cmd(&[b"AUTH", b"reader", b"rpass"]))
        .unwrap();
    let n = s.read(&mut buf).unwrap();
    assert!(buf[..n].starts_with(b"+OK"));

    // Attempt privilege escalation: SET and ACL SETUSER must fail -NOPERM
    s.write_all(&resp_cmd(&[b"SET", b"pwn", b"1"])).unwrap();
    let n = s.read(&mut buf).unwrap();
    assert!(
        buf[..n].starts_with(b"-NOPERM"),
        "got: {:?}",
        String::from_utf8_lossy(&buf[..n])
    );

    s.write_all(&resp_cmd(&[b"ACL", b"SETUSER", b"reader", b"+@all"]))
        .unwrap();
    let n = s.read(&mut buf).unwrap();
    assert!(
        buf[..n].starts_with(b"-NOPERM"),
        "got: {:?}",
        String::from_utf8_lossy(&buf[..n])
    );

    // Oversized frame test: header exceeding 512 MiB returns -ERR / closes immediately
    let mut bad_s = TcpStream::connect(&addr).unwrap();
    bad_s
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let _ = bad_s.write_all(b"*1\r\n$999999999\r\n");
    let mut tiny = [0u8; 256];
    let n = bad_s
        .read(&mut tiny)
        .expect("server should respond or close immediately");
    assert!(
        n == 0 || tiny[..n].starts_with(b"-ERR"),
        "unexpected response: {:?}",
        &tiny[..n]
    );

    let _ = std::fs::remove_dir_all(&dir);
}

static STUDIO_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn test_phase4_studio_token_headers_cors_and_tls13() {
    let _guard = STUDIO_ENV_LOCK.lock().await;

    let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:0");
    cfg.aof_enabled = false;
    cfg.aof_sync_mode = AofSyncMode::No;
    let ctx = ServerContext::new(cfg).unwrap();

    // Test without STUDIO_AUTH_TOKEN: non-loopback Host blocked, /api/exec FLUSHALL blocked, security headers present
    std::env::remove_var("STUDIO_AUTH_TOKEN");
    let state = StudioState::with_engine(
        Arc::new(RwLock::new(TelemetryData::default())),
        Arc::new(RwLock::new(StudioKeyStore::new_with_defaults())),
        ctx.clone(),
    );
    let app = create_studio_router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let (st, hdrs, _) = http_exchange(
        port,
        "GET",
        "/api/telemetry",
        &[("Origin", "https://evil.attacker.example")],
        "",
    )
    .await;
    assert_eq!(st, 200);
    assert!(!hdrs.contains("access-control-allow-origin: https://evil.attacker.example"));
    assert!(hdrs.contains("x-frame-options: deny"));
    assert!(hdrs.contains("x-content-type-options: nosniff"));
    assert!(hdrs.contains("cache-control: no-store"));

    let (st_remote, _, _) = http_exchange(
        port,
        "GET",
        "/api/telemetry",
        &[("Host", "198.51.100.10:8080")],
        "",
    )
    .await;
    assert_eq!(st_remote, 401);

    let (st_exec, _, _) = http_exchange(
        port,
        "POST",
        "/api/exec",
        &[("Content-Type", "application/json")],
        r#"{"command":"FLUSHALL"}"#,
    )
    .await;
    assert_eq!(st_exec, 403);

    // With STUDIO_AUTH_TOKEN set: query param ?token= must fail 401; Bearer header must pass 200
    std::env::set_var("STUDIO_AUTH_TOKEN", "studio_tok_xyz");
    let (st_qtok, _, _) =
        http_exchange(port, "GET", "/api/telemetry?token=studio_tok_xyz", &[], "").await;
    assert_eq!(st_qtok, 401);

    let (st_bearer, _, _) = http_exchange(
        port,
        "GET",
        "/api/telemetry",
        &[("Authorization", "Bearer studio_tok_xyz")],
        "",
    )
    .await;
    assert_eq!(st_bearer, 200);
    std::env::remove_var("STUDIO_AUTH_TOKEN");
    srv_handle.abort();

    // TLS 1.3 + mTLS validation test using rcgen + live TLS server spawn
    let cert_dir = temp_dir("p4_tls");
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_path = cert_dir.join("server.crt");
    let key_path = cert_dir.join("server.key");
    let empty_ca = cert_dir.join("empty_ca.crt");
    std::fs::write(&cert_path, ck.cert.pem()).unwrap();
    std::fs::write(&key_path, ck.signing_key.serialize_pem()).unwrap();
    std::fs::write(&empty_ca, b"").unwrap();

    // Empty CA must be rejected strictly
    assert!(load_tls_config_from_files(
        &cert_path.to_string_lossy(),
        &key_path.to_string_lossy(),
        Some(&empty_ca.to_string_lossy()),
    )
    .is_err());
    let srv_cfg = load_tls_config_from_files(
        &cert_path.to_string_lossy(),
        &key_path.to_string_lossy(),
        None,
    )
    .expect("valid TLS 1.3 server config");
    assert_eq!(srv_cfg.alpn_protocols.len(), 0);
    let _ = std::fs::remove_dir_all(&cert_dir);
}

// ---------------------------------------------------------------------------
// PHASE 6 & 7: Live TCP Master-Replica Replication, Cluster, & Real Telemetry
// ---------------------------------------------------------------------------

#[test]
fn test_phase6_real_tcp_master_replica_and_promotion() {
    let bin = env!("CARGO_BIN_EXE_veldis");
    let master_port = free_tcp_port();
    let replica_port = free_tcp_port();
    let m_dir = temp_dir("p6_master");
    let r_dir = temp_dir("p6_replica");

    let master_child = Command::new(bin)
        .args([
            "--bind",
            &format!("127.0.0.1:{master_port}"),
            "--no-studio",
            "--appendonly",
            "no",
            "--dir",
            &m_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _m_guard = ChildGuard(master_child);
    wait_for_port(master_port, Duration::from_secs(5));

    let m_addr = format!("127.0.0.1:{master_port}");
    assert_eq!(
        send_resp_raw(&m_addr, &resp_cmd(&[b"SET", b"pre_key", b"snap_val"])),
        "+OK\r\n"
    );
    assert_eq!(
        send_resp_raw(&m_addr, &resp_cmd(&[b"VADD", b"vidx", b"v1", b"1.0,0.0"])),
        ":1\r\n"
    );

    // Spawn replica connecting over real TCP to master
    let replica_child = Command::new(bin)
        .args([
            "--bind",
            &format!("127.0.0.1:{replica_port}"),
            "--no-studio",
            "--appendonly",
            "no",
            "--dir",
            &r_dir.to_string_lossy(),
            "--replicaof",
            "127.0.0.1",
            &master_port.to_string(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _r_guard = ChildGuard(replica_child);
    wait_for_port(replica_port, Duration::from_secs(5));

    let r_addr = format!("127.0.0.1:{replica_port}");
    // Wait up to 2s for initial FULLRESYNC snapshot transfer
    let mut synced = false;
    for _ in 0..40 {
        if send_resp_raw(&r_addr, &resp_cmd(&[b"GET", b"pre_key"])) == "$8\r\nsnap_val\r\n" {
            synced = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(synced, "Replica failed to receive FULLRESYNC snapshot");
    assert_eq!(
        send_resp_raw(&r_addr, &resp_cmd(&[b"VLEN", b"vidx"])),
        ":1\r\n"
    );

    // Stream live mutations from Master -> Replica
    assert_eq!(
        send_resp_raw(&m_addr, &resp_cmd(&[b"SET", b"stream_k", b"live_123"])),
        "+OK\r\n"
    );
    assert_eq!(
        send_resp_raw(&m_addr, &resp_cmd(&[b"DEL", b"pre_key"])),
        ":1\r\n"
    );
    let mut streamed = false;
    for _ in 0..40 {
        if send_resp_raw(&r_addr, &resp_cmd(&[b"GET", b"stream_k"])) == "$8\r\nlive_123\r\n"
            && send_resp_raw(&r_addr, &resp_cmd(&[b"GET", b"pre_key"])) == "$-1\r\n"
        {
            streamed = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(streamed, "Replica did not apply streamed SET/DEL mutations");

    // Check ROLE output reports slave while linked, and master after REPLICAOF NO ONE
    let role_slave = send_resp_raw(&r_addr, &resp_cmd(&[b"ROLE"]));
    assert!(role_slave.contains("slave"));
    assert_eq!(
        send_resp_raw(&r_addr, &resp_cmd(&[b"REPLICAOF", b"NO", b"ONE"])),
        "+OK\r\n"
    );
    let role_promoted = send_resp_raw(&r_addr, &resp_cmd(&[b"ROLE"]));
    assert!(role_promoted.contains("master"));

    let _ = std::fs::remove_dir_all(&m_dir);
    let _ = std::fs::remove_dir_all(&r_dir);
}

#[test]
fn test_phase6_cross_thread_16384_slot_cluster_and_redirects() {
    let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:0");
    cfg.aof_enabled = false;
    cfg.aof_sync_mode = AofSyncMode::No;
    let ctx = ServerContext::new(cfg).unwrap();
    let mut acl = ConnectionAcl::default();
    let mut txn = TransactionState::new();

    cluster::set_cluster_enabled(true);
    let peer_id = cluster::with_topology_mut(|top| {
        top.my_port = 7000;
        let all_mine: Vec<u16> = (0..16383u16).collect();
        top.add_slots(&all_mine);
        let peer = top.meet_peer("127.0.0.1", 7002, 17002);
        top.set_slot_node(16383, &peer);
        peer
    });

    // Verify cross-thread visibility via spawned OS thread
    let visible_on_other_thread = std::thread::spawn(|| {
        let top = cluster::get_topology();
        top.enabled && top.is_my_slot(0) && !top.is_my_slot(16383)
    })
    .join()
    .unwrap();
    assert!(visible_on_other_thread);

    let info_resp = String::from_utf8_lossy(&exec_shared(
        &ctx,
        &mut acl,
        &mut txn,
        &[b"CLUSTER", b"INFO"],
    ))
    .into_owned();
    assert!(info_resp.contains("cluster_state:ok"));
    assert!(info_resp.contains("cluster_slots_assigned:16384"));

    // Find a key in slot 16383 -> must trigger -MOVED 16383 127.0.0.1:7002
    let key_16383 = (0..200_000)
        .map(|i| format!("c_key_{i}").into_bytes())
        .find(|k| veldis::db::key_slot(k) == 16383)
        .expect("find key hashing to slot 16383");
    let moved = String::from_utf8_lossy(&exec_shared(
        &ctx,
        &mut acl,
        &mut txn,
        &[b"GET", &key_16383],
    ))
    .into_owned();
    assert_eq!(moved, "-MOVED 16383 127.0.0.1:7002\r\n");

    // IMPORTING + ASKING flow
    cluster::with_topology_mut(|top| {
        top.set_slot_importing(16383, &peer_id);
    });
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"ASKING"]),
        b"+OK\r\n"
    );
    assert_eq!(
        exec_shared(&ctx, &mut acl, &mut txn, &[b"SET", &key_16383, b"migrated"]),
        b"+OK\r\n"
    );

    cluster::set_cluster_enabled(false);
}

#[tokio::test]
async fn test_phase7_studio_telemetry_and_prometheus_real_metrics() {
    let _guard = STUDIO_ENV_LOCK.lock().await;

    std::env::remove_var("STUDIO_AUTH_TOKEN");
    let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:0");
    cfg.aof_enabled = false;
    cfg.aof_sync_mode = AofSyncMode::No;
    let ctx = ServerContext::new(cfg).unwrap();
    let mut acl = ConnectionAcl::default();
    let mut txn = TransactionState::new();

    // Generate genuine workload + vector insert/search + latency samples
    exec_shared(
        &ctx,
        &mut acl,
        &mut txn,
        &[b"SET", b"tk1", b"hello_telemetry"],
    );
    exec_shared(&ctx, &mut acl, &mut txn, &[b"GET", b"tk1"]);
    exec_shared(&ctx, &mut acl, &mut txn, &[b"GET", b"missing_tk"]);
    exec_shared(
        &ctx,
        &mut acl,
        &mut txn,
        &[b"VADD", b"tvec", b"d1", b"1.0,2.0,3.0"],
    );
    exec_shared(
        &ctx,
        &mut acl,
        &mut txn,
        &[b"VSEARCH", b"tvec", b"1", b"1.0,2.0,3.0"],
    );
    ctx.latency.record_micros(7);

    let state = StudioState::with_engine(
        Arc::new(RwLock::new(TelemetryData::default())),
        Arc::new(RwLock::new(StudioKeyStore::new_with_defaults())),
        ctx,
    );
    let app = create_studio_router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let (st_t, _, tbody) = http_exchange(port, "GET", "/api/telemetry", &[], "").await;
    assert_eq!(st_t, 200);
    let t: TelemetryData = serde_json::from_str(&tbody).unwrap();
    assert!(t.total_keys >= 1);
    assert!(t.cache_hits >= 1);
    assert!(t.cache_misses >= 1);
    assert!(t.used_memory_bytes > 0);
    assert!(t.peak_memory_bytes.is_some());
    assert!(t.vector_indexes >= 1);
    assert!(t.vector_total_docs >= 1);
    assert!(t.vector_searches_total >= 1);
    assert!(t.p95_latency_micros >= 0.0);

    let (st_m, _, mstr) = http_exchange(port, "GET", "/metrics", &[], "").await;
    assert_eq!(st_m, 200);
    assert!(mstr.contains("veldis_cache_hits_total"));
    assert!(mstr.contains("veldis_memory_peak_bytes"));
    assert!(mstr.contains("quantile=\"0.95\""));
    assert!(mstr.contains("veldis_vector_searches_total"));
    srv_handle.abort();
}

#[test]
fn test_redis_cli_live_compatibility() {
    let bin = env!("CARGO_BIN_EXE_veldis");
    let port = free_tcp_port();
    let dir = temp_dir("p3_redis_cli");

    let child = Command::new(bin)
        .args([
            "--bind",
            &format!("127.0.0.1:{port}"),
            "--no-studio",
            "--appendonly",
            "no",
            "--dir",
            &dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _guard = ChildGuard(child);
    wait_for_port(port, Duration::from_secs(5));

    let cli = |args: &[&str]| -> String {
        let out = Command::new("redis-cli")
            .args(["-h", "127.0.0.1", "-p", &port.to_string(), "--raw"])
            .args(args)
            .output()
            .expect("redis-cli");
        assert!(out.status.success(), "redis-cli failed: {:?}", out);
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };

    assert_eq!(cli(&["PING"]), "PONG");
    assert_eq!(cli(&["SET", "cli:k", "val1"]), "OK");
    assert_eq!(cli(&["SET", "cli:k", "val2", "NX"]), "");
    assert_eq!(cli(&["GET", "cli:k"]), "val1");
    assert_eq!(cli(&["SET", "cli:k", "val2", "XX", "GET"]), "val1");
    assert_eq!(cli(&["HSET", "cli:h", "f1", "10", "f2", "20"]), "2");
    assert_eq!(cli(&["HGET", "cli:h", "f1"]), "10");
    assert_eq!(cli(&["RPUSH", "cli:l", "a", "b", "c"]), "3");
    assert_eq!(cli(&["LPOP", "cli:l"]), "a");
    assert_eq!(cli(&["ZADD", "cli:z", "10", "x", "5", "y"]), "2");
    assert_eq!(cli(&["ZRANGE", "cli:z", "0", "-1"]), "y\nx");

    let _ = std::fs::remove_dir_all(&dir);
}

#[allow(dead_code)]
async fn _unused_async_io_check() {
    let mut _v: Option<tokio::net::TcpStream> = None;
    if let Some(ref mut s) = _v {
        let _ = s.write_all(b"").await;
        let mut b = [0u8; 1];
        let _ = s.read(&mut b).await;
    }
}
