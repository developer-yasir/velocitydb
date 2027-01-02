//! Integration tests for the embedded Veldis Studio HTTP & WebSocket Server (Axum + Tokio)

use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;
use veldis::network::{ServerContext, ServerRuntimeConfig};
use veldis::studio_api::{
    create_studio_router, KeyMetadataDto, StudioKeyStore, StudioState, TelemetryData,
};

#[tokio::test]
async fn test_studio_telemetry_defaults_and_mutation() {
    let telemetry = Arc::new(RwLock::new(TelemetryData::default()));
    let key_store = Arc::new(RwLock::new(StudioKeyStore::new_with_defaults()));

    let state = StudioState::new(telemetry.clone(), key_store.clone());

    // Verify initial telemetry
    {
        let t = state.telemetry.read().await;
        assert_eq!(t.cluster_state, "ok");
        assert_eq!(t.cluster_slots_assigned, 16384);
        assert_eq!(t.rps, 0);
        assert!(!t.cpu_cores.is_empty());
    }

    // Mutate telemetry state
    {
        let mut t = state.telemetry.write().await;
        t.rps = 492368;
        t.p99_latency_micros = 42.0;
        t.eviction_count += 100;
    }

    // Assert mutation visible through shared state
    {
        let t = state.telemetry.read().await;
        assert_eq!(t.rps, 492368);
        assert_eq!(t.p99_latency_micros, 42.0);
        assert_eq!(t.eviction_count, 100);
    }
}

#[tokio::test]
async fn test_studio_key_store_crud_lifecycle() {
    let key_store = Arc::new(RwLock::new(StudioKeyStore::new_with_defaults()));

    // 1. Initial defaults
    {
        let store = key_store.read().await;
        assert!(store
            .keys
            .contains_key("{tenant:101}session:user_token:9941"));
        assert_eq!(store.keys.len(), 6);
    }

    // 2. Insert new key with CRC16 slot calculation
    let test_key = "{tenant:999}payment:tx_4821";
    let slot = veldis::db::key_slot(test_key.as_bytes());
    let target_node = if slot < 5462 {
        "node-01:6379"
    } else if slot < 10923 {
        "node-02:6380"
    } else {
        "node-03:6381"
    };

    let record = KeyMetadataDto {
        key: test_key.to_string(),
        key_type: "string".to_string(),
        slot,
        target_node: target_node.to_string(),
        ttl_seconds: Some(3600),
        size_bytes: 48,
        value: "{\"status\":\"approved\"}".to_string(),
        last_accessed: "Just now".to_string(),
    };

    {
        let mut store = key_store.write().await;
        store.keys.insert(test_key.to_string(), record);
        assert_eq!(store.keys.len(), 7);
    }

    // 3. Update key value and TTL
    {
        let mut store = key_store.write().await;
        let entry = store.keys.get_mut(test_key).expect("Key must exist");
        entry.value = "{\"status\":\"settled\"}".to_string();
        entry.ttl_seconds = None; // Make persistent
    }

    // 4. Assert update
    {
        let store = key_store.read().await;
        let entry = store.keys.get(test_key).expect("Key must exist");
        assert_eq!(entry.value, "{\"status\":\"settled\"}");
        assert_eq!(entry.ttl_seconds, None);
    }

    // 5. Delete key
    {
        let mut store = key_store.write().await;
        let removed = store.keys.remove(test_key);
        assert!(removed.is_some());
        assert_eq!(store.keys.len(), 6);
    }
}

#[tokio::test]
async fn test_studio_router_construction_and_live_exec() {
    let telemetry = Arc::new(RwLock::new(TelemetryData::default()));
    let key_store = Arc::new(RwLock::new(StudioKeyStore::new_with_defaults()));
    let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:6399");
    cfg.aof_enabled = false;
    cfg.aof_sync_mode = veldis::aof::AofSyncMode::No;
    let ctx = ServerContext::new(cfg).expect("build test server context");

    let state = StudioState::with_engine(telemetry, key_store, ctx);
    let app = create_studio_router(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 1. Check /api/health returns live client_port 6399
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET /api/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).await.unwrap();
    assert!(resp.contains("200 OK"));
    assert!(resp.contains("\"client_port\":6399"));

    // 2. Execute SET via POST /api/exec
    let body_set = r#"{"command":"SET studio_test_key hello_world"}"#;
    let req_set = format!(
        "POST /api/exec HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body_set.len(),
        body_set
    );
    let mut stream2 = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream2.write_all(req_set.as_bytes()).await.unwrap();
    let mut resp2 = String::new();
    stream2.read_to_string(&mut resp2).await.unwrap();
    assert!(resp2.contains("200 OK"));
    assert!(resp2.contains("\"output\":\"OK\""));

    // 3. Execute GET via POST /api/exec
    let body_get = r#"{"command":"GET studio_test_key"}"#;
    let req_get = format!(
        "POST /api/exec HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body_get.len(),
        body_get
    );
    let mut stream3 = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream3.write_all(req_get.as_bytes()).await.unwrap();
    let mut resp3 = String::new();
    stream3.read_to_string(&mut resp3).await.unwrap();
    assert!(resp3.contains("200 OK"));
    assert!(resp3.contains("hello_world"));

    server.abort();
}

async fn send_http(addr: std::net::SocketAddr, req: &str) -> String {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).await.unwrap();
    resp
}

async fn exec_studio(addr: std::net::SocketAddr, cmd: &str) -> String {
    let body = format!("{{\"command\":{}}}", serde_json::to_string(cmd).unwrap());
    let req = format!(
        "POST /api/exec HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    send_http(addr, &req).await
}

#[tokio::test]
async fn test_studio_metrics_readyz_and_v2_commands() {
    let temp_dir =
        std::env::temp_dir().join(format!("veldis_v2_studio_test_{}", std::process::id()));
    let _ = std::fs::create_dir_all(&temp_dir);

    let telemetry = Arc::new(RwLock::new(TelemetryData::default()));
    let key_store = Arc::new(RwLock::new(StudioKeyStore::new_with_defaults()));
    let mut cfg = ServerRuntimeConfig::from_env("127.0.0.1:6499");
    cfg.aof_enabled = true;
    cfg.aof_sync_mode = veldis::aof::AofSyncMode::EverySec;
    cfg.aof_path = temp_dir.join("test.aof").to_string_lossy().into_owned();
    cfg.snapshot_path = temp_dir.join("test.vdb").to_string_lossy().into_owned();

    let ctx = ServerContext::new(cfg.clone()).expect("build test server context");
    let state = StudioState::with_engine(telemetry, key_store, ctx);
    let app = create_studio_router(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 1. Check /readyz
    let ready_resp = send_http(
        addr,
        "GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(ready_resp.contains("200 OK"), "readyz failed: {ready_resp}");
    assert!(
        ready_resp.ends_with("ready\n"),
        "unexpected readyz body: {ready_resp}"
    );

    // 2. Execute v2.0 Set, String, Hash, ZSet, Vector, Lua, and Snapshot commands via /api/exec
    assert!(exec_studio(addr, "SADD v2:tags rust fast vector")
        .await
        .contains("3"));
    assert!(exec_studio(addr, "SISMEMBER v2:tags rust")
        .await
        .contains("1"));
    assert!(exec_studio(addr, "SCARD v2:tags").await.contains("3"));
    assert!(exec_studio(addr, "APPEND v2:msg hello").await.contains("5"));
    assert!(exec_studio(addr, "APPEND v2:msg _world")
        .await
        .contains("11"));
    assert!(exec_studio(addr, "STRLEN v2:msg").await.contains("11"));
    assert!(exec_studio(addr, "GETDEL v2:msg")
        .await
        .contains("hello_world"));
    assert!(exec_studio(addr, "HSET v2:user score 10 name alice")
        .await
        .contains("2"));
    assert!(exec_studio(addr, "HINCRBY v2:user score 5")
        .await
        .contains("15"));
    assert!(exec_studio(addr, "ZADD v2:lb 100 p1 200 p2")
        .await
        .contains("2"));
    assert!(exec_studio(addr, "ZINCRBY v2:lb 50 p1")
        .await
        .contains("150"));
    assert!(exec_studio(addr, "ZRANK v2:lb p1").await.contains("0"));
    assert!(exec_studio(addr, "VADD vec:docs doc1 [1.0,0.0,0.0]")
        .await
        .contains("1"));
    assert!(
        exec_studio(addr, "VSEARCH vec:docs 1 [0.95,0.05,0.0] WITHSCORES")
            .await
            .contains("doc1")
    );
    assert!(exec_studio(
        addr,
        "EVAL \"return redis.call('INCR', KEYS[1])\" 1 lua:cnt"
    )
    .await
    .contains("1"));
    assert!(exec_studio(addr, "SAVE").await.contains("OK"));
    assert!(exec_studio(addr, "BGREWRITEAOF")
        .await
        .contains("Background append only file rewriting started"));

    // Wait briefly for BGREWRITEAOF background thread
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;

    // 3. Check Prometheus /metrics reflects live v2.0 metrics
    let metrics_resp = send_http(
        addr,
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(metrics_resp.contains("200 OK"));
    assert!(metrics_resp.contains("veldis_info{version=\"2.1.0\""));
    assert!(metrics_resp.contains("veldis_vector_indexes_total 1"));
    assert!(metrics_resp.contains("veldis_vectors_total 1"));
    assert!(metrics_resp.contains("veldis_lua_scripts_cached 1"));
    assert!(metrics_resp.contains("veldis_keys_total"));

    server.abort();

    // 4. Verify snapshot persistence across ServerContext reload
    let mut cfg_reload = cfg.clone();
    cfg_reload.aof_enabled = false;
    let ctx_reload = ServerContext::new(cfg_reload).expect("reload from snapshot");
    assert_eq!(ctx_reload.cache.scard(b"v2:tags").unwrap(), 3);
    assert_eq!(
        ctx_reload.cache.get(b"lua:cnt").as_deref(),
        Some(b"1".as_slice())
    );

    let _ = std::fs::remove_dir_all(&temp_dir);
}
