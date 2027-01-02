//! Embedded HTTP & WebSocket Server for Veldis Studio (Axum + Tokio)
//!
//! # Architecture:
//! - Runs on a dedicated management background thread running Tokio on port 8080 (or `STUDIO_BIND_ADDR`).
//! - Complete isolation from the Glommio / io_uring data plane (zero impact on Redis hot paths).
//! - Streams live telemetry over `/ws/telemetry` at 500ms intervals using `ServerContext` atomics and `/proc/self/statm`.
//! - Provides REST endpoints at `/api/keys` and `/api/exec` backed directly by live `SharedCache` + `SharedAofEngine`.

use axum::{
    body::Body,
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Request, State,
    },
    http::{header, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::RwLock;
use tower_http::cors::CorsLayer;

/// Real-time engine telemetry broadcasted via WebSocket at 500ms intervals.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryData {
    #[serde(default)]
    pub timestamp_ms: u64,
    pub rps: u64,
    #[serde(default = "default_p50_latency")]
    pub p50_latency_micros: f64,
    pub p99_latency_micros: f64,
    pub memory_bytes: usize,
    #[serde(default)]
    pub used_memory_bytes: usize,
    pub max_memory_bytes: usize,
    pub eviction_count: u64,
    pub active_connections: usize,
    pub total_keys: usize,
    pub cluster_state: String,
    pub cluster_slots_assigned: u16,
    pub cpu_cores: Vec<CoreTelemetryDto>,
}

fn default_p50_latency() -> f64 {
    0.0
}

impl Default for TelemetryData {
    fn default() -> Self {
        let num_shards = std::env::var("VELDIS_SHARDS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(16)
            });

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let cpu_cores = (0..num_shards)
            .map(|i| CoreTelemetryDto {
                core_id: i,
                cpu_percent: 0,
                load_percent: 0,
                ops_sec: 0,
                sqe_depth: 0,
                cqe_pending: 0,
                keys_count: 0,
                is_leader: i == 0,
            })
            .collect();

        Self {
            timestamp_ms: now_ms,
            rps: 0,
            p50_latency_micros: 0.0,
            p99_latency_micros: 0.0,
            memory_bytes: 0,
            used_memory_bytes: 0,
            max_memory_bytes: 0,
            eviction_count: 0,
            active_connections: 0,
            total_keys: 0,
            cluster_state: "ok".to_string(),
            cluster_slots_assigned: 16_384,
            cpu_cores,
        }
    }
}

/// Telemetry metrics for an individual pinned CPU core.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoreTelemetryDto {
    pub core_id: usize,
    pub cpu_percent: u8,
    #[serde(default)]
    pub load_percent: u8,
    pub ops_sec: u64,
    pub sqe_depth: usize,
    #[serde(default)]
    pub cqe_pending: usize,
    #[serde(default)]
    pub keys_count: usize,
    pub is_leader: bool,
}

/// Key metadata model exposed via the REST API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyMetadataDto {
    pub key: String,
    pub key_type: String,
    pub slot: u16,
    pub target_node: String,
    pub ttl_seconds: Option<u64>,
    pub size_bytes: usize,
    pub value: String,
    pub last_accessed: String,
}

/// Concurrent key store shared between the management HTTP plane and standalone tests.
#[derive(Debug, Default)]
pub struct StudioKeyStore {
    pub keys: HashMap<String, KeyMetadataDto>,
}

impl StudioKeyStore {
    /// Creates a key store pre-populated with default enterprise demonstration records.
    pub fn new_with_defaults() -> Self {
        let mut keys = HashMap::new();

        let default_items = vec![
            (
                "{tenant:101}session:user_token:9941",
                "string",
                4921,
                "node-01:6379",
                Some(3412),
                256,
                "{\"tenant_id\":101,\"role\":\"enterprise_admin\"}",
            ),
            (
                "{user:8912}profile_metadata",
                "hash",
                8195,
                "node-02:6380",
                None,
                1048,
                "{\"name\":\"Yasir Saleem\",\"tier\":\"Apache2_Enterprise\"}",
            ),
            (
                "{orders:queue}pending_checkouts",
                "list",
                2100,
                "node-01:6379",
                Some(86400),
                4096,
                "[\"order_991\",\"order_992\",\"order_993\"]",
            ),
            (
                "{game:leaderboard}season_14_scores",
                "zset",
                14201,
                "node-03:6381",
                None,
                8192,
                "[{\"node-01\":24570000},{\"node-02\":18450000}]",
            ),
            (
                "{stream:events}telemetry_ingest_v1",
                "stream",
                1284,
                "node-01:6379",
                None,
                32768,
                "{\"stream_id\":\"1731057400000-0\",\"type\":\"telemetry\"}",
            ),
            (
                "{analytics:daily}active_users_bitmap",
                "bitmap",
                3410,
                "node-01:6379",
                Some(43200),
                65536,
                "1101001010110001010111001",
            ),
        ];

        for (k, k_type, slot, node, ttl, size, val) in default_items {
            keys.insert(
                k.to_string(),
                KeyMetadataDto {
                    key: k.to_string(),
                    key_type: k_type.to_string(),
                    slot,
                    target_node: node.to_string(),
                    ttl_seconds: ttl,
                    size_bytes: size,
                    value: val.to_string(),
                    last_accessed: "Just now".to_string(),
                },
            );
        }

        Self { keys }
    }
}

/// Shared state injected into Axum route handlers.
#[derive(Clone)]
pub struct StudioState {
    pub telemetry: Arc<RwLock<TelemetryData>>,
    pub key_store: Arc<RwLock<StudioKeyStore>>,
    pub engine: Option<crate::network::ServerContext>,
}

impl StudioState {
    /// Constructs a standalone `StudioState` backed by the in-memory `StudioKeyStore`.
    pub fn new(
        telemetry: Arc<RwLock<TelemetryData>>,
        key_store: Arc<RwLock<StudioKeyStore>>,
    ) -> Self {
        Self {
            telemetry,
            key_store,
            engine: None,
        }
    }

    /// Constructs a `StudioState` connected directly to the live `ServerContext`.
    pub fn with_engine(
        telemetry: Arc<RwLock<TelemetryData>>,
        key_store: Arc<RwLock<StudioKeyStore>>,
        engine: crate::network::ServerContext,
    ) -> Self {
        Self {
            telemetry,
            key_store,
            engine: Some(engine),
        }
    }
}

// -----------------------------------------------------------------------------
// Request / Response DTOs
// -----------------------------------------------------------------------------

fn default_key_type() -> String {
    "string".to_string()
}

#[derive(Debug, Deserialize)]
pub struct CreateKeyRequest {
    pub key: String,
    pub value: String,
    #[serde(default = "default_key_type")]
    pub key_type: String,
    pub ttl_seconds: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateKeyRequest {
    pub value: String,
    pub ttl_seconds: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub service: &'static str,
    pub version: &'static str,
    pub client_port: u16,
    pub studio_port: u16,
    pub uptime_seconds: u64,
    pub tls_enabled: bool,
    pub aof_enabled: bool,
    pub auth_required: bool,
}

#[derive(Debug, Deserialize)]
pub struct ExecRequest {
    pub command: String,
}

#[derive(Debug, Serialize)]
pub struct ExecResponse {
    pub output: String,
    pub error: Option<String>,
    pub latency_micros: f64,
}

// -----------------------------------------------------------------------------
// Helpers & Security Middleware
// -----------------------------------------------------------------------------

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn resolve_studio_token() -> Option<String> {
    std::env::var("STUDIO_AUTH_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

async fn studio_auth_middleware(req: Request<Body>, next: Next) -> Response {
    let Some(expected) = resolve_studio_token() else {
        return next.run(req).await;
    };

    if req.uri().path() == "/api/health" {
        return next.run(req).await;
    }

    let bearer = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim);

    let query_token = req.uri().query().and_then(|q| {
        q.split('&')
            .filter_map(|pair| pair.split_once('='))
            .find(|(k, _)| *k == "token")
            .map(|(_, v)| v)
    });

    let authorized = bearer
        .or(query_token)
        .is_some_and(|tok| constant_time_eq(tok.as_bytes(), expected.as_bytes()));

    if authorized {
        next.run(req).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({ "error": "Unauthorized: invalid or missing STUDIO_AUTH_TOKEN" })),
        )
            .into_response()
    }
}

fn read_process_rss_bytes() -> Option<usize> {
    let raw = std::fs::read_to_string("/proc/self/statm").ok()?;
    let rss_pages = raw.split_whitespace().nth(1)?.parse::<usize>().ok()?;
    Some(rss_pages.saturating_mul(4096))
}

fn collect_live_telemetry(
    state: &StudioState,
    prev_total_ops: &mut u64,
    prev_core_ops: &mut Vec<u64>,
    elapsed_secs: f64,
) -> TelemetryData {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    if let Some(ref ctx) = state.engine {
        let total_ops = crate::network::GLOBAL_TOTAL_OPS.load(Ordering::Relaxed);
        let delta_ops = total_ops.saturating_sub(*prev_total_ops);
        *prev_total_ops = total_ops;
        let rps = ((delta_ops as f64) / elapsed_secs.max(0.05)).round() as u64;

        let active_conns = crate::network::GLOBAL_ACTIVE_CONNS.load(Ordering::Relaxed);
        let (p50, p99) = ctx.latency.p50_p99_micros();
        let cache_mem = ctx.cache.memory_usage();
        let used_mem = read_process_rss_bytes().unwrap_or(cache_mem);
        let max_mem = ctx.cache.max_memory();
        let evictions = ctx.cache.evictions_count() as u64;
        let total_keys = ctx.cache.len();

        let num_cores = ctx.core_ops.len().max(1);
        if prev_core_ops.len() != num_cores {
            prev_core_ops.resize(num_cores, 0);
        }

        let mut cpu_cores = Vec::with_capacity(num_cores);
        let keys_per_core_est = total_keys / num_cores;
        for (i, counter) in ctx.core_ops.iter().enumerate() {
            let cur = counter.0.load(Ordering::Relaxed);
            let delta = cur.saturating_sub(prev_core_ops[i]);
            prev_core_ops[i] = cur;
            let core_rps = ((delta as f64) / elapsed_secs.max(0.05)).round() as u64;
            let load_pct = if core_rps == 0 {
                0
            } else {
                ((core_rps as f64 / 500_000.0) * 100.0).clamp(1.0, 100.0) as u8
            };
            cpu_cores.push(CoreTelemetryDto {
                core_id: i,
                cpu_percent: load_pct,
                load_percent: load_pct,
                ops_sec: core_rps,
                sqe_depth: 0,
                cqe_pending: 0,
                keys_count: keys_per_core_est,
                is_leader: i == 0,
            });
        }

        let (cluster_state, cluster_slots_assigned) = if crate::cluster::is_cluster_enabled() {
            let top = crate::cluster::get_topology();
            let assigned = top.slot_owners.iter().filter(|s| s.is_some()).count() as u16;
            let st = if assigned as usize == crate::cluster::TOTAL_SLOTS {
                "ok"
            } else {
                "fail"
            };
            (st.to_string(), assigned)
        } else {
            ("ok".to_string(), 16_384)
        };

        TelemetryData {
            timestamp_ms: now_ms,
            rps,
            p50_latency_micros: p50,
            p99_latency_micros: p99,
            memory_bytes: cache_mem,
            used_memory_bytes: used_mem,
            max_memory_bytes: max_mem,
            eviction_count: evictions,
            active_connections: active_conns,
            total_keys,
            cluster_state,
            cluster_slots_assigned,
            cpu_cores,
        }
    } else {
        let mut fallback = TelemetryData {
            timestamp_ms: now_ms,
            ..Default::default()
        };
        fallback.active_connections = crate::network::GLOBAL_ACTIVE_CONNS.load(Ordering::Relaxed);
        fallback
    }
}

fn snapshot_to_dto(snap: crate::db::KeySnapshot, port: u16) -> KeyMetadataDto {
    let key_str = String::from_utf8_lossy(&snap.key).into_owned();
    let slot = crate::db::key_slot(&snap.key);
    KeyMetadataDto {
        key: key_str,
        key_type: snap.key_type.to_string(),
        slot,
        target_node: format!("127.0.0.1:{port}"),
        ttl_seconds: snap.ttl_seconds,
        size_bytes: snap.size_bytes,
        value: snap.preview_value,
        last_accessed: "Just now".to_string(),
    }
}

// -----------------------------------------------------------------------------
// Route Handlers
// -----------------------------------------------------------------------------

async fn health_handler(State(state): State<StudioState>) -> Json<HealthResponse> {
    if let Some(ref ctx) = state.engine {
        Json(HealthResponse {
            status: "ok",
            service: "veldis-studio-api",
            version: env!("CARGO_PKG_VERSION"),
            client_port: ctx.client_port,
            studio_port: ctx.studio_port,
            uptime_seconds: ctx.start_time.elapsed().as_secs(),
            tls_enabled: ctx.config.tls_config.is_some(),
            aof_enabled: ctx.aof.is_enabled(),
            auth_required: ctx.acl.is_auth_required(),
        })
    } else {
        Json(HealthResponse {
            status: "ok",
            service: "veldis-studio-api",
            version: env!("CARGO_PKG_VERSION"),
            client_port: crate::network::DEFAULT_PORT,
            studio_port: 8080,
            uptime_seconds: 0,
            tls_enabled: false,
            aof_enabled: false,
            auth_required: false,
        })
    }
}

async fn telemetry_snapshot_handler(State(state): State<StudioState>) -> Json<TelemetryData> {
    let t = state.telemetry.read().await;
    Json(t.clone())
}

async fn exec_command_handler(
    State(state): State<StudioState>,
    Json(payload): Json<ExecRequest>,
) -> impl IntoResponse {
    let Some(ref ctx) = state.engine else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ExecResponse {
                output: String::new(),
                error: Some("Engine context not attached to Studio server".to_string()),
                latency_micros: 0.0,
            }),
        );
    };

    let t0 = std::time::Instant::now();
    match crate::network::execute_resp_line_for_studio(&payload.command, ctx) {
        Ok(output) => {
            let latency_micros = t0.elapsed().as_secs_f64() * 1_000_000.0;
            if let Some(err_text) = output.strip_prefix('-') {
                return (
                    StatusCode::OK,
                    Json(ExecResponse {
                        output: String::new(),
                        error: Some(format!("-{err_text}")),
                        latency_micros,
                    }),
                );
            }
            (
                StatusCode::OK,
                Json(ExecResponse {
                    output,
                    error: None,
                    latency_micros,
                }),
            )
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(ExecResponse {
                output: String::new(),
                error: Some(e),
                latency_micros: t0.elapsed().as_secs_f64() * 1_000_000.0,
            }),
        ),
    }
}

async fn list_keys_handler(State(state): State<StudioState>) -> Json<Vec<KeyMetadataDto>> {
    if let Some(ref ctx) = state.engine {
        let mut records: Vec<KeyMetadataDto> = ctx
            .cache
            .snapshot_keys(500)
            .into_iter()
            .map(|snap| snapshot_to_dto(snap, ctx.client_port))
            .collect();
        records.sort_by(|a, b| a.key.cmp(&b.key));
        return Json(records);
    }

    let store = state.key_store.read().await;
    let mut records: Vec<KeyMetadataDto> = store.keys.values().cloned().collect();
    records.sort_by(|a, b| a.key.cmp(&b.key));
    Json(records)
}

async fn get_key_handler(
    Path(key): Path<String>,
    State(state): State<StudioState>,
) -> impl IntoResponse {
    if let Some(ref ctx) = state.engine {
        return match ctx.cache.get_key_snapshot(key.as_bytes()) {
            Some(snap) => (
                StatusCode::OK,
                Json(snapshot_to_dto(snap, ctx.client_port)),
            )
                .into_response(),
            None => (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({ "error": "Key not found" })),
            )
                .into_response(),
        };
    }

    let store = state.key_store.read().await;
    match store.keys.get(&key) {
        Some(record) => (StatusCode::OK, Json(record.clone())).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Key not found" })),
        )
            .into_response(),
    }
}

async fn create_key_handler(
    State(state): State<StudioState>,
    Json(payload): Json<CreateKeyRequest>,
) -> impl IntoResponse {
    if let Some(ref ctx) = state.engine {
        let key_bytes = payload.key.as_bytes();
        let val_bytes = payload.value.as_bytes();
        let ttl = payload
            .ttl_seconds
            .map(std::time::Duration::from_secs);

        if let Some(d) = ttl {
            ctx.cache.set_with_ttl(key_bytes, val_bytes, d);
        } else {
            ctx.cache.set(key_bytes, val_bytes);
        }
        ctx.aof.append_set(key_bytes, val_bytes, ttl);

        let record = match ctx.cache.get_key_snapshot(key_bytes) {
            Some(snap) => snapshot_to_dto(snap, ctx.client_port),
            None => KeyMetadataDto {
                key: payload.key.clone(),
                key_type: payload.key_type,
                slot: crate::db::key_slot(key_bytes),
                target_node: format!("127.0.0.1:{}", ctx.client_port),
                ttl_seconds: payload.ttl_seconds,
                size_bytes: payload.value.len(),
                value: payload.value,
                last_accessed: "Just now".to_string(),
            },
        };
        return (StatusCode::CREATED, Json(record)).into_response();
    }

    let slot = crate::db::key_slot(payload.key.as_bytes());
    let target_node = if slot < 5462 {
        "node-01:6379"
    } else if slot < 10923 {
        "node-02:6380"
    } else {
        "node-03:6381"
    }
    .to_string();

    let size_bytes = payload.value.len();
    let record = KeyMetadataDto {
        key: payload.key.clone(),
        key_type: payload.key_type,
        slot,
        target_node,
        ttl_seconds: payload.ttl_seconds,
        size_bytes,
        value: payload.value,
        last_accessed: "Just now".to_string(),
    };

    let mut store = state.key_store.write().await;
    store.keys.insert(payload.key, record.clone());
    (StatusCode::CREATED, Json(record)).into_response()
}

async fn update_key_handler(
    Path(key): Path<String>,
    State(state): State<StudioState>,
    Json(payload): Json<UpdateKeyRequest>,
) -> impl IntoResponse {
    if let Some(ref ctx) = state.engine {
        let key_bytes = key.as_bytes();
        if !ctx.cache.contains_key(key_bytes) {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({ "error": "Key not found" })),
            )
                .into_response();
        }
        let val_bytes = payload.value.as_bytes();
        let ttl = payload.ttl_seconds.map(std::time::Duration::from_secs);
        if let Some(d) = ttl {
            ctx.cache.set_with_ttl(key_bytes, val_bytes, d);
        } else {
            ctx.cache.set(key_bytes, val_bytes);
        }
        ctx.aof.append_set(key_bytes, val_bytes, ttl);

        if let Some(snap) = ctx.cache.get_key_snapshot(key_bytes) {
            return (StatusCode::OK, Json(snapshot_to_dto(snap, ctx.client_port))).into_response();
        }
    }

    let mut store = state.key_store.write().await;
    if let Some(record) = store.keys.get_mut(&key) {
        record.size_bytes = payload.value.len();
        record.value = payload.value;
        record.ttl_seconds = payload.ttl_seconds;
        record.last_accessed = "Just now".to_string();
        (StatusCode::OK, Json(record.clone())).into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Key not found" })),
        )
            .into_response()
    }
}

async fn delete_key_handler(
    Path(key): Path<String>,
    State(state): State<StudioState>,
) -> impl IntoResponse {
    if let Some(ref ctx) = state.engine {
        return if ctx.cache.del(key.as_bytes()) {
            ctx.aof.append_cmd(&[b"DEL", key.as_bytes()]);
            (
                StatusCode::OK,
                Json(serde_json::json!({ "deleted": true, "key": key })),
            )
                .into_response()
        } else {
            (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({ "error": "Key not found" })),
            )
                .into_response()
        };
    }

    let mut store = state.key_store.write().await;
    if store.keys.remove(&key).is_some() {
        (
            StatusCode::OK,
            Json(serde_json::json!({ "deleted": true, "key": key })),
        )
            .into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Key not found" })),
        )
            .into_response()
    }
}

async fn ws_telemetry_handler(
    ws: WebSocketUpgrade,
    State(state): State<StudioState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws_telemetry(socket, state))
}

async fn handle_ws_telemetry(mut socket: WebSocket, state: StudioState) {
    let mut ticker = tokio::time::interval(std::time::Duration::from_millis(500));
    let mut prev_total_ops = crate::network::GLOBAL_TOTAL_OPS.load(Ordering::Relaxed);
    let mut prev_core_ops = Vec::new();
    let mut last_tick = std::time::Instant::now();

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let elapsed = last_tick.elapsed().as_secs_f64();
                last_tick = std::time::Instant::now();

                let data = collect_live_telemetry(
                    &state,
                    &mut prev_total_ops,
                    &mut prev_core_ops,
                    elapsed,
                );

                {
                    let mut w = state.telemetry.write().await;
                    *w = data.clone();
                }

                if let Ok(json) = serde_json::to_string(&data) {
                    if socket.send(Message::Text(json)).await.is_err() {
                        break;
                    }
                }
            }
            incoming = socket.next() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(Message::Text(text)))
                        if text.trim().eq_ignore_ascii_case("ping")
                            && socket.send(Message::Text("PONG".to_string())).await.is_err() =>
                    {
                        break;
                    }
                    _ => {}
                }
            }
        }
    }
}

/// Builds the Axum Router for Veldis Studio API.
pub fn create_studio_router(state: StudioState) -> Router {
    let cors = match std::env::var("STUDIO_CORS_ORIGIN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s != "*")
    {
        Some(origin) => match origin.parse::<HeaderValue>() {
            Ok(hv) => CorsLayer::new()
                .allow_origin(hv)
                .allow_methods(tower_http::cors::Any)
                .allow_headers(tower_http::cors::Any),
            Err(_) => CorsLayer::permissive(),
        },
        None => CorsLayer::permissive(),
    };

    Router::new()
        .route("/api/health", get(health_handler))
        .route("/api/telemetry", get(telemetry_snapshot_handler))
        .route("/api/exec", post(exec_command_handler))
        .route("/api/keys", get(list_keys_handler).post(create_key_handler))
        .route(
            "/api/keys/:key",
            get(get_key_handler)
                .put(update_key_handler)
                .delete(delete_key_handler),
        )
        .route("/ws/telemetry", get(ws_telemetry_handler))
        .route("/metrics", get(metrics_handler))
        .route("/readyz", get(readyz_handler))
        .layer(middleware::from_fn(studio_auth_middleware))
        .layer(cors)
        .with_state(state)
}

async fn readyz_handler(State(state): State<StudioState>) -> impl IntoResponse {
    if state.engine.is_some() {
        (StatusCode::OK, "ready\n")
    } else {
        (StatusCode::OK, "standalone\n")
    }
}

async fn metrics_handler(State(state): State<StudioState>) -> impl IntoResponse {
    let body = if let Some(ref ctx) = state.engine {
        let total_ops = crate::network::GLOBAL_TOTAL_OPS.load(std::sync::atomic::Ordering::Relaxed);
        let active_conns = crate::network::GLOBAL_ACTIVE_CONNS.load(std::sync::atomic::Ordering::Relaxed);
        let (p50_us, p99_us) = ctx.latency.p50_p99_micros();
        let mem_bytes = ctx.cache.memory_usage();
        let rss_bytes = read_process_rss_bytes().unwrap_or(0);
        let keys_total = ctx.cache.len();
        let evictions = ctx.cache.evictions_count();
        let expired = ctx.cache.expired_count();
        let aof_bytes = ctx.aof.total_bytes_written();
        let aof_records = ctx.aof.total_records_appended();
        let vector_indexes = ctx.vector_engine.index_count();
        let total_vectors = ctx.vector_engine.total_vectors();
        let lua_scripts = ctx.lua_registry.count();
        let uptime_secs = ctx.start_time.elapsed().as_secs();

        format!(
            "# HELP veldis_info Veldis build metadata\n\
             # TYPE veldis_info gauge\n\
             veldis_info{{version=\"{}\",io_engine=\"{}\"}} 1\n\
             # HELP veldis_uptime_seconds Server uptime in seconds\n\
             # TYPE veldis_uptime_seconds counter\n\
             veldis_uptime_seconds {uptime_secs}\n\
             # HELP veldis_ops_total Total RESP commands executed\n\
             # TYPE veldis_ops_total counter\n\
             veldis_ops_total {total_ops}\n\
             # HELP veldis_active_connections Active TCP connections\n\
             # TYPE veldis_active_connections gauge\n\
             veldis_active_connections {active_conns}\n\
             # HELP veldis_latency_microseconds Command execution latency percentiles\n\
             # TYPE veldis_latency_microseconds gauge\n\
             veldis_latency_microseconds{{quantile=\"0.5\"}} {p50_us}\n\
             veldis_latency_microseconds{{quantile=\"0.99\"}} {p99_us}\n\
             # HELP veldis_memory_used_bytes Estimated logical keyspace memory in bytes\n\
             # TYPE veldis_memory_used_bytes gauge\n\
             veldis_memory_used_bytes {mem_bytes}\n\
             # HELP veldis_process_resident_memory_bytes Process RSS in bytes\n\
             # TYPE veldis_process_resident_memory_bytes gauge\n\
             veldis_process_resident_memory_bytes {rss_bytes}\n\
             # HELP veldis_keys_total Total live keys in store\n\
             # TYPE veldis_keys_total gauge\n\
             veldis_keys_total {keys_total}\n\
             # HELP veldis_evictions_total Total evicted keys\n\
             # TYPE veldis_evictions_total counter\n\
             veldis_evictions_total {evictions}\n\
             # HELP veldis_expired_keys_total Total expired keys purged\n\
             # TYPE veldis_expired_keys_total counter\n\
             veldis_expired_keys_total {expired}\n\
             # HELP veldis_aof_bytes_written Total bytes flushed to AOF\n\
             # TYPE veldis_aof_bytes_written counter\n\
             veldis_aof_bytes_written {aof_bytes}\n\
             # HELP veldis_aof_records_total Total AOF commands appended\n\
             # TYPE veldis_aof_records_total counter\n\
             veldis_aof_records_total {aof_records}\n\
             # HELP veldis_vector_indexes_total Number of active HNSW vector indexes\n\
             # TYPE veldis_vector_indexes_total gauge\n\
             veldis_vector_indexes_total {vector_indexes}\n\
             # HELP veldis_vectors_total Total indexed AI vectors across all HNSW indexes\n\
             # TYPE veldis_vectors_total gauge\n\
             veldis_vectors_total {total_vectors}\n\
             # HELP veldis_lua_scripts_cached Number of compiled Lua scripts in registry\n\
             # TYPE veldis_lua_scripts_cached gauge\n\
             veldis_lua_scripts_cached {lua_scripts}\n",
            env!("CARGO_PKG_VERSION"),
            ctx.config.io_engine,
        )
    } else {
        let t = state.telemetry.read().await;
        format!(
            "# HELP veldis_info Veldis build metadata\n\
             # TYPE veldis_info gauge\n\
             veldis_info{{version=\"{}\",io_engine=\"standalone\"}} 1\n\
             # HELP veldis_keys_total Total live keys observed\n\
             # TYPE veldis_keys_total gauge\n\
             veldis_keys_total {}\n\
             # HELP veldis_rps Current observed operations per second\n\
             # TYPE veldis_rps gauge\n\
             veldis_rps {}\n",
            env!("CARGO_PKG_VERSION"),
            t.total_keys,
            t.rps
        )
    };

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

/// Spawns the Veldis Studio HTTP/WebSocket management server on a background OS thread
/// running its own isolated Tokio runtime.
pub fn spawn_studio_http_server(
    bind_addr: &str,
    telemetry: Arc<RwLock<TelemetryData>>,
    key_store: Arc<RwLock<StudioKeyStore>>,
) -> std::thread::JoinHandle<()> {
    let state = StudioState::new(telemetry, key_store);
    spawn_studio_server_inner(bind_addr, state)
}

/// Spawns the Veldis Studio HTTP/WebSocket server wired directly to live `ServerContext`.
pub fn spawn_studio_http_server_with_context(
    bind_addr: &str,
    ctx: crate::network::ServerContext,
) -> std::thread::JoinHandle<()> {
    let telemetry = Arc::new(RwLock::new(TelemetryData::default()));
    let key_store = Arc::new(RwLock::new(StudioKeyStore::default()));
    let state = StudioState::with_engine(telemetry, key_store, ctx);
    spawn_studio_server_inner(bind_addr, state)
}

fn spawn_studio_server_inner(bind_addr: &str, state: StudioState) -> std::thread::JoinHandle<()> {
    let addr = bind_addr.to_string();
    std::thread::Builder::new()
        .name("veldis-studio-api".to_string())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
            {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("Failed to initialize Studio Tokio runtime: {e}");
                    return;
                }
            };

            rt.block_on(async move {
                let app = create_studio_router(state);
                match tokio::net::TcpListener::bind(&addr).await {
                    Ok(listener) => {
                        println!("Veldis Studio API listening on http://{addr}");
                        if let Err(e) = axum::serve(listener, app).await {
                            eprintln!("Studio HTTP server error: {e}");
                        }
                    }
                    Err(e) => {
                        eprintln!("Failed to bind Studio API on {addr}: {e}");
                    }
                }
            });
        })
        .expect("Failed to spawn veldis-studio-api OS thread")
}
