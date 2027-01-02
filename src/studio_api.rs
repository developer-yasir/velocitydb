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
    #[serde(default)]
    pub p95_latency_micros: f64,
    pub p99_latency_micros: f64,
    #[serde(default)]
    pub cpu_utilization_percent: Option<f64>,
    pub memory_bytes: usize,
    #[serde(default)]
    pub used_memory_bytes: usize,
    #[serde(default)]
    pub peak_memory_bytes: Option<usize>,
    pub max_memory_bytes: usize,
    pub eviction_count: u64,
    pub active_connections: usize,
    pub total_keys: usize,
    #[serde(default)]
    pub cache_hits: u64,
    #[serde(default)]
    pub cache_misses: u64,
    #[serde(default)]
    pub cache_hit_ratio: Option<f64>,
    #[serde(default)]
    pub net_rx_bytes: u64,
    #[serde(default)]
    pub net_tx_bytes: u64,
    #[serde(default)]
    pub net_rx_bytes_per_sec: u64,
    #[serde(default)]
    pub net_tx_bytes_per_sec: u64,
    #[serde(default)]
    pub aof_enabled: bool,
    #[serde(default)]
    pub aof_write_latency_micros: Option<u64>,
    #[serde(default)]
    pub aof_write_errors: u64,
    #[serde(default)]
    pub replication_role: String,
    #[serde(default)]
    pub replication_offset: i64,
    #[serde(default)]
    pub replication_lag_bytes: Option<i64>,
    #[serde(default)]
    pub vector_indexes: usize,
    #[serde(default)]
    pub vector_total_docs: usize,
    #[serde(default)]
    pub vector_index_bytes: usize,
    #[serde(default)]
    pub vector_searches_total: u64,
    #[serde(default)]
    pub vector_search_latency_micros: Option<f64>,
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
            p95_latency_micros: 0.0,
            p99_latency_micros: 0.0,
            cpu_utilization_percent: None,
            memory_bytes: 0,
            used_memory_bytes: 0,
            peak_memory_bytes: None,
            max_memory_bytes: 0,
            eviction_count: 0,
            active_connections: 0,
            total_keys: 0,
            cache_hits: 0,
            cache_misses: 0,
            cache_hit_ratio: None,
            net_rx_bytes: 0,
            net_tx_bytes: 0,
            net_rx_bytes_per_sec: 0,
            net_tx_bytes_per_sec: 0,
            aof_enabled: false,
            aof_write_latency_micros: None,
            aof_write_errors: 0,
            replication_role: "master".to_string(),
            replication_offset: 0,
            replication_lag_bytes: None,
            vector_indexes: 0,
            vector_total_docs: 0,
            vector_index_bytes: 0,
            vector_searches_total: 0,
            vector_search_latency_micros: None,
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

/// Tracks previous counter snapshots for delta-rate and `/proc` CPU% telemetry.
#[derive(Debug, Default)]
pub struct TelemetrySamplerState {
    pub prev_total_ops: u64,
    pub prev_core_ops: Vec<u64>,
    pub prev_net_rx: u64,
    pub prev_net_tx: u64,
    pub prev_proc_jiffies: Option<(u64, u64)>,
    pub last_sample_time: Option<std::time::Instant>,
}

/// Shared state injected into Axum route handlers.
#[derive(Clone)]
pub struct StudioState {
    pub telemetry: Arc<RwLock<TelemetryData>>,
    pub key_store: Arc<RwLock<StudioKeyStore>>,
    pub engine: Option<crate::network::ServerContext>,
    pub sampler: Arc<parking_lot::Mutex<TelemetrySamplerState>>,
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
            sampler: Arc::new(parking_lot::Mutex::new(TelemetrySamplerState::default())),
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
            sampler: Arc::new(parking_lot::Mutex::new(TelemetrySamplerState::default())),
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
    let path = req.uri().path();
    if path == "/api/health" || path == "/readyz" {
        return next.run(req).await;
    }

    if let Some(expected) = resolve_studio_token() {
        let bearer = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .map(str::trim);

        let authorized =
            bearer.is_some_and(|tok| constant_time_eq(tok.as_bytes(), expected.as_bytes()));
        if !authorized {
            return (
                StatusCode::UNAUTHORIZED,
                Json(
                    serde_json::json!({ "error": "Unauthorized: invalid or missing Bearer token" }),
                ),
            )
                .into_response();
        }
        return next.run(req).await;
    }

    let allow_unauth = std::env::var("VELDIS_ALLOW_UNAUTHENTICATED")
        .map(|v| {
            let l = v.trim().to_ascii_lowercase();
            l == "1" || l == "true" || l == "yes"
        })
        .unwrap_or(false);

    if !allow_unauth {
        if let Some(host) = req
            .headers()
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
        {
            let h_clean = host.trim().to_ascii_lowercase();
            let host_only = if let Some(rest) = h_clean.strip_prefix('[') {
                rest.split(']').next().unwrap_or("")
            } else {
                h_clean.rsplit_once(':').map(|(a, _)| a).unwrap_or(&h_clean)
            };
            if host_only != "localhost" && host_only != "127.0.0.1" && host_only != "::1" {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(serde_json::json!({ "error": "Unauthorized: STUDIO_AUTH_TOKEN required for non-loopback requests" })),
                )
                    .into_response();
            }
        }
    }

    next.run(req).await
}

async fn security_headers_middleware(req: Request<Body>, next: Next) -> Response {
    let is_api = req.uri().path().starts_with("/api/");
    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    headers.insert(
        axum::http::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        axum::http::HeaderName::from_static("x-frame-options"),
        HeaderValue::from_static("DENY"),
    );
    headers.insert(
        axum::http::HeaderName::from_static("referrer-policy"),
        HeaderValue::from_static("no-referrer"),
    );
    if is_api {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    resp
}

fn read_proc_memory_status() -> (Option<usize>, Option<usize>) {
    let mut rss = None;
    let mut peak_hwm = None;
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                if let Some(kb) = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse::<usize>().ok())
                {
                    rss = Some(kb.saturating_mul(1024));
                }
            } else if let Some(rest) = line.strip_prefix("VmHWM:") {
                if let Some(kb) = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse::<usize>().ok())
                {
                    peak_hwm = Some(kb.saturating_mul(1024));
                }
            }
        }
    }
    if rss.is_none() {
        if let Ok(raw) = std::fs::read_to_string("/proc/self/statm") {
            if let Some(pages) = raw
                .split_whitespace()
                .nth(1)
                .and_then(|s| s.parse::<usize>().ok())
            {
                let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(4096) as usize;
                rss = Some(pages.saturating_mul(page_size));
            }
        }
    }
    (rss, peak_hwm)
}

fn read_proc_cpu_jiffies() -> Option<(u64, u64)> {
    let self_stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let rparen = self_stat.rfind(')')?;
    let fields: Vec<&str> = self_stat[rparen + 1..].split_whitespace().collect();
    // Fields after ')': 0=state, ..., 11=utime, 12=stime
    let utime = fields.get(11)?.parse::<u64>().ok()?;
    let stime = fields.get(12)?.parse::<u64>().ok()?;
    let proc_jiffies = utime.saturating_add(stime);

    let sys_stat = std::fs::read_to_string("/proc/stat").ok()?;
    let cpu_line = sys_stat.lines().find(|l| l.starts_with("cpu "))?;
    let total_sys: u64 = cpu_line
        .split_whitespace()
        .skip(1)
        .filter_map(|s| s.parse::<u64>().ok())
        .sum();
    Some((proc_jiffies, total_sys))
}

fn collect_live_telemetry_shared(state: &StudioState) -> TelemetryData {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    let mut sampler = state.sampler.lock();
    let elapsed_secs = sampler
        .last_sample_time
        .map(|t| t.elapsed().as_secs_f64().max(0.05))
        .unwrap_or(0.5);
    sampler.last_sample_time = Some(std::time::Instant::now());

    let cur_cpu_sample = read_proc_cpu_jiffies();
    let cpu_utilization_percent = match (sampler.prev_proc_jiffies, cur_cpu_sample) {
        (Some((p0, s0)), Some((p1, s1))) if s1 > s0 => {
            let pct = ((p1.saturating_sub(p0) as f64) / (s1 - s0) as f64) * 100.0;
            Some((pct.clamp(0.0, 100.0) * 100.0).round() / 100.0)
        }
        _ => None,
    };
    sampler.prev_proc_jiffies = cur_cpu_sample;

    let (rss_mem_opt, peak_mem_opt) = read_proc_memory_status();

    let net_rx = crate::network::GLOBAL_NET_RX_BYTES.load(Ordering::Relaxed);
    let net_tx = crate::network::GLOBAL_NET_TX_BYTES.load(Ordering::Relaxed);
    let rx_delta = net_rx.saturating_sub(sampler.prev_net_rx);
    let tx_delta = net_tx.saturating_sub(sampler.prev_net_tx);
    sampler.prev_net_rx = net_rx;
    sampler.prev_net_tx = net_tx;
    let net_rx_bytes_per_sec = ((rx_delta as f64) / elapsed_secs).round() as u64;
    let net_tx_bytes_per_sec = ((tx_delta as f64) / elapsed_secs).round() as u64;

    if let Some(ref ctx) = state.engine {
        let total_ops = crate::network::GLOBAL_TOTAL_OPS.load(Ordering::Relaxed);
        let delta_ops = total_ops.saturating_sub(sampler.prev_total_ops);
        sampler.prev_total_ops = total_ops;
        let rps = ((delta_ops as f64) / elapsed_secs).round() as u64;

        let active_conns = crate::network::GLOBAL_ACTIVE_CONNS.load(Ordering::Relaxed);
        let (p50, p95, p99) = ctx.latency.p50_p95_p99_micros();
        let cache_mem = ctx.cache.memory_usage();
        let used_mem = rss_mem_opt.unwrap_or(cache_mem);
        let max_mem = ctx.cache.max_memory();
        let evictions = ctx.cache.evictions_count() as u64;
        let total_keys = ctx.cache.len();
        let hits = ctx.cache.hits_count();
        let misses = ctx.cache.misses_count();
        let total_lookups = hits.saturating_add(misses);
        let cache_hit_ratio = if total_lookups > 0 {
            Some(((hits as f64 / total_lookups as f64) * 10000.0).round() / 10000.0)
        } else {
            None
        };

        let aof_enabled = ctx.aof.is_enabled();
        let aof_write_latency_micros = if aof_enabled {
            Some(ctx.aof.last_write_micros())
        } else {
            None
        };
        let aof_write_errors = ctx.aof.append_errors();

        let repl = ctx.repl_hub.repl_stats();
        let replication_lag_bytes = if repl.role == "slave" {
            Some((repl.master_repl_offset - repl.replica_offset).max(0))
        } else if repl.connected_replicas > 0 {
            Some(repl.max_lag_bytes)
        } else {
            None
        };

        let vector_indexes = ctx.vector_engine.index_count();
        let vector_total_docs = ctx.vector_engine.total_vectors();
        let vector_index_bytes = ctx.vector_engine.estimated_memory_bytes();
        let (vector_searches_total, last_vsearch_us) = ctx.vector_engine.search_stats();
        let vector_search_latency_micros = if vector_searches_total > 0 {
            Some(last_vsearch_us)
        } else {
            None
        };

        let num_cores = ctx.core_ops.len().max(1);
        if sampler.prev_core_ops.len() != num_cores {
            sampler.prev_core_ops.resize(num_cores, 0);
        }

        let mut core_deltas = Vec::with_capacity(num_cores);
        let mut total_core_delta = 0u64;
        for (i, counter) in ctx.core_ops.iter().enumerate() {
            let cur = counter.0.load(Ordering::Relaxed);
            let d = cur.saturating_sub(sampler.prev_core_ops[i]);
            sampler.prev_core_ops[i] = cur;
            total_core_delta = total_core_delta.saturating_add(d);
            core_deltas.push(d);
        }

        let proc_cpu = cpu_utilization_percent.unwrap_or(0.0);
        let mut cpu_cores = Vec::with_capacity(num_cores);
        let keys_per_core_est = total_keys / num_cores;
        for (i, &delta) in core_deltas.iter().enumerate() {
            let core_rps = ((delta as f64) / elapsed_secs).round() as u64;
            let cpu_pct_u8 = if total_core_delta > 0 && proc_cpu > 0.0 {
                let share =
                    (delta as f64 / total_core_delta as f64) * proc_cpu * (num_cores as f64);
                share.round().clamp(0.0, 100.0) as u8
            } else {
                proc_cpu.round().clamp(0.0, 100.0) as u8
            };
            cpu_cores.push(CoreTelemetryDto {
                core_id: i,
                cpu_percent: cpu_pct_u8,
                load_percent: cpu_pct_u8,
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
            ("standalone".to_string(), 0)
        };

        TelemetryData {
            timestamp_ms: now_ms,
            rps,
            p50_latency_micros: p50,
            p95_latency_micros: p95,
            p99_latency_micros: p99,
            cpu_utilization_percent,
            memory_bytes: cache_mem,
            used_memory_bytes: used_mem,
            peak_memory_bytes: peak_mem_opt,
            max_memory_bytes: max_mem,
            eviction_count: evictions,
            active_connections: active_conns,
            total_keys,
            cache_hits: hits,
            cache_misses: misses,
            cache_hit_ratio,
            net_rx_bytes: net_rx,
            net_tx_bytes: net_tx,
            net_rx_bytes_per_sec,
            net_tx_bytes_per_sec,
            aof_enabled,
            aof_write_latency_micros,
            aof_write_errors,
            replication_role: repl.role.to_string(),
            replication_offset: if repl.role == "slave" {
                repl.replica_offset
            } else {
                repl.master_repl_offset
            },
            replication_lag_bytes,
            vector_indexes,
            vector_total_docs,
            vector_index_bytes,
            vector_searches_total,
            vector_search_latency_micros,
            cluster_state,
            cluster_slots_assigned,
            cpu_cores,
        }
    } else {
        TelemetryData {
            timestamp_ms: now_ms,
            cpu_utilization_percent,
            used_memory_bytes: rss_mem_opt.unwrap_or(0),
            peak_memory_bytes: peak_mem_opt,
            active_connections: crate::network::GLOBAL_ACTIVE_CONNS.load(Ordering::Relaxed),
            net_rx_bytes: net_rx,
            net_tx_bytes: net_tx,
            net_rx_bytes_per_sec,
            net_tx_bytes_per_sec,
            ..Default::default()
        }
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
    if state.engine.is_some() {
        let data = collect_live_telemetry_shared(&state);
        *state.telemetry.write().await = data.clone();
        Json(data)
    } else {
        let t = state.telemetry.read().await;
        Json(t.clone())
    }
}

async fn exec_command_handler(
    State(state): State<StudioState>,
    Json(payload): Json<ExecRequest>,
) -> impl IntoResponse {
    if state.engine.is_none() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ExecResponse {
                output: String::new(),
                error: Some("Engine context not attached to Studio server".to_string()),
                latency_micros: 0.0,
            }),
        );
    }

    if resolve_studio_token().is_none() {
        let first_word = payload
            .command
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_ascii_uppercase();
        if matches!(
            first_word.as_str(),
            "CONFIG" | "ACL" | "REPLICAOF" | "SLAVEOF" | "FLUSHALL" | "FLUSHDB"
        ) {
            return (
                StatusCode::FORBIDDEN,
                Json(ExecResponse {
                    output: String::new(),
                    error: Some(
                        "ERR Administrative/destructive commands via Studio require STUDIO_AUTH_TOKEN"
                            .to_string(),
                    ),
                    latency_micros: 0.0,
                }),
            );
        }
    }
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
            Some(snap) => {
                (StatusCode::OK, Json(snapshot_to_dto(snap, ctx.client_port))).into_response()
            }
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
        let ttl = payload.ttl_seconds.map(std::time::Duration::from_secs);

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

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let data = collect_live_telemetry_shared(&state);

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

/// Builds the Axum Router for Veldis Studio API with strict CORS and security headers.
pub fn create_studio_router(state: StudioState) -> Router {
    let default_origins = [
        HeaderValue::from_static("http://127.0.0.1:3000"),
        HeaderValue::from_static("http://localhost:3000"),
        HeaderValue::from_static("http://127.0.0.1:8080"),
        HeaderValue::from_static("http://localhost:8080"),
    ];
    let configured_origins: Vec<HeaderValue> = std::env::var("STUDIO_CORS_ORIGIN")
        .ok()
        .map(|s| {
            s.split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty() && *item != "*")
                .filter_map(|item| item.parse::<HeaderValue>().ok())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let cors_base = CorsLayer::new()
        .allow_methods([
            axum::http::Method::GET,
            axum::http::Method::POST,
            axum::http::Method::PUT,
            axum::http::Method::DELETE,
            axum::http::Method::OPTIONS,
        ])
        .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE]);

    let cors = if configured_origins.is_empty() {
        cors_base.allow_origin(default_origins)
    } else {
        cors_base.allow_origin(configured_origins)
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
        .layer(middleware::from_fn(security_headers_middleware))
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
        let total_ops = crate::network::GLOBAL_TOTAL_OPS.load(Ordering::Relaxed);
        let active_conns = crate::network::GLOBAL_ACTIVE_CONNS.load(Ordering::Relaxed);
        let (p50_us, p95_us, p99_us) = ctx.latency.p50_p95_p99_micros();
        let mem_bytes = ctx.cache.memory_usage();
        let (rss_opt, peak_opt) = read_proc_memory_status();
        let rss_bytes = rss_opt.unwrap_or(0);
        let peak_bytes = peak_opt.unwrap_or(rss_bytes);
        let keys_total = ctx.cache.len();
        let evictions = ctx.cache.evictions_count();
        let expired = ctx.cache.expired_count();
        let hits = ctx.cache.hits_count();
        let misses = ctx.cache.misses_count();
        let net_rx = crate::network::GLOBAL_NET_RX_BYTES.load(Ordering::Relaxed);
        let net_tx = crate::network::GLOBAL_NET_TX_BYTES.load(Ordering::Relaxed);
        let aof_bytes = ctx.aof.total_bytes_written();
        let aof_records = ctx.aof.total_records_appended();
        let aof_last_us = ctx.aof.last_write_micros();
        let aof_errs = ctx.aof.append_errors();
        let vector_indexes = ctx.vector_engine.index_count();
        let total_vectors = ctx.vector_engine.total_vectors();
        let vector_mem_bytes = ctx.vector_engine.estimated_memory_bytes();
        let (vsearch_total, vsearch_last_us) = ctx.vector_engine.search_stats();
        let repl = ctx.repl_hub.repl_stats();
        let repl_offset = if repl.role == "slave" {
            repl.replica_offset
        } else {
            repl.master_repl_offset
        };
        let repl_lag = if repl.role == "slave" {
            (repl.master_repl_offset - repl.replica_offset).max(0)
        } else {
            repl.max_lag_bytes
        };
        let lua_scripts = ctx.lua_registry.count();
        let uptime_secs = ctx.start_time.elapsed().as_secs();
        let sampled_cpu = {
            let t = collect_live_telemetry_shared(&state);
            t.cpu_utilization_percent.unwrap_or(0.0)
        };

        format!(
            "# HELP veldis_info Veldis build metadata\n\
             # TYPE veldis_info gauge\n\
             veldis_info{{version=\"{}\",io_engine=\"{}\",role=\"{}\"}} 1\n\
             # HELP veldis_uptime_seconds Server uptime in seconds\n\
             # TYPE veldis_uptime_seconds counter\n\
             veldis_uptime_seconds {uptime_secs}\n\
             # HELP veldis_ops_total Total RESP commands executed\n\
             # TYPE veldis_ops_total counter\n\
             veldis_ops_total {total_ops}\n\
             # HELP veldis_active_connections Active TCP connections\n\
             # TYPE veldis_active_connections gauge\n\
             veldis_active_connections {active_conns}\n\
             # HELP veldis_cpu_utilization_percent Process CPU utilization percentage (0-100)\n\
             # TYPE veldis_cpu_utilization_percent gauge\n\
             veldis_cpu_utilization_percent {sampled_cpu:.2}\n\
             # HELP veldis_latency_microseconds Command execution latency percentiles\n\
             # TYPE veldis_latency_microseconds gauge\n\
             veldis_latency_microseconds{{quantile=\"0.5\"}} {p50_us}\n\
             veldis_latency_microseconds{{quantile=\"0.95\"}} {p95_us}\n\
             veldis_latency_microseconds{{quantile=\"0.99\"}} {p99_us}\n\
             # HELP veldis_memory_used_bytes Estimated logical keyspace memory in bytes\n\
             # TYPE veldis_memory_used_bytes gauge\n\
             veldis_memory_used_bytes {mem_bytes}\n\
             # HELP veldis_process_resident_memory_bytes Process RSS in bytes\n\
             # TYPE veldis_process_resident_memory_bytes gauge\n\
             veldis_process_resident_memory_bytes {rss_bytes}\n\
             # HELP veldis_memory_peak_bytes Process peak RSS high-water mark (VmHWM) in bytes\n\
             # TYPE veldis_memory_peak_bytes gauge\n\
             veldis_memory_peak_bytes {peak_bytes}\n\
             # HELP veldis_keys_total Total live keys in store\n\
             # TYPE veldis_keys_total gauge\n\
             veldis_keys_total {keys_total}\n\
             # HELP veldis_evictions_total Total evicted keys\n\
             # TYPE veldis_evictions_total counter\n\
             veldis_evictions_total {evictions}\n\
             # HELP veldis_expired_keys_total Total expired keys purged\n\
             # TYPE veldis_expired_keys_total counter\n\
             veldis_expired_keys_total {expired}\n\
             # HELP veldis_cache_hits_total Total key lookup hits\n\
             # TYPE veldis_cache_hits_total counter\n\
             veldis_cache_hits_total {hits}\n\
             # HELP veldis_cache_misses_total Total key lookup misses\n\
             # TYPE veldis_cache_misses_total counter\n\
             veldis_cache_misses_total {misses}\n\
             # HELP veldis_net_rx_bytes_total Total RESP bytes received\n\
             # TYPE veldis_net_rx_bytes_total counter\n\
             veldis_net_rx_bytes_total {net_rx}\n\
             # HELP veldis_net_tx_bytes_total Total RESP bytes transmitted\n\
             # TYPE veldis_net_tx_bytes_total counter\n\
             veldis_net_tx_bytes_total {net_tx}\n\
             # HELP veldis_aof_bytes_written Total bytes flushed to AOF\n\
             # TYPE veldis_aof_bytes_written counter\n\
             veldis_aof_bytes_written {aof_bytes}\n\
             # HELP veldis_aof_records_total Total AOF commands appended\n\
             # TYPE veldis_aof_records_total counter\n\
             veldis_aof_records_total {aof_records}\n\
             # HELP veldis_aof_last_write_microseconds Last AOF write+sync latency in microseconds\n\
             # TYPE veldis_aof_last_write_microseconds gauge\n\
             veldis_aof_last_write_microseconds {aof_last_us}\n\
             # HELP veldis_aof_write_errors_total Total AOF write/fsync errors encountered\n\
             # TYPE veldis_aof_write_errors_total counter\n\
             veldis_aof_write_errors_total {aof_errs}\n\
             # HELP veldis_vector_indexes_total Number of active HNSW vector indexes\n\
             # TYPE veldis_vector_indexes_total gauge\n\
             veldis_vector_indexes_total {vector_indexes}\n\
             # HELP veldis_vectors_total Total indexed AI vectors across all HNSW indexes\n\
             # TYPE veldis_vectors_total gauge\n\
             veldis_vectors_total {total_vectors}\n\
             # HELP veldis_vector_memory_bytes Estimated memory used by HNSW vector indexes\n\
             # TYPE veldis_vector_memory_bytes gauge\n\
             veldis_vector_memory_bytes {vector_mem_bytes}\n\
             # HELP veldis_vector_searches_total Total vector similarity searches executed\n\
             # TYPE veldis_vector_searches_total counter\n\
             veldis_vector_searches_total {vsearch_total}\n\
             # HELP veldis_vector_search_latency_micros Last HNSW vector search latency in microseconds\n\
             # TYPE veldis_vector_search_latency_micros gauge\n\
             veldis_vector_search_latency_micros {vsearch_last_us}\n\
             # HELP veldis_replication_offset Current master or replica replication offset\n\
             # TYPE veldis_replication_offset gauge\n\
             veldis_replication_offset {repl_offset}\n\
             # HELP veldis_replication_lag_bytes Maximum observed replication lag in bytes\n\
             # TYPE veldis_replication_lag_bytes gauge\n\
             veldis_replication_lag_bytes {repl_lag}\n\
             # HELP veldis_lua_scripts_cached Number of compiled Lua scripts in registry\n\
             # TYPE veldis_lua_scripts_cached gauge\n\
             veldis_lua_scripts_cached {lua_scripts}\n",
            env!("CARGO_PKG_VERSION"),
            ctx.config.io_engine,
            repl.role,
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
