<div align="center">

# Veldis `v2.0.0`

**Ultra-fast, multi-core, Redis-compatible (RESP2/RESP3) in-memory database + HNSW AI Vector Search + Lua 5.4 engine written in Rust — permissively licensed under Apache-2.0.**

[![Version: v2.0.0](https://img.shields.io/badge/Version-v2.0.0-7c3aed.svg?style=for-the-badge)](Cargo.toml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-2563eb.svg?style=for-the-badge)](LICENSE)
[![CI & Release](https://img.shields.io/github/actions/workflow/status/developer-yasir/veldis/ci.yml?branch=main&style=for-the-badge&label=CI%20%26%20Release)](https://github.com/developer-yasir/veldis/actions/workflows/ci.yml)
[![Docker Publish](https://img.shields.io/github/actions/workflow/status/developer-yasir/veldis/docker-publish.yml?branch=main&style=for-the-badge&label=Docker%20Images)](https://github.com/developer-yasir/veldis/actions/workflows/docker-publish.yml)
[![Pre-Built Binary](https://img.shields.io/badge/Release-Linux%20x86__64-059669.svg?style=for-the-badge)](https://github.com/developer-yasir/veldis/releases/tag/latest)
[![Rust](https://img.shields.io/badge/Rust-2021%20Edition-ea580c.svg?style=for-the-badge&logo=rust&logoColor=white)](Cargo.toml)

[What's New in v2.0](#whats-new-in-v20) · [Live Benchmarks](#verified-benchmarks-vs-redis-7015) · [Quick Start](#quick-start) · [AI Vector & Lua](#ai-vector-search--lua-54-examples) · [Studio UI](#veldis-studio) · [Architecture](#architecture) · [Security & TLS](#security-tls-mtls--acls)

</div>

---

## Why Veldis?

Redis excels at single-threaded execution, but modern cloud servers scale across dozens of CPU cores. **Veldis** (*Velocity + Redis*) is built from the ground up in Rust to saturate multi-core hardware while staying **drop-in wire-compatible with existing Redis clients** (`redis-cli`, `redis-py`, `ioredis`, `go-redis`, `fred`, etc.):

- **Up to 2.66x Faster SETs & 2.33x Faster GETs vs Redis 7.0.15:** Hits **3.65M SET/sec** and **3.44M GET/sec** on a 4-vCPU VM — with **3.38x lower P50 latency** under load, and **beats Redis even at unpipelined `P=1` with Durable AOF enabled** (`123.3K SET/s`, `127.1K GET/s`).
- **256 `parking_lot` Cache-Line Aligned Shards (`#[repr(align(64))]`) + `SO_REUSEPORT`:** Eliminates global lock & kernel accept-queue contention across worker cores using `mimalloc` and `FastHasher`.
- **16-Stripe Lock-Reduced AOF + Live `BGREWRITEAOF` Compaction:** Boosted Durable AOF saturated `SET` throughput by **+31% in v2.0** (**2.21M SET/sec @ 1.91 ms P50**) alongside online AOF compaction and CRC32-checksummed binary **`.vdb` snapshots (`SAVE` / `BGSAVE`)**.
- **Built-In HNSW AI Vector Similarity Search:** Store and query high-dimensional embeddings natively inside Veldis (`VADD`, `VSEARCH`, `VDEL`, `VLEN`, `VINFO`) with Cosine, L2, and Inner-Product metrics.
- **Sandboxed Embedded Lua 5.4 (`mlua`):** Execute atomic server-side scripts via `EVAL`, `EVALSHA`, and `SCRIPT LOAD / EXISTS / FLUSH` with full `redis.call()` / `redis.pcall()` support.
- **Production Observability & Security:** Native Prometheus **`/metrics`**, Kubernetes **`/readyz`**, RESP3 **`HELLO 3`**, dynamic **`ACL SETUSER` / `DELUSER`**, constant-time password verification, and TLS 1.3 / mTLS.
- **100% Permissive Apache-2.0 License:** No AGPL copyleft restrictions — embed, modify, host, and deploy freely in commercial, SaaS, and proprietary environments.

---

## What's New in v2.0

| Pillar | What Shipped in Veldis `v2.0.0` |
|---|---|
| **Concurrency & Network** | Upgraded 256 shards to `parking_lot::RwLock`, 16 key-hashed AOF staging stripes, and per-worker `SO_REUSEPORT` multi-acceptors (`socket2`) |
| **Embedded Lua 5.4** | Full sandboxed Lua 5.4 runtime (`mlua`) with SHA1 script cache (`EVAL`, `EVALSHA`, `SCRIPT LOAD/EXISTS/FLUSH`, `redis.call`, `redis.pcall`) |
| **HNSW Vector Search** | Native multi-layer HNSW graph (`VADD`, `VSEARCH <index> <k> <vec> [WITHSCORES] [WITHMETA]`, `VDEL`, `VLEN`, `VINFO`) for AI/RAG similarity |
| **Snapshots & AOF Compact** | CRC32-verified binary `.vdb` checkpoints (`SAVE`, `BGSAVE`, auto-load on boot) + atomic live `BGREWRITEAOF` compaction |
| **Data Types & RESP3** | Native **Set** type (`SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`), RESP3 **`HELLO 3`** map handshake, `UNLINK`, `APPEND`, `STRLEN`, `GETDEL`, `PERSIST`, `RENAME`, `HMGET`, `HKEYS`, `HVALS`, `HINCRBY`, `ZRANK`, `ZINCRBY`, `MEMORY USAGE` |
| **Ops, RBAC & Telemetry** | Dynamic runtime `ACL SETUSER` / `ACL DELUSER`, OpenMetrics Prometheus **`GET /metrics`**, K8s **`GET /readyz`**, and upgraded **Veldis Studio v2.0** |

---

## Verified Benchmarks vs Redis 7.0.15

All results below were measured head-to-head on **Veldis v2.0.0** vs **Redis 7.0.15** on the exact same machine (**4-vCPU Intel Xeon Platinum 8581C @ 2.10 GHz, Linux 6.18.65**) using `redis-benchmark 7.0.15` with `-r 100000` random keys and 3-byte payloads. Both engines were tested cleanly on dedicated ports with identical workloads.

![Veldis v2.0.0 vs Redis 7.0.15 Benchmark Proof](docs/images/benchmark-proof.png)

### Head-to-Head Results Table (`Veldis v2.0.0`)

| Workload (`redis-benchmark 7.0.15 -r 100000`) | Redis 7.0.15 (RAM) | Veldis v2.0 (RAM) | Veldis v2.0 (Durable AOF) | Speedup vs Redis |
|---|---:|---:|---:|---|
| **P=1 (`c=50, n=100k`) SET** | `118,906 /s` *(0.215 ms)* | `98,328 /s` *(0.215 ms)* | **`123,305 /s`** *(0.215 ms)* | **+3.7% faster w/ Durable AOF** |
| **P=1 (`c=50, n=100k`) GET** | `118,765 /s` *(0.207 ms)* | `123,762 /s` *(0.207 ms)* | **`127,065 /s`** *(0.207 ms)* | **+7.0% faster w/ Durable AOF** |
| **P=1 Multi-Thread (`--threads 4, c=50`) SET** | `99,701 /s` *(0.383 ms)* | **`132,979 /s`** *(**0.271 ms**)* | **`132,802 /s`** *(0.287 ms)* | **+33% RPS · 1.41x lower P50** |
| **P=1 Multi-Thread (`--threads 4, c=50`) GET** | `99,900 /s` *(0.367 ms)* | **`133,156 /s`** *(**0.231 ms**)* | **`133,156 /s`** *(0.263 ms)* | **+33% RPS · 1.59x lower P50** |
| **P=16 Pipelined (`c=50, n=500k`) SET** | `1,070,664 /s` *(0.663 ms)* | `1,312,336 /s` *(0.303 ms)* | **`1,385,042 /s`** *(**0.303 ms**)* | **+29% RPS · 2.19x lower P50** |
| **P=16 Pipelined (`c=50, n=500k`) GET** | `1,152,074 /s` *(0.615 ms)* | **`1,392,758 /s`** *(**0.335 ms**)* | `1,269,036 /s` *(0.399 ms)* | **+21% RPS · 1.84x lower P50** |
| **P=50 Saturated (`c=150, n=1M`) SET** | `1,369,863 /s` *(5.103 ms)* | **`3,649,635 /s`** *(**1.511 ms**)* | **`2,212,390 /s`** *(**1.911 ms**)* | **2.66x RPS · 3.38x lower P50** |
| **P=50 Saturated (`c=150, n=1M`) GET** | `1,474,926 /s` *(4.535 ms)* | **`3,436,426 /s`** *(**1.391 ms**)* | **`3,278,689 /s`** *(1.431 ms)* | **2.33x RPS · 3.26x lower P50** |

> **Reproduce in one command on your own Linux machine:**
> ```bash
> ./scripts/bench_compare.sh
> ```
> *Engineering note:* Thanks to v2.0's 16-stripe AOF staging + `parking_lot` shards + `SO_REUSEPORT`, Durable AOF saturated `SET` jumped **+31%** (1.69M → **2.21M req/s** with P50 halved from 4.35 ms to **1.91 ms**), and even unpipelined `P=1` with Durable AOF outpaces RAM-only Redis 7.0.15.

---

## AI Vector Search & Lua 5.4 Examples

```bash
# RESP3 Handshake
redis-cli -3 -p 6379 HELLO 3

# Built-in HNSW Vector Indexing & Nearest-Neighbor Search (Cosine / L2 / IP)
redis-cli -p 6379 VADD docs doc_rust "[0.98,0.12,0.05]" '{"lang":"rust"}'
redis-cli -p 6379 VADD docs doc_py   "[0.10,0.95,0.22]" '{"lang":"python"}'
redis-cli -p 6379 VSEARCH docs 1 "[0.95,0.10,0.04]" WITHSCORES WITHMETA

# Embedded Sandboxed Lua 5.4 Scripting
redis-cli -p 6379 EVAL "return redis.call('INCR', KEYS[1])" 1 api:requests

# Native Sets, Snapshots (.vdb), and Online AOF Compaction
redis-cli -p 6379 SADD tags rust vector fast
redis-cli -p 6379 BGSAVE
redis-cli -p 6379 BGREWRITEAOF

# Prometheus Metrics & Kubernetes Readiness Probe
curl -s http://127.0.0.1:8080/metrics
curl -s http://127.0.0.1:8080/readyz
```

---

## Veldis Studio

Veldis ships with an integrated observability plane (`:8080`) and Next.js **Veldis Studio** (`:3000`):

- **Pulse Dashboard:** Sub-second WebSocket stream of live throughput (`ops/sec`), P50/P90/P99 latency, active `SO_REUSEPORT` TCP sockets, RAM ceiling (`O(1)` LRU/LFU eviction), and per-core load.
- **Data Explorer:** Browse live database keys, CRC16 cluster slots (`0–16383`), all data types (`STRING`, `HASH`, `LIST`, `SET`, `ZSET`), TTL countdowns, memory size, and inline editing.
- **RESP Terminal:** Execute live RESP & v2.0 commands (`EVAL`, `VADD`, `VSEARCH`, `SADD`, `SAVE`, `BGREWRITEAOF`) directly in the browser.

### Live Pulse Dashboard *(under live load)*
![Veldis Studio Pulse Dashboard](docs/images/studio-dashboard.png)

### Live Data Explorer
![Veldis Studio Data Explorer](docs/images/studio-explorer.png)

---

## Architecture

```mermaid
flowchart LR
    Clients["RESP2 / RESP3 Clients<br/>(redis-cli, SDKs, AI Services)"] --> Net
    Prom["Prometheus / K8s Probes<br/>(:8080 /metrics, /readyz)"] <--> StudioAPI
    Browser["Veldis Studio UI<br/>(Next.js :3000)"] <--> StudioAPI["Studio HTTP & WS API<br/>(:8080 /api/*, /ws/telemetry)"]

    subgraph Core["Veldis v2.0 Engine (Rust + mimalloc)"]
        Net["SO_REUSEPORT Network Engine<br/>tokio epoll (default) | glommio io_uring"]
        TLS["Rustls TLS 1.3 / mTLS +<br/>Constant-Time AUTH & Dynamic ACL"]
        Parser["Zero-Copy RESP2/RESP3 Parser<br/>(inline find_crlf fast-path)"]
        Shards["256 parking_lot Shards #[repr(align(64))]<br/>String, Hash, List, Set, ZSet, Stream + O(1) LRU/LFU"]
        Lua["Embedded Lua 5.4 VM<br/>SHA1 Cache + redis.call()"]
        Vec["HNSW Vector Engine<br/>Multi-Layer Graph (Cosine/L2/IP)"]
        Persist["16-Stripe AOF + BGREWRITEAOF +<br/>CRC32 Binary .vdb Snapshots"]
        PubSub["SharedPubSubHub &<br/>Replica Channel"]
    end

    Net --> TLS --> Parser --> Shards
    Parser --> Lua --> Shards
    Parser --> Vec
    StudioAPI <--> Shards
    StudioAPI <--> Vec
    Shards --> Persist
    Shards <--> PubSub
```

---

## Quick Start

### Option 1: Pre-Built Linux `x86_64` Binary *(Fastest)*

Download the latest CI-verified release tarball directly from [GitHub Releases](https://github.com/developer-yasir/veldis/releases/tag/latest):

```bash
curl -fsSL https://github.com/developer-yasir/veldis/releases/download/latest/veldis-linux-x86_64.tar.gz -o veldis-linux-x86_64.tar.gz
tar -xzf veldis-linux-x86_64.tar.gz
chmod +x veldis
./veldis --port 6379 --appendonly yes --appendfsync everysec
```

Verify with any Redis client:

```bash
redis-cli -p 6379 PING
# PONG
redis-cli -p 6379 SET greeting "hello-veldis" EX 3600
redis-cli -p 6379 GET greeting
# "hello-veldis"
```

---

### Option 2: Docker & Docker Compose *(Engine + Studio UI)*

Multi-stage pre-built container images are published automatically to GitHub Container Registry (`ghcr.io`):

**Engine only:**
```bash
docker run -d \
  --name veldis \
  -p 6379:6379 \
  -p 8080:8080 \
  -v veldis_data:/opt/veldis/data \
  ghcr.io/developer-yasir/veldis:latest
```

**Full Stack (Veldis Engine + Veldis Studio UI via Docker Compose):**
```bash
git clone https://github.com/developer-yasir/veldis.git
cd veldis
docker compose up -d
```

- **RESP Server:** `127.0.0.1:6379`
- **Studio API / Metrics / Readyz:** `http://127.0.0.1:8080/api/health`, `/metrics`, `/readyz`
- **Veldis Studio UI:** `http://127.0.0.1:3000`

---

### Option 3: Build From Source

**Prerequisites:** Rust 1.80+ (`cargo`), C compiler (`gcc` for vendored Lua 5.4), and Node.js 20+ *(optional, only for Studio UI)*.

```bash
git clone https://github.com/developer-yasir/veldis.git
cd veldis

# Build optimized release binary
cargo build --release --bin veldis

# Run Veldis server
./target/release/veldis --port 6379 --data-dir ./data --appendonly yes --appendfsync everysec
```

To launch **Veldis Studio** alongside the server:

```bash
cd studio
npm ci
npm run build
npm run start -- -H 127.0.0.1 -p 3000
```

---

## Command & Feature Compatibility

| Category | Supported Commands |
|---|---|
| **Connection & Protocol** | `PING`, `ECHO`, `QUIT`, `HELLO` (RESP2 & RESP3), `CLIENT`, `SELECT`, `RESET` |
| **Strings & Counters** | `GET`, `SET` (`EX`, `PX`, `NX`, `XX`), `MGET`, `MSET`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `APPEND`, `STRLEN`, `SETEX`, `PSETEX`, `SETNX`, `GETDEL` |
| **Keys & Expiration** | `DEL`, `UNLINK`, `EXISTS`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, `PERSIST`, `TYPE`, `KEYS`, `SCAN`, `RENAME`, `DBSIZE`, `FLUSHDB`, `FLUSHALL` |
| **Hashes** | `HSET`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HINCRBY` |
| **Lists** | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX` |
| **Sets** | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD` |
| **Sorted Sets** | `ZADD`, `ZREM`, `ZRANGE`, `ZSCORE`, `ZCARD`, `ZRANK`, `ZREVRANGE`, `ZINCRBY` |
| **Streams & Bitmaps** | `XADD`, `XREAD`, `XLEN`, `XRANGE`, `SETBIT`, `GETBIT`, `BITCOUNT` |
| **AI Vector Search (HNSW)** | `VADD`, `VSEARCH`, `VDEL`, `VLEN`, `VINFO` |
| **Lua 5.4 Scripting** | `EVAL`, `EVALSHA`, `SCRIPT LOAD`, `SCRIPT EXISTS`, `SCRIPT FLUSH` |
| **Snapshots & AOF Persistence** | `SAVE`, `BGSAVE`, `BGREWRITEAOF` |
| **Transactions** | `MULTI`, `EXEC`, `DISCARD` |
| **Pub/Sub & Replication** | `PUBLISH`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `REPLCONF`, `PSYNC`, `ROLE` |
| **Security & ACLs** | `AUTH`, `ACL LIST`, `ACL SETUSER`, `ACL DELUSER`, `ACL WHOAMI`, `ACL CAT` |
| **Cluster, Memory & Admin** | `INFO`, `CONFIG GET`, `CONFIG SET`, `COMMAND`, `CLUSTER SLOTS`, `CLUSTER NODES`, `CLUSTER KEYSLOT`, `MEMORY USAGE` |

---

## Configuration Reference

### CLI Flags (`veldis --help`)

| Flag | Default | Description |
|---|---|---|
| `-p, --port <PORT>` | `6379` | Client RESP2/RESP3 TCP listen port |
| `--bind <IP_OR_ADDR>` | `0.0.0.0:6379` | Explicit listen IP or `IP:PORT` |
| `--studio-bind <ADDR>` | `0.0.0.0:8080` | Studio HTTP/WebSocket telemetry bind address (`--studio-port <PORT>` also supported) |
| `--no-studio` | `false` | Disable embedded Studio HTTP/WS API |
| `--io-engine <MODE>` | `epoll` | Network I/O backend (`epoll` default or `io_uring` via Glommio) |
| `--appendonly <yes\|no>` | `yes` | Enable or disable AOF write-ahead persistence |
| `--appendfsync <MODE>` | `everysec` | AOF durability mode (`always`, `everysec`, `no`) |
| `--dir, --data-dir <PATH>` | `.` | Data directory for `veldis.aof` & `veldis.vdb` files |
| `--requirepass <PASS>` | unset | Require `AUTH` password for the `default` user |
| `--maxmemory <SIZE>` | `0` *(unlimited)* | Memory limit (e.g., `512mb`, `2gb`, `0`) |
| `--maxmemory-policy <POLICY>` | `allkeys-lru` | `allkeys-lru`, `allkeys-lfu`, `volatile-lru`, `volatile-lfu`, `noeviction` |
| `--tls-cert <PATH>` | unset | PEM TLS server certificate chain |
| `--tls-key <PATH>` | unset | PEM TLS private key |
| `--tls-ca <PATH>` | unset | Optional client CA PEM for mutual TLS (mTLS) |

### Environment Variables

All core runtime settings can also be injected via environment variables (`docker-compose.yml`):

- `VELDIS_BIND_ADDR`, `VELDIS_PORT`, `STUDIO_BIND_ADDR`, `VELDIS_DATA_DIR`, `VELDIS_IO_ENGINE`
- `VELDIS_APPENDONLY`, `VELDIS_AOF_FSYNC`, `VELDIS_MAX_MEMORY`, `VELDIS_EVICTION_POLICY`, `VELDIS_SNAPSHOT_PATH`
- `VELDIS_REQUIRE_PASS` — enforces `AUTH` before any command is accepted
- `STUDIO_AUTH_TOKEN` — protects Studio HTTP/WebSocket management routes (`/api/*`, `/ws/*`) with Bearer authentication
- `STUDIO_CORS_ORIGIN` — restricts Studio HTTP CORS origins in production deployments

---

## Security, TLS / mTLS & ACLs

Veldis is engineered with production-grade access controls:

- **No Default Hardcoded Secrets:** Starting Veldis never injects default admin backdoors or seeded production passwords.
- **Constant-Time Verification, Runtime ACLs & Masked Outputs:** `AUTH` uses constant-time byte comparisons, `ACL SETUSER` / `DELUSER` enable granular dynamic RBAC, and `ACL LIST` redacts credential hashes (`#protected`) so secrets never leak.
- **TLS 1.3 & Mutual TLS (mTLS):**
  ```bash
  ./veldis \
    --port 6380 \
    --tls-cert /etc/veldis/server.crt \
    --tls-key /etc/veldis/server.key \
    --tls-ca /etc/veldis/ca.crt \
    --requirepass "$VELDIS_REQUIRE_PASS"
  ```
- **Studio API Protection:** Set `STUDIO_AUTH_TOKEN` in production to require `Authorization: Bearer <token>` on `/api/*` and telemetry streams (`/readyz` and `/metrics` remain cleanly scrapeable by orchestrators).

---

## Testing & Verification

Run the full unit test suite, Studio API integration suite, stress suites, and zero-warning linter locally:

```bash
cargo clippy --all-targets -- -D warnings
cargo test --lib
cargo test --test studio_api_test
cargo test --test stress_test
cargo test --test advanced_stress_test
cargo test --release --test enterprise_stress_test
```

---

## License & Enterprise Support

- **Open-Source License:** Veldis is permissively licensed under the **[Apache License, Version 2.0](LICENSE)** — free for personal, SaaS, cloud, internal, and commercial redistribution without copyleft restrictions.
- **Enterprise Support & SLAs:** Dedicated production SLAs, cluster architecture advisory, and custom enterprise extensions are available — see [COMMERCIAL.md](COMMERCIAL.md).
- **Contributing:** Pull requests, benchmarks, and bug reports are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md).

---

<div align="center">
Built with Rust by <a href="https://github.com/developer-yasir">Yasir Saleem</a> · <a href="mailto:engyasirkhan383@gmail.com">engyasirkhan383@gmail.com</a>
</div>
