<div align="center">

# VelocityDB

**Ultra-fast, multi-core, Redis-compatible (RESP2/RESP3) in-memory database written in Rust — permissively licensed under Apache-2.0.**

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-2563eb.svg?style=for-the-badge)](LICENSE)
[![CI & Release](https://img.shields.io/github/actions/workflow/status/developer-yasir/velocitydb/ci.yml?branch=main&style=for-the-badge&label=CI%20%26%20Release)](https://github.com/developer-yasir/velocitydb/actions/workflows/ci.yml)
[![Docker Publish](https://img.shields.io/github/actions/workflow/status/developer-yasir/velocitydb/docker-publish.yml?branch=main&style=for-the-badge&label=Docker%20Images)](https://github.com/developer-yasir/velocitydb/actions/workflows/docker-publish.yml)
[![Pre-Built Binary](https://img.shields.io/badge/Release-Linux%20x86__64-059669.svg?style=for-the-badge)](https://github.com/developer-yasir/velocitydb/releases/tag/latest)
[![Rust](https://img.shields.io/badge/Rust-2021%20Edition-ea580c.svg?style=for-the-badge&logo=rust&logoColor=white)](Cargo.toml)

[Quick Start](#quick-start) · [Live Benchmarks](#verified-benchmarks-vs-redis-7015) · [Studio UI](#velocitydb-studio) · [Architecture](#architecture) · [Security & TLS](#security-tls-mtls--acls) · [Enterprise Support](COMMERCIAL.md)

</div>

---

## Why VelocityDB?

Redis excels at single-threaded execution, but modern servers scale across many CPU cores. **VelocityDB** is built from the ground up in Rust to saturate multi-core hardware while staying **wire-compatible with existing Redis clients** (`redis-cli`, `redis-py`, `ioredis`, `go-redis`, `fred`, etc.):

- **Up to 2.55x Faster SETs & 2.39x Faster GETs vs Redis 7.0.15:** Reaches **3.55M SET/sec** and **3.91M GET/sec** on a 4-vCPU VM — with **3.1x–3.5x lower P50 latency** under concurrency.
- **256-Shard Cache-Line Aligned Store (`#[repr(align(64))]`):** Eliminates the global lock bottleneck and cross-core false sharing with `parking_lot::RwLock` per shard, `ahash`-backed hash maps, and `mimalloc`.
- **Zero-Allocation Hot Path:** Shared-read lookup (`try_with_value_read`), inline `\r\n` parsing (`find_crlf`), and stack/reusable string buffers avoid per-command heap allocations.
- **Dual Kernel Network Backend:** Multi-threaded `tokio` (`epoll`) by default with zero setup, plus optional Linux thread-per-core `glommio` (`--io-engine io_uring`).
- **Crash-Safe Double-Buffered AOF Persistence:** Lock-free staging via `SharedAofEngine` + `fdatasync()` recovery with zero-padding skip and EOF resume.
- **Production Security Out of the Box:** Constant-time password verification, granular per-user ACLs (masked in `ACL LIST`), and TLS / mutual TLS (`--tls-cert`, `--tls-key`, `--tls-ca`).
- **Real-Time VelocityDB Studio:** Built-in telemetry HTTP/WebSocket API (`:8080`) paired with a Next.js visual dashboard (`:3000`) for live throughput, microsecond latency histograms, Key Explorer, and RESP Terminal.
- **100% Permissive Apache-2.0 License:** No AGPL copyleft restrictions — embed, modify, host, and deploy freely in commercial, SaaS, and proprietary environments.

---

## Verified Benchmarks vs Redis 7.0.15

All results below were measured head-to-head on the exact same machine (**4-vCPU Intel Xeon Platinum 8581C @ 2.10 GHz, Linux 6.18.65**) using `redis-benchmark 7.0.15` with `-r 100000` random keys and 3-byte payloads. Both engines were tested cleanly on dedicated ports with identical workloads.

![VelocityDB vs Redis 7.0.15 Benchmark Proof](docs/images/benchmark-proof.png)

### Head-to-Head Results Table

| Workload (`redis-benchmark 7.0.15 -r 100000`) | Redis 7.0.15 (RAM) | VelocityDB (RAM) | VelocityDB (Durable AOF) | Speedup vs Redis |
|---|---:|---:|---:|---|
| **P=1 (`c=50, n=100k`) SET** | `123,916 /s` *(0.207 ms)* | `104,712 /s` *(0.215 ms)* | `120,627 /s` *(0.215 ms)* | **Parity** *(0.97x AOF)* |
| **P=1 (`c=50, n=100k`) GET** | `140,845 /s` *(0.183 ms)* | `120,627 /s` *(0.223 ms)* | `117,647 /s` *(0.223 ms)* | ~0.86x *(single-socket syscall bound)* |
| **P=1 Multi-Thread (`--threads 4, c=50`) SET** | `99,305 /s` *(0.407 ms)* | **`133,156 /s`** *(**0.199 ms**)* | **`132,802 /s`** *(0.247 ms)* | **+34% RPS · 2.05x lower P50** |
| **P=1 Multi-Thread (`--threads 4, c=50`) GET** | `99,602 /s` *(0.367 ms)* | **`132,979 /s`** *(**0.223 ms**)* | **`132,802 /s`** *(0.263 ms)* | **+34% RPS · 1.65x lower P50** |
| **P=16 Pipelined (`c=50, n=500k`) SET** | `1,037,344 /s` *(0.695 ms)* | **`1,207,730 /s`** *(**0.335 ms**)* | **`1,126,126 /s`** *(0.503 ms)* | **+16% RPS · 2.07x lower P50** |
| **P=16 Pipelined (`c=50, n=500k`) GET** | `1,193,317 /s` *(0.607 ms)* | **`1,474,926 /s`** *(**0.303 ms**)* | **`1,355,014 /s`** *(0.359 ms)* | **+24% RPS · 2.00x lower P50** |
| **P=50 Saturated (`c=150, n=1M`) SET** | `1,390,821 /s` *(4.975 ms)* | **`3,546,099 /s`** *(**1.431 ms**)* | **`1,785,714 /s`** *(3.719 ms)* | **2.55x RPS · 3.48x lower P50** |
| **P=50 Saturated (`c=150, n=1M`) GET** | `1,631,321 /s` *(4.207 ms)* | **`3,759,399 /s`** *(1.343 ms)* | **`3,906,250 /s`** *(**1.263 ms**)* | **2.39x RPS · 3.33x lower P50** |

> **Reproduce in one command on your own Linux machine:**
> ```bash
> ./scripts/bench_compare.sh
> ```
> *Engineering honesty note:* On unpipelined `P=1` single-thread loopback (`127.0.0.1`), Redis runs inside a tight single-thread epoll C loop (`0.18–0.21 ms` P50). Once clients use multiple threads (`--threads 4`), pipelining (`P=16` / `P=50`), or real concurrent workloads, VelocityDB scales cleanly across all cores and outperforms Redis dramatically in both throughput and tail latency.

---

## VelocityDB Studio

VelocityDB ships with an integrated observability plane (`:8080`) and Next.js **VelocityDB Studio** (`:3000`):

- **Pulse Dashboard:** Sub-second WebSocket stream of live throughput (`ops/sec`), P50/P90/P99 latency, active TCP sockets, RAM ceiling (`O(1)` LRU/LFU eviction), and per-core load.
- **Data Explorer:** Browse live database keys, CRC16 cluster slots (`0–16383`), data types (`STRING`, `HASH`, `LIST`, `ZSET`, `SET`), TTL countdowns, memory size, and inline editing.
- **RESP Terminal:** Execute real RESP commands directly in the browser over WebSockets against the live storage engine.

### Live Pulse Dashboard *(under 1.38M ops/sec live load)*
![VelocityDB Studio Pulse Dashboard](docs/images/studio-dashboard.png)

### Live Data Explorer
![VelocityDB Studio Data Explorer](docs/images/studio-explorer.png)

---

## Architecture

```mermaid
flowchart LR
    Clients["RESP2 / RESP3 Clients<br/>(redis-cli, SDKs, Services)"] --> Net
    Browser["VelocityDB Studio UI<br/>(Next.js :3000)"] <--> StudioAPI["Studio HTTP & WS API<br/>(:8080 /api/telemetry, /api/exec)"]

    subgraph Core["VelocityDB Engine (Rust + mimalloc)"]
        Net["Dual Network I/O Engine<br/>tokio epoll (default) | glommio io_uring"]
        TLS["Rustls TLS / mTLS +<br/>Constant-Time AUTH & ACL"]
        Parser["Zero-Copy RESP Parser<br/>(inline find_crlf fast-path)"]
        Shards["256 Cache-Line Aligned Shards<br/>#[repr(align(64))] RwLock + FastMap + O(1) LRU/LFU"]
        AOF["SharedAofEngine<br/>Double-Buffered Direct/Buffered fdatasync"]
        PubSub["SharedPubSubHub &<br/>Replica Channel"]
    end

    Net --> TLS --> Parser --> Shards
    StudioAPI <--> Shards
    Shards --> AOF
    Shards <--> PubSub
```

---

## Quick Start

### Option 1: Pre-Built Linux `x86_64` Binary *(Fastest)*

Download the latest CI-verified static-linked release tarball directly from [GitHub Releases](https://github.com/developer-yasir/velocitydb/releases/tag/latest):

```bash
curl -fsSL https://github.com/developer-yasir/velocitydb/releases/download/latest/velocitydb-linux-x86_64.tar.gz -o velocitydb-linux-x86_64.tar.gz
tar -xzf velocitydb-linux-x86_64.tar.gz
chmod +x velocitydb
./velocitydb --port 6379 --appendonly yes --appendfsync everysec
```

Verify with any Redis client:

```bash
redis-cli -p 6379 PING
# PONG
redis-cli -p 6379 SET greeting "hello-velocitydb" EX 3600
redis-cli -p 6379 GET greeting
# "hello-velocitydb"
```

---

### Option 2: Docker & Docker Compose *(Engine + Studio UI)*

Multi-stage pre-built container images are published automatically to GitHub Container Registry (`ghcr.io`):

**Engine only:**
```bash
docker run -d \
  --name velocitydb \
  -p 6379:6379 \
  -p 8080:8080 \
  -v velocitydb_data:/opt/velocitydb/data \
  ghcr.io/developer-yasir/velocitydb:latest
```

**Full Stack (VelocityDB Engine + VelocityDB Studio UI via Docker Compose):**
```bash
git clone https://github.com/developer-yasir/velocitydb.git
cd velocitydb
docker compose up -d
```

- **RESP Server:** `127.0.0.1:6379`
- **Studio API / Health:** `http://127.0.0.1:8080/api/health`
- **VelocityDB Studio UI:** `http://127.0.0.1:3000`

---

### Option 3: Build From Source

**Prerequisites:** Rust 1.80+ (`cargo`) and Node.js 20+ *(optional, only for Studio UI)*.

```bash
git clone https://github.com/developer-yasir/velocitydb.git
cd velocitydb

# Build optimized release binary
cargo build --release

# Run VelocityDB server
./target/release/velocitydb --port 6379 --data-dir ./data --appendonly yes --appendfsync everysec
```

To launch **VelocityDB Studio** alongside the server:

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
| **Transactions** | `MULTI`, `EXEC`, `DISCARD` |
| **Pub/Sub** | `PUBLISH`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE` |
| **Security & ACLs** | `AUTH`, `ACL LIST`, `ACL SETUSER`, `ACL DELUSER`, `ACL WHOAMI`, `ACL CAT` |
| **Cluster & Admin** | `INFO`, `CONFIG GET`, `CONFIG SET`, `COMMAND`, `CLUSTER SLOTS`, `CLUSTER NODES`, `CLUSTER KEYSLOT`, `MEMORY USAGE` |

---

## Configuration Reference

### CLI Flags (`velocitydb --help`)

| Flag | Default | Description |
|---|---|---|
| `-p, --port <PORT>` | `6379` | Client RESP2/RESP3 TCP listen port |
| `--bind <IP_OR_ADDR>` | `0.0.0.0:6379` | Explicit listen IP or `IP:PORT` |
| `--studio-bind <ADDR>` | `0.0.0.0:8080` | Studio HTTP/WebSocket telemetry bind address |
| `--no-studio` | `false` | Disable embedded Studio HTTP/WS API |
| `--io-engine <MODE>` | `epoll` | Network I/O backend (`epoll` default or `io_uring` via Glommio) |
| `--appendonly <yes\|no>` | `yes` | Enable or disable AOF write-ahead persistence |
| `--appendfsync <MODE>` | `everysec` | AOF durability mode (`always`, `everysec`, `no`) |
| `--dir, --data-dir <PATH>` | `.` | Data directory for AOF storage files |
| `--requirepass <PASS>` | unset | Require `AUTH` password for the `default` user |
| `--maxmemory <SIZE>` | `0` *(unlimited)* | Memory limit (e.g., `512mb`, `2gb`, `0`) |
| `--maxmemory-policy <POLICY>` | `allkeys-lru` | `allkeys-lru`, `allkeys-lfu`, `volatile-lru`, `volatile-lfu`, `noeviction` |
| `--tls-cert <PATH>` | unset | PEM TLS server certificate chain |
| `--tls-key <PATH>` | unset | PEM TLS private key |
| `--tls-ca <PATH>` | unset | Optional client CA PEM for mutual TLS (mTLS) |

### Environment Variables

All core runtime settings can also be injected via environment variables (`docker-compose.yml`):

- `VELOCITY_BIND_ADDR`, `STUDIO_BIND_ADDR`, `VELOCITY_DATA_DIR`, `VELOCITY_IO_ENGINE`
- `VELOCITY_APPENDONLY`, `VELOCITY_AOF_FSYNC`, `VELOCITY_MAX_MEMORY`, `VELOCITY_EVICTION_POLICY`
- `VELOCITY_REQUIRE_PASS` — enforces `AUTH` before any command is accepted
- `STUDIO_AUTH_TOKEN` — protects Studio HTTP/WebSocket management routes with Bearer authentication
- `STUDIO_CORS_ORIGIN` — restricts Studio HTTP CORS origins in production deployments

---

## Security, TLS / mTLS & ACLs

VelocityDB is engineered with production-grade access controls:

- **No Default Hardcoded Secrets:** Starting VelocityDB never injects default admin backdoors or seeded production passwords.
- **Constant-Time Verification & Masked ACLs:** `AUTH` uses constant-time byte comparisons, and `ACL LIST` redacts credential hashes (`#protected`) so secrets are never leaked over admin queries.
- **TLS 1.3 & Mutual TLS (mTLS):**
  ```bash
  ./velocitydb \
    --port 6380 \
    --tls-cert /etc/velocitydb/server.crt \
    --tls-key /etc/velocitydb/server.key \
    --tls-ca /etc/velocitydb/ca.crt \
    --requirepass "$VELOCITY_REQUIRE_PASS"
  ```
- **Studio API Protection:** Set `STUDIO_AUTH_TOKEN` in production to require `Authorization: Bearer <token>` on `/api/*` and telemetry streams.

---

## Testing & Verification

Run the full unit test suite, Studio API integration suite, and zero-warning linter locally:

```bash
cargo clippy --all-targets -- -D warnings
cargo test --lib
cargo test --test studio_api_test
```

---

## License & Enterprise Support

- **Open-Source License:** VelocityDB is permissively licensed under the **[Apache License, Version 2.0](LICENSE)** — free for personal, SaaS, cloud, internal, and commercial redistribution without copyleft restrictions.
- **Enterprise Support & SLAs:** Dedicated production SLAs, cluster architecture advisory, and custom enterprise extensions are available — see [COMMERCIAL.md](COMMERCIAL.md).
- **Contributing:** Pull requests, benchmarks, and bug reports are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md).

---

<div align="center">
Built with Rust by <a href="https://github.com/developer-yasir">Yasir Saleem</a> · <a href="mailto:engyasirkhan383@gmail.com">engyasirkhan383@gmail.com</a>
</div>
