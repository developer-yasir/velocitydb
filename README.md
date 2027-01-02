# VelocityDB

**High-performance, Redis-compatible (RESP2/RESP3) in-memory key-value database written in Rust** — engineered to outpace Redis on throughput and tail latency while providing shared multi-core keyspace consistency, Direct-I/O AOF persistence, TLS/mTLS + ACL security, and a live Next.js Studio console.

---

## Verified Head-to-Head Benchmarks vs Redis 7.0.15

Measured on the same 4-vCPU Linux VM (`redis-benchmark 7.0.15`, keyspace `-r 100000`). Both Redis (`--save "" --appendonly no`) and VelocityDB RAM mode (`--appendonly no`) run pure in-memory, and VelocityDB AOF mode runs with `everysec` disk persistence enabled (`./scripts/bench_compare.sh`):

| Workload (`redis-benchmark 7.0.15`) | Redis 7.0.15 (RAM) | VelocityDB (RAM) | VelocityDB (AOF `everysec`) | Speedup vs Redis |
| :--- | :--- | :--- | :--- | :--- |
| **`SET` P=1** (`c=50, n=100k`) | 102,145 req/s (P50 `0.239 ms`) | 100,705 req/s (P50 `0.215 ms`) | **118,624 req/s** (P50 `0.215 ms`) | **+16.1%** (AOF) / -10% P50 |
| **`GET` P=1** (`c=50, n=100k`) | 104,167 req/s (P50 `0.231 ms`) | **121,359 req/s** (P50 `0.215 ms`) | **121,212 req/s** (P50 `0.215 ms`) | **+16.5%** |
| **`SET` Multi-Thread** (`--threads 4, c=50, P=1`) | 99,800 req/s (P50 `0.447 ms`) | **132,979 req/s** (P50 `0.223 ms`) | **132,802 req/s** (P50 `0.239 ms`) | **+33.2%**, **2.0x lower P50** |
| **`GET` Multi-Thread** (`--threads 4, c=50, P=1`) | 99,800 req/s (P50 `0.407 ms`) | **132,979 req/s** (P50 `0.215 ms`) | **132,802 req/s** (P50 `0.231 ms`) | **+33.2%**, **1.9x lower P50** |
| **`SET` P=16** (`c=50, n=500k`) | 668,449 req/s (P50 `0.967 ms`) | **1,111,111 req/s** (P50 `0.415 ms`) | **837,521 req/s** (P50 `0.751 ms`) | **+66.2%**, **2.3x lower P50** |
| **`GET` P=16** (`c=50, n=500k`) | 786,164 req/s (P50 `0.911 ms`) | **1,126,126 req/s** (P50 `0.399 ms`) | **1,210,654 req/s** (P50 `0.367 ms`) | **+43.2%** (RAM) / **+54.0%** (AOF) |
| **`SET` P=50** (`c=150, n=1M`) | 816,327 req/s (P50 `8.895 ms`) | **2,469,136 req/s** (P50 `2.687 ms`) | **1,050,420 req/s** (P50 `7.039 ms`) | **3.02x faster (+202%)** |
| **`GET` P=50** (`c=150, n=1M`) | 828,500 req/s (P50 `8.719 ms`) | **2,840,909 req/s** (P50 `2.231 ms`) | **3,164,557 req/s** (P50 `1.863 ms`) | **3.43x – 3.82x faster** |

> Reproduce on your own Linux host anytime: `./scripts/bench_compare.sh`

---

## Core Architecture

- **256-Shard Cache-Line Padded Store (`SharedCache`)**: Keys across all worker threads share a coherent global keyspace partitioned across 256 `#[repr(align(64))]` `RwLock<LocalCacheInner>` shards with a custom deterministic fast non-cryptographic hasher (`FastMap`), read-shared `GET` fast path, zero-allocation in-place string reuse, and active + lazy TTL expiration.
- **Dual Network I/O Engine (`epoll` Default & `io_uring`)**:
  - Default multi-threaded `epoll` runtime (`--io-engine epoll`) delivers sub-`0.22 ms` P50 single-command latency, `2.84M+` GET / `2.47M+` SET req/s, and cross-thread Pub/Sub (`SharedPubSubHub`).
  - Optional pinned thread-per-core Linux `io_uring` backend via `glommio` (`--io-engine io_uring` / `VELOCITY_IO_ENGINE=io_uring`).
- **Double-Buffered Durable AOF (`SharedAofEngine`)**: Zero-allocation `Vec<u8>` staging swaps between hot worker threads and a dedicated `O_DIRECT` / buffered writer thread supporting `always`, `everysec`, and `no` fsync policies with full crash recovery replay (`SET`, `EXPIRE`, `PEXPIRE`, `DEL`, `FLUSHDB`, `HSET`, `LPUSH`, `ZADD`, `XADD`).
- **Rich Redis Data Structures**: Strings (`SET EX/PX/NX/XX`, `SETEX`, `PSETEX`, `SETNX`, `MSET`, `MGET`, `INCR/DECR/INCRBY/DECRBY`), Hashes (`HSET`, `HGET`, `HDEL`, `HEXISTS`, `HLEN`, `HGETALL`), Lists (`LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX`), Sorted Sets (`ZADD`, `ZSCORE`, `ZREM`, `ZCARD`, `ZRANGE`, `ZREVRANGE`, `ZRANGEBYSCORE`), Bitmaps (`SETBIT`, `GETBIT`, `BITCOUNT`), Streams (`XADD`, `XLEN`, `XRANGE`, `XREAD`), Pub/Sub (`SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`), Transactions (`MULTI`, `EXEC`, `DISCARD`), and Cluster routing (`CLUSTER INFO/SLOTS/NODES/KEYSLOT`, `ASKING`, `-MOVED`/`-ASK`).
- **Hardened Security (`security.rs`)**:
  - Zero hardcoded default credentials — opt-in authentication via `--requirepass` / `VELOCITY_REQUIRE_PASS` / `VELOCITY_ACL_USERS`.
  - Constant-time password verification, masked `ACL LIST` (`#protected`), lock-free per-connection RBAC bitmask checks (`+read`, `+write`, `+admin`, `+connection`, `+dangerous`), and `rustls` TLS 1.3 + optional mTLS (`--tls-cert`, `--tls-key`, `--tls-ca`).
  - Connection & frame-size caps (`VELOCITY_MAX_CONNS`, `VELOCITY_MAX_FRAME_BYTES`) plus optional Studio bearer auth (`STUDIO_AUTH_TOKEN`) and origin locking (`STUDIO_CORS_ORIGIN`).
- **Embedded Live Telemetry & Studio UI (`studio_api.rs` + `studio/`)**:
  - Live `/api/health`, `/api/keys`, `/api/exec`, `/api/telemetry`, and `/ws/telemetry` WebSocket streaming real process RSS (`/proc/self/statm`), P50/P99 latency histograms, active connections, keyspace counts, and per-core OPS.

---

## Quick Start

### 1. Pre-Built Linux x86_64 Binary

```bash
curl -fsSL https://github.com/developer-yasir/velocitydb/releases/download/latest/velocitydb-linux-x86_64.tar.gz -o velocitydb-linux-x86_64.tar.gz
tar -xzf velocitydb-linux-x86_64.tar.gz
chmod +x velocitydb
./velocitydb --port 6379 --data-dir ./data --appendonly yes --appendfsync everysec
```

### 2. Docker & Docker Compose (Pre-Built GHCR Images)

```bash
# Run core database + live Studio API
docker run -d --name velocitydb \
  -p 6379:6379 -p 8080:8080 \
  -v velocitydb_data:/opt/velocitydb/data \
  -e VELOCITY_REQUIRE_PASS="change-this-strong-password" \
  ghcr.io/developer-yasir/velocitydb:latest
```

Or launch both VelocityDB Core and VelocityDB Studio UI together:

```bash
docker compose up -d
```

### 3. Build from Source

```bash
cargo build --release --bin velocitydb
./target/release/velocitydb --help
```

---

## Configuration (CLI Flags & Environment Variables)

| CLI Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `-p, --port <PORT>` | `VELOCITY_PORT` | `6379` | RESP client TCP listen port |
| `--bind <IP:PORT>` | `VELOCITY_BIND_ADDR` | `0.0.0.0:6379` | RESP listen address |
| `--studio-bind <ADDR>` | `STUDIO_BIND_ADDR` | `0.0.0.0:8080` | Embedded Studio HTTP/WS API bind address |
| `--no-studio` | `STUDIO_ENABLED=false` | enabled | Disable Studio HTTP/WS API |
| `--io-engine <MODE>` | `VELOCITY_IO_ENGINE` | `epoll` | Network reactor: `epoll` (default) or `io_uring` |
| `--appendonly <yes\|no>` | `VELOCITY_APPENDONLY` | `yes` | Enable AOF disk persistence |
| `--appendfsync <MODE>` | `VELOCITY_AOF_FSYNC` | `everysec` | `always`, `everysec`, or `no` |
| `--dir, --data-dir <PATH>` | `VELOCITY_DATA_DIR` | `.` | Directory storing `velocitydb.aof` |
| `--requirepass <PASS>` | `VELOCITY_REQUIRE_PASS` | *(unset)* | Require `AUTH` password for `default` user |
| *(env only)* | `VELOCITY_ACL_USERS` | *(unset)* | Semicolon ACL rules (`user:pass:+@read\|+@connection`) |
| `--maxmemory <SIZE>` | `VELOCITY_MAX_MEMORY` | `0` (unlimited) | Max cache bytes (`512mb`, `2gb`, etc.) |
| `--maxmemory-policy <P>` | `VELOCITY_EVICTION_POLICY` | `allkeys-lru` | `allkeys-lru`, `allkeys-lfu`, `volatile-lru`, `volatile-lfu`, `noeviction` |
| `--tls-cert <PATH>` | `VELOCITY_TLS_CERT` | *(unset)* | PEM TLS certificate chain |
| `--tls-key <PATH>` | `VELOCITY_TLS_KEY` | *(unset)* | PEM TLS private key |
| `--tls-ca <PATH>` | `VELOCITY_TLS_CA` | *(unset)* | Optional CA cert to enforce mTLS client certs |
| *(env only)* | `STUDIO_AUTH_TOKEN` | *(unset)* | Bearer token required for Studio `/api/*` & `/ws/*` |
| *(env only)* | `STUDIO_CORS_ORIGIN` | `*` | Allowed browser origin for Studio CORS |

---

## Testing & Verification

```bash
cargo clippy --all-targets -- -D warnings
cargo test --lib
cargo test --test studio_api_test
cargo test --test stress_test
cargo test --test advanced_stress_test
cargo test --release --test enterprise_stress_test
cd studio && npm ci && npm run build
```

---

## License

Dual-licensed under **AGPL-3.0** (`LICENSE`) and commercial terms (`COMMERCIAL.md`).
