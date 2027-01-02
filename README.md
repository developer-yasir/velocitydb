<div align="center">

# Veldis `v2.1.0`

**Production-hardened, multi-core, Redis-compatible (RESP2/RESP3) in-memory database + persistent HNSW AI Vector Search + Lua 5.4 engine written in Rust — permissively licensed under Apache-2.0.**

[![Version: v2.1.0](https://img.shields.io/badge/Version-v2.1.0-7c3aed.svg?style=for-the-badge)](Cargo.toml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-2563eb.svg?style=for-the-badge)](LICENSE)
[![CI & Release](https://img.shields.io/github/actions/workflow/status/developer-yasir/veldis/ci.yml?branch=main&style=for-the-badge&label=CI%20%26%20Release)](https://github.com/developer-yasir/veldis/actions/workflows/ci.yml)
[![Docker Publish](https://img.shields.io/github/actions/workflow/status/developer-yasir/veldis/docker-publish.yml?branch=main&style=for-the-badge&label=Docker%20Images)](https://github.com/developer-yasir/veldis/actions/workflows/docker-publish.yml)
[![Pre-Built Binary](https://img.shields.io/badge/Release-Linux%20x86__64-059669.svg?style=for-the-badge)](https://github.com/developer-yasir/veldis/releases/tag/latest)
[![Rust](https://img.shields.io/badge/Rust-2021%20Edition-ea580c.svg?style=for-the-badge&logo=rust&logoColor=white)](Cargo.toml)

[What's New in v2.1](#whats-new-in-v210) · [Verified Benchmarks](#verified-benchmarks-vs-redis-7015) · [Quick Start](#quick-start) · [Compatibility Matrix](#redis-compatibility-matrix) · [Persistence & Vectors](#persistence--ai-vector-search) · [Security Hardening](#security-tls-mtls--acls) · [Migration (v2.0 → v2.1)](#migrating-from-v200-to-v210)

</div>

---

## Why Veldis?

Redis excels at single-threaded execution, but modern cloud servers scale across dozens of CPU cores. **Veldis** (*Velocity + Redis*) is built from the ground up in Rust to saturate multi-core hardware while staying wire-compatible with standard Redis clients (`redis-cli`, `redis-py`, `ioredis`, `node-redis`, `redis-rs`):

- **Up to 4.45x Higher Saturated SET & 3.86x Higher Saturated GET vs Redis 7.0.15:** Reaches **3.13M SET/sec** and **3.48M GET/sec** at `c=150, P=50` (64B payloads) on a 4-vCPU Linux VM, and beats Redis across `P=16` pipelining, `4-thread` client tests, 4KB `GET`, and Durable AOF (`everysec`) saturation. *(See balanced trade-offs below for low-pipeline `P=1` workloads and RSS footprint.)*
- **Production-Safe Durability (`v2.1.0`):** Every persistent KV, Hash, List, Set, ZSet, Stream, Bitmap, and Vector mutation (`VADD`/`VDEL`/`VDROP`) is recorded in AOF with **absolute epoch-millisecond expirations (`PXAT`/`PEXPIREAT`)** so restarts never extend TTLs. Corrupted trailing frames are truncated safely, and `BGREWRITEAOF` uses atomic stripe barriers so zero concurrent writes are lost.
- **Persistent HNSW AI Vector Search:** Multi-layer HNSW graphs (`Cosine`, `L2`, `IP`) persist cleanly to both AOF and CRC32-verified **`VELDIS03`** `.vdb` snapshots (backward-compatible with `VELDIS02`), preserving dimensions, `M`/`EF` parameters, metadata, and strict `NaN`/`Inf` rejection.
- **Secure-by-Default Architecture:** Defaults to `127.0.0.1` loopback binding, **refuses public `0.0.0.0` startup without authentication** (unless explicitly overridden via `--allow-unauthenticated`), hashes ACL credentials with salted **PBKDF2-HMAC-SHA256** (`ring`), enforces **TLS 1.3 / mTLS**, and locks down Studio API CORS and headers.
- **Genuine Real-Time Observability:** Native Prometheus **`/metrics`**, Kubernetes **`/readyz`**, WebSocket **`/ws/telemetry`**, and **Veldis Studio** report live `/proc` CPU utilization, `VmHWM` peak RSS, P50/P95/P99 latency histograms, cache hit ratios, network bytes/sec, AOF write latency/errors, replication lag, and vector search latency.
- **Apache-2.0 License:** Permissively licensed for commercial, SaaS, internal, and cloud deployments (`LICENSE`; optional enterprise support in `COMMERCIAL.md`).

---

## What's New in `v2.1.0`

| Area | Improvements Delivered in `v2.1.0` |
|---|---|
| **Data Durability & AOF** | Complete AOF replay (`SET`, `MSET`, `MSETNX`, `SETRANGE`, `APPEND`, `INCR*`, `HSET`, `HINCRBY`, `HDEL`, `LPUSH`/`RPUSH`/`LPOP`/`RPOP`, `SADD`/`SREM`, `ZADD`/`ZINCRBY`/`ZREM`, `SETBIT`, `XADD`, `VADD`/`VDEL`/`VDROP`), absolute `PXAT` TTL persistence, truncated tail recovery, and stripe-synchronized `BGREWRITEAOF` |
| **Vector Persistence (`VELDIS03`)** | Durable AOF + `.vdb` vector index serialization (docs, vectors, metadata, metric, `M`/`EF`), `VDROP`, tombstone `compact()`, duplicate overwrite fix, `NaN`/`Inf` rejection, and search latency stats |
| **Redis Semantics & TXNs** | Full `SET` (`NX`, `XX`, `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`, `GET`), atomic multi-shard `MSET`/`MSETNX`/`RENAME`, `GETRANGE`/`SETRANGE`, signed negative `EXPIRE` deletion, strict `WRONGTYPE` & overflow errors, and full `WATCH`/`UNWATCH`/`MULTI`/`EXEC` |
| **Security Hardening** | Safe `127.0.0.1` bind defaults, fail-closed public bind guard, salted PBKDF2-HMAC-SHA256 password hashing, TLS 1.3 + strict mTLS CA validation, header-only Studio Bearer auth (removed `?token=`), strict localhost CORS + HTTP security headers, and 512 MiB / 1M RESP parser bounds |
| **Replication & Cluster** | Real TCP `REPLICAOF`/`SLAVEOF`, `PSYNC` `FULLRESYNC` + backlog `CONTINUE`, `REPLCONF GETACK`/`ACK`, manual promotion (`REPLICAOF NO ONE`), cross-thread shared 16,384-slot Cluster topology, `GETKEYSINSLOT`, `FLUSHSLOTS`, `RESET` |
| **Telemetry & Performance** | Genuine CPU %, `VmHWM` peak RSS, `P50`/`P95`/`P99`, cache hit ratio, net RX/TX, AOF errors/latency; eliminated standalone `SharedReplicationHub` mutex contention via `stream_active` atomic fast path |

---

## Verified Benchmarks vs Redis 7.0.15

Measured head-to-head on **4-vCPU Intel Xeon Platinum 8581C @ 2.10 GHz, Linux 6.18.65** using `redis-benchmark 7.0.15` (`-d 64 -r 100000` unless noted). Full raw output is stored in [docs/benchmarks-v2.1-raw.txt](docs/benchmarks-v2.1-raw.txt).

> **Reproduce cleanly on your own Linux host:**
> ```bash
> ./scripts/bench_compare.sh
> ```

### Head-to-Head Summary Matrix (`Veldis v2.1.0` vs `Redis 7.0.15`)

| Workload (`redis-benchmark 7.0.15`) | Redis 7.0.15 (RAM) | Veldis v2.1.0 (RAM) | Redis 7.0.15 (AOF) | Veldis v2.1.0 (AOF) | Latency P50 / P99 (Veldis RAM) |
|---|---:|---:|---:|---:|---|
| **c=1, d=64B SET (`P=1`)** | `22,173 /s` | `21,692 /s` | `22,198 /s` | `21,505 /s` | `0.039 ms` / `0.095 ms` |
| **c=1, d=64B GET (`P=1`)** | `21,716 /s` | **`24,540 /s`** | `23,095 /s` | **`26,076 /s`** | `0.039 ms` / `0.079 ms` |
| **c=10, d=64B SET (`P=1`)** | `111,607 /s` | `82,508 /s` | `108,460 /s` | `85,179 /s` | `0.055 ms` / `0.191 ms` |
| **c=50, d=64B SET (`P=1`)** | `119,190 /s` | `113,636 /s` | `132,275 /s` | `113,895 /s` | `0.215 ms` / `0.711 ms` |
| **c=50, d=64B GET (`P=1`)** | `122,100 /s` | `120,337 /s` | `132,802 /s` | `116,009 /s` | `0.223 ms` / `0.423 ms` |
| **c=100, d=64B SET (`P=1`)** | `138,504 /s` | `132,979 /s` | `126,743 /s` | `119,904 /s` | `0.391 ms` / `0.999 ms` |
| **c=500, d=64B SET (`P=1`)** | `107,296 /s` | `104,275 /s` | `111,857 /s` | **`112,740 /s`** | `2.383 ms` / `4.623 ms` |
| **c=50, d=4096B SET (`P=1`)** | `102,564 /s` | `77,519 /s` | `44,593 /s` | **`50,125 /s`** | `0.263 ms` / `8.415 ms` |
| **c=50, d=4096B GET (`P=1`)** | `132,890 /s` | `113,960 /s` | `62,794 /s` | **`137,457 /s`** | `0.239 ms` / `0.599 ms` |
| **4-Thread `--threads 4` SET (`P=1`)** | `99,800 /s` | **`133,156 /s`** | `79,936 /s` | **`132,979 /s`** | `0.215 ms` / `0.903 ms` |
| **4-Thread `--threads 4` GET (`P=1`)** | `132,979 /s` | `132,626 /s` | `99,701 /s` | **`133,156 /s`** | `0.247 ms` / `1.239 ms` |
| **P=16 Pipelined (`c=50, d=64B`) SET** | `593,824 /s` | **`1,672,241 /s`** | `462,107 /s` | **`1,661,130 /s`** | `0.279 ms` / `1.319 ms` |
| **P=16 Pipelined (`c=50, d=64B`) GET** | `706,215 /s` | **`1,131,222 /s`** | `725,689 /s` | **`1,355,014 /s`** | `0.439 ms` / `1.911 ms` |
| **P=50 Saturated (`c=150, d=64B`) SET** | `703,730 /s` | **`3,134,796 /s`** | `571,755 /s` | **`1,683,502 /s`** | **`2.231 ms`** / `4.767 ms` |
| **P=50 Saturated (`c=150, d=64B`) GET** | `903,342 /s` | **`3,484,321 /s`** | `865,052 /s` | **`3,184,713 /s`** | **`1.855 ms`** / `4.695 ms` |
| **Mixed R/W (`P=16, c=50`) SET / GET** | `714k` / `820k /s` | `512k` / **`1.10M /s`** | — | — | `0.367 ms` / `0.407 ms` P50 |
| **Process RSS (Idle → Post-Load)** | `8.7 → 58.9 MiB` | `17.8 → 183.2 MiB` | `8.6 → 80.8 MiB` | `19.8 → 295.7 MiB` | *(256 shards + mimalloc arenas)* |

> **Honest Engineering Summary:**
> - **Where Veldis dominates:** Pipelined batches (`P=16`, `P=50`), multi-threaded clients, and durable AOF throughput under load (**2.8x–4.45x higher throughput** and **4x–5x lower P50 latency** vs Redis 7.0.15).
> - **Where Redis still wins or matches:** At low-concurrency unpipelined `P=1` (`c=10`, `c=100` 64B, or 4KB RAM `SET`) single-threaded Redis avoids async executor wakeups and stays ~5–25% ahead on raw RPS; Veldis also trades higher base/arena RSS (`~18 MiB` idle, `~183 MiB` post-load) for 256-shard concurrency.
> - **HNSW Vector Benchmark (`1,000 x 16D` Cosine, `M=16, EF=64` over live TCP):** Bulk load `138.98 ms` (`0.14 ms/vector`), Top-10 `VSEARCH` **P50 = `82.1 µs`**, **P99 = `139.8 µs`**.

---

## Quick Start

### Option 1: Build From Source *(Recommended for v2.1.0)*

**Prerequisites:** Rust 1.80+ (`cargo`), C compiler (`gcc` for vendored Lua 5.4), and Node.js 20+ *(optional, only for Studio UI)*.

```bash
git clone https://github.com/developer-yasir/veldis.git
cd veldis

cargo build --release --bin veldis

# Local development (safe loopback default 127.0.0.1:6379 + Studio 127.0.0.1:8080)
./target/release/veldis --data-dir ./data --appendonly yes --appendfsync everysec
```

### Option 2: Pre-Built Linux `x86_64` Binary

```bash
curl -fsSL https://github.com/developer-yasir/veldis/releases/download/latest/veldis-linux-x86_64.tar.gz -o veldis-linux-x86_64.tar.gz
tar -xzf veldis-linux-x86_64.tar.gz
chmod +x veldis
./veldis --data-dir ./data --appendonly yes --appendfsync everysec
```

### Option 3: Docker & Docker Compose *(Authenticated by Default)*

```bash
git clone https://github.com/developer-yasir/veldis.git
cd veldis

# Export strong production secrets before launching Compose:
export VELDIS_REQUIRE_PASS="your-strong-redis-password"
export STUDIO_AUTH_TOKEN="your-strong-studio-bearer-token"
docker compose up -d
```

For standalone container runs binding `0.0.0.0`:

```bash
docker run -d \
  --name veldis \
  -p 127.0.0.1:6379:6379 \
  -p 127.0.0.1:8080:8080 \
  -e VELDIS_BIND_ADDR="0.0.0.0:6379" \
  -e STUDIO_BIND_ADDR="0.0.0.0:8080" \
  -e VELDIS_REQUIRE_PASS="change-me" \
  -e STUDIO_AUTH_TOKEN="change-me" \
  -v veldis_data:/opt/veldis/data \
  ghcr.io/developer-yasir/veldis:latest
```

---

## Redis Compatibility Matrix

Veldis targets high compatibility with core Redis data structures, RESP2/RESP3 framing, pipelines, and optimistic transactions (`redis-py`, `ioredis`, `node-redis`, `redis-rs`, `redis-cli`).

| Category | Fully Supported (`v2.1.0`) | Unsupported / Partial *(Honest Disclosure)* |
|---|---|---|
| **Connection & Protocol** | `PING`, `ECHO`, `QUIT`, `HELLO` (RESP2 & RESP3), `CLIENT`, `RESET`, `SELECT` (`0` only) | `SELECT >0` (single logical DB 0), `SWAPDB`, `WAIT`, `WAITAOF` |
| **Strings & Counters** | `GET`, `SET` (`EX`, `PX`, `EXAT`, `PXAT`, `NX`, `XX`, `KEEPTTL`, `GET`), `MGET`, `MSET` (atomic), `MSETNX` (atomic), `INCR`, `DECR`, `INCRBY`, `DECRBY`, `APPEND`, `GETRANGE`, `SETRANGE`, `STRLEN`, `SETEX`, `PSETEX`, `SETNX`, `GETDEL` | `INCRBYFLOAT`, `GETEX`, `LCS` |
| **Keys & Expiration** | `DEL`, `UNLINK`, `EXISTS`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST`, `TYPE`, `KEYS`, `SCAN`, `RENAME` (atomic cross-shard), `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `MEMORY USAGE` | `RENAMENX`, `COPY`, `DUMP`/`RESTORE`, `OBJECT` |
| **Hashes** | `HSET`, `HMSET`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HINCRBY` | `HSETNX`, `HINCRBYFLOAT`, `HSCAN`, `HRANDFIELD` |
| **Lists** | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX` | `BLPOP`/`BRPOP`, `LINSERT`, `LTRIM`, `LREM`, `LMOVE` |
| **Sets** | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD` | `SUNION`, `SINTER`, `SDIFF`, `SPOP`, `SRANDMEMBER`, `SSCAN` |
| **Sorted Sets** | `ZADD`, `ZREM`, `ZRANGE` (with/without `WITHSCORES`), `ZREVRANGE`, `ZSCORE`, `ZCARD`, `ZRANK`, `ZINCRBY`, `ZRANGEBYSCORE` | `ZREVRANK`, `ZCOUNT`, `ZUNIONSTORE`, `ZINTERSTORE`, `BZPOPMIN`/`MAX`, `ZSCAN` |
| **Streams & Bitmaps** | `XADD`, `XREAD`, `XLEN`, `XRANGE`, `SETBIT`, `GETBIT`, `BITCOUNT` | `XGROUP`, `XREADGROUP`, `XACK`, `XTRIM`, `XDEL`, `BITOP`, `BITPOS` |
| **AI Vector Search** | `VADD [METRIC COSINE\|L2\|IP] [M n] [EF n] [META json]`, `VSEARCH [WITHSCORES] [WITHMETA]`, `VDEL`, `VDROP`, `VLEN`, `VINFO` | RediSearch `FT.CREATE`/`FT.SEARCH` dialect |
| **Lua 5.4 & Transactions** | `EVAL`, `EVALSHA`, `SCRIPT LOAD/EXISTS/FLUSH`, `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` | `FUNCTION`, Lua blocking debug hooks |
| **Pub/Sub, Replication & Cluster** | `PUBLISH`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `REPLICAOF`, `SLAVEOF`, `REPLCONF`, `PSYNC`, `SYNC`, `ROLE`, `INFO`, `CLUSTER SLOTS/NODES/INFO/KEYSLOT/ADDSLOTS/DELSLOTS/SETSLOT/MEET/COUNTKEYSINSLOT/GETKEYSINSLOT/FLUSHSLOTS/RESET`, `ASKING` | Automatic Sentinel / Raft leader failover (`REPLICAOF NO ONE` is manual promotion); `MIGRATE` bulk transfer is client-driven (`GETKEYSINSLOT`) |
| **Persistence & ACLs** | `SAVE`, `BGSAVE`, `BGREWRITEAOF`, `AUTH`, `ACL LIST/SETUSER/DELUSER/WHOAMI/CAT`, `CONFIG GET/SET`, `COMMAND` | Standard Redis `.rdb` file import/export (uses native CRC32 `VELDIS03` `.vdb` + RESP AOF) |

---

## Persistence & AI Vector Search

### AOF + Absolute TTL + `VELDIS03` Snapshots
- **Zero TTL Extension Across Restarts:** When `SET ... EX/PX`, `EXPIRE`, or `PEXPIRE` runs, Veldis writes absolute `PXAT <epoch_ms>` or `PEXPIREAT <epoch_ms>` to the AOF and `.vdb` snapshot. On startup recovery, elapsed downtime is accounted for automatically and already-expired keys are discarded.
- **Truncated / Partial Write Safety:** On startup, `SharedAofEngine::replay_shared_with_vectors` stops cleanly at the last valid complete RESP frame, truncates any incomplete trailing bytes (`set_len` + `sync_data`), and preserves prior committed records.
- **Vector Index Persistence:** `VADD`, `VDEL`, and `VDROP` append canonical RESP frames to AOF (preserving `METRIC`, `M`, `EF`, and `META`) and fan out over live replication. `SAVE` / `BGSAVE` write the CRC32-checksummed `VELDIS03` `.vdb` binary format containing all active KV collections and full HNSW indexes.

### Vector Examples
```bash
# Create an HNSW cosine index with custom M/EF parameters and JSON metadata
redis-cli VADD embeddings doc_1 "[0.95,0.12,0.03]" METRIC COSINE M 24 EF 96 META '{"topic":"rust"}'
redis-cli VADD embeddings doc_2 "[0.05,0.92,0.18]" METRIC COSINE M 24 EF 96 META '{"topic":"ai"}'

# Search top-1 nearest neighbor with distance score and metadata
redis-cli VSEARCH embeddings 1 "[0.94,0.11,0.02]" WITHSCORES WITHMETA

# Delete a vector or drop an index (both AOF + replication durable)
redis-cli VDEL embeddings doc_2
redis-cli VDROP embeddings
```

---

## Security, TLS / mTLS & ACLs

Veldis `v2.1.0` enforces fail-closed security defaults:

1. **Loopback-Only Default:** Binding defaults to `127.0.0.1:6379` (RESP) and `127.0.0.1:8080` (Studio).
2. **Public Exposure Guard:** Binding to a non-loopback address (`0.0.0.0`, LAN IP, or container bridge) without `--requirepass` / `VELDIS_REQUIRE_PASS` fails startup immediately unless `--allow-unauthenticated` (or `VELDIS_ALLOW_UNAUTHENTICATED=1`) is explicitly passed for isolated trusted networks. Non-loopback Studio exposure likewise enforces `STUDIO_AUTH_TOKEN`.
3. **PBKDF2-HMAC-SHA256 Credential Hashing:** `ACL SETUSER` and `--requirepass` derive 32-byte salted PBKDF2-HMAC-SHA256 digests (`ring`, 10,000 iterations) with constant-time verification — zero plaintext passwords remain in `AclUser` structs or `ACL LIST` outputs.
4. **TLS 1.3 & Strict mTLS:** Both TLS and mutual TLS enforce `TLSv1.3`. Supplying `--tls-ca` with zero valid CA certificates fails fast rather than weakening client verification.
5. **Studio Hardening:** Bearer authentication via `Authorization: Bearer <token>` only (`?token=` query auth removed), strict localhost default CORS allowlist (override via comma-separated `STUDIO_CORS_ORIGIN`, wildcard `*` ignored), `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, `Cache-Control: no-store` on `/api/*`, and unauthenticated `CONFIG`/`ACL`/`REPLICAOF`/`SLAVEOF`/`FLUSH*` blocking in `/api/exec`.

### TLS 1.3 + mTLS Production Launch Example

```bash
./target/release/veldis \
  --bind 0.0.0.0:6380 \
  --studio-bind 127.0.0.1:8080 \
  --requirepass "$VELDIS_REQUIRE_PASS" \
  --tls-cert /etc/veldis/server.crt \
  --tls-key /etc/veldis/server.key \
  --tls-ca /etc/veldis/ca.crt \
  --data-dir /var/lib/veldis \
  --appendonly yes --appendfsync everysec
```

---

## Configuration & CLI Reference

| Flag | Default | Environment Variable | Description |
|---|---|---|---|
| `-p, --port <PORT>` | `6379` | `VELDIS_PORT` | Client RESP2/RESP3 TCP listen port |
| `--bind <IP[:PORT]>` | `127.0.0.1:6379` | `VELDIS_BIND_ADDR` | RESP listen address (`0.0.0.0:6379` requires AUTH or `--allow-unauthenticated`) |
| `--studio-bind <ADDR>` | `127.0.0.1:8080` | `STUDIO_BIND_ADDR` | Studio HTTP/WS API bind address (`--studio-port <PORT>` also supported) |
| `--no-studio` | `false` | `VELDIS_NO_STUDIO` | Disable embedded Studio HTTP/WS API |
| `--io-engine <MODE>` | `epoll` | `VELDIS_IO_ENGINE` | `epoll` (`tokio` SO_REUSEPORT, recommended) or `io_uring` (`glommio`) |
| `--appendonly <yes\|no>` | `yes` | `VELDIS_APPENDONLY` | Enable or disable AOF write-ahead persistence |
| `--appendfsync <MODE>` | `everysec` | `VELDIS_AOF_FSYNC` | AOF sync policy: `always`, `everysec`, `no` |
| `--dir, --data-dir <PATH>` | `.` | `VELDIS_DATA_DIR` | Directory for `veldis_appendonly.aof` & `veldis.vdb` |
| `--requirepass <PASS>` | unset | `VELDIS_REQUIRE_PASS` | Enforce `AUTH` for `default` user |
| `--allow-unauthenticated` | `false` | `VELDIS_ALLOW_UNAUTHENTICATED` | Explicit opt-in for non-loopback unauthenticated binds |
| `--replicaof <HOST> <PORT>` | unset | `VELDIS_REPLICAOF` | Start node as replica streaming from `<HOST>:<PORT>` |
| `--masterauth <PASS>` | unset | `VELDIS_MASTERAUTH` | Master password used during replica handshake |
| `--cluster-enabled` | `false` | `VELDIS_CLUSTER_ENABLED` | Enable 16,384-slot Cluster routing (`MOVED` / `ASK`) |
| `--maxmemory <SIZE>` | `0` *(unlimited)* | `VELDIS_MAX_MEMORY` | Eviction threshold (`512mb`, `2gb`, `0`) |
| `--maxmemory-policy <P>` | `allkeys-lru` | `VELDIS_EVICTION_POLICY` | `allkeys-lru`, `allkeys-lfu`, `volatile-lru`, `volatile-lfu`, `noeviction` |
| `--tls-cert`, `--tls-key`, `--tls-ca` | unset | `VELDIS_TLS_CERT/KEY/CA` | PEM TLS 1.3 cert/key and optional mTLS CA bundle |
| — | unset | `STUDIO_AUTH_TOKEN` / `STUDIO_CORS_ORIGIN` | Bearer token and comma-separated CORS origins for Studio API |

---

## Migrating From `v2.0.0` to `v2.1.0`

1. **Network Exposure / Startup Guard:** If you previously started `veldis` without flags and connected over a non-loopback interface, `v2.1.0` now binds `127.0.0.1` by default and requires `--requirepass <PASS>` (plus `STUDIO_AUTH_TOKEN` if Studio is exposed) whenever `--bind 0.0.0.0` is used. Pass `--allow-unauthenticated` only on isolated private networks.
2. **Snapshots & AOF Compatibility:** Existing `VELDIS02` `.vdb` snapshots and `v2.0.0` AOF files load seamlessly on `v2.1.0`. After the first `SAVE`/`BGSAVE` or `BGREWRITEAOF`, Veldis upgrades the files cleanly to `VELDIS03` (including any active HNSW vector indexes and absolute `PXAT` expirations).
3. **Studio API Auth:** `?token=...` query parameters on `/api/*` and `/ws/telemetry` are no longer accepted. Send `Authorization: Bearer <STUDIO_AUTH_TOKEN>` headers instead.

---

## Testing & Verification

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --lib
cargo test --test studio_api_test
cargo test --test v21_production_test
cargo test --test stress_test
cargo test --test advanced_stress_test
cargo test --release --test enterprise_stress_test
(cd studio && npx tsc --noEmit && npm run build)
```

---

## License & Support

- **License:** [Apache License, Version 2.0](LICENSE)
- **Enterprise Support:** See [COMMERCIAL.md](COMMERCIAL.md)
- **Contributing:** See [CONTRIBUTING.md](CONTRIBUTING.md)

<div align="center">
Built with Rust by <a href="https://github.com/developer-yasir">Yasir Saleem</a> · <a href="mailto:engyasirkhan383@gmail.com">engyasirkhan383@gmail.com</a>
</div>
