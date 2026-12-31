<div align="center">

# VelocityDB

**Thread-per-core Redis-compatible in-memory database in Rust using Linux `io_uring` (`glommio`) and an embedded Next.js management studio.**

[![Rust CI](https://github.com/developer-yasir/velocitydb/actions/workflows/ci.yml/badge.svg)](https://github.com/developer-yasir/velocitydb/actions/workflows/ci.yml)
[![License: AGPL-3.0](https://img.shields.io/badge/License-AGPL--3.0-blue.svg)](LICENSE)
[![Rust 2021](https://img.shields.io/badge/Rust-2021-orange.svg?logo=rust)](https://www.rust-lang.org/)
[![Linux io_uring](https://img.shields.io/badge/Kernel-Linux%20io__uring%20(5.8%2B)-green.svg?logo=linux)](https://kernel.dk/io_uring.pdf)
[![Protocol](https://img.shields.io/badge/Protocol-RESP2%20%2F%20RESP3-red.svg?logo=redis)](https://redis.io/docs/reference/protocol-spec/)

**[Live Docs &amp; Benchmarks](https://developer-yasir.github.io/velocitydb/)** · **[Releases](https://github.com/developer-yasir/velocitydb/releases/tag/latest)** · **[Machine Summary (`llms.txt`)](llms.txt)**

</div>

---

## Overview

**VelocityDB** is an experimental, shared-nothing, thread-per-core in-memory key-value store written in Rust. Each online CPU core runs its own pinned `glommio` (`io_uring`) executor with an isolated `LocalCache`, distributed across sockets via `SO_REUSEPORT` and backed by `mimalloc`.

Alongside the RESP data plane (`:6379`), VelocityDB embeds an isolated Axum/Tokio management server (`:8080`) that streams telemetry over WebSockets (`/ws/telemetry`) and exposes REST key inspection (`/api/keys`) for the Next.js **VelocityDB Studio** dashboard (`:3000`).

### Key Implemented Components

* **Thread-per-Core Runtime (`src/network.rs`):** Pins one `glommio::LocalExecutor` per core with `SO_REUSEPORT` listener sharding and batched pipelined RESP response writes.
* **Sharded In-Memory Engine (`src/db.rs`):** Strings, Hashes, Lists, Sorted Sets (`ZSET`), Bitmaps, Streams, TTL lazy/active expiration, and configurable LRU / LFU / no-eviction policies.
* **Zero-Copy RESP Parser (`src/parser.rs`):** `memchr`-accelerated RESP2/RESP3 parser supporting inline and pipelined bulk commands.
* **Persistence (`src/aof.rs`):** Append-Only File (AOF) serializer and replay recovery with 4096-byte aligned buffers.
* **Cluster, Pub/Sub, Replication & Security (`src/cluster.rs`, `src/pubsub.rs`, `src/replication.rs`, `src/security.rs`):** Hash-slot routing (`0..16383`), gossip frame encoding, partial/full `PSYNC`, ACL bitmasks, and `rustls` TLS support.
* **Management API & Web Studio (`src/studio_api.rs`, `studio/`):** Axum HTTP/WebSocket telemetry server + Next.js dark-mode cockpit.

---

## Architecture

```mermaid
flowchart TD
    Clients["Redis Clients / redis-benchmark\n(RESP2 / RESP3 on :6379)"] -->|"SO_REUSEPORT"| Cores
    subgraph VelocityDB["VelocityDB Process (Rust + mimalloc)"]
        subgraph Cores["Thread-per-Core Data Plane (Glommio / io_uring)"]
            C0["Core 0 Shard\nLocalCache + AOF"]
            C1["Core 1 Shard\nLocalCache + AOF"]
            CN["Core N Shard\nLocalCache + AOF"]
        end
        subgraph Mgmt["Management Plane (Axum / Tokio on :8080)"]
            API["REST API: /api/health, /api/keys"]
            WS["WebSocket: /ws/telemetry (500ms)"]
        end
        Cores -. "Atomic Counters" .-> WS
    end
    Browser["VelocityDB Studio (Next.js on :3000)"] -->|"HTTP + WS"| Mgmt
```

---

## Reproducible Benchmarks (Head-to-Head vs Redis 7.0.15)

All numbers below were measured directly on a single **4-vCPU Linux 6.18.65** VM (`Intel Xeon @ 2.00 GHz`, `15 GiB RAM`) using `redis-benchmark 7.0.15` on `127.0.0.1` (with Redis persistence disabled: `--save "" --appendonly no`).

You can reproduce this exact benchmark locally using [`scripts/bench_compare.sh`](scripts/bench_compare.sh):

```bash
cargo build --release --bin velocitydb
./scripts/bench_compare.sh
```

| Workload (`redis-benchmark`) | Engine | Throughput (RPS) | Avg Latency | P50 Latency | P99 Latency |
| :--- | :--- | ---: | ---: | ---: | ---: |
| `SET` (`-c 50 -n 100000 -P 1`) | Redis 7.0.15 | **37,313** | **0.859 ms** | **0.671 ms** | **5.751 ms** |
| `SET` (`-c 50 -n 100000 -P 1`) | VelocityDB | 25,145 | 1.369 ms | 0.879 ms | 6.599 ms |
| `GET` (`-c 50 -n 100000 -P 1`) | Redis 7.0.15 | **44,823** | **0.694 ms** | **0.663 ms** | **1.591 ms** |
| `GET` (`-c 50 -n 100000 -P 1`) | VelocityDB | 21,997 | 1.606 ms | 0.815 ms | 9.047 ms |
| `SET` (`-c 50 -n 500000 -P 16`) | Redis 7.0.15 | **433,276** | **1.515 ms** | 1.311 ms | **4.695 ms** |
| `SET` (`-c 50 -n 500000 -P 16`) | VelocityDB | 294,985 | 2.210 ms | **0.831 ms** | 13.431 ms |
| `GET` (`-c 50 -n 500000 -P 16`) | Redis 7.0.15 | **393,701** | **1.535 ms** | 1.247 ms | 9.127 ms |
| `GET` (`-c 50 -n 500000 -P 16`) | VelocityDB | 279,486 | 2.079 ms | **0.991 ms** | **8.927 ms** |
| `SET` (`-c 150 -n 1000000 -P 50`) | Redis 7.0.15 | **642,261** | **9.912 ms** | 9.735 ms | **19.599 ms** |
| `SET` (`-c 150 -n 1000000 -P 50`) | VelocityDB | 492,368 | 10.864 ms | **8.239 ms** | 62.943 ms |
| `GET` (`-c 150 -n 1000000 -P 50`) | Redis 7.0.15 | **768,049** | 8.308 ms | 8.023 ms | **16.623 ms** |
| `GET` (`-c 150 -n 1000000 -P 50`) | VelocityDB | 664,011 | **7.735 ms** | **5.935 ms** | 57.855 ms |

### Honest Takeaways & Current Bottlenecks
* **Where VelocityDB performs well:** Pipelined median (`p50`) latencies (`0.831 ms` vs `1.311 ms` on `P=16 SET`, `5.935 ms` vs `8.023 ms` on `P=50 GET`) and multi-core `SO_REUSEPORT` horizontal scaling on dedicated cores.
* **Where Redis 7.0.15 still leads:** Non-pipelined (`P=1`) throughput and `p99` tail latency under shared-CPU benchmark contention on 4 cores. Also note `redis-benchmark` logs `WARNING: Could not fetch server CONFIG` because `CONFIG GET` is not yet implemented.
* **Optimization Roadmap:** Implement `CONFIG GET`, tune Glommio `Latency::Matters` / SQPOLL options, add `MGET`/`MSET`/`INCR`/`DECR`, and run isolated multi-node benchmarks on dedicated client/server hosts.

---

## Quick Start (Run in Seconds)

### Option 1: Docker Compose — Engine + Next.js Studio (Pre-built Images, No Compile)

```bash
curl -O https://raw.githubusercontent.com/developer-yasir/velocitydb/main/docker-compose.yml
docker compose up -d
```

Or run only the standalone database container:

```bash
docker run -d --name velocitydb --privileged \
  -p 6379:6379 -p 8080:8080 \
  ghcr.io/developer-yasir/velocitydb:latest
```

* **RESP Server:** `localhost:6379`
* **Management HTTP / WebSocket API:** `http://localhost:8080`
* **VelocityDB Studio UI:** `http://localhost:3000`

*(Note: `io_uring` inside Docker requires `--privileged` or `seccomp:unconfined` + `memlock` ulimits, already configured in `docker-compose.yml`.)*

### Option 2: Pre-built Linux Binary (No Docker, No Rust Compile)

```bash
curl -fsSL https://github.com/developer-yasir/velocitydb/releases/download/latest/velocitydb-linux-x86_64.tar.gz | tar -xz
./velocitydb 0.0.0.0:6379
```

### Option 3: Build from Source (Linux Kernel >= 5.8)

```bash
git clone https://github.com/developer-yasir/velocitydb.git
cd velocitydb
cargo build --release --bin velocitydb
./target/release/velocitydb 0.0.0.0:6379
```

Verify it is running:

```bash
redis-cli -p 6379 PING
curl -s http://localhost:8080/api/health
```

---

## Supported RESP Commands

| Category | Commands |
| :--- | :--- |
| **Strings & Keys** | `SET`, `GET`, `DEL`, `EXPIRE`, `TTL`, `PING`, `ECHO` |
| **Hashes** | `HSET`, `HGET`, `HDEL`, `HEXISTS`, `HLEN`, `HGETALL` |
| **Lists** | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE` |
| **Sorted Sets** | `ZADD`, `ZSCORE`, `ZCARD`, `ZRANGE` |
| **Bitmaps** | `SETBIT`, `GETBIT`, `BITCOUNT` |
| **Streams** | `XADD`, `XREAD`, `XRANGE`, `XLEN` |
| **Transactions** | `MULTI`, `EXEC`, `DISCARD` (hash-tagged single-shard transactions) |
| **Pub/Sub** | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |
| **Replication & Auth** | `PSYNC`, `SYNC`, `REPLCONF`, `ROLE`, `INFO replication`, `AUTH`, `ACL` |
| **Cluster** | `CLUSTER NODES`, `CLUSTER SLOTS`, `CLUSTER INFO`, `CLUSTER MEET`, `ASKING` |

---

## Running Tests

```bash
# 92 unit tests
cargo test --lib

# Studio Axum API & key store tests
cargo test --test studio_api_test

# 10,000-client stress test
cargo test --test stress_test

# Release certification suite
cargo test --release --test enterprise_stress_test -- --nocapture

# WebSocket telemetry latency probe (requires running server on :8080)
node test-latency.js
```

---

## Frequently Asked Questions (FAQ)

* **What is VelocityDB?** VelocityDB is an open-source (`AGPL-3.0`) Redis-compatible (RESP2/RESP3) in-memory key-value store written in Rust using Linux `io_uring` (`glommio`), shared-nothing per-core shards, and `mimalloc`.
* **How does it compare to Redis?** On a 4-vCPU Linux VM using `redis-benchmark 7.0.15`, VelocityDB achieved lower median (`p50`) latency on pipelined workloads (`0.831 ms` vs `1.311 ms` on `P=16 SET`, `5.935 ms` vs `8.023 ms` on `P=50 GET`), while Redis 7.0.15 retains higher throughput on non-pipelined (`P=1`) requests and tighter `p99` tail latency. See [`scripts/bench_compare.sh`](scripts/bench_compare.sh) to reproduce.
* **What OS and kernel are required?** Linux kernel `5.8+` with `io_uring` enabled (Docker configuration is provided in `docker-compose.yml`).
* **Does it include a GUI?** Yes — an embedded Axum telemetry API (`:8080`) powers the included Next.js **VelocityDB Studio** web interface (`:3000`).

---

## License & Contributing

VelocityDB is licensed under the **GNU Affero General Public License v3.0 ([LICENSE](LICENSE))**. Commercial licensing details are in [COMMERCIAL.md](COMMERCIAL.md).

Contributions are very welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) for development instructions and open areas for improvement.

- **Author:** Yasir Saleem
- **Email:** [engyasirkhan383@gmail.com](mailto:engyasirkhan383@gmail.com)
