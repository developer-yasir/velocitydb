# Contributing to VelocityDB

Contributions, bug reports, benchmarks, and pull requests are welcome!

## Development Setup (Linux, Kernel >= 5.8 for `io_uring`)

```bash
# Run unit tests
cargo test --lib

# Run integration tests
cargo test --test studio_api_test
cargo test --test stress_test

# Build release binary
cargo build --release --bin velocitydb
```

## Good Areas to Contribute

- **RESP Command Coverage:** Add missing Redis commands (e.g., `MGET`/`MSET`, `INCR`/`DECR`, `SCAN`, additional `ZSET` / `STREAM` commands) with unit tests.
- **Reproducible Benchmarks:** Improve `scripts/bench_compare.sh` across Redis, Valkey, and DragonflyDB.
- **Persistence & Recovery:** Add fuzzing and crash-recovery tests for AOF replay (`src/aof.rs`).
- **Non-Linux Developer Experience:** Add a clean `tokio` fallback listener for macOS/Windows development builds.

## Pull Request Checklist

1. Run `cargo test --lib` and `cargo test --test studio_api_test`.
2. Ensure zero compiler warnings (`#![deny(warnings)]` is enabled).
3. Include tests and clear commit messages describing what changed and why.
