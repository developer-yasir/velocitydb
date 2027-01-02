# Stage 1: Build optimized release binary
FROM rust:1.85-bookworm AS builder

WORKDIR /usr/src/velocitydb

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY tests ./tests

RUN cargo build --release --bin velocitydb && \
    strip /usr/src/velocitydb/target/release/velocitydb

# Stage 2: Minimal runtime image
FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl && \
    rm -rf /var/lib/apt/lists/* && \
    mkdir -p /opt/velocitydb/data && \
    chmod 0777 /opt/velocitydb/data

COPY --from=builder /usr/src/velocitydb/target/release/velocitydb /usr/local/bin/velocitydb

WORKDIR /opt/velocitydb/data
VOLUME ["/opt/velocitydb/data"]

ENV VELOCITY_BIND_ADDR="0.0.0.0:6379" \
    STUDIO_BIND_ADDR="0.0.0.0:8080" \
    VELOCITY_DATA_DIR="/opt/velocitydb/data" \
    VELOCITY_APPENDONLY="yes" \
    VELOCITY_AOF_FSYNC="everysec" \
    VELOCITY_IO_ENGINE="epoll"

EXPOSE 6379 8080 16379

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -sf http://127.0.0.1:8080/api/health || exit 1

ENTRYPOINT ["/usr/local/bin/velocitydb"]
