# Stage 1: Build optimized release binary
FROM rust:bookworm AS builder

WORKDIR /usr/src/veldis

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY tests ./tests

RUN cargo build --release --bin veldis && \
    strip /usr/src/veldis/target/release/veldis

# Stage 2: Minimal runtime image
FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl && \
    rm -rf /var/lib/apt/lists/* && \
    mkdir -p /opt/veldis/data && \
    chmod 0777 /opt/veldis/data

COPY --from=builder /usr/src/veldis/target/release/veldis /usr/local/bin/veldis

WORKDIR /opt/veldis/data
VOLUME ["/opt/veldis/data"]

# Safe-by-default loopback binding; override VELDIS_BIND_ADDR=0.0.0.0:6379
# together with VELDIS_REQUIRE_PASS and STUDIO_AUTH_TOKEN when exposing containers.
ENV VELDIS_BIND_ADDR="127.0.0.1:6379" \
    STUDIO_BIND_ADDR="127.0.0.1:8080" \
    VELDIS_DATA_DIR="/opt/veldis/data" \
    VELDIS_APPENDONLY="yes" \
    VELDIS_AOF_FSYNC="everysec" \
    VELDIS_IO_ENGINE="epoll"

EXPOSE 6379 8080 16379

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -sf http://127.0.0.1:8080/api/health || exit 1

ENTRYPOINT ["/usr/local/bin/veldis"]
