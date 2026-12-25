# Stage 1: Build embedded Personal Desk PWA
FROM node:22-slim AS web-builder
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

# Stage 2: Build Yori Rust binary with embedded PWA
FROM rust:1.90-slim-bookworm AS rust-builder
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock build.rs compatibility-manifest.json ./
COPY src/ ./src/
COPY --from=web-builder /src/web/dist ./web/dist
RUN cargo build --release --locked

# Stage 3: Minimal runtime image
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
RUN useradd -m -u 10001 yori && mkdir -p /data && chown yori:yori /data
COPY --from=rust-builder /src/target/release/yori /usr/local/bin/yori
USER yori
WORKDIR /home/yori
ENV YORI_BIND=0.0.0.0:4141 \
    YORI_DATA_DIR=/data
VOLUME ["/data"]
EXPOSE 4141
HEALTHCHECK --interval=30s --timeout=8s --retries=3 CMD curl -fsS http://127.0.0.1:4141/health || exit 1
ENTRYPOINT ["yori"]
CMD ["serve"]
