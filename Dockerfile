# Build stage
FROM rust:1.89-bookworm AS builder
RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto ./proto
COPY src ./src
RUN cargo build --locked --release

# Runtime stage
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
WORKDIR /data
COPY --from=builder /app/target/release/scribe-rs /usr/local/bin/
COPY --from=builder /app/target/release/scribe-client /usr/local/bin/
COPY config/scribe.yaml /etc/scribe/scribe.yaml
RUN useradd --system --uid 10001 scribe && mkdir -p /data && chown scribe:scribe /data
USER scribe
VOLUME ["/data"]
EXPOSE 50051 9090 1463
ENTRYPOINT ["scribe-rs", "--config", "/etc/scribe/scribe.yaml"]
