# syntax=docker/dockerfile:1

FROM rust:1-alpine AS builder

RUN apk add --no-cache build-base linux-headers musl-dev

WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY src ./src

ENV RUSTFLAGS="-C target-feature=+crt-static"
RUN cargo build --release --locked --bin celeborn-worker \
    && strip target/release/celeborn-worker

FROM gcr.io/distroless/static-debian12:nonroot AS runtime

LABEL org.opencontainers.image.title="celeborn-worker-rs" \
      org.opencontainers.image.description="100% safe-Rust drop-in replacement for the Apache Celeborn 0.7.0 Worker" \
      org.opencontainers.image.source="https://github.com/jafreck/celeborn-worker-rs" \
      org.opencontainers.image.licenses="Apache-2.0"

WORKDIR /opt/celeborn

COPY --from=builder /src/target/release/celeborn-worker /usr/local/bin/celeborn-worker
COPY LICENSE NOTICE /usr/share/doc/celeborn-worker/

EXPOSE 9096

ENTRYPOINT ["/usr/local/bin/celeborn-worker"]
