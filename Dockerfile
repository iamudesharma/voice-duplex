FROM rust:1.88-bookworm AS builder

WORKDIR /app
RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY web/call ./web/call
RUN cargo build --release --locked \
    && mkdir -p /app/native \
    && SHERPA_LIB=$(find target/release/build -type d -path '*/sherpa-onnx-prebuilt/*/lib' | head -n 1) \
    && test -n "$SHERPA_LIB" \
    && cp -a "$SHERPA_LIB/." /app/native/

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl libstdc++6 libgomp1 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home voice-duplex

WORKDIR /app
COPY --from=builder /app/target/release/voice-duplex /app/voice-duplex
COPY --from=builder /app/native /app/native
ENV LD_LIBRARY_PATH=/app/native

USER voice-duplex
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD curl --fail --silent http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["/app/voice-duplex"]
