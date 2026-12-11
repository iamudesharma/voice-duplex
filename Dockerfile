# syntax=docker/dockerfile:1
FROM rust:1.89.0-bookworm AS toolchain
RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config jq \
    && rm -rf /var/lib/apt/lists/*

FROM toolchain AS relaydb-source
WORKDIR /src/relay-db
COPY --from=relaydb_source /Cargo.toml /Cargo.lock ./
COPY --from=relaydb_source /crates ./crates

FROM relaydb-source AS relaydb-build
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo build --release --locked -p relay-cli --no-default-features --features sqlite-backend \
    && install -D target/release/relaydb /out/relaydb

FROM relaydb-source AS voice-build
WORKDIR /src/voice-duplex
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY web/call ./web/call
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=voice-duplex-cargo-registry,sharing=locked \
    cargo build --release --locked --features relaydb \
    && install -D target/release/voice-duplex /out/voice-duplex \
    && mkdir -p /out/native \
    && cp -a target/sherpa-onnx-prebuilt/*/lib/. /out/native/

FROM debian:bookworm-slim AS common-runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates jq \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --user-group --create-home --shell /usr/sbin/nologin voice-duplex \
    && install -d -m 0700 -o voice-duplex -g voice-duplex /run/relaydb-credentials

FROM common-runtime AS relaydb
RUN install -d -m 0700 -o voice-duplex -g voice-duplex /var/lib/relaydb
COPY --from=relaydb-build /out/relaydb /usr/local/bin/relaydb
COPY --chmod=0755 scripts/docker-relaydb-entrypoint.sh /usr/local/bin/relaydb-entrypoint
USER voice-duplex
STOPSIGNAL SIGINT
HEALTHCHECK --interval=2s --timeout=3s --start-period=5s --retries=15 \
    CMD ["/usr/local/bin/relaydb-entrypoint", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/relaydb-entrypoint"]

FROM common-runtime AS voice-runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl libstdc++6 libgomp1 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=voice-build /out/voice-duplex /app/voice-duplex
COPY --from=voice-build /out/native /app/native
COPY --chmod=0755 scripts/docker-voice-entrypoint.sh /usr/local/bin/voice-entrypoint
ENV LD_LIBRARY_PATH=/app/native

USER voice-duplex
EXPOSE 8080
HEALTHCHECK --interval=2s --timeout=3s --start-period=5s --retries=15 \
    CMD curl --fail --silent --output /dev/null http://127.0.0.1:8080/readyz
ENTRYPOINT ["/usr/local/bin/voice-entrypoint"]

FROM voice-build AS test-build
COPY tests ./tests
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=voice-duplex-cargo-registry,sharing=locked \
    cargo test --release --locked --features relaydb --test store_contract --test duplex_e2e \
        --no-run --message-format=json > /tmp/voice-cargo-tests.json \
    && mkdir -p /out/tests \
    && for target in store_contract duplex_e2e; do \
        executable="$(jq -ers --arg target "$target" \
            'last(.[] | select(.target.name == $target and .executable != null)) | .executable' \
            /tmp/voice-cargo-tests.json)" && install "$executable" "/out/tests/$target" || exit 1; \
    done

FROM voice-runtime AS integration
COPY --from=test-build /out/tests /app/tests

FROM voice-runtime AS runtime
