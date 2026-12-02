#!/bin/bash
set -euo pipefail

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
export VOICE_DUPLEX_HARU_LIBRARY=${VOICE_DUPLEX_HARU_LIBRARY:-"$ROOT/target/haru/libspeech.4.dylib"}
export VOICE_DUPLEX_HARU_MODEL=${VOICE_DUPLEX_HARU_MODEL:-"$ROOT/target/haru/Haru-4B-Q4_K.gguf"}
export VOICE_DUPLEX_DEV_MODE=${VOICE_DUPLEX_DEV_MODE:-true}
export VOICE_DUPLEX_HOST=${VOICE_DUPLEX_HOST:-127.0.0.1}

cd "$ROOT"
exec "$ROOT/scripts/cargo-local.sh" run --locked "$@"
