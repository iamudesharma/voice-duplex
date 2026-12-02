#!/bin/bash
set -euo pipefail

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
export VOICE_DUPLEX_HOST=127.0.0.1
export VOICE_DUPLEX_DEV_MODE=true
export LOCAL_TTS_PROVIDER=${LOCAL_TTS_PROVIDER:-pocket}

export VOICE_DUPLEX_CALL_MODE=${1:-both}
case "$VOICE_DUPLEX_CALL_MODE" in
  both)
    export VOICE_DUPLEX_HARU_LIBRARY=${VOICE_DUPLEX_HARU_LIBRARY:-"$ROOT/target/haru/libspeech.4.dylib"}
    export VOICE_DUPLEX_HARU_MODEL=${VOICE_DUPLEX_HARU_MODEL:-"$ROOT/target/haru/Haru-4B-Q4_K.gguf"}
    exec "$ROOT/scripts/run-local-models.sh"
    ;;
  haru) exec "$ROOT/scripts/run-haru.sh" ;;
  local_models) exec "$ROOT/scripts/run-local-models.sh" ;;
  *) printf 'Usage: %s [both|haru|local_models]\n' "$0" >&2; exit 2 ;;
esac
