#!/bin/bash
set -euo pipefail

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
VOICE_AGENTS=${VOICE_AGENTS_ROOT:-"$ROOT/../voice_agents"}
export PATH="/opt/homebrew/bin:$PATH"

STT_PROVIDER=${LOCAL_STT_PROVIDER:-zipformer}
TTS_PROVIDER=${LOCAL_TTS_PROVIDER:-kitten}
MOONSHINE_DIR="$VOICE_AGENTS/models/stt/moonshine-tiny-int8"
ZIPFORMER_DIR="$VOICE_AGENTS/models/stt/zipformer-streaming-en-20m"
LLM_CHOICE=${LOCAL_LLM_CHOICE:-lfm}
case "$LLM_CHOICE" in
  lfm) LLM_MODEL="$VOICE_AGENTS/models/llm/LFM2.5-350M-relay-Q5_K_M.gguf" ;;
  qwen) LLM_MODEL="$VOICE_AGENTS/models/llm/qwen2.5-0.5b-instruct-q4_k_m.gguf" ;;
  *)
    printf 'LOCAL_LLM_CHOICE must be lfm or qwen.\n' >&2
    exit 1
    ;;
esac
POCKET_BIN="$VOICE_AGENTS/models/tts/pocket/pocket-tts"
POCKET_MODEL_DIR="$VOICE_AGENTS/models/tts/pocket/english_18m_2026-10"
KITTEN_DIR="$VOICE_AGENTS/models/tts/kitten-pico-en"
SHERPA_LIB="$VOICE_AGENTS/target/sherpa-onnx-prebuilt/sherpa-onnx-v2.0.1-osx-arm64-shared-lib/lib"

required=("$LLM_MODEL" "$SHERPA_LIB/libsherpa-onnx-c-api.dylib")
case "$STT_PROVIDER" in
  zipformer)
    required+=(
      "$ZIPFORMER_DIR/encoder-epoch-99-avg-1.int8.onnx"
      "$ZIPFORMER_DIR/decoder-epoch-99-avg-1.onnx"
      "$ZIPFORMER_DIR/joiner-epoch-99-avg-1.int8.onnx"
      "$ZIPFORMER_DIR/tokens.txt"
    )
    ;;
  moonshine)
    required+=(
      "$MOONSHINE_DIR/preprocess.onnx"
      "$MOONSHINE_DIR/encode.int8.onnx"
      "$MOONSHINE_DIR/uncached_decode.int8.onnx"
      "$MOONSHINE_DIR/cached_decode.int8.onnx"
      "$MOONSHINE_DIR/tokens.txt"
    )
    ;;
  *)
    printf 'LOCAL_STT_PROVIDER must be zipformer or moonshine.\n' >&2
    exit 1
    ;;
esac

case "$TTS_PROVIDER" in
  kitten)
    required+=(
      "$KITTEN_DIR/kitten_tts_2_pico_en_int4.onnx"
      "$KITTEN_DIR/runtime/ort-wasm-simd-threaded.wasm"
    )
    ;;
  pocket)
    required+=("$POCKET_BIN" "$POCKET_MODEL_DIR/local.yaml")
    ;;
  *)
    printf 'LOCAL_TTS_PROVIDER must be kitten or pocket.\n' >&2
    exit 1
    ;;
esac

for asset in "${required[@]}"; do
  if [[ ! -f "$asset" ]]; then
    printf 'Missing existing local asset: %s\n' "$asset" >&2
    exit 1
  fi
done

export DYLD_LIBRARY_PATH="$SHERPA_LIB${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
export ORT_DYLIB_PATH="$SHERPA_LIB/libonnxruntime.dylib"
export SHERPA_ONNX_LIB_DIR="$SHERPA_LIB"
export VOICE_DUPLEX_LOCAL_STT_PROVIDER="$STT_PROVIDER"
export VOICE_DUPLEX_LOCAL_STT_DIR="$MOONSHINE_DIR"
export VOICE_DUPLEX_LOCAL_ZIPFORMER_DIR="$ZIPFORMER_DIR"
export VOICE_DUPLEX_LOCAL_LLM_URL="http://127.0.0.1:${LOCAL_LLM_PORT:-18088}/v1"
export VOICE_DUPLEX_LOCAL_TTS_PROVIDER="$TTS_PROVIDER"
export VOICE_DUPLEX_MAX_LOCAL_MODEL_SESSIONS="${VOICE_DUPLEX_MAX_LOCAL_MODEL_SESSIONS:-1}"

if [[ "$TTS_PROVIDER" == kitten ]]; then
  TTS_PORT=${KITTEN_TTS_PORT:-58014}
  export VOICE_DUPLEX_LOCAL_TTS_URL="http://127.0.0.1:$TTS_PORT"
else
  TTS_PORT=${POCKET_TTS_PORT:-58013}
  export VOICE_DUPLEX_LOCAL_TTS_URL="http://127.0.0.1:$TTS_PORT"
fi

tts_pid=""
llama_pid=""
cleanup() {
  if [[ -n "$llama_pid" ]]; then
    kill "$llama_pid" 2>/dev/null || true
    wait "$llama_pid" 2>/dev/null || true
  fi
  if [[ -n "$tts_pid" ]]; then
    kill "$tts_pid" 2>/dev/null || true
    wait "$tts_pid" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

if ! curl --fail --silent "http://127.0.0.1:$TTS_PORT/health" >/dev/null; then
  if [[ "$TTS_PROVIDER" == kitten ]]; then
    KITTEN_TTS_PORT="$TTS_PORT" sh "$VOICE_AGENTS/scripts/run-kitten-tts.sh" &
  else
    POCKET_TTS_PORT="$TTS_PORT" POCKET_TTS_QUANTIZE=1 "$VOICE_AGENTS/scripts/run-pocket-tts.sh" &
  fi
  tts_pid=$!
fi

if ! curl --fail --silent "http://127.0.0.1:${LOCAL_LLM_PORT:-18088}/health" >/dev/null; then
  llama-server \
    -m "$LLM_MODEL" \
    --host 127.0.0.1 \
    --port "${LOCAL_LLM_PORT:-18088}" \
    -c 4096 \
    -ngl 99 \
    -np 1 \
    --no-webui &
  llama_pid=$!
fi

for attempt in {1..90}; do
  tts_ready=0
  llama_ready=0
  curl --fail --silent "http://127.0.0.1:$TTS_PORT/health" >/dev/null && tts_ready=1
  curl --fail --silent "http://127.0.0.1:${LOCAL_LLM_PORT:-18088}/health" >/dev/null && llama_ready=1
  if [[ "$tts_ready" == 1 && "$llama_ready" == 1 ]]; then
    break
  fi
  if [[ "$attempt" == 90 ]]; then
    printf 'Local model services did not become ready.\n' >&2
    exit 1
  fi
  sleep 0.5
done

warmup_tts() {
  if [[ "$TTS_PROVIDER" == kitten ]]; then
    curl --fail --silent --show-error -o /dev/null \
      -w "Kitten warm-up: first byte %{time_starttransfer}s, total %{time_total}s\n" \
      --data-urlencode 'text=Hello.' \
      --data-urlencode "voice=${VOICE_DUPLEX_LOCAL_TTS_VOICE:-eleanor}" \
      --data-urlencode "speed=${VOICE_DUPLEX_LOCAL_TTS_SPEED:-1.0}" \
      "http://127.0.0.1:$TTS_PORT/tts"
  else
    curl --fail --silent --show-error -o /dev/null \
      -w "Pocket warm-up: first byte %{time_starttransfer}s, total %{time_total}s\n" \
      -F 'text=Hello.' "http://127.0.0.1:$TTS_PORT/tts"
  fi
}

# The first request loads Kitten's WASM/ONNX engine. Run one cold request and
# one measured warm request before accepting calls.
warmup_tts
warmup_tts
curl --fail --silent --show-error -o /dev/null \
  "http://127.0.0.1:${LOCAL_LLM_PORT:-18088}/v1/chat/completions" \
  -H 'Content-Type: application/json' \
  -d '{"model":"local","messages":[{"role":"user","content":"Hello."}],"max_tokens":1,"stream":false}'

cd "$ROOT"
if [[ "${1:-}" == "--test" ]]; then
  cargo test --test local_models_smoke --locked -- --ignored --nocapture
elif [[ "${1:-}" == "--benchmark" ]]; then
  cargo test --test local_models_benchmark --locked -- --ignored --nocapture
else
  export VOICE_DUPLEX_DEV_MODE="${VOICE_DUPLEX_DEV_MODE:-true}"
  cargo run --locked
fi
