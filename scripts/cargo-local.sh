#!/bin/bash
set -euo pipefail

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
VOICE_AGENTS=${VOICE_AGENTS_ROOT:-"$ROOT/../voice_agents"}
SHERPA_LIB="$VOICE_AGENTS/target/sherpa-onnx-prebuilt/sherpa-onnx-v2.0.1-osx-arm64-shared-lib/lib"
export PATH="/opt/homebrew/bin:$PATH"

if [[ -d "$SHERPA_LIB" ]]; then
  export SHERPA_ONNX_LIB_DIR="$SHERPA_LIB"
  export DYLD_LIBRARY_PATH="$SHERPA_LIB${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
  export ORT_DYLIB_PATH="$SHERPA_LIB/libonnxruntime.dylib"
fi

exec cargo "$@"
