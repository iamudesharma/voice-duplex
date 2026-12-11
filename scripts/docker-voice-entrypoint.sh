#!/bin/sh
set -eu

if [ -n "${VOICE_DUPLEX_RELAYDB_CREDENTIAL_FILE:-}" ]; then
    VOICE_DUPLEX_RELAYDB_TOKEN=$(jq -er --arg tenant "${VOICE_DUPLEX_RELAYDB_TENANT:-default}" '
        select(.tenant == $tenant) | .api_key | select(type == "string" and length > 0)
    ' "$VOICE_DUPLEX_RELAYDB_CREDENTIAL_FILE")
    export VOICE_DUPLEX_RELAYDB_TOKEN
fi

exec /app/voice-duplex "$@"
