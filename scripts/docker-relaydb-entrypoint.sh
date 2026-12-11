#!/bin/sh
set -eu

data_dir=/var/lib/relaydb
credentials=/run/relaydb-credentials/voice.json
tenant=${VOICE_DUPLEX_RELAYDB_TENANT:-default}

relaydb_local() {
    /usr/local/bin/relaydb --data-dir "$data_dir" --sqlite-durability strict "$@"
}

read_key() {
    jq -er --arg tenant "$tenant" '
        select(.tenant == $tenant) | .api_key | select(type == "string" and length > 0)
    ' "$credentials"
}

case "${1:-serve}" in
    healthcheck)
        RELAYDB_API_KEY=$(read_key)
        export RELAYDB_API_KEY
        exec /usr/local/bin/relaydb --url http://127.0.0.1:7400 --timeout-ms 1500 health
        ;;
    serve)
        if [ ! -f "$data_dir/catalog.db" ]; then
            if [ -e "$credentials" ]; then
                echo 'RelayDB credential exists without its SQLite catalog. Restore the matching volume.' >&2
                exit 1
            fi
            relaydb_local init --shards 1 >/dev/null
        fi
        if [ ! -e "$credentials" ]; then
            umask 077
            temporary=$(mktemp "${credentials}.XXXXXX")
            trap 'rm -f "$temporary"' EXIT
            trap 'exit 1' HUP INT TERM
            if ! issued=$(relaydb_local tenant-create "$tenant"); then
                echo 'RelayDB could not provision the tenant. Check its existing credential volume.' >&2
                exit 1
            fi
            printf '%s\n' "$issued" | jq -e --arg tenant "$tenant" '. + {tenant: $tenant}' > "$temporary"
            mv "$temporary" "$credentials"
            trap - EXIT HUP INT TERM
        fi
        if ! read_key >/dev/null; then
            echo 'RelayDB credential is invalid or belongs to a different tenant.' >&2
            exit 1
        fi
        exec /usr/local/bin/relaydb --data-dir "$data_dir" --sqlite-durability strict serve --listen 127.0.0.1:7400
        ;;
    *)
        exec /usr/local/bin/relaydb --data-dir "$data_dir" --sqlite-durability strict "$@"
        ;;
esac
