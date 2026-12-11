# Voice Duplex with RelayDB

## Docker Compose with SQLite

From the Voice Duplex checkout, set the usual application API key and ticket
secret in `.env`. For a local mock trial, copy `.env.example` to `.env`.

```bash
docker compose up --build --detach --wait
curl --fail http://127.0.0.1:8080/readyz
```

The build uses the adjacent `../relay-db` checkout by default. The tested RelayDB revision is `948295d`. Set
`RELAYDB_SOURCE` to build against another checkout. Compose builds Voice Duplex
with `relaydb` and a separate SQLite-only RelayDB executable. Both run as a
non-root user. Voice Duplex joins RelayDB's network namespace and connects to
`relaydb://127.0.0.1:7400`. Compose publishes only the Voice Duplex HTTP port,
bound to `127.0.0.1:8080` by default. Set `VOICE_DUPLEX_BIND` and
`VOICE_DUPLEX_PORT` to change the host binding.

The first start initializes SQLite in strict WAL/FULL mode and provisions the
`default` tenant, which matches the single-key Voice Duplex authentication
configuration. If using tenant-scoped application API keys, set
`VOICE_DUPLEX_RELAYDB_TENANT` to the matching tenant before first start.
RelayDB stores the database and generated partition key in separate named
volumes. Voice Duplex reads the key from its read-only credential mount.
Keep the two volumes together when moving the deployment. If bootstrap
was interrupted after tenant creation, restore the matching credential or
issue a replacement as the local RelayDB owner before starting Voice Duplex.
Recreate both services together when replacing the RelayDB container that
owns their shared network namespace.

Run the Docker integration suite with Python 3 and Docker Compose.

```bash
python3 scripts/test-relaydb-docker.py
```

The suite uses mock audio, an independent Compose project, and disposable
SQLite volumes. It creates a session through the packaged Voice Duplex
server and runs the store, WebSocket, restart, reconnect, and revocation
checks inside Docker.
