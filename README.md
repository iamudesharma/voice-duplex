# Voice Duplex

A Rust service for real-time, bidirectional voice sessions over WebSocket. It supports:

- Simultaneous microphone input and assistant audio output
- Barge-in / response cancellation
- Priority control lane so cancellation bypasses queued microphone audio
- OpenAI Realtime, Gemini Live, local models, and local sidecar adapters
- A mock provider for development and integration tests
- Bounded queues, session limits, timeouts, and single-use tickets
- Prometheus metrics and structured logging

> **Client requirement:** use acoustic echo cancellation (AEC) in the browser or mobile app. The server provides duplex transport and interruption handling, but it cannot reliably remove assistant audio from a raw microphone signal.

## Requirements

- Rust 1.88 or newer
- A TLS reverse proxy for production WebSocket traffic

On this Mac, Homebrew Rust is available but may not be on `PATH`:

```bash
export PATH="/opt/homebrew/bin:$PATH"
cargo --version
```

## Run the mock provider locally

```bash
export PATH="/opt/homebrew/bin:$PATH"

VOICE_DUPLEX_DEV_MODE=true \
VOICE_DUPLEX_MOCK_ENABLED=true \
cargo run
```

Development credentials use documented defaults only when `VOICE_DUPLEX_DEV_MODE=true`. Do not use development mode in production.

Create a session:

```bash
curl -X POST http://127.0.0.1:8080/v1/sessions \
  -H 'Authorization: Bearer dev-api-key-change-me' \
  -H 'Content-Type: application/json' \
  -d '{
    "provider": "mock",
    "model": "default",
    "audio": {
      "input_sample_rate": 24000,
      "output_sample_rate": 24000,
      "channels": 1
    },
    "turn_detection": "server_vad"
  }'
```

The response contains a WebSocket URL, a short-lived single-use ticket, the
negotiated capabilities, and a reusable resume token:

```json
{
  "session_id": "...",
  "websocket_url": "/v1/voice/ws?ticket=...",
  "expires_at": 0,
  "protocol_version": 2,
  "request_id": "...",
  "resume_token": "r2....",
  "capabilities": [
    "tool_calling",
    "text_input",
    "transcript_export",
    "resume",
    "transport:local_ws",
    "maturity:experimental",
    "transcripts:native_stream"
  ]
}
```

Connect to `ws://127.0.0.1:8080` plus `websocket_url`, then send:

```json
{"type":"session.start","protocol_version":2}
```

The server emits `session.created` after the provider connection is resolved
(including any fallback) and `session.ready` after the provider is ready.

## OpenAI Realtime

Set server-side credentials and an explicit model allowlist:

```bash
export VOICE_DUPLEX_API_KEY='replace-with-a-long-service-api-key'
export VOICE_DUPLEX_TICKET_SECRET='replace-with-at-least-32-random-characters'
export VOICE_DUPLEX_OPENAI_API_KEY="$OPENAI_API_KEY"
export VOICE_DUPLEX_OPENAI_MODEL='gpt-realtime'
export VOICE_DUPLEX_OPENAI_ALLOWED_MODELS='gpt-realtime'

cargo run
```

OpenAI PCM16 audio uses 24 kHz mono input and output in this foundation. API keys stay on the server. The endpoint, model, and voice are configurable for compatible gateways.

## Gemini Live free-tier preview

Gemini Live provides native bidirectional audio and is available for selected preview models on the Gemini Developer API free tier. Availability and quotas are account-dependent; free-tier content may be used to improve Google's products.

Create an API key in [Google AI Studio](https://aistudio.google.com/api-keys) and set it only on the server:

```bash
export VOICE_DUPLEX_GEMINI_API_KEY="$GEMINI_API_KEY"
```

Create a Gemini session with 16 kHz input and 24 kHz output:

```bash
curl -X POST http://127.0.0.1:8080/v1/sessions \
  -H 'Authorization: Bearer dev-api-key-change-me' \
  -H 'Content-Type: application/json' \
  -d '{
    "provider": "gemini_live",
    "model": "gemini-2.5-flash-native-audio-preview-12-2025",
    "audio": {
      "input_sample_rate": 16000,
      "output_sample_rate": 24000,
      "channels": 1
    },
    "turn_detection": "server_vad"
  }'
```

The adapter supports server VAD, client VAD with `activityStart`/`activityEnd`, native audio, input/output transcripts, turn completion, and interruption events. Official protocol details are in the [Gemini Live WebSocket guide](https://ai.google.dev/gemini-api/docs/live-api/get-started-websocket).

To make one opt-in live test with Google's documented speech sample:

```bash
mkdir -p target/test-fixtures
curl -L --fail \
  'https://storage.googleapis.com/generativeai-downloads/data/hello_are_you_there.pcm' \
  -o target/test-fixtures/hello.pcm

export GEMINI_API_KEY='your-server-side-key'
export VOICE_DUPLEX_GEMINI_SAMPLE_PCM="$PWD/target/test-fixtures/hello.pcm"

cargo test --test gemini_live_smoke -- --ignored --nocapture
```

The test starts the real service, streams 20 ms audio frames, and requires a completed Gemini response containing audio. It is excluded from the default test suite and makes no provider request without your key and sample path.

To try another allowed preview model:

```bash
export VOICE_DUPLEX_GEMINI_MODEL='gemini-3.1-flash-live-preview'
```

Provider diagnostics are printed by this opt-in test, while normal clients continue to receive redacted provider errors.

## Local models reused from `voice_agents`

The service can run completely locally with assets already installed in the sibling `voice_agents` checkout:

| Stage | Model | Approximate asset size |
|---|---|---:|
| STT | Zipformer streaming English 20M INT8 | 46 MB |
| LLM | LFM2.5 350M Relay Q5_K_M | 248 MB |
| TTS | Kitten TTS 2 Pico English INT4 | 4 MB model plus runtime assets |

No API key, cloud request, or model download is required. The default pipeline uses energy VAD, incremental Zipformer recognition, sentence-streamed Qwen responses, and streaming Kitten TTS WAV output. Moonshine and Pocket TTS remain selectable fallbacks.

Start the local dependencies and service with:

```bash
./scripts/run-local-models.sh
```

Create a local-model session:

```bash
curl -X POST http://127.0.0.1:8080/v1/sessions \
  -H 'Authorization: Bearer dev-api-key-change-me' \
  -H 'Content-Type: application/json' \
  -d '{
    "provider": "local_models",
    "model": "local",
    "audio": {
      "input_sample_rate": 16000,
      "output_sample_rate": 24000,
      "channels": 1
    },
    "turn_detection": "server_vad"
  }'
```

Run the opt-in local speech-to-speech test:

```bash
./scripts/run-local-models.sh --test
```

The test uses an existing WAV from `voice_agents`, starts the real service, verifies audio output, and interrupts the first response with a second real speech turn. The default local-model session limit is one; Qwen and TTS serialize work, so additional concurrent sessions should only be enabled after load testing.

To use the lower-latency Pocket TTS instead of Kitten:

```bash
LOCAL_TTS_PROVIDER=pocket ./scripts/run-local-models.sh
```

To use Moonshine instead of streaming Zipformer:

```bash
LOCAL_STT_PROVIDER=moonshine ./scripts/run-local-models.sh
```

To use Qwen2.5 0.5B instead of the smaller LFM model:

```bash
LOCAL_LLM_CHOICE=qwen ./scripts/run-local-models.sh
```

On this 8 GB Mac, LFM measured about 377 MB RSS and completed short chat requests in about 228–310 ms. The larger Qwen server measured about 606 MB RSS. Kitten runs its small ONNX model through a single-threaded WASM runtime; its first request loads the engine, so the launcher performs a cold warm-up and a measured warm-up before accepting calls.

Recent warm Kitten phrase measurements were roughly 197–481 ms for a short greeting and 217–364 ms for clauses in the local call test. These are component measurements, not a guaranteed speech-end-to-audio SLA: VAD, Zipformer finalization, LLM prefill, network scheduling, and longer phrases add latency. For the lowest first-audio latency, use `LOCAL_TTS_PROVIDER=pocket`; for the requested Kitten voice, keep the default and tune `VOICE_DUPLEX_LOCAL_VAD_SILENCE_MS` carefully—lower values can clip natural pauses.

Full pipeline benchmarks are in [docs/LOCAL-BENCHMARKS.md](docs/LOCAL-BENCHMARKS.md). The best measured call combination was **Zipformer 20M + LFM2.5 350M + Pocket TTS 18M**, with **108 ms median to first audio** and **370 ms median to response completion** across three warmed turns.

## Try a voice call in your browser

Run `./scripts/run-call-demo.sh haru` and open
[http://127.0.0.1:8080/call](http://127.0.0.1:8080/call). Pick a voice model,
start a call, and allow the microphone. The page streams mono PCM16 from the
microphone to the voice API, plays returned PCM16 audio, and displays available
transcript text. Headphones help when testing speech overlap.

- **Haru Q4_K** keeps listening while it speaks. Talk over it to test how it
  yields. **Stop playback** silences the browser while Haru keeps listening.
- **Local cascade** responds after a pause. Speak again or press **Interrupt**
  to stop the current reply, including audio already queued in the browser.

The demo runs on loopback in development mode. Use
`./scripts/run-call-demo.sh local_models` for the cascade, or
`./scripts/run-call-demo.sh both` to switch between them from the page.
Running both model stacks can slow Haru on an 8 GB Mac.

## Native Haru full duplex

The backend can load **Haru-4B Q4_K** directly via the speech.cpp native library.
Select `provider: "haru"` with `turn_detection: "continuous"` to keep audio
flowing in both directions. See [setup and comparison](docs/HARU.md).

## Local/open models

The local adapter connects to a streaming WebSocket sidecar. Rust remains responsible for the public protocol, sessions, cancellation, backpressure, and observability; STT, LLM, and TTS inference run in the sidecar.

Configure it with:

```bash
export VOICE_DUPLEX_LOCAL_BASE_URL='ws://127.0.0.1:9001/voice'
export VOICE_DUPLEX_LOCAL_ALLOWED_MODELS='default'
export VOICE_DUPLEX_LOCAL_INPUT_SAMPLE_RATE=24000
export VOICE_DUPLEX_LOCAL_OUTPUT_SAMPLE_RATE=24000
```

Inside Docker Compose, use a sidecar service name or `host.docker.internal` instead of `127.0.0.1` when the sidecar runs outside the container.

The sidecar contract is documented in [docs/local-sidecar.md](docs/local-sidecar.md).

## WebSocket protocol

### Client → server

JSON text frames:

```json
{"type":"session.start","protocol_version":2,"capabilities":["text_input"]}
{"type":"session.start","protocol_version":2,"resume_token":"r2..."}
{"type":"vad.speech_started"}
{"type":"vad.speech_ended"}
{"type":"text.input","text":"summarize the last message"}
{"type":"response.cancel","generation":1}
{"type":"response.cancel","response_id":"resp_123"}
{"type":"tool.approval","call_id":"call_1","approved":true}
{"type":"tool.approval","call_id":"call_2","approved":false,"reason":"user declined"}
{"type":"session.end"}
```

`generation` and `response_id` are optional on `response.cancel`; when omitted,
the active response is cancelled. A cancel that names a generation or response
ID only applies if it matches the active response.

`session.start` is required before audio. When `resume_token` is present, the
server verifies that the token is bound to the same session, principal and
tenant before resuming.

Binary frames contain:

| Field | Size | Encoding |
|---|---:|---|
| Sequence | 4 bytes | big-endian `u32` |
| Timestamp | 8 bytes | big-endian Unix milliseconds `u64` |
| Generation | 8 bytes | big-endian `u64`; client input must be `0` |
| PCM | variable | mono signed 16-bit little-endian |

### Server → client

Important JSON events:

- `session.created` — includes the resolved provider/model, negotiated
  capabilities and whether transcripts are being stored
- `session.ready`
- `session.closing` — draining or provider restart, with reconnect guidance
- `input_audio.started`
- `input_audio.stopped`
- `transcript.delta` — `generation`, `response_id`, `role`, `final_chunk`
- `response.created`
- `response.done`
- `audio.cleared` — `generation` and `response_id`
- `tool.call`
- `tool.approval_required` — `call_id`, `name`, `arguments`, `expires_in_ms`
- `tool.result` — `call_id`, `name`, `status` (`ok`, `error`, `rejected`)
- `text.fallback` — full assistant text when audio synthesis failed
- `error` — `code`, `message`, `retryable`, `request_id`

Assistant audio uses the same binary frame layout, with a non-zero response generation.

## Capabilities and rejection

Every backend declares a capability set at `src/capabilities.rs`. Session
creation and the WebSocket upgrade both negotiate it before work starts.
Unsupported requests fail with `capability_unsatisfied` instead of silently
degrading. Examples: tools on a backend without a tool loop, text-only mode on
a backend without it, or an `experimental` provider in production.

Capability names are stable and provider-neutral:

| Name | Meaning |
|---|---|
| `tool_calling` | The backend can execute tools |
| `text_input` | Typed turns are accepted |
| `transcript_export` | Transcripts can be persisted/exported |
| `resume` | A resume token can reconnect the session |
| `transport:*` | Media transport (`local_ws`, `hairpin_ws`) |
| `transcripts:*` | Transcript source (`native_stream`, `stt`) |
| `maturity:*` | `ga`, `preview` or `experimental` |

## Resume

`POST /v1/sessions` returns a signed `resume_token` with a 15-minute TTL. The
one-shot ticket cannot be reused, so reconnect through:

```text
GET /v1/voice/ws?resume=<resume_token>
```

Resume tokens are verifiable more than once, are bound to one
`session_id`/principal/tenant, and are never accepted as a first-connection
ticket. Provider context replay is adapter-specific; mid-response audio is not
replayed.

## Tools and approval

Tool definitions are server-owned. Clients may only narrow the configured
allowlist:

```json
{
  "provider": "mock",
  "model": "default",
  "tools": {"enabled": true, "allowed": ["lookup_order"]}
}
```

Definitions can be loaded from `VOICE_DUPLEX_TOOLS_FILE` (JSON array). A
definition with `"require_approval": true` causes the model tool call to pause:

1. Server sends `tool.approval_required`.
2. Client answers with `tool.approval` before the timeout.
3. On approval the server validates arguments, executes the HTTP tool, then
   sends `tool.result` and returns the output to the model.
4. On rejection or timeout no request is made and the model receives an error
   result.

Tool calls are limited per response, per session allowlist and by argument
schema. The client never receives tool endpoints or credentials.

## Transcript storage

Transcript persistence is opt-in. Set `VOICE_DUPLEX_TRANSCRIPTS_ENABLED=true`
and a directory. When `VOICE_DUPLEX_TRANSCRIPTS_REQUIRE_CONSENT=true`, a session
must send `"recording_consent": true` or creation fails. `session.created`
reports `transcript_storage` so the UI can disclose recording. Retention is
enforced by an hourly background cleanup, not by request handling.

### Barge-in behavior

When speech starts during an active response, the service:

1. Invalidates the active response generation.
2. Sends `response.cancel` to the provider.
3. Sends `audio.cleared` to the client.
4. Drops late audio belonging to the invalidated response.
5. Accepts audio only for the new active response ID.

The client should immediately empty its playback queue when it receives `audio.cleared`.

## Persistence and usage

The orchestration layer writes through one `VoiceStore` boundary
(`src/store/`). With no database configured it uses an in-memory store; set a
URL to make sessions, tickets, transcripts and usage durable:

```bash
# Tests and single-node development
export VOICE_DUPLEX_DATABASE_URL='sqlite://./data/voice.db?mode=rwc'

# Production
export VOICE_DUPLEX_DATABASE_URL='postgres://relay:secret@db/relay'
export VOICE_DUPLEX_DB_MAX_CONNECTIONS=10
```

SQLite uses WAL for file databases and a single connection for `:memory:`.
Postgres uses `JSONB` and `BIGSERIAL`; SQL is intentionally not shared between
backends. Schema creation is lazy and idempotent.

Persisted state:

| Table | Contents |
|---|---|
| `voice_sessions` | Spec, resolved provider/model, status, transport, timestamps |
| `voice_tickets` | Issued ticket IDs, expiry and single-use consumption |
| `voice_transcripts` | Generation-scoped transcript rows when consent is given |
| `voice_usage` | Metered dimensions keyed by session/generation/provider/model |

Usage is written at teardown with duration, audio milliseconds, TTS characters,
tool calls and estimated cents. Reconnects add their own delta to the same row
rather than re-billing the whole session.

A dropped transport does not end a session: it moves to `draining` for the
15-minute reconnect window. `session.end` is final, and a maintenance sweep
finalizes sessions whose window elapsed without a reconnect.

Run the store contract tests:

```bash
cargo test --test store_contract
# Optional Postgres backend:
VOICE_DUPLEX_TEST_POSTGRES_URL='postgres://...' \
  cargo test --test store_contract -- --ignored
```

## Transports and credentials

`POST /v1/sessions` resolves one transport:

| Transport | Media path | Response |
|---|---|---|
| `direct_webrtc` | Browser ↔ OpenAI (SRTP) | `credential` (ephemeral client secret), no `websocket_url` |
| `direct_ws` | Browser ↔ Gemini (WSS) | `credential` (ephemeral token), no `websocket_url` |
| `hairpin_ws` | Browser → Relay → provider | `websocket_url` ticket |
| `local_ws` | Browser → Relay → local pipeline | `websocket_url` ticket |

Selection (`src/capabilities.rs`):

1. An explicit `transport_preference` is honoured or rejected.
2. `auto` prefers direct when the provider, credentials and privacy rules allow.
3. Durable transcripts force `hairpin_ws` for providers with a direct path.
4. If direct credential minting fails in `auto`, the session falls back to
   hairpin; an explicit `direct` request fails instead.

Direct sessions do not traverse Relay media and cannot open `/v1/voice/ws`.
They receive a short-lived `access_token` (scopes `session:tools` and
`session:end`) for the REST control plane:

```bash
# Execute a tool requested by the model on the client socket.
curl -X POST "http://127.0.0.1:8080/v1/voice/sessions/$SESSION/tools/$CALL_ID" \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"lookup_order","arguments":{"id":"A-1"}}'

# Finalize the session and record usage. The body is optional advisory
# telemetry from the client.
curl -X POST "http://127.0.0.1:8080/v1/voice/sessions/$SESSION/end" \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"audio_ms":42000,"tts_chars":1800}'
```

The bridge validates the session scope, the tool allowlist, the argument schema
and the per-turn limit. `(session_id, call_id)` is idempotent: replaying a call
returns the stored result without executing the tool again.

Credential endpoints:

- OpenAI: `VOICE_DUPLEX_OPENAI_CLIENT_SECRET_URL`, defaulting to
  `<base_url>/client_secrets`.
- Gemini: `VOICE_DUPLEX_GEMINI_AUTH_TOKEN_URL` plus
  `VOICE_DUPLEX_GEMINI_DIRECT_ENABLED=true`; direct Gemini is a preview path and
  off by default.

## Resampling

The session spec declares the exact input/output rates. `resample:edge` in the
capability set means the client owns conversion; a Rust helper is available:

```rust
let mut resampler = voice_duplex::audio::Pcm16Resampler::new(16_000, 24_000, 1);
let pcm24 = resampler.process(&pcm16);
```

The resampler is streaming, integer-phase and chunk-boundary safe, and supports
interleaved stereo.

## Operations

Endpoints:

- `GET /healthz` — liveness
- `GET /readyz` — readiness
- `GET /metrics` — Prometheus metrics
- `POST /v1/sessions` — create an authenticated session ticket
- `GET /v1/voice/ws?ticket=...` — voice WebSocket
- `GET /v1/voice/ws?resume=...` — reconnect with a resume token

Production guidance:

- Terminate TLS at a reverse proxy or ingress.
- Restrict access to `/metrics` at the network layer.
- Set long random service and ticket secrets.
- Use an explicit provider/model allowlist.
- Keep raw audio and transcript logging disabled.
- Configure `VOICE_DUPLEX_LOG_FORMAT=json` for structured logs.

Copy `.env.example` to `.env` for Docker Compose or environment-based deployments.

## Validation

```bash
./scripts/cargo-local.sh fmt --all
./scripts/cargo-local.sh clippy --all-targets -- -D warnings
./scripts/cargo-local.sh test --all-targets
./scripts/cargo-local.sh build --release --locked
```

The integration suite starts the real Axum server and exercises session
creation, WebSocket audio streaming, response completion, barge-in, tool
approval and execution, consented transcript persistence, and resume with a
signed token against the mock provider.
