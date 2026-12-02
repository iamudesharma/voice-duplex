# Local voice sidecar contract

The Rust service connects to a local pipeline sidecar over WebSocket. The sidecar can be implemented in Python or Rust and should expose a streaming STT → LLM → TTS pipeline.

## Connection

- URL: `VOICE_DUPLEX_LOCAL_BASE_URL` (default `ws://127.0.0.1:9001/voice`)
- Optional header: `Authorization: Bearer <VOICE_DUPLEX_LOCAL_BEARER_TOKEN>`
- Audio: mono PCM16
- Recommended frame duration: 20 ms

## Sidecar → service readiness

After receiving `session.start`, the sidecar should send:

```json
{
  "type": "session.ready",
  "session_id": "sidecar-session-id"
}
```

It may send `session.created` instead; the adapter treats either as ready.

## Service → sidecar

### Start

```json
{
  "type": "session.start",
  "protocol_version": 2,
  "model": "default",
  "audio": {
    "input_sample_rate": 24000,
    "output_sample_rate": 24000,
    "channels": 1
  },
  "turn_detection": "server_vad"
}
```

### Microphone audio

Binary frames use the same 20-byte header as the public protocol:

- sequence: 4-byte big-endian `u32`
- timestamp: 8-byte big-endian Unix milliseconds
- generation: 8-byte big-endian `u64`, always `0` for input
- payload: mono signed 16-bit little-endian PCM

### Client-controlled VAD commit

```json
{"type":"vad.speech_ended"}
```

### Interrupt

```json
{"type":"response.cancel","generation":1}
```

The sidecar must stop TTS playback generation for the active response and must not emit stale audio after cancellation. `response_id` may be included to scope the cancellation.

### Typed turn

```json
{"type":"text.input","text":"summarize the previous turn"}
```

The sidecar should treat the text as a user turn, run LLM and TTS, and emit the
normal response events. Typed input is rejected by the service for backends
that do not advertise `text_input`.

### End

```json
{"type":"session.end"}
```

## Sidecar → service events

### Speech boundaries

```json
{"type":"input_audio.started"}
{"type":"input_audio.stopped"}
```

### Response start

```json
{
  "type": "response.created",
  "generation": 1,
  "response_id": "local-response-1"
}
```

Every response must have a unique `response_id`. The Rust service assigns the public generation number and uses `response_id` to reject stale events.

### Transcript deltas

```json
{
  "type": "transcript.delta",
  "generation": 1,
  "response_id": "local-response-1",
  "role": "assistant",
  "text": "Hello"
}
```

For user transcripts, `response_id` may be `null` and `role` may be `user`.

### Assistant audio

Send binary PCM frames with the 20-byte header. Set the binary `generation` field to the same generation supplied in the active `response.created` event. The Rust service associates audio with that response ID and drops binary audio whose generation does not match the active response.

The sidecar must guarantee that, after a cancellation, no audio from the cancelled response is emitted. If a new response starts, only audio from that new response may follow.

### Response completion

```json
{
  "type": "response.done",
  "generation": 1,
  "response_id": "local-response-1",
  "status": "completed"
}
```

Typical statuses are `completed`, `cancelled`, and `failed`.

### Errors

```json
{
  "type": "error",
  "code": "inference_failed",
  "message": "The local model is unavailable",
  "retryable": true
}
```

An error event closes the provider session. The public client receives a redacted provider error.
