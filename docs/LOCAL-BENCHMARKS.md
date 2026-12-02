# Local voice model benchmarks

Measured on 2026-11-29 on the local MacBook Air (Apple M1, 8 GB RAM, 8 CPU cores).

## Method

- Same prerecorded 16 kHz mono PCM16 speech sample for every run.
- Three warmed turns per completed combination.
- 200 ms server energy-VAD endpoint silence.
- Short-clause LLM synthesis to minimize first-audio latency.
- `first_audio_ms`: time from the server's `input_audio.stopped` event to the first PCM audio frame received by the client.
- `response_done_ms`: time from the same endpoint event to `response.done`.
- TTS and LLM services warmed before measurement.
- No cloud provider or network model call.

Raw logs are written to `target/benchmarks/` by the benchmark runner.

## Results

Medians are across three turns. Ranges show turn-to-turn variability.

| STT | LLM | TTS | First audio median | First audio range | Response done median | Response done range |
|---|---|---|---:|---:|---:|---:|
| Zipformer 20M | LFM2.5 350M | Pocket TTS 18M | **108 ms** | 106–112 ms | **370 ms** | 337–578 ms |
| Zipformer 20M | Qwen2.5 0.5B | Pocket TTS 18M | 120 ms | 114–123 ms | 1771 ms | 1748–1780 ms |
| Moonshine Tiny | LFM2.5 350M | Pocket TTS 18M | 102 ms | 82–186 ms | 1597 ms | 804–1841 ms |
| Zipformer 20M | Qwen2.5 0.5B | Kitten TTS 2 Pico | 397 ms | 393–680 ms | 1241 ms | 1235–1648 ms |
| Zipformer 20M | LFM2.5 350M | Kitten TTS 2 Pico | 443 ms | 385–444 ms | 4303 ms | 2845–4331 ms |
| Moonshine Tiny | LFM2.5 350M | Kitten TTS 2 Pico | Failed | — | Failed | — |

The Moonshine + Kitten run produced an unusually long 160-token answer. Sequential Kitten phrase synthesis exceeded the benchmark's session/time budget before a turn completed. This is a workload-length failure, not a model-load failure.

## Ranking

### Best overall call latency

**Zipformer 20M + LFM2.5 350M + Pocket TTS 18M**

It has the best combination of first-audio latency, consistency, and complete-response latency. It also passed the real two-turn barge-in test.

### Best first-audio-only result

**Moonshine Tiny + LFM2.5 350M + Pocket TTS 18M** had a 102 ms median, only 6 ms faster than Zipformer, but with much higher variance and substantially slower complete responses. Zipformer is the better default.

### Best LLM for this workload

**LFM2.5 350M** with Pocket TTS completed responses much faster than Qwen2.5 0.5B and used less memory. Qwen remains available through `LOCAL_LLM_CHOICE=qwen`.

### Best TTS for latency

**Pocket TTS 18M** is the clear winner. Kitten TTS 2 Pico is usable and has a different voice character, but warm first-audio latency was roughly 4× higher in these pipeline tests, and sequential phrase generation made complete responses slower.

Voice preference and subjective quality were not scored; this ranking is based on latency and completion reliability.

## Reproduce

Default benchmark:

```bash
./scripts/run-local-models.sh --benchmark
```

Best measured combination:

```bash
LOCAL_TTS_PROVIDER=pocket ./scripts/run-local-models.sh --benchmark
```

Kitten combination:

```bash
LOCAL_TTS_PROVIDER=kitten ./scripts/run-local-models.sh --benchmark
```

Qwen combination:

```bash
LOCAL_LLM_CHOICE=qwen LOCAL_TTS_PROVIDER=pocket ./scripts/run-local-models.sh --benchmark
```

Moonshine combination:

```bash
LOCAL_STT_PROVIDER=moonshine LOCAL_TTS_PROVIDER=pocket ./scripts/run-local-models.sh --benchmark
```

Change the number of turns or sample duration with:

```bash
VOICE_DUPLEX_BENCHMARK_TURNS=5 \
VOICE_DUPLEX_BENCHMARK_AUDIO_MS=8000 \
./scripts/run-local-models.sh --benchmark
```
