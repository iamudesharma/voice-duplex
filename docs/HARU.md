# Native Haru full duplex

The Rust backend loads Haru-4B Q4_K through the speech.cpp C ABI. The library,
model, and Metal inference run in the backend process. A dedicated blocking
worker keeps native inference off the async request executor. Haru is loaded
on the first Haru session and reused across calls on the same backend.

## Set up on Apple Silicon

Use the Metal library from [speech.cpp 0.11.3](https://github.com/nyosegawa/speech.cpp/releases/tag/v0.11.3)
and [Haru-4B-Q4_K.gguf](https://huggingface.co/sakasegawa/Haru-4B-GGUF).
Place `libspeech.4.dylib` and the 4.52 GB GGUF under `target/haru/`:

```bash
mkdir -p target/haru
cd target/haru
curl -fL -o speech.zip https://github.com/nyosegawa/speech.cpp/releases/download/v0.11.3/speech-0.11.3-macos-arm64-metal.zip
unzip -o speech.zip libspeech.4.dylib
curl -fL -C - -o Haru-4B-Q4_K.gguf https://huggingface.co/sakasegawa/Haru-4B-GGUF/resolve/main/Haru-4B-Q4_K.gguf
printf '%s\n' 'e0e5fdd049b41c0510cac04f30468795565ec7f532aeb4552730d75406be19df  Haru-4B-Q4_K.gguf' | shasum -a 256 -c
cd ../..
./scripts/run-haru.sh
```

The launcher starts the existing Voice Duplex service. Set
`VOICE_DUPLEX_HARU_LIBRARY` and `VOICE_DUPLEX_HARU_MODEL` in its environment
to enable Haru from another service launcher. Set `VOICE_DUPLEX_HARU_DEVICE`
to the device name when the deployment requires an explicit selection. The
default `gpu` requires an available GPU. The library and the weights must be
present on the backend host. Haru has a 45-second startup timeout because
the first session loads and warms the model. Set
`VOICE_DUPLEX_HARU_CONNECT_TIMEOUT_SECONDS` to tune it.

To expose both providers from one Voice Duplex instance, set both Haru paths
and start `LOCAL_TTS_PROVIDER=pocket ./scripts/run-local-models.sh`. The
existing cascade dependencies are used when the session selects
`local_models`. Haru sessions use the in-process model. The default local
session budget allows one active local call.

## Session creation

```json
{
  "provider": "haru",
  "model": "haru-4b-q4_k",
  "audio": {
    "input_sample_rate": 16000,
    "output_sample_rate": 24000,
    "channels": 1
  },
  "turn_detection": "continuous",
  "language": "en"
}
```

Send this to `POST /v1/sessions` and use the returned protocol v2 WebSocket,
including its usual audio framing. The input can also be 24 kHz. Stream
microphone samples continuously while listening, including quiet samples when
nobody is speaking. Haru makes its own turn-taking decisions and returns a
133 ms audio frame for every 133 ms it hears, including silence. The stream
shares a single public response generation for playback. Send `session.end`
to hang up. A call is capped at ten minutes to bound the model’s context memory.
Scripted greetings, custom voices, typed input, and session resume are
unavailable. Client acoustic echo cancellation or headphones are needed for
speaker playback. The model emits its own assistant text fragments.

## Compare with the cascade

Use Node.js 22+ and the same short, tightly trimmed recording for both
providers. Run this from the project directory after starting the service.

```bash
ffmpeg -i question.wav -ar 16000 -ac 1 -f s16le target/question.pcm
node scripts/benchmark-local-voice.mjs haru target/question.pcm
node scripts/benchmark-local-voice.mjs local_models target/question.pcm
```

The benchmark sends 20 ms microphone frames at normal speed and follows
the recording with eight seconds of silence. It reports latency from the
end of the input clip to the first output frame with a 20 ms window above
−40 dBFS. A negative value means audible output arrived while the input
was still playing. Inspect the saved WAV and assistant text to distinguish
an answer from a backchannel or other sound. Haru's frame coverage and
final-frame lag show how closely it kept up with the incoming audio.
Cascade completion measures when generation finished. Haru has a continuous
stream and does not report a per-turn completion time. The Prometheus
`voice_duplex_haru_frame_seconds` histogram also measures time spent in
the native inference call when it produces a frame.

## Results on the 8 GB Apple M1 MacBook Air

Three trials on November 30, 2026 used the same 16 kHz prerecorded greeting.
Haru was loaded on Metal (`MTL0`) in the Voice Duplex backend process. The
cascade ran with Zipformer 20M, LFM2.5 350M Relay Q5_K_M, and Pocket TTS 18M.

| Measurement | Haru Q4_K | Cascade |
| --- | --- | --- |
| First audible output relative to clip end | 1.11–1.78 s before clip end | 102–150 ms after clip end (110 ms median) |
| Reply quality on this clip | Garbled or fragmentary on all trials | Intelligible and relevant on all trials |
| Playback generation | Continuous | Completed in 157–236 ms after clip end |

Early Haru audio overlapped the input and did not represent a coherent reply.
Haru processed 228 frames at **135.6 ms mean per 133.3 ms frame**. It returned
99.6% of the audio duration in every trial, with 140–573 ms of lag by the
last frame. The cold connection took 18.5 s and the two warm connections took
1.18–1.29 s. Live microphone and speaker testing was outside this prerecorded
comparison.

A separate run selected Haru and then the cascade from the same backend
instance with both model stacks loaded. Both selections worked. Haru returned
only 82.5% of the input duration within the benchmark's drain window, and
the cascade took 563 ms to first audible output. Run only the selected stack
when measuring its performance on this 8 GB Mac.
