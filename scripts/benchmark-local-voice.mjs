import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as wait } from 'node:timers/promises';

const [provider, inputPath, outputDir = 'target/benchmarks', trialCount = '3'] = process.argv.slice(2);
const turns = Number(trialCount);
if (!['haru', 'local_models'].includes(provider) || !inputPath || !Number.isInteger(turns) || turns < 1 || turns > 10) {
  throw Error('Usage: node scripts/benchmark-local-voice.mjs haru|local_models INPUT.pcm [OUTPUT_DIR] [TRIALS=3]');
}
const origin = process.env.VOICE_BENCH_URL ?? 'http://127.0.0.1:8080';
const apiKey = process.env.VOICE_DUPLEX_API_KEY ?? 'dev-api-key-change-me';
const pcm = await readFile(inputPath);
if (pcm.length < 640 || pcm.length % 2 !== 0 || pcm.length > 480_000) {
  throw Error('Expected 20 ms to 15 seconds of raw 16 kHz mono PCM16 audio');
}
await mkdir(outputDir, { recursive: true });

function wav24k(chunks) {
  const data = Buffer.concat(chunks);
  const header = Buffer.alloc(44);
  header.write('RIFF');
  header.writeUInt32LE(36 + data.length, 4);
  header.write('WAVEfmt ', 8);
  header.writeUInt32LE(16, 16);
  header.writeUInt16LE(1, 20);
  header.writeUInt16LE(1, 22);
  header.writeUInt32LE(24_000, 24);
  header.writeUInt32LE(48_000, 28);
  header.writeUInt16LE(2, 32);
  header.writeUInt16LE(16, 34);
  header.write('data', 36);
  header.writeUInt32LE(data.length, 40);
  return Buffer.concat([header, data]);
}

function rms(frame) {
  let sum = 0;
  for (let offset = 0; offset < frame.length; offset += 2) {
    sum += frame.readInt16LE(offset) ** 2;
  }
  return Math.sqrt(sum / (frame.length / 2));
}

async function runTrial(turn) {
  const continuous = provider === 'haru';
  const response = await fetch(new URL('/v1/sessions', origin), {
    method: 'POST',
    headers: { authorization: `Bearer ${apiKey}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      provider,
      model: continuous ? 'haru-4b-q4_k' : 'local',
      turn_detection: continuous ? 'continuous' : 'server_vad',
      audio: { input_sample_rate: 16_000, output_sample_rate: 24_000, channels: 1 },
    }),
    signal: AbortSignal.timeout(10_000),
  });
  if (!response.ok) throw Error(`Session creation failed (${response.status}): ${await response.text()}`);
  const session = await response.json();
  const socket = new WebSocket(new URL(session.websocket_url, origin));
  socket.binaryType = 'arraybuffer';
  const audio = [];
  let inputStart;
  let inputEnd;
  let firstAudible;
  let lastFrame;
  let responseDone;
  let transcript = '';
  let sentSamples = 0;
  const silence = Buffer.alloc(640);

  await new Promise((resolve, reject) => {
    const watchdog = setTimeout(() => fail(Error('Voice benchmark timed out')), 60_000);
    function fail(error) {
      clearTimeout(watchdog);
      socket.close();
      reject(error);
    }
    socket.onerror = () => fail(Error('Voice WebSocket failed'));
    socket.onopen = () => socket.send(JSON.stringify({ type: 'session.start', protocol_version: 2 }));
    socket.onclose = ({ code }) => {
      clearTimeout(watchdog);
      if (code !== 1000) reject(Error(`Session closed unexpectedly (${code})`));
      else if (inputEnd === undefined) reject(Error('Session closed before the input completed'));
      else resolve();
    };
    socket.onmessage = ({ data }) => {
      if (typeof data !== 'string') {
        const frame = Buffer.from(data).subarray(20);
        const arrived = performance.now();
        audio.push(frame);
        lastFrame = arrived;
        // Haru returns PCM even during silence. Count a 20 ms window above -40 dBFS.
        for (let offset = 0; firstAudible === undefined && offset + 960 <= frame.length; offset += 960) {
          if (rms(frame.subarray(offset, offset + 960)) >= 327.68) {
            firstAudible = arrived;
          }
        }
        return;
      }
      const event = JSON.parse(data);
      if (event.type === 'session.ready') streamInput().catch(fail);
      if (event.type === 'transcript.delta' && event.role === 'assistant') transcript += event.text;
      if (event.type === 'response.done' && event.status === 'completed') responseDone = performance.now();
      if (event.type === 'error') fail(Error(`${event.code}: ${event.message}`));
    };

    async function streamInput() {
      const start = performance.now();
      let sequence = 0;
      const send = (payload) => {
        const header = Buffer.alloc(20);
        header.writeUInt32BE(sequence++);
        header.writeBigUInt64BE(BigInt(Date.now()), 4);
        socket.send(Buffer.concat([header, payload]));
        sentSamples += payload.length / 2;
      };
      for (let offset = 0; offset < pcm.length; offset += 640) {
        await wait(Math.max(0, start + offset / 32 - performance.now()));
        inputStart ??= performance.now();
        send(pcm.subarray(offset, offset + 640));
      }
      await wait(Math.max(0, start + pcm.length / 32 - performance.now()));
      inputEnd = performance.now();
      // Continuous models need microphone audio throughout the reply, including
      // when the room is quiet. Give both providers the same eight-second window.
      for (let frame = 0; frame < 400; frame++) {
        await wait(Math.max(0, inputEnd + frame * 20 - performance.now()));
        if (socket.readyState !== WebSocket.OPEN) return;
        send(silence);
      }
      const lastInput = performance.now();
      const expectedFrames = Math.floor(sentSamples * 24_000 / (16_000 * 3200));
      while (continuous && audio.length < expectedFrames && performance.now() - lastInput < 3000) {
        await wait(10);
      }
      if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ type: 'session.end' }));
    }
  });
  const seconds = audio.reduce((total, frame) => total + frame.length, 0) / 48_000;
  if (audio.length) await writeFile(join(outputDir, `${provider}-${turn}.wav`), wav24k(audio));
  return {
    provider,
    trial: turn,
    first_audible_after_input_ms: firstAudible === undefined ? null : Math.round(firstAudible - inputEnd),
    response_done_after_input_ms: responseDone === undefined ? null : Math.round(responseDone - inputEnd),
    pcm_duration_seconds: Number(seconds.toFixed(3)),
    frame_coverage_pct: continuous ? Number((seconds / (sentSamples / 16_000) * 100).toFixed(1)) : null,
    final_frame_lag_ms: continuous && lastFrame !== undefined
      ? Math.round(lastFrame - (inputStart + seconds * 1000))
      : null,
    assistant_text: transcript.trim(),
  };
}

for (let turn = 1; turn <= turns; turn++) {
  console.log(JSON.stringify(await runTrial(turn)));
  if (turn < turns) await wait(300);
}
