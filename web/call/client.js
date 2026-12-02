const elements = Object.fromEntries(
  ['provider', 'mode-hint', 'call', 'mute', 'interrupt', 'feedback', 'input', 'output',
    'api-key', 'status-light', 'status', 'transcript', 'clear'].map((id) => [id, document.getElementById(id)]),
);
const modes = {
  haru: {
    model: 'haru-4b-q4_k', turn: 'continuous',
    hint: 'Haru listens while it speaks and decides when to yield. Its replies can be garbled on this Mac.',
  },
  local_models: {
    model: 'local', turn: 'server_vad',
    hint: 'Pause for a spoken reply. Start speaking again to interrupt, or press Interrupt.',
  },
};

const inputRate = 16000;
const outputRate = 24000;
const headerBytes = 20;
let call;
let lastEntry;

function setStatus(text, state = '') {
  if (elements.status.textContent !== text) elements.status.textContent = text;
  elements['status-light'].dataset.state = state;
}

function showFeedback(text = '', error = false) {
  elements.feedback.textContent = text;
  elements.feedback.dataset.error = String(error);
}

function renderControls() {
  const active = Boolean(call);
  const live = Boolean(call?.ready);
  const native = elements.provider.value === 'haru';
  elements.provider.disabled = active;
  elements['api-key'].disabled = active;
  elements.call.textContent = active ? 'End call' : 'Start call';
  elements.call.dataset.active = String(active);
  elements.mute.disabled = !live;
  elements.mute.textContent = call?.micMuted ? 'Unmute mic' : 'Mute mic';
  elements.mute.setAttribute('aria-pressed', String(Boolean(call?.micMuted)));
  elements.interrupt.textContent = native
    ? (call?.playbackMuted ? 'Resume playback' : 'Stop playback')
    : 'Interrupt';
  elements.interrupt.disabled = !live ||
    (!native && (!call.response || call.response.cleared || (call.response.done && !call.sources.size)));
}

function appendTranscript({ role, text, generation, final_chunk: final }) {
  if (!text) return;
  const log = elements.transcript;
  const atBottom = log.scrollHeight - log.scrollTop - log.clientHeight < 28;
  if (!lastEntry || lastEntry.role !== role || lastEntry.generation !== generation || lastEntry.final) {
    log.querySelector('.empty')?.remove();
    const entry = document.createElement('article');
    entry.className = 'entry';
    const label = document.createElement('strong');
    label.textContent = role === 'user' ? 'You' : 'Model';
    const paragraph = document.createElement('p');
    entry.append(label, paragraph);
    log.append(entry);
    lastEntry = { role, generation, paragraph };
    if (log.children.length > 80) log.firstElementChild.remove();
  }
  lastEntry.paragraph.append(text);
  lastEntry.final = final;
  elements.clear.disabled = false;
  if (atBottom) log.scrollTop = log.scrollHeight;
}

function clearTranscript() {
  const empty = document.createElement('p');
  empty.className = 'empty';
  empty.textContent = 'Spoken text appears here during the call.';
  elements.transcript.replaceChildren(empty);
  lastEntry = undefined;
  elements.clear.disabled = true;
}

function sendMessage(session, message) {
  if (session.socket?.readyState === WebSocket.OPEN) session.socket.send(JSON.stringify(message));
}

function stopPlayback(session, generation) {
  for (const [source, sourceGeneration] of session.sources) {
    if (generation === undefined || sourceGeneration === generation) {
      source.stop();
      session.sources.delete(source);
    }
  }
  if (!session.sources.size) session.playAt = 0;
}

function endCall(session, message = '', error = false) {
  if (call !== session) return;
  call = undefined;
  session.abort.abort();
  clearTimeout(session.readyTimer);
  cancelAnimationFrame(session.animation);
  sendMessage(session, { type: 'session.end' });
  session.socket?.close();
  session.stream?.getTracks().forEach((track) => track.stop());
  stopPlayback(session);
  if (session.capture) {
    session.capture.port.onmessage = null;
    session.capture.port.close();
    session.capture.disconnect();
  }
  if (session.context.state !== 'closed') void session.context.close().catch(() => {});
  elements.input.value = 0;
  elements.output.value = 0;
  lastEntry = undefined;
  setStatus(error ? 'Call unavailable' : 'Ready to call', error ? 'error' : '');
  showFeedback(message, error);
  renderControls();
}

function sendAudio(session, { pcm, rms }) {
  if (call !== session || !session.ready || session.socket.readyState !== WebSocket.OPEN) return;
  session.inputLevel = session.micMuted ? 0 : rms;
  // Avoid replaying old microphone audio after a blocked client.
  if (session.socket.bufferedAmount > 24 * 1024) {
    endCall(session, 'Audio stopped because the connection could not keep up. Start a new call.', true);
    return;
  }
  const packet = new ArrayBuffer(headerBytes + pcm.byteLength);
  const header = new DataView(packet);
  header.setUint32(0, session.sequence);
  header.setBigUint64(4, BigInt(Date.now()));
  session.sequence = (session.sequence + 1) >>> 0;
  if (!session.micMuted) {
    // The worklet returns Int16Array data. The wire format is explicitly LE.
    const samples = new Int16Array(pcm);
    for (let i = 0; i < samples.length; i++) header.setInt16(headerBytes + i * 2, samples[i], true);
  }
  session.socket.send(packet);
}

function playAudio(session, packet) {
  if (packet.byteLength <= headerBytes || (packet.byteLength - headerBytes) % 2) return;
  const frame = new DataView(packet);
  const generation = Number(frame.getBigUint64(12));
  if (!session.response || generation !== session.response.generation ||
      session.response.cleared || session.playbackMuted) return;
  const { context, analyser } = session;
  const start = Math.max(session.playAt, context.currentTime + 0.018);
  if (start - context.currentTime > 30) {
    endCall(session, 'Reply audio fell too far behind playback. Start a new call.', true);
    return;
  }
  const buffer = context.createBuffer(1, (packet.byteLength - headerBytes) / 2, outputRate);
  const samples = buffer.getChannelData(0);
  for (let i = 0; i < samples.length; i++) samples[i] = frame.getInt16(headerBytes + i * 2, true) / 32768;
  const source = context.createBufferSource();
  source.buffer = buffer;
  source.connect(analyser);
  session.sources.set(source, generation);
  source.onended = () => {
    source.disconnect();
    session.sources.delete(source);
    if (call === session) renderControls();
  };
  source.start(start);
  session.playAt = start + buffer.duration;
  renderControls();
}

function updateMeters(session) {
  if (call !== session) return;
  session.analyser.getFloatTimeDomainData(session.outputSamples);
  let energy = 0;
  for (const sample of session.outputSamples) energy += sample * sample;
  const output = Math.sqrt(energy / session.outputSamples.length);
  elements.input.value = Math.min(1, session.inputLevel * 5);
  elements.output.value = Math.min(1, output * 5);
  const micActive = !session.micMuted && session.inputLevel > 0.025;
  if (output > 0.01) session.spokenUntil = performance.now() + 180;
  const modelSpeaking = performance.now() < session.spokenUntil;
  const status = modelSpeaking
    ? (micActive ? 'Both speaking' : 'Model speaking')
    : (session.micMuted ? 'Microphone muted' : 'Listening');
  setStatus(status, 'live');
  session.animation = requestAnimationFrame(() => updateMeters(session));
}

function receiveMessage(session, data) {
  if (call !== session) return;
  if (typeof data !== 'string') {
    if (session.ready) playAudio(session, data);
    return;
  }
  const event = JSON.parse(data);
  switch (event.type) {
    case 'session.ready':
      clearTimeout(session.readyTimer);
      session.ready = true;
      showFeedback(session.provider === 'haru'
        ? 'Speak naturally. You can talk over Haru.'
        : 'Try asking for a long answer, then speak over it.');
      renderControls();
      updateMeters(session);
      break;
    case 'input_audio.started':
      // A fast cascade can finish generating while the browser is still
      // playing its queue. Cut that playback even after response.done.
      if (session.provider === 'local_models' && session.response && session.sources.size) {
        stopPlayback(session, session.response.generation);
        session.response.cleared = true;
        session.spokenUntil = 0;
        showFeedback('Reply interrupted. Keep speaking.');
        renderControls();
      }
      break;
    case 'response.created':
      session.response = { generation: event.generation, id: event.response_id };
      renderControls();
      break;
    case 'response.done':
      if (session.response?.generation === event.generation) session.response.done = true;
      renderControls();
      break;
    case 'audio.cleared':
      stopPlayback(session, event.generation);
      if (session.response?.generation === event.generation) session.response.cleared = true;
      session.spokenUntil = 0;
      showFeedback('Reply interrupted. Keep speaking.');
      renderControls();
      break;
    case 'transcript.delta':
      appendTranscript(event);
      break;
    case 'text.fallback':
      if (!lastEntry || lastEntry.role !== 'assistant' || lastEntry.generation !== event.generation) {
        appendTranscript({ role: 'assistant', generation: event.generation, text: event.text, final_chunk: true });
      }
      showFeedback('Reply audio was unavailable. The reply text is in the transcript.', true);
      break;
    case 'error':
      session.lastError = event.message || 'The backend reported an error.';
      if (session.ready) {
        showFeedback(session.lastError, true);
      } else {
        endCall(session, session.lastError, true);
      }
      break;
    case 'session.closing':
      endCall(session, 'The backend ended this call.');
      break;
  }
}

async function startCall() {
  if (!navigator.mediaDevices?.getUserMedia || !window.AudioContext) {
    setStatus('Microphone unavailable', 'error');
    showFeedback('Open this page on localhost in a browser with microphone support.', true);
    return;
  }
  const provider = elements.provider.value;
  const key = elements['api-key'].value.trim() || 'dev-api-key-change-me';
  const context = new AudioContext({ latencyHint: 'interactive' });
  const session = {
    provider, context, abort: new AbortController(), sources: new Map(),
    sequence: 0, playAt: 0, inputLevel: 0, spokenUntil: 0,
  };
  call = session;
  renderControls();
  showFeedback();
  setStatus('Waiting for microphone', 'connecting');
  try {
    await context.resume();
    if (call !== session) return;
    const stream = await navigator.mediaDevices.getUserMedia({
      audio: { channelCount: 1, echoCancellation: true, noiseSuppression: true, autoGainControl: false },
    });
    if (call !== session) {
      stream.getTracks().forEach((track) => track.stop());
      return;
    }
    session.stream = stream;
    for (const track of stream.getAudioTracks()) {
      track.onended = () => endCall(session, 'The microphone disconnected.', true);
    }
    await context.audioWorklet.addModule('/call/capture.js');
    if (call !== session) return;
    session.analyser = context.createAnalyser();
    session.analyser.fftSize = 512;
    session.analyser.connect(context.destination);
    session.outputSamples = new Float32Array(session.analyser.fftSize);
    session.capture = new AudioWorkletNode(context, 'voice-capture', {
      channelCount: 1, channelCountMode: 'explicit',
    });
    session.capture.port.onmessage = ({ data }) => sendAudio(session, data);
    context.createMediaStreamSource(stream).connect(session.capture);
    session.capture.connect(context.destination);
    setStatus('Connecting to model', 'connecting');
    if (provider === 'haru') showFeedback('The first Haru call can take up to 45 seconds to warm up.');

    session.readyTimer = setTimeout(() => endCall(session, 'The model did not become ready in time.', true), 65000);
    const response = await fetch('/v1/sessions', {
      method: 'POST',
      signal: session.abort.signal,
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${key}` },
      body: JSON.stringify({
        provider, model: modes[provider].model, turn_detection: modes[provider].turn,
        audio: { input_sample_rate: inputRate, output_sample_rate: outputRate, channels: 1 },
      }),
    });
    const result = await response.json();
    if (call !== session) return;
    if (!response.ok) throw Error(result.message || `Session rejected (${response.status}).`);
    const url = new URL(result.websocket_url, window.location.href);
    if (url.host !== window.location.host) throw Error('Use a WebSocket endpoint on this page’s host.');
    session.socket = new WebSocket(url);
    session.socket.binaryType = 'arraybuffer';
    session.socket.onopen = () => sendMessage(session, { type: 'session.start', protocol_version: 2 });
    session.socket.onmessage = ({ data }) => {
      try {
        receiveMessage(session, data);
      } catch {
        endCall(session, 'The audio stream could not be processed.', true);
      }
    };
    session.socket.onerror = () => endCall(session, 'Could not open the voice connection.', true);
    session.socket.onclose = ({ code }) => endCall(session,
      code === 1000 ? 'Call ended.' : session.lastError || 'The voice connection closed unexpectedly.', code !== 1000);
  } catch (error) {
    endCall(session, error.name === 'NotAllowedError'
      ? 'Microphone permission was denied. Allow it in the browser and start again.'
      : error.message || 'Could not start the call.', true);
  }
}

function interruptCall(session) {
  if (session.provider === 'haru') {
    session.playbackMuted = !session.playbackMuted;
    if (session.playbackMuted) {
      stopPlayback(session);
      showFeedback('Playback stopped. Haru still receives microphone audio.');
    } else {
      showFeedback('Playback resumed.');
    }
  } else if (session.response && !session.response.cleared) {
    const response = session.response;
    response.cleared = true;
    stopPlayback(session, response.generation);
    if (!response.done) sendMessage(session, {
      type: 'response.cancel', generation: response.generation, response_id: response.id,
    });
    showFeedback('Reply interrupted. Keep speaking.');
  }
  session.spokenUntil = 0;
  renderControls();
}

elements.call.addEventListener('click', () => {
  if (call) endCall(call, 'Call ended.');
  else void startCall();
});
elements.mute.addEventListener('click', () => {
  if (!call?.ready) return;
  call.micMuted = !call.micMuted;
  if (call.micMuted) call.inputLevel = 0;
  // Keep the audio clock running, with silence in place of microphone data.
  for (const track of call.stream.getAudioTracks()) track.enabled = !call.micMuted;
  renderControls();
});
elements.interrupt.addEventListener('click', () => { if (call?.ready) interruptCall(call); });
function updateProvider() {
  elements['mode-hint'].textContent = modes[elements.provider.value].hint;
  renderControls();
}
const availableMode = document.body.dataset.callMode;
if (availableMode && availableMode !== 'both') {
  for (const option of elements.provider.options) option.disabled = option.value !== availableMode;
  elements.provider.value = availableMode;
}
elements.provider.addEventListener('change', updateProvider);
updateProvider();
elements.clear.addEventListener('click', clearTranscript);
window.addEventListener('pagehide', () => { if (call) endCall(call); });
