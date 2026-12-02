// Convert the device rate to 16 kHz with a streaming weighted average.
// Partial output samples and partial packets carry across render blocks.
class VoiceCapture extends AudioWorkletProcessor {
  constructor() {
    super();
    this.ratio = sampleRate / 16000;
    this.remaining = this.ratio;
    this.sum = 0;
    this.frame = new Int16Array(320);
    this.offset = 0;
    this.energy = 0;
  }

  process(inputs) {
    const channel = inputs[0]?.[0];
    if (!channel) return true;
    for (const value of channel) {
      let weight = 1;
      while (weight > 0.000001) {
        const take = Math.min(weight, this.remaining);
        this.sum += value * take;
        this.remaining -= take;
        weight -= take;
        if (this.remaining > 0.000001) continue;

        const sample = Math.max(-1, Math.min(1, this.sum / this.ratio));
        this.frame[this.offset++] = Math.round(sample * (sample < 0 ? 32768 : 32767));
        this.energy += sample * sample;
        this.remaining = this.ratio;
        this.sum = 0;

        if (this.offset === this.frame.length) {
          const rms = Math.sqrt(this.energy / this.frame.length);
          this.port.postMessage({ pcm: this.frame.buffer, rms }, [this.frame.buffer]);
          this.frame = new Int16Array(320);
          this.offset = 0;
          this.energy = 0;
        }
      }
    }
    // The graph output stays silent. Only the port carries microphone audio.
    return true;
  }
}

registerProcessor('voice-capture', VoiceCapture);
