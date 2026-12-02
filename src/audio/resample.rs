/// Streaming linear-interpolation resampler for interleaved PCM16 little
/// endian audio. Linear interpolation is intentionally simple; it is adequate
/// for speech at the rate conversions used here (16 kHz ↔ 24 kHz) and avoids a
/// dependency on a DSP crate.
///
/// The phase accumulator is integer based so chunk boundaries never drift and
/// each chunk yields a predictable frame count.
#[derive(Clone, Debug)]
pub struct Pcm16Resampler {
    input_rate: u32,
    output_rate: u32,
    channels: u16,
    /// Position within the current chunk in units of `1 / output_rate` frames.
    phase: u64,
}

impl Pcm16Resampler {
    pub fn new(input_rate: u32, output_rate: u32, channels: u16) -> Self {
        Self {
            input_rate: input_rate.max(1),
            output_rate: output_rate.max(1),
            channels: channels.max(1),
            phase: 0,
        }
    }

    pub fn input_rate(&self) -> u32 {
        self.input_rate
    }

    pub fn output_rate(&self) -> u32 {
        self.output_rate
    }

    pub fn channels(&self) -> u16 {
        self.channels
    }

    /// Processes one chunk of interleaved PCM16 LE audio.
    pub fn process(&mut self, input: &[u8]) -> Vec<u8> {
        if input.len() < 2 {
            return Vec::new();
        }
        if self.input_rate == self.output_rate {
            return input.to_vec();
        }
        let channels = self.channels as usize;
        let samples: Vec<f32> = input
            .chunks_exact(2)
            .map(|pair| i16::from_le_bytes([pair[0], pair[1]]) as f32 / 32_768.0)
            .collect();
        let frames = samples.len() / channels;
        if frames == 0 {
            return Vec::new();
        }

        let output_rate = self.output_rate as u64;
        let step = self.input_rate as u64;
        let limit = frames as u64 * output_rate;
        let mut output = Vec::with_capacity(
            ((frames as u64 * output_rate / step.max(1)) as usize + 1) * channels * 2,
        );
        while self.phase < limit {
            let index = (self.phase / output_rate) as usize;
            let fraction = (self.phase % output_rate) as f32 / output_rate as f32;
            let start = index * channels;
            let current = &samples[start..start + channels];
            let next = if index + 1 < frames {
                let start = (index + 1) * channels;
                &samples[start..start + channels]
            } else {
                current
            };
            for channel in 0..channels {
                let value = current[channel] * (1.0 - fraction) + next[channel] * fraction;
                let sample = (value.clamp(-1.0, 1.0) * 32_767.0).round() as i16;
                output.extend_from_slice(&sample.to_le_bytes());
            }
            self.phase += step;
        }
        self.phase -= limit;
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sine(rate: u32, hz: f32, frames: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(frames * 2);
        for frame in 0..frames {
            let value = (2.0 * std::f32::consts::PI * hz * frame as f32 / rate as f32).sin();
            let sample = (value * 20_000.0) as i16;
            bytes.extend_from_slice(&sample.to_le_bytes());
        }
        bytes
    }

    #[test]
    fn identity_rate_is_a_passthrough() {
        let mut resampler = Pcm16Resampler::new(24_000, 24_000, 1);
        let input = sine(24_000, 440.0, 480);
        assert_eq!(resampler.process(&input), input);
    }

    #[test]
    fn upsampling_produces_the_expected_frame_count() {
        let mut resampler = Pcm16Resampler::new(16_000, 24_000, 1);
        let input = sine(16_000, 440.0, 320); // 20 ms at 16 kHz
        let output = resampler.process(&input);
        assert_eq!(output.len() / 2, 480, "20 ms at 24 kHz is 480 frames");
    }

    #[test]
    fn downsampling_produces_the_expected_frame_count() {
        let mut resampler = Pcm16Resampler::new(24_000, 16_000, 1);
        let input = sine(24_000, 440.0, 480);
        let output = resampler.process(&input);
        assert_eq!(output.len() / 2, 320);
    }

    #[test]
    fn chunks_preserve_continuity_and_stereo_layout() {
        let mut resampler = Pcm16Resampler::new(16_000, 24_000, 2);
        let mut total = 0;
        for _ in 0..5 {
            let mut chunk = Vec::new();
            for frame in 0..160 {
                for channel in 0..2 {
                    let sample = ((frame * 10 + channel) % 1_000) as i16;
                    chunk.extend_from_slice(&sample.to_le_bytes());
                }
            }
            let output = resampler.process(&chunk);
            assert_eq!(output.len(), 960, "stereo frames stay 4 bytes");
            total += output.len() / 4;
        }
        assert_eq!(total, 5 * 240);
    }

    #[test]
    fn empty_and_odd_chunks_are_safe() {
        let mut resampler = Pcm16Resampler::new(16_000, 24_000, 1);
        assert!(resampler.process(&[]).is_empty());
        assert!(resampler.process(&[0]).is_empty());
    }
}
