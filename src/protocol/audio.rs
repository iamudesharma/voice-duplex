use bytes::Bytes;

/// Binary audio frame layout (all integers big-endian):
/// - sequence: u32
/// - timestamp_ms: u64
/// - generation: u64
/// - PCM payload: signed 16-bit little-endian, mono
pub const AUDIO_HEADER_LEN: usize = 20;

#[derive(Clone, Debug)]
pub struct AudioChunk {
    pub sequence: u32,
    pub timestamp_ms: u64,
    pub generation: u64,
    pub pcm: Bytes,
}

impl AudioChunk {
    pub fn new(sequence: u32, timestamp_ms: u64, generation: u64, pcm: Bytes) -> Self {
        Self {
            sequence,
            timestamp_ms,
            generation,
            pcm,
        }
    }

    pub fn encode(&self) -> Bytes {
        let mut frame = Vec::with_capacity(AUDIO_HEADER_LEN + self.pcm.len());
        frame.extend_from_slice(&self.sequence.to_be_bytes());
        frame.extend_from_slice(&self.timestamp_ms.to_be_bytes());
        frame.extend_from_slice(&self.generation.to_be_bytes());
        frame.extend_from_slice(&self.pcm);
        Bytes::from(frame)
    }
}

pub fn encode_audio_frame(chunk: &AudioChunk) -> Bytes {
    chunk.encode()
}

pub fn decode_audio_frame(frame: Bytes, max_bytes: usize) -> Result<AudioChunk, String> {
    if frame.len() < AUDIO_HEADER_LEN {
        return Err(format!(
            "audio frame is shorter than the {AUDIO_HEADER_LEN}-byte header"
        ));
    }
    if frame.len() > max_bytes {
        return Err(format!(
            "audio frame exceeds the {max_bytes}-byte configured limit"
        ));
    }
    let payload_len = frame.len() - AUDIO_HEADER_LEN;
    if payload_len == 0 {
        return Err("audio frame has no PCM payload".to_owned());
    }
    if payload_len % 2 != 0 {
        return Err("PCM payload must contain complete 16-bit samples".to_owned());
    }

    let sequence = u32::from_be_bytes(frame[0..4].try_into().expect("fixed slice"));
    let timestamp_ms = u64::from_be_bytes(frame[4..12].try_into().expect("fixed slice"));
    let generation = u64::from_be_bytes(frame[12..20].try_into().expect("fixed slice"));
    let pcm = frame.slice(AUDIO_HEADER_LEN..);

    Ok(AudioChunk {
        sequence,
        timestamp_ms,
        generation,
        pcm,
    })
}

pub fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};

    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audio_frame_round_trips() {
        let pcm = Bytes::from_static(&[0, 0, 1, 0, 255, 255]);
        let original = AudioChunk::new(42, 1_700_000_000_000, 7, pcm.clone());
        let decoded = decode_audio_frame(original.encode(), 1024).expect("valid frame");

        assert_eq!(decoded.sequence, 42);
        assert_eq!(decoded.timestamp_ms, 1_700_000_000_000);
        assert_eq!(decoded.generation, 7);
        assert_eq!(decoded.pcm, pcm);
    }

    #[test]
    fn rejects_malformed_audio() {
        assert!(decode_audio_frame(Bytes::from_static(&[0; 19]), 1024).is_err());
        assert!(decode_audio_frame(Bytes::from_static(&[0; 21]), 1024).is_err());
        assert!(decode_audio_frame(Bytes::from_static(&[0; 20]), 1024).is_err());
        assert!(decode_audio_frame(Bytes::from(vec![0; 64]), 32).is_err());
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AudioValidationError {
    Empty,
    OddLength,
    TooLarge,
}

pub fn validate_pcm(pcm: &[u8], max_bytes: usize) -> Result<(), AudioValidationError> {
    if pcm.is_empty() {
        return Err(AudioValidationError::Empty);
    }
    if pcm.len() % 2 != 0 {
        return Err(AudioValidationError::OddLength);
    }
    if pcm.len() > max_bytes {
        return Err(AudioValidationError::TooLarge);
    }
    Ok(())
}
