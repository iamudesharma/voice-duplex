/// Streaming WAV parser that tolerates metadata chunks (`LIST`, `fact`,
/// `JUNK`, ...) and chunk headers split across network reads. Only PCM16 mono
/// at the expected sample rate is accepted.
pub struct WavStreamParser {
    header: Vec<u8>,
    data_started: bool,
    header_parsed: bool,
    expected_rate: u32,
    emitted_bytes: usize,
    max_bytes: usize,
}

const MAX_HEADER_BYTES: usize = 1024 * 1024;

impl WavStreamParser {
    pub fn new(expected_rate: u32, max_bytes: usize) -> Self {
        Self {
            header: Vec::with_capacity(64),
            data_started: false,
            header_parsed: false,
            expected_rate,
            emitted_bytes: 0,
            max_bytes,
        }
    }

    /// Feed bytes and return any PCM payload now available. Audio data before
    /// the `fmt ` chunk is rejected during header parsing.
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<u8>, String> {
        if self.data_started {
            return self.take(bytes);
        }
        self.header.extend_from_slice(bytes);
        if self.header.len() > MAX_HEADER_BYTES {
            return Err("WAV header exceeded the maximum metadata size".to_owned());
        }
        self.parse_header()?;
        if !self.data_started {
            return Ok(Vec::new());
        }
        let consumed = self.header.len();
        let payload = self.header.drain(..consumed).collect::<Vec<u8>>();
        self.take(&payload)
    }

    fn take(&mut self, bytes: &[u8]) -> Result<Vec<u8>, String> {
        if bytes.is_empty() {
            return Ok(Vec::new());
        }
        if self.emitted_bytes.saturating_add(bytes.len()) > self.max_bytes {
            return Err("TTS audio exceeded the configured response limit".to_owned());
        }
        self.emitted_bytes += bytes.len();
        Ok(bytes.to_vec())
    }

    fn parse_header(&mut self) -> Result<(), String> {
        if self.header.len() < 12 {
            return Ok(());
        }
        if self.header[..4] != *b"RIFF" || self.header[8..12] != *b"WAVE" {
            return Err("TTS returned an invalid WAV header".to_owned());
        }
        let mut offset = 12usize;
        let mut fmt_ok = false;
        loop {
            if self.header.len() < offset + 8 {
                return Ok(());
            }
            let id = &self.header[offset..offset + 4];
            let size = u32::from_le_bytes(
                self.header[offset + 4..offset + 8]
                    .try_into()
                    .expect("fixed slice"),
            ) as usize;
            offset += 8;
            if id == b"fmt " {
                if self.header.len() < offset + size.max(16) {
                    return Ok(());
                }
                if size < 16 {
                    return Err("TTS returned a truncated fmt chunk".to_owned());
                }
                let audio_format = u16::from_le_bytes(
                    self.header[offset..offset + 2]
                        .try_into()
                        .expect("fixed slice"),
                );
                let channels = u16::from_le_bytes(
                    self.header[offset + 2..offset + 4]
                        .try_into()
                        .expect("fixed slice"),
                );
                let sample_rate = u32::from_le_bytes(
                    self.header[offset + 4..offset + 8]
                        .try_into()
                        .expect("fixed slice"),
                );
                let bits = u16::from_le_bytes(
                    self.header[offset + 14..offset + 16]
                        .try_into()
                        .expect("fixed slice"),
                );
                if audio_format != 1 || channels != 1 || bits != 16 {
                    return Err(format!(
                        "TTS must return mono PCM16, got format {audio_format} {channels}ch {bits}-bit"
                    ));
                }
                if sample_rate != self.expected_rate {
                    return Err(format!(
                        "TTS returned {sample_rate} Hz audio; expected {} Hz",
                        self.expected_rate
                    ));
                }
                fmt_ok = true;
                offset += size + (size % 2);
                continue;
            }
            if id == b"data" {
                if !fmt_ok {
                    return Err("TTS returned a data chunk before fmt".to_owned());
                }
                // Streaming WAV writers sometimes use 0 or 0xFFFF_FFFF as an
                // unknown data size. Treat both as "until close".
                self.data_started = true;
                self.header_parsed = true;
                self.header.drain(..offset);
                return Ok(());
            }
            // Skip unknown/metadata chunks, including padding bytes.
            let total = size + (size % 2);
            if self.header.len() < offset + total {
                return Ok(());
            }
            offset += total;
        }
    }

    #[allow(dead_code)]
    pub fn header_parsed(&self) -> bool {
        self.header_parsed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wav_header(rate: u32, with_list: bool) -> Vec<u8> {
        let mut header = Vec::new();
        header.extend_from_slice(b"RIFF");
        header.extend_from_slice(&0u32.to_le_bytes());
        header.extend_from_slice(b"WAVE");
        if with_list {
            header.extend_from_slice(b"LIST");
            header.extend_from_slice(&4u32.to_le_bytes());
            header.extend_from_slice(b"INFO");
        }
        header.extend_from_slice(b"fmt ");
        header.extend_from_slice(&16u32.to_le_bytes());
        header.extend_from_slice(&1u16.to_le_bytes());
        header.extend_from_slice(&1u16.to_le_bytes());
        header.extend_from_slice(&rate.to_le_bytes());
        header.extend_from_slice(&(rate * 2).to_le_bytes());
        header.extend_from_slice(&2u16.to_le_bytes());
        header.extend_from_slice(&16u16.to_le_bytes());
        header.extend_from_slice(b"data");
        header.extend_from_slice(&0u32.to_le_bytes());
        header
    }

    #[test]
    fn parses_standard_and_metadata_headers() {
        let mut parser = WavStreamParser::new(24_000, 1024);
        let mut stream = wav_header(24_000, true);
        stream.extend_from_slice(&[0, 1, 2, 3]);
        let pcm = parser.push(&stream).unwrap();
        assert_eq!(pcm, vec![0, 1, 2, 3]);
        assert!(parser.header_parsed());
    }

    #[test]
    fn handles_headers_split_across_reads() {
        let mut parser = WavStreamParser::new(24_000, 1024);
        let stream = wav_header(24_000, false);
        let mut collected = Vec::new();
        for chunk in stream.chunks(3) {
            collected.extend(parser.push(chunk).unwrap());
        }
        assert!(collected.is_empty());
        collected.extend(parser.push(&[9, 9]).unwrap());
        assert_eq!(collected, vec![9, 9]);
    }

    #[test]
    fn rejects_wrong_rate_and_enforces_size() {
        let mut parser = WavStreamParser::new(24_000, 2);
        assert!(parser.push(&wav_header(16_000, false)).is_err());
        let mut parser = WavStreamParser::new(24_000, 2);
        assert!(parser.push(&wav_header(24_000, false)).is_ok());
        assert!(parser.push(&[0, 1, 2, 3]).is_err());
    }
}
