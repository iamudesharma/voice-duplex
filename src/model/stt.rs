use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, OnceLock};

use sherpa_onnx::{
    OfflineRecognizer, OfflineRecognizerConfig, OnlineRecognizer, OnlineRecognizerConfig,
    OnlineStream,
};
use tokio::sync::oneshot;

use crate::config::LocalModelsConfig;
use crate::error::AppError;

const MAX_UTTERANCE_SAMPLES: usize = 240_000; // 15 seconds at 16 kHz.

static ENGINE: OnceLock<Arc<SttEngine>> = OnceLock::new();
static ENGINE_INIT: Mutex<()> = Mutex::new(());

/// All STT inference runs on a dedicated OS thread. Tokio worker threads only
/// enqueue frames and await result oneshots, so a slow model cannot starve the
/// async runtime or block the duplex transport.
pub struct SttEngine {
    requests: SyncSender<Request>,
    next_id: AtomicU64,
}

enum Request {
    Begin {
        id: u64,
        prefill: Vec<f32>,
        reply: oneshot::Sender<Result<(), String>>,
    },
    Push {
        id: u64,
        samples: Vec<f32>,
    },
    Finish {
        id: u64,
        reply: oneshot::Sender<Result<String, String>>,
    },
    Shutdown,
}

enum ActiveStream {
    Online(OnlineStream),
    Offline(Vec<f32>),
}

enum Backend {
    Moonshine(OfflineRecognizer),
    Zipformer(OnlineRecognizer),
}

impl Backend {
    fn load(settings: &LocalModelsConfig) -> Result<Self, String> {
        if settings.stt_provider == "zipformer" {
            let directory = &settings.zipformer_model_dir;
            let encoder = if std::path::Path::new(directory)
                .join("encoder.int8.onnx")
                .is_file()
            {
                "encoder.int8.onnx"
            } else {
                "encoder-epoch-99-avg-1.int8.onnx"
            };
            let decoder = if std::path::Path::new(directory)
                .join("decoder.onnx")
                .is_file()
            {
                "decoder.onnx"
            } else {
                "decoder-epoch-99-avg-1.onnx"
            };
            let joiner = if std::path::Path::new(directory)
                .join("joiner.int8.onnx")
                .is_file()
            {
                "joiner.int8.onnx"
            } else {
                "joiner-epoch-99-avg-1.int8.onnx"
            };
            let mut config = OnlineRecognizerConfig::default();
            config.model_config.transducer.encoder = Some(format!("{directory}/{encoder}"));
            config.model_config.transducer.decoder = Some(format!("{directory}/{decoder}"));
            config.model_config.transducer.joiner = Some(format!("{directory}/{joiner}"));
            config.model_config.tokens = Some(format!("{directory}/tokens.txt"));
            config.model_config.model_type = Some(
                if encoder.starts_with("encoder-epoch") {
                    "zipformer"
                } else {
                    "zipformer2"
                }
                .into(),
            );
            config.model_config.num_threads = settings.stt_threads.clamp(1, 4) as i32;
            config.decoding_method = Some("greedy_search".into());
            config.enable_endpoint = false;
            OnlineRecognizer::create(&config)
                .map(Self::Zipformer)
                .ok_or_else(|| format!("failed to load Zipformer from {directory}"))
        } else {
            let root = &settings.stt_model_dir;
            let mut config = OfflineRecognizerConfig::default();
            config.model_config.moonshine.preprocessor = Some(format!("{root}/preprocess.onnx"));
            config.model_config.moonshine.encoder = Some(format!("{root}/encode.int8.onnx"));
            config.model_config.moonshine.uncached_decoder =
                Some(format!("{root}/uncached_decode.int8.onnx"));
            config.model_config.moonshine.cached_decoder =
                Some(format!("{root}/cached_decode.int8.onnx"));
            config.model_config.tokens = Some(format!("{root}/tokens.txt"));
            config.model_config.num_threads = settings.stt_threads.min(i32::MAX as usize) as i32;
            OfflineRecognizer::create(&config)
                .map(Self::Moonshine)
                .ok_or_else(|| format!("failed to load Moonshine from {}", settings.stt_model_dir))
        }
    }

    fn begin(&self, prefill: Vec<f32>) -> ActiveStream {
        match self {
            Self::Zipformer(recognizer) => {
                let stream = recognizer.create_stream();
                stream.accept_waveform(16_000, &prefill);
                push_online(recognizer, &stream);
                ActiveStream::Online(stream)
            }
            Self::Moonshine(_) => ActiveStream::Offline(prefill),
        }
    }

    fn push(&self, stream: &mut ActiveStream, samples: &[f32]) {
        match (self, stream) {
            (Self::Zipformer(recognizer), ActiveStream::Online(stream)) => {
                stream.accept_waveform(16_000, samples);
                push_online(recognizer, stream);
            }
            (Self::Moonshine(_), ActiveStream::Offline(buffer)) => {
                let remaining = MAX_UTTERANCE_SAMPLES.saturating_sub(buffer.len());
                let accepted = remaining.min(samples.len());
                buffer.extend_from_slice(&samples[..accepted]);
            }
            _ => {}
        }
    }

    fn finish(&self, stream: ActiveStream) -> Result<String, String> {
        match (self, stream) {
            (Self::Zipformer(recognizer), ActiveStream::Online(stream)) => {
                // Flush buffered right context after VAD endpointing.
                stream.accept_waveform(16_000, &[0.0; 3_200]);
                stream.input_finished();
                push_online(recognizer, &stream);
                Ok(recognizer
                    .get_result(&stream)
                    .map(|result| result.text.trim().to_owned())
                    .unwrap_or_default())
            }
            (Self::Moonshine(recognizer), ActiveStream::Offline(samples)) => {
                if samples.is_empty() {
                    return Ok(String::new());
                }
                let stream = recognizer.create_stream();
                stream.accept_waveform(16_000, &samples);
                recognizer.decode(&stream);
                Ok(stream
                    .get_result()
                    .map(|result| result.text.trim().to_owned())
                    .unwrap_or_default())
            }
            _ => Err("STT stream/backend mismatch".to_owned()),
        }
    }
}

fn push_online(recognizer: &OnlineRecognizer, stream: &OnlineStream) {
    while recognizer.is_ready(stream) {
        recognizer.decode(stream);
    }
}

impl SttEngine {
    /// Loads the recognizer on a dedicated thread. Call from
    /// `spawn_blocking` or during startup warmup.
    pub fn global(settings: &LocalModelsConfig) -> Result<Arc<Self>, AppError> {
        if let Some(engine) = ENGINE.get() {
            return Ok(engine.clone());
        }
        let _guard = ENGINE_INIT
            .lock()
            .map_err(|_| AppError::Provider("STT engine lock poisoned".to_owned()))?;
        if let Some(engine) = ENGINE.get() {
            return Ok(engine.clone());
        }

        let (requests, receiver) = sync_channel(512);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let settings = settings.clone();
        std::thread::Builder::new()
            .name("voice-duplex-stt".to_owned())
            .spawn(move || match Backend::load(&settings) {
                Ok(backend) => {
                    let _ = ready_tx.send(Ok(()));
                    worker_loop(backend, receiver);
                }
                Err(error) => {
                    let _ = ready_tx.send(Err(error));
                }
            })
            .map_err(|error| {
                AppError::Provider(format!("cannot start STT inference thread: {error}"))
            })?;

        match ready_rx.recv() {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(AppError::Provider(error)),
            Err(_) => {
                return Err(AppError::Provider(
                    "STT inference thread exited during load".to_owned(),
                ));
            }
        }
        let engine = Arc::new(Self {
            requests,
            next_id: AtomicU64::new(1),
        });
        let _ = ENGINE.set(engine.clone());
        Ok(engine)
    }

    pub async fn begin(&self, prefill: Vec<f32>) -> Result<u64, String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed).max(1);
        let (reply, result) = oneshot::channel();
        self.requests
            .try_send(Request::Begin { id, prefill, reply })
            .map_err(|_| "STT inference queue is full".to_owned())?;
        result
            .await
            .map_err(|_| "STT inference thread stopped".to_owned())??;
        Ok(id)
    }

    /// Best-effort push. Returns false when the inference queue is saturated;
    /// callers count the frame as dropped and keep the session alive.
    pub fn push(&self, id: u64, samples: Vec<f32>) -> bool {
        self.requests
            .try_send(Request::Push { id, samples })
            .is_ok()
    }

    pub async fn finish(&self, id: u64) -> Result<String, String> {
        let (reply, result) = oneshot::channel();
        self.requests
            .try_send(Request::Finish { id, reply })
            .map_err(|_| "STT inference queue is full".to_owned())?;
        result
            .await
            .map_err(|_| "STT inference thread stopped".to_owned())?
    }
}

impl Drop for SttEngine {
    fn drop(&mut self) {
        let _ = self.requests.try_send(Request::Shutdown);
    }
}

fn worker_loop(backend: Backend, receiver: Receiver<Request>) {
    let mut streams: HashMap<u64, ActiveStream> = HashMap::new();
    while let Ok(request) = receiver.recv() {
        match request {
            Request::Begin { id, prefill, reply } => {
                let stream = backend.begin(prefill);
                streams.insert(id, stream);
                let _ = reply.send(Ok(()));
            }
            Request::Push { id, samples } => {
                if let Some(stream) = streams.get_mut(&id) {
                    backend.push(stream, &samples);
                }
            }
            Request::Finish { id, reply } => {
                let result = match streams.remove(&id) {
                    Some(stream) => backend.finish(stream),
                    None => Err("unknown STT stream".to_owned()),
                };
                let _ = reply.send(result);
            }
            Request::Shutdown => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utterance_cap_is_positive() {
        // Compile-time bound: a zero cap would make every utterance empty.
        const _: () = assert!(MAX_UTTERANCE_SAMPLES > 0);
    }
}
