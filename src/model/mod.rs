mod gemini_live;
mod haru;
mod local;
mod local_models;
mod mock;
mod openai_realtime;
mod stt;
mod wav;

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::task::JoinHandle;

use crate::config::AppConfig;
use crate::error::AppError;
use crate::metrics::Metrics;
use crate::protocol::{AudioChunk, ProviderKind, SessionSpec, TranscriptRole};
use crate::service::ServiceContext;

pub use gemini_live::GeminiLiveAdapter;
pub(crate) use haru::{
    HaruRuntime, MAX_SESSION_SECONDS as HARU_MAX_SESSION_SECONDS, Q4_K_BYTES as HARU_Q4_K_BYTES,
};
pub use local::LocalAdapter;
pub use local_models::{LocalModelsAdapter, warmup_local_models};
pub use mock::MockAdapter;
pub use openai_realtime::OpenAiRealtimeAdapter;

/// Select Rustls' ring provider when dependency features do not provide a
/// unique process-wide default. An application-installed provider is preserved.
pub(crate) fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

#[derive(Debug)]
pub enum ProviderCommand {
    Audio(AudioChunk),
    SpeechStarted,
    Commit,
    /// Flush partially buffered input without ending the turn. Used when the
    /// client pauses speaking and the provider supports `audioStreamEnd`.
    FlushInput,
    Interrupt {
        generation: u64,
        response_id: Option<String>,
    },
    /// Ask the provider to create a response, optionally with greeting text.
    CreateResponse {
        instructions: Option<String>,
    },
    /// A typed user turn in voice mode.
    TextInput {
        text: String,
    },
    ToolResult {
        call_id: String,
        output: Value,
        is_error: bool,
    },
    Close,
}

#[derive(Debug)]
pub enum ModelEvent {
    Ready,
    SpeechStarted,
    SpeechStopped,
    Interrupted,
    ResponseStarted {
        response_id: String,
    },
    Audio {
        response_id: Option<String>,
        pcm: bytes::Bytes,
    },
    Transcript {
        response_id: Option<String>,
        role: TranscriptRole,
        text: String,
        final_chunk: bool,
    },
    ResponseDone {
        response_id: String,
        status: String,
    },
    ToolCall {
        call_id: String,
        name: String,
        arguments: Value,
    },
    StageLatency {
        stage: &'static str,
        microseconds: u64,
    },
    Error {
        code: String,
        message: String,
        /// Fatal errors tear down the session; non-fatal errors are surfaced to
        /// the client and the session continues (graceful degradation).
        fatal: bool,
    },
    /// Spoken audio could not be produced for an otherwise complete response.
    /// The client receives the full text instead of losing the turn.
    TextFallback {
        generation: u64,
        response_id: String,
        text: String,
    },
}

#[derive(Debug, thiserror::Error)]
#[error("{code}: {message}")]
pub struct ProviderError {
    pub code: String,
    pub message: String,
}

impl ProviderError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

impl From<ProviderError> for AppError {
    fn from(value: ProviderError) -> Self {
        Self::Provider(value.message)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendOutcome {
    Sent,
    /// The provider audio queue was full. The frame was dropped rather than
    /// killing the session; the session counts it as coalesced backpressure.
    Dropped,
}

struct TaskGuard {
    metrics: Arc<Metrics>,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.metrics.provider_task_finished();
    }
}

/// A bounded, asynchronous handle to a provider task. Audio flows through a
/// bounded best-effort lane; control traffic (cancellation, flush, close) flows
/// through an unbounded prioritized lane so it can never be blocked by a
/// backlog of microphone frames.
pub struct VoiceModelHandle {
    audio_commands: mpsc::Sender<ProviderCommand>,
    control_commands: mpsc::UnboundedSender<ProviderCommand>,
    events: mpsc::Receiver<ModelEvent>,
    task: Option<JoinHandle<()>>,
    _permit: Option<OwnedSemaphorePermit>,
    _task_guard: TaskGuard,
    queue_depth: Arc<AtomicI64>,
}

impl VoiceModelHandle {
    pub fn new(
        audio_commands: mpsc::Sender<ProviderCommand>,
        control_commands: mpsc::UnboundedSender<ProviderCommand>,
        events: mpsc::Receiver<ModelEvent>,
        task: JoinHandle<()>,
        permit: Option<OwnedSemaphorePermit>,
        metrics: Arc<Metrics>,
        queue_depth: Arc<AtomicI64>,
    ) -> Self {
        metrics.provider_task_started();
        Self {
            audio_commands,
            control_commands,
            events,
            task: Some(task),
            _permit: permit,
            _task_guard: TaskGuard { metrics },
            queue_depth,
        }
    }

    pub fn try_send_audio(&self, audio: AudioChunk) -> Result<SendOutcome, ProviderError> {
        match self.audio_commands.try_send(ProviderCommand::Audio(audio)) {
            Ok(()) => {
                self.queue_depth.fetch_add(1, Ordering::Relaxed);
                Ok(SendOutcome::Sent)
            }
            Err(mpsc::error::TrySendError::Full(_)) => Ok(SendOutcome::Dropped),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(ProviderError::new(
                "provider_closed",
                "provider task has closed",
            )),
        }
    }

    pub fn note_audio_dequeued(&self) {
        self.queue_depth.fetch_sub(1, Ordering::Relaxed);
    }

    fn send_control(&self, command: ProviderCommand) -> Result<(), ProviderError> {
        self.control_commands
            .send(command)
            .map_err(|_| ProviderError::new("provider_closed", "provider task has closed"))
    }

    pub fn speech_started(&self) -> Result<(), ProviderError> {
        self.send_control(ProviderCommand::SpeechStarted)
    }

    pub fn commit(&self) -> Result<(), ProviderError> {
        self.send_control(ProviderCommand::Commit)
    }

    pub fn flush_input(&self) -> Result<(), ProviderError> {
        self.send_control(ProviderCommand::FlushInput)
    }

    pub fn create_response(&self, instructions: Option<String>) -> Result<(), ProviderError> {
        self.send_control(ProviderCommand::CreateResponse { instructions })
    }

    pub fn text_input(&self, text: String) -> Result<(), ProviderError> {
        self.send_control(ProviderCommand::TextInput { text })
    }

    pub fn tool_result(
        &self,
        call_id: String,
        output: Value,
        is_error: bool,
    ) -> Result<(), ProviderError> {
        self.send_control(ProviderCommand::ToolResult {
            call_id,
            output,
            is_error,
        })
    }

    pub fn interrupt(
        &self,
        generation: u64,
        response_id: Option<String>,
    ) -> Result<(), ProviderError> {
        self.send_control(ProviderCommand::Interrupt {
            generation,
            response_id,
        })
    }

    pub async fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.recv().await
    }

    pub fn queue_depth(&self) -> i64 {
        self.queue_depth.load(Ordering::Relaxed)
    }

    /// Closes the provider and always reaps the task. On timeout the task is
    /// aborted. Native workers observe channel closure after the active
    /// inference call returns.
    pub async fn close(mut self) {
        self.events.close();
        let _ = self.control_commands.send(ProviderCommand::Close);
        drop(std::mem::replace(
            &mut self.audio_commands,
            mpsc::channel(1).0,
        ));
        let Some(mut task) = self.task.take() else {
            return;
        };
        if tokio::time::timeout(Duration::from_secs(5), &mut task)
            .await
            .is_err()
        {
            task.abort();
            let _ = tokio::time::timeout(Duration::from_secs(1), task).await;
        }
    }
}

impl Drop for VoiceModelHandle {
    fn drop(&mut self) {
        // A dropped handle must not leave the provider task detached.
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

pub struct ConnectedModel {
    pub handle: VoiceModelHandle,
    /// The provider and model that actually accepted the session. This differs
    /// from the requested spec when the fallback chain was used.
    pub provider: ProviderKind,
    pub model: String,
}

pub async fn connect(
    context: &ServiceContext,
    spec: &SessionSpec,
) -> Result<ConnectedModel, AppError> {
    let config = context.config.as_ref();
    config.validate_session(spec)?;
    let mut attempts = Vec::new();
    attempts.push((spec.provider, spec.model.clone()));
    for target in &config.resilience.fallback_chain {
        if target.provider == spec.provider && target.model == spec.model {
            continue;
        }
        if attempts
            .iter()
            .any(|(provider, model)| *provider == target.provider && *model == target.model)
        {
            continue;
        }
        attempts.push((target.provider, target.model.clone()));
    }

    let mut last_error = None;
    for (provider, model) in attempts {
        let mut attempt_spec = spec.clone();
        attempt_spec.provider = provider;
        attempt_spec.model = model;
        if provider != spec.provider
            && (config.validate_session(&attempt_spec).is_err()
                || crate::capabilities::negotiate(config, &attempt_spec).is_err())
        {
            // Fallbacks must be compatible with the negotiated audio format,
            // server allowlists and the session's capability requirements. A
            // target that would silently lose tools, text input or VAD
            // ownership is skipped rather than downgraded.
            continue;
        }
        let key = crate::resilience::ProviderHealth::key(provider.as_str(), &attempt_spec.model);
        if !context.health.allow(&key) {
            last_error = Some(AppError::Unavailable(format!(
                "provider circuit is open for {key}"
            )));
            continue;
        }
        if !context.health.begin_probe(&key) {
            last_error = Some(AppError::Unavailable(format!(
                "provider circuit is probing {key}"
            )));
            continue;
        }
        let permit = match context.provider_limits.try_acquire(&key) {
            Ok(permit) => permit,
            Err(error) => {
                last_error = Some(error);
                continue;
            }
        };
        let started = Instant::now();
        let result = connect_once(context, &attempt_spec, permit).await;
        let elapsed = started.elapsed().as_micros() as u64;
        match result {
            Ok(handle) => {
                context.health.record_success(&key);
                context
                    .metrics
                    .provider_connect(provider.as_str(), true, elapsed);
                context.metrics.set_queue_depth(
                    provider.as_str(),
                    "audio_input",
                    handle.queue_depth(),
                );
                tracing::info!(
                    provider = provider.as_str(),
                    model = %attempt_spec.model,
                    elapsed_ms = elapsed / 1000,
                    "voice provider connected"
                );
                return Ok(ConnectedModel {
                    handle,
                    provider,
                    model: attempt_spec.model,
                });
            }
            Err(error) => {
                context.health.record_failure(&key, &error.to_string());
                context
                    .metrics
                    .provider_connect(provider.as_str(), false, elapsed);
                tracing::warn!(
                    provider = provider.as_str(),
                    model = %attempt_spec.model,
                    error = %error,
                    "voice provider connection failed"
                );
                last_error = Some(error);
            }
        }
    }
    Err(last_error.unwrap_or_else(|| {
        AppError::Unavailable("no compatible voice provider is available".to_owned())
    }))
}

async fn connect_once(
    context: &ServiceContext,
    spec: &SessionSpec,
    permit: OwnedSemaphorePermit,
) -> Result<VoiceModelHandle, AppError> {
    let config = context.config.as_ref();
    match spec.provider {
        ProviderKind::OpenAIRealtime => {
            OpenAiRealtimeAdapter::connect(config, spec, permit, context.metrics.clone()).await
        }
        ProviderKind::GeminiLive => {
            GeminiLiveAdapter::connect(config, spec, permit, context.metrics.clone()).await
        }
        ProviderKind::Haru => {
            context
                .haru
                .connect(config, spec, permit, context.metrics.clone())
                .await
        }
        ProviderKind::LocalModels => {
            LocalModelsAdapter::connect(config, spec, permit, context.metrics.clone()).await
        }
        ProviderKind::Local => {
            LocalAdapter::connect(config, spec, permit, context.metrics.clone()).await
        }
        ProviderKind::Mock => Ok(MockAdapter::connect(
            config,
            spec,
            permit,
            context.metrics.clone(),
        )),
    }
}

/// Shared helper used by adapters to build the bounded audio lane, prioritized
/// control lane, event channel and queue-depth gauge.
pub(crate) struct ProviderChannels {
    pub audio_tx: mpsc::Sender<ProviderCommand>,
    pub audio_rx: mpsc::Receiver<ProviderCommand>,
    pub control_tx: mpsc::UnboundedSender<ProviderCommand>,
    pub control_rx: mpsc::UnboundedReceiver<ProviderCommand>,
    pub event_tx: mpsc::Sender<ModelEvent>,
    pub event_rx: mpsc::Receiver<ModelEvent>,
    pub queue_depth: Arc<AtomicI64>,
}

pub(crate) fn provider_channels(config: &AppConfig) -> ProviderChannels {
    let (audio_tx, audio_rx) = mpsc::channel(config.limits.provider_command_capacity);
    let (control_tx, control_rx) = mpsc::unbounded_channel();
    let (event_tx, event_rx) = mpsc::channel(config.limits.provider_event_capacity);
    ProviderChannels {
        audio_tx,
        audio_rx,
        control_tx,
        control_rx,
        event_tx,
        event_rx,
        queue_depth: Arc::new(AtomicI64::new(0)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::time::Duration;

    #[test]
    fn rustls_provider_is_selected() {
        install_crypto_provider();
        assert!(rustls::crypto::CryptoProvider::get_default().is_some());
    }

    #[tokio::test]
    async fn interrupt_bypasses_a_full_audio_queue() {
        let metrics = Arc::new(Metrics::default());
        let (audio_tx, mut audio_rx) = mpsc::channel(1);
        let (control_tx, mut control_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let command = control_rx.recv().await.expect("control command");
            assert!(matches!(
                command,
                ProviderCommand::Interrupt { generation: 7, .. }
            ));
            event_tx.send(ModelEvent::Ready).await.expect("event");
            let _ = audio_rx.recv().await;
        });
        let mut handle = VoiceModelHandle::new(
            audio_tx,
            control_tx,
            event_rx,
            task,
            None,
            metrics,
            Arc::new(AtomicI64::new(0)),
        );
        let audio = || AudioChunk::new(1, 1, 0, Bytes::from_static(&[0, 0]));

        assert_eq!(handle.try_send_audio(audio()).unwrap(), SendOutcome::Sent);
        assert_eq!(
            handle.try_send_audio(audio()).unwrap(),
            SendOutcome::Dropped
        );
        tokio::time::timeout(Duration::from_millis(100), async {
            handle.interrupt(7, Some("resp".to_owned())).unwrap();
        })
        .await
        .expect("interrupt must not wait for audio capacity");
        assert!(matches!(
            tokio::time::timeout(Duration::from_millis(100), handle.next_event())
                .await
                .expect("provider task must remain responsive")
                .expect("provider event"),
            ModelEvent::Ready
        ));
        handle.close().await;
    }
}
