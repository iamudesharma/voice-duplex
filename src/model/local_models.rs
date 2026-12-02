use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use futures_util::StreamExt;
use reqwest::multipart::Form;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::task::JoinHandle;

use crate::config::{AppConfig, LimitsConfig, LocalModelsConfig};
use crate::error::AppError;
use crate::metrics::Metrics;
use crate::model::stt::SttEngine;
use crate::model::wav::WavStreamParser;
use crate::model::{ModelEvent, ProviderCommand, VoiceModelHandle, provider_channels};
use crate::protocol::{SessionSpec, TranscriptRole, TurnDetection};
use crate::textnorm::normalize_spoken_text;

const START_RMS: f32 = 350.0;
const SILENCE_RMS: f32 = 250.0;
const PRE_ROLL_SAMPLES: usize = 4_800; // 300 ms at 16 kHz.
const MAX_UTTERANCE_SAMPLES: usize = 240_000; // 15 seconds.
const OUTPUT_FRAME_BYTES: usize = 960; // 20 ms of 24 kHz mono PCM16.

pub struct LocalModelsAdapter;

#[derive(Debug, Clone, Serialize)]
struct ChatMessage {
    role: String,
    content: String,
}

struct ActiveResponseTask {
    task: JoinHandle<()>,
}

impl ActiveResponseTask {
    fn abort(self) {
        self.task.abort();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VadEvent {
    Started,
    Stopped,
}

struct EnergyVad {
    manual: bool,
    active: bool,
    pre_roll: Vec<f32>,
    utterance: Vec<f32>,
    silence_samples: usize,
    silence_limit: usize,
}

impl EnergyVad {
    fn new(turn_detection: TurnDetection, silence_ms: u64) -> Self {
        Self {
            manual: turn_detection == TurnDetection::ClientVad,
            active: false,
            pre_roll: Vec::with_capacity(PRE_ROLL_SAMPLES),
            utterance: Vec::new(),
            silence_samples: 0,
            silence_limit: (silence_ms.max(1) as usize).saturating_mul(16),
        }
    }

    fn push(&mut self, samples: &[f32]) -> Option<VadEvent> {
        if self.manual {
            if self.active {
                let remaining = MAX_UTTERANCE_SAMPLES.saturating_sub(self.utterance.len());
                let accepted = remaining.min(samples.len());
                self.utterance.extend_from_slice(&samples[..accepted]);
            }
            return None;
        }

        if !self.active {
            self.pre_roll.extend_from_slice(samples);
            if self.pre_roll.len() > PRE_ROLL_SAMPLES {
                let overflow = self.pre_roll.len() - PRE_ROLL_SAMPLES;
                self.pre_roll.drain(..overflow);
            }
            if rms(samples) >= START_RMS {
                self.active = true;
                self.silence_samples = 0;
                self.utterance.clear();
                // `pre_roll` already contains the trigger frame. Previously the
                // trigger frame was appended here a second time, duplicating
                // 20 ms of audio in every utterance.
                self.utterance.extend_from_slice(&self.pre_roll);
                self.pre_roll.clear();
                return Some(VadEvent::Started);
            }
            return None;
        }

        self.utterance.extend_from_slice(samples);
        if rms(samples) < SILENCE_RMS {
            self.silence_samples = self.silence_samples.saturating_add(samples.len());
        } else {
            self.silence_samples = 0;
        }

        if self.silence_samples >= self.silence_limit
            || self.utterance.len() >= MAX_UTTERANCE_SAMPLES
        {
            self.active = false;
            self.silence_samples = 0;
            self.utterance.truncate(MAX_UTTERANCE_SAMPLES);
            return Some(VadEvent::Stopped);
        }
        None
    }

    fn begin_manual(&mut self) {
        self.active = true;
        self.silence_samples = 0;
        self.utterance.clear();
        self.utterance.extend_from_slice(&self.pre_roll);
        self.pre_roll.clear();
    }

    #[allow(dead_code)]
    fn finish_manual(&mut self) -> Option<Vec<f32>> {
        if !self.active {
            return None;
        }
        self.active = false;
        self.silence_samples = 0;
        Some(std::mem::take(&mut self.utterance))
    }
}

impl LocalModelsAdapter {
    pub async fn connect(
        config: &AppConfig,
        spec: &SessionSpec,
        permit: OwnedSemaphorePermit,
        metrics: Arc<Metrics>,
    ) -> Result<VoiceModelHandle, AppError> {
        let settings_for_load = config.local_models.clone();
        let engine = tokio::task::spawn_blocking(move || SttEngine::global(&settings_for_load))
            .await
            .map_err(|error| {
                AppError::Provider(format!("STT worker failed to start: {error}"))
            })??;
        let client = reqwest::Client::builder()
            .user_agent("voice-duplex/0.2")
            .build()
            .map_err(|err| AppError::Provider(format!("cannot create local HTTP client: {err}")))?;
        let channels = provider_channels(config);
        let queue_depth = channels.queue_depth.clone();
        let limits = config.limits.clone();
        let settings = config.local_models.clone();
        let task_spec = spec.clone();
        let task = tokio::spawn(async move {
            run_provider(
                engine,
                client,
                settings,
                limits,
                task_spec,
                channels.audio_rx,
                channels.control_rx,
                channels.event_tx,
                queue_depth,
            )
            .await;
        });

        Ok(VoiceModelHandle::new(
            channels.audio_tx,
            channels.control_tx,
            channels.event_rx,
            task,
            Some(permit),
            metrics,
            channels.queue_depth,
        ))
    }
}

/// Loads the local recognizer off the async runtime. Safe to call during
/// startup warmup; subsequent calls reuse the already-loaded engine.
pub async fn warmup_local_models(config: &AppConfig) -> Result<(), AppError> {
    let settings = config.local_models.clone();
    tokio::task::spawn_blocking(move || SttEngine::global(&settings))
        .await
        .map_err(|error| AppError::Provider(format!("STT warmup failed: {error}")))??;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_provider(
    engine: Arc<SttEngine>,
    client: reqwest::Client,
    settings: LocalModelsConfig,
    limits: LimitsConfig,
    spec: SessionSpec,
    mut audio_commands: mpsc::Receiver<ProviderCommand>,
    mut control_commands: mpsc::UnboundedReceiver<ProviderCommand>,
    events: mpsc::Sender<ModelEvent>,
    queue_depth: Arc<AtomicI64>,
) {
    if events.send(ModelEvent::Ready).await.is_err() {
        return;
    }

    let mut vad = EnergyVad::new(spec.turn_detection, settings.vad_silence_ms);
    let mut stream_id: Option<u64> = None;
    let mut active_response: Option<ActiveResponseTask> = None;
    let mut response_counter = 0u64;
    let history = Arc::new(Mutex::new(Vec::<ChatMessage>::new()));
    let mut response_started_at: Option<Instant> = None;

    loop {
        tokio::select! {
            biased;
            control = control_commands.recv() => {
                let Some(command) = control else {
                    break;
                };
                match command {
                    ProviderCommand::Audio(_) => continue,
                    ProviderCommand::SpeechStarted => {
                        if spec.turn_detection != TurnDetection::ClientVad {
                            continue;
                        }
                        vad.begin_manual();
                        match engine.begin(vad.utterance.clone()).await {
                            Ok(id) => stream_id = Some(id),
                            Err(error) => {
                                let _ = send_event(&events, ModelEvent::Error {
                                    code: "local_stt".to_owned(),
                                    message: error,
                                    fatal: false,
                                }).await;
                            }
                        }
                        response_started_at = Some(Instant::now());
                    }
                    ProviderCommand::Commit => {
                        if spec.turn_detection != TurnDetection::ClientVad || !vad.active {
                            continue;
                        }
                        if let Some(id) = stream_id.take() {
                            let started = response_started_at.take().unwrap_or_else(Instant::now);
                            match engine.finish(id).await {
                                Ok(text) => {
                                    let elapsed = started.elapsed().as_micros() as u64;
                                    let _ = send_event(&events, ModelEvent::StageLatency {
                                        stage: "stt",
                                        microseconds: elapsed,
                                    }).await;
                                    if let Err(error) = start_response(
                                        Some(text),
                                        &client,
                                        &settings,
                                        &limits,
                                        &spec,
                                        &history,
                                        &events,
                                        &mut active_response,
                                        &mut response_counter,
                                    ).await {
                                        let _ = send_event(&events, ModelEvent::Error {
                                            code: "local_pipeline".to_owned(),
                                            message: error,
                                            fatal: false,
                                        }).await;
                                    }
                                }
                                Err(error) => {
                                    let _ = send_event(&events, ModelEvent::Error {
                                        code: "local_stt".to_owned(),
                                        message: error,
                                        fatal: false,
                                    }).await;
                                }
                            }
                        }
                    }
                    ProviderCommand::FlushInput => {
                        // BEGIN/END manual activity is already explicit for
                        // ClientVad; server VAD endpoints on silence.
                    }
                    ProviderCommand::Interrupt { .. } => {
                        if let Some(active) = active_response.take() {
                            active.abort();
                        }
                    }
                    ProviderCommand::CreateResponse { instructions } => {
                        if let Err(error) = start_response(
                            None,
                            &client,
                            &settings,
                            &limits,
                            &spec,
                            &history,
                            &events,
                            &mut active_response,
                            &mut response_counter,
                        ).await {
                            let _ = send_event(&events, ModelEvent::Error {
                                code: "local_pipeline".to_owned(),
                                message: error,
                                fatal: false,
                            }).await;
                            continue;
                        }
                        let _ = instructions;
                    }
                    ProviderCommand::TextInput { text } => {
                        if let Err(error) = start_response(
                            Some(text),
                            &client,
                            &settings,
                            &limits,
                            &spec,
                            &history,
                            &events,
                            &mut active_response,
                            &mut response_counter,
                        ).await {
                            let _ = send_event(&events, ModelEvent::Error {
                                code: "local_pipeline".to_owned(),
                                message: error,
                                fatal: false,
                            }).await;
                            continue;
                        }
                    }
                    ProviderCommand::ToolResult { .. } => {}
                    ProviderCommand::Close => break,
                }
            }
            audio = audio_commands.recv() => {
                let Some(ProviderCommand::Audio(audio)) = audio else {
                    break;
                };
                queue_depth.fetch_sub(1, Ordering::Relaxed);
                let samples = pcm_to_f32(&audio.pcm);
                match vad.push(&samples) {
                    Some(VadEvent::Started) => {
                        if let Some(active) = active_response.take() {
                            active.abort();
                        }
                        response_started_at = Some(Instant::now());
                        match engine.begin(vad.utterance.clone()).await {
                            Ok(id) => stream_id = Some(id),
                            Err(error) => {
                                stream_id = None;
                                let _ = send_event(&events, ModelEvent::Error {
                                    code: "local_stt".to_owned(),
                                    message: error,
                                    fatal: false,
                                }).await;
                            }
                        }
                        if events.send(ModelEvent::SpeechStarted).await.is_err() {
                            break;
                        }
                    }
                    Some(VadEvent::Stopped) => {
                        // The stopping frame is part of the utterance and has
                        // not been pushed to the streaming recognizer yet.
                        if let Some(id) = stream_id {
                            engine.push(id, samples);
                        }
                        if events.send(ModelEvent::SpeechStopped).await.is_err() {
                            break;
                        }
                        if let Some(id) = stream_id.take() {
                            let started = response_started_at.take().unwrap_or_else(Instant::now);
                            match engine.finish(id).await {
                                Ok(text) => {
                                    let elapsed = started.elapsed().as_micros() as u64;
                                    let _ = send_event(&events, ModelEvent::StageLatency {
                                        stage: "stt",
                                        microseconds: elapsed,
                                    }).await;
                                    if let Err(error) = start_response(
                                        Some(text),
                                        &client,
                                        &settings,
                                        &limits,
                                        &spec,
                                        &history,
                                        &events,
                                        &mut active_response,
                                        &mut response_counter,
                                    ).await {
                                        let _ = send_event(&events, ModelEvent::Error {
                                            code: "local_pipeline".to_owned(),
                                            message: error,
                                            fatal: false,
                                        }).await;
                                    }
                                }
                                Err(error) => {
                                    let _ = send_event(&events, ModelEvent::Error {
                                        code: "local_stt".to_owned(),
                                        message: error,
                                        fatal: false,
                                    }).await;
                                }
                            }
                        }
                    }
                    None => {
                        if let Some(id) = stream_id {
                            if !engine.push(id, samples) {
                                let _ = send_event(&events, ModelEvent::Error {
                                    code: "local_stt_backpressure".to_owned(),
                                    message: "STT inference queue is full; audio frame dropped".to_owned(),
                                    fatal: false,
                                }).await;
                            }
                        }
                    }
                }
            }
        }
    }

    if let Some(active) = active_response.take() {
        active.abort();
    }
}

#[allow(clippy::too_many_arguments)]
async fn start_response(
    transcript: Option<String>,
    client: &reqwest::Client,
    settings: &LocalModelsConfig,
    limits: &LimitsConfig,
    spec: &SessionSpec,
    history: &Arc<Mutex<Vec<ChatMessage>>>,
    events: &mpsc::Sender<ModelEvent>,
    active_response: &mut Option<ActiveResponseTask>,
    response_counter: &mut u64,
) -> Result<(), String> {
    let transcript = transcript
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    if let Some(transcript) = &transcript {
        send_event(
            events,
            ModelEvent::Transcript {
                response_id: None,
                role: TranscriptRole::User,
                text: transcript.clone(),
                final_chunk: true,
            },
        )
        .await?;
        let mut history = history
            .lock()
            .map_err(|_| "history lock poisoned".to_owned())?;
        history.push(ChatMessage {
            role: "user".to_owned(),
            content: transcript.clone(),
        });
        trim_history(&mut history, settings.max_history_turns);
    }

    if let Some(active) = active_response.take() {
        active.abort();
    }
    *response_counter = response_counter.wrapping_add(1).max(1);
    let response_id = format!("local-response-{}", *response_counter);
    let task_client = client.clone();
    let task_settings = settings.clone();
    let task_limits = limits.clone();
    let task_spec = spec.clone();
    let task_history = history.clone();
    let task_events = events.clone();
    let task_response_id = response_id.clone();
    let greeting = if transcript.is_none() {
        spec.greeting.clone()
    } else {
        None
    };
    let task = tokio::spawn(async move {
        let result = generate_response(
            &task_client,
            &task_settings,
            &task_limits,
            &task_spec,
            &task_history,
            &task_events,
            &task_response_id,
            greeting,
        )
        .await;
        if let Err(error) = result {
            let _ = task_events
                .send(ModelEvent::Error {
                    code: "local_pipeline".to_owned(),
                    message: error,
                    fatal: false,
                })
                .await;
        }
    });
    *active_response = Some(ActiveResponseTask { task });
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn generate_response(
    client: &reqwest::Client,
    settings: &LocalModelsConfig,
    limits: &LimitsConfig,
    spec: &SessionSpec,
    history: &Arc<Mutex<Vec<ChatMessage>>>,
    events: &mpsc::Sender<ModelEvent>,
    response_id: &str,
    greeting: Option<String>,
) -> Result<(), String> {
    let mut messages = vec![ChatMessage {
        role: "system".to_owned(),
        content: effective_instructions(settings, spec),
    }];
    {
        let history = history
            .lock()
            .map_err(|_| "history lock poisoned".to_owned())?;
        messages.extend(history.iter().cloned());
    }
    if let Some(greeting) = &greeting {
        messages.push(ChatMessage {
            role: "user".to_owned(),
            content: format!("Begin the conversation by saying: {greeting}"),
        });
    }

    let started = Instant::now();
    let response = client
        .post(format!(
            "{}/chat/completions",
            settings.llm_base_url.trim_end_matches('/')
        ))
        .timeout(settings.llm_timeout)
        .json(&json!({
            "model": settings.llm_model,
            "messages": messages,
            "temperature": 0.4,
            "max_tokens": settings.llm_max_tokens,
            "stream": true
        }))
        .send()
        .await
        .map_err(|err| format!("local LLM request failed: {err}"))?;
    if !response.status().is_success() {
        return Err(format!(
            "local LLM returned HTTP {}",
            response.status().as_u16()
        ));
    }

    let mut stream = response.bytes_stream();
    let mut pending: Vec<u8> = Vec::new();
    let mut sentence = String::new();
    let mut full_text = String::new();
    let mut started_response = false;
    let mut audio_budget = limits.max_response_audio_bytes;
    let mut tts_failed = false;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| format!("local LLM stream failed: {err}"))?;
        pending.extend_from_slice(&chunk);
        while let Some(newline) = pending.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = pending.drain(..=newline).collect();
            let delta = match parse_sse_delta(&line) {
                Ok(Some(delta)) => delta,
                Ok(None) => continue,
                Err(error) => return Err(error),
            };
            if !started_response {
                started_response = true;
                let _ = send_event(
                    events,
                    ModelEvent::StageLatency {
                        stage: "llm",
                        microseconds: started.elapsed().as_micros() as u64,
                    },
                )
                .await;
                send_event(
                    events,
                    ModelEvent::ResponseStarted {
                        response_id: response_id.to_owned(),
                    },
                )
                .await?;
            }
            if full_text.len().saturating_add(delta.len()) > limits.max_response_text_bytes {
                return Err("local LLM response exceeded the text limit".to_owned());
            }
            full_text.push_str(&delta);
            sentence.push_str(&delta);
            send_event(
                events,
                ModelEvent::Transcript {
                    response_id: Some(response_id.to_owned()),
                    role: TranscriptRole::Assistant,
                    text: delta,
                    final_chunk: false,
                },
            )
            .await?;

            while let Some(ready) = take_sentence(&mut sentence) {
                let spoken = if settings.normalize_spoken_text {
                    normalize_spoken_text(&ready)
                } else {
                    ready
                };
                let tts_started = Instant::now();
                match synthesize_sentence(
                    client,
                    settings,
                    events,
                    response_id,
                    &spoken,
                    spec,
                    &mut audio_budget,
                )
                .await
                {
                    Ok(()) => {
                        let _ = send_event(
                            events,
                            ModelEvent::StageLatency {
                                stage: "tts",
                                microseconds: tts_started.elapsed().as_micros() as u64,
                            },
                        )
                        .await;
                    }
                    Err(error) => {
                        tts_failed = true;
                        let _ = send_event(
                            events,
                            ModelEvent::Error {
                                code: "local_tts".to_owned(),
                                message: error,
                                fatal: false,
                            },
                        )
                        .await;
                        break;
                    }
                }
            }
            if tts_failed {
                break;
            }
        }
    }

    if !tts_failed && !sentence.trim().is_empty() {
        let spoken = if settings.normalize_spoken_text {
            normalize_spoken_text(&sentence)
        } else {
            sentence.clone()
        };
        let tts_started = Instant::now();
        match synthesize_sentence(
            client,
            settings,
            events,
            response_id,
            &spoken,
            spec,
            &mut audio_budget,
        )
        .await
        {
            Ok(()) => {
                let _ = send_event(
                    events,
                    ModelEvent::StageLatency {
                        stage: "tts",
                        microseconds: tts_started.elapsed().as_micros() as u64,
                    },
                )
                .await;
            }
            Err(error) => {
                tts_failed = true;
                let _ = send_event(
                    events,
                    ModelEvent::Error {
                        code: "local_tts".to_owned(),
                        message: error,
                        fatal: false,
                    },
                )
                .await;
            }
        }
    }

    if !started_response || full_text.trim().is_empty() {
        return Err("local LLM returned an empty response".to_owned());
    }

    {
        let mut history = history
            .lock()
            .map_err(|_| "history lock poisoned".to_owned())?;
        history.push(ChatMessage {
            role: "assistant".to_owned(),
            content: full_text.clone(),
        });
        trim_history(&mut history, settings.max_history_turns);
    }

    if tts_failed {
        // Graceful text-only degradation: clients still receive the full text
        // and a terminal response event, so the conversation can continue.
        send_event(
            events,
            ModelEvent::TextFallback {
                generation: 0,
                response_id: response_id.to_owned(),
                text: full_text,
            },
        )
        .await?;
        send_event(
            events,
            ModelEvent::ResponseDone {
                response_id: response_id.to_owned(),
                status: "text_only".to_owned(),
            },
        )
        .await?;
    } else {
        send_event(
            events,
            ModelEvent::ResponseDone {
                response_id: response_id.to_owned(),
                status: "completed".to_owned(),
            },
        )
        .await?;
    }
    Ok(())
}

fn effective_instructions(settings: &LocalModelsConfig, spec: &SessionSpec) -> String {
    let mut instructions = spec
        .instructions
        .clone()
        .unwrap_or_else(|| settings.system_instruction.clone());
    if let Some(language) = &spec.language {
        instructions.push_str(&format!("\nRespond in the language tag {language}."));
    }
    instructions
}

fn parse_sse_delta(line: &[u8]) -> Result<Option<String>, String> {
    let line = std::str::from_utf8(line)
        .map_err(|error| format!("invalid UTF-8 in LLM stream: {error}"))?
        .trim();
    let line = line.strip_prefix("data:").unwrap_or(line).trim();
    if line.is_empty() || line == "[DONE]" {
        return Ok(None);
    }
    let value: Value = serde_json::from_str(line)
        .map_err(|error| format!("invalid local LLM stream JSON: {error}"))?;
    if let Some(error) = value.get("error") {
        return Err(format!("local LLM error: {error}"));
    }
    let delta = value
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .and_then(|choice| choice.get("delta"))
        .and_then(|delta| delta.get("content"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Ok(if delta.is_empty() { None } else { Some(delta) })
}

#[allow(clippy::too_many_arguments)]
async fn synthesize_sentence(
    client: &reqwest::Client,
    settings: &LocalModelsConfig,
    events: &mpsc::Sender<ModelEvent>,
    response_id: &str,
    text: &str,
    spec: &SessionSpec,
    audio_budget: &mut usize,
) -> Result<(), String> {
    let text = text.trim();
    if text.is_empty() {
        return Ok(());
    }
    let voice = spec
        .voice
        .clone()
        .unwrap_or_else(|| settings.tts_voice.clone());
    let request = client
        .post(format!(
            "{}/tts",
            settings.tts_base_url.trim_end_matches('/')
        ))
        .timeout(settings.tts_timeout);
    let response = match settings.tts_provider.as_str() {
        "pocket" => request
            .multipart(Form::new().text("text", text.to_owned()))
            .send(),
        "kitten" => request
            .form(&[
                ("text", text.to_owned()),
                ("voice", voice),
                ("speed", settings.tts_speed.to_string()),
            ])
            .send(),
        _ => return Err("unsupported local TTS provider".to_owned()),
    }
    .await
    .map_err(|err| format!("local TTS request failed: {err}"))?;
    if !response.status().is_success() {
        return Err(format!(
            "local TTS returned HTTP {}",
            response.status().as_u16()
        ));
    }

    let mut stream = response.bytes_stream();
    let mut parser = WavStreamParser::new(settings.output_sample_rate, *audio_budget);
    let mut pcm_pending: Vec<u8> = Vec::with_capacity(OUTPUT_FRAME_BYTES);
    let mut emitted = 0usize;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| format!("local TTS stream failed: {err}"))?;
        let pcm = parser.push(&chunk)?;
        emitted = emitted.saturating_add(pcm.len());
        emit_pcm(events, response_id, &pcm, &mut pcm_pending).await?;
    }
    if !pcm_pending.is_empty() {
        if pcm_pending.len() % 2 != 0 {
            return Err("local TTS returned an incomplete PCM16 sample".to_owned());
        }
        send_event(
            events,
            ModelEvent::Audio {
                response_id: Some(response_id.to_owned()),
                pcm: Bytes::from(std::mem::take(&mut pcm_pending)),
            },
        )
        .await?;
    }
    if emitted == 0 {
        return Err("local TTS returned no audio".to_owned());
    }
    *audio_budget = (*audio_budget).saturating_sub(emitted);
    Ok(())
}

async fn emit_pcm(
    events: &mpsc::Sender<ModelEvent>,
    response_id: &str,
    bytes: &[u8],
    pending: &mut Vec<u8>,
) -> Result<(), String> {
    pending.extend_from_slice(bytes);
    while pending.len() >= OUTPUT_FRAME_BYTES {
        let frame: Vec<u8> = pending.drain(..OUTPUT_FRAME_BYTES).collect();
        send_event(
            events,
            ModelEvent::Audio {
                response_id: Some(response_id.to_owned()),
                pcm: Bytes::from(frame),
            },
        )
        .await?;
    }
    Ok(())
}

fn pcm_to_f32(pcm: &[u8]) -> Vec<f32> {
    pcm.chunks_exact(2)
        .map(|sample| f32::from(i16::from_le_bytes([sample[0], sample[1]])) / 32_768.0)
        .collect()
}

fn rms(samples: &[f32]) -> f32 {
    if samples.is_empty() {
        return 0.0;
    }
    let sum_squares: f32 = samples.iter().map(|sample| sample * sample).sum();
    (sum_squares / samples.len() as f32).sqrt() * 32_768.0
}

fn take_sentence(buffer: &mut String) -> Option<String> {
    if buffer.len() < 16 {
        return None;
    }

    let mut clause_boundary = None;
    let mut word_count = 0usize;
    let mut punctuation_boundary = None;
    for (index, character) in buffer.char_indices() {
        if character.is_whitespace() {
            word_count += 1;
            if word_count == 4 {
                clause_boundary = Some(index + character.len_utf8());
            }
        }
        if index >= 8 && matches!(character, '.' | '!' | '?' | '\n') {
            punctuation_boundary = Some(index + character.len_utf8());
            break;
        }
    }

    let boundary = match (punctuation_boundary, clause_boundary) {
        (Some(punctuation), Some(clause)) => Some(punctuation.min(clause)),
        (Some(boundary), None) | (None, Some(boundary)) => Some(boundary),
        (None, None) => None,
    }?;
    let sentence = buffer[..boundary].trim().to_owned();
    buffer.drain(..boundary);
    let remainder = buffer.trim_start().to_owned();
    *buffer = remainder;
    if sentence.is_empty() {
        None
    } else {
        Some(sentence)
    }
}

fn trim_history(history: &mut Vec<ChatMessage>, max_turns: usize) {
    let max_messages = max_turns.saturating_mul(2);
    if history.len() > max_messages {
        history.drain(..history.len() - max_messages);
    }
}

async fn send_event(events: &mpsc::Sender<ModelEvent>, event: ModelEvent) -> Result<(), String> {
    events
        .send(event)
        .await
        .map_err(|_| "session closed while sending local model output".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pcm_conversion_and_rms_are_correct() {
        let pcm = [0u8, 0, 0, 64, 0, 128];
        let samples = pcm_to_f32(&pcm);
        assert_eq!(samples[0], 0.0);
        assert!((samples[1] - 0.5).abs() < 0.0001);
        assert!((samples[2] + 1.0).abs() < 0.0001);
        assert!(rms(&samples) > 10_000.0);
    }

    #[test]
    fn energy_vad_detects_speech_and_silence_without_duplicating_trigger() {
        let mut vad = EnergyVad::new(TurnDetection::ServerVad, 500);
        let speech = vec![0.5f32; 320];
        let silence = vec![0.0f32; 8_000];
        assert_eq!(vad.push(&speech), Some(VadEvent::Started));
        // Only the frames actually observed so far are buffered; the 300 ms
        // pre-roll is a bound, not synthetic silence.
        assert_eq!(vad.utterance.len(), speech.len());
        assert_eq!(vad.push(&silence), Some(VadEvent::Stopped));
        assert!(!vad.utterance.is_empty());
    }

    #[test]
    fn manual_vad_buffers_are_bounded() {
        let mut vad = EnergyVad::new(TurnDetection::ClientVad, 500);
        vad.begin_manual();
        vad.push(&vec![0.5; MAX_UTTERANCE_SAMPLES + 320]);
        assert_eq!(vad.utterance.len(), MAX_UTTERANCE_SAMPLES);
        assert!(vad.finish_manual().is_some());
    }

    #[test]
    fn sentence_buffer_waits_for_a_minimum_phrase() {
        let mut buffer = "Hello there. How are you?".to_owned();
        assert_eq!(take_sentence(&mut buffer).as_deref(), Some("Hello there."));
        assert_eq!(buffer, "How are you?");
    }

    #[test]
    fn short_clause_flushes_after_four_words() {
        let mut buffer = "This is a short spoken reply without punctuation yet".to_owned();
        assert_eq!(
            take_sentence(&mut buffer).as_deref(),
            Some("This is a short")
        );
        assert_eq!(buffer, "spoken reply without punctuation yet");
    }

    #[test]
    fn sse_parser_handles_utf8_split_across_lines() {
        let delta = parse_sse_delta(
            "data: {\"choices\":[{\"delta\":{\"content\":\"héllo\"}}]}\n".as_bytes(),
        )
        .unwrap();
        assert_eq!(delta.as_deref(), Some("héllo"));
    }
}
