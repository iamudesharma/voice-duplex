use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use secrecy::ExposeSecret;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::time::{MissedTickBehavior, interval, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use url::Url;

use crate::config::{AppConfig, LimitsConfig, OpenAiConfig};
use crate::error::AppError;
use crate::metrics::Metrics;
use crate::model::{
    ModelEvent, ProviderCommand, VoiceModelHandle, install_crypto_provider, provider_channels,
};
use crate::protocol::{SessionSpec, TranscriptRole, TurnDetection};

pub struct OpenAiRealtimeAdapter;

impl OpenAiRealtimeAdapter {
    pub async fn connect(
        config: &AppConfig,
        spec: &SessionSpec,
        permit: OwnedSemaphorePermit,
        metrics: Arc<Metrics>,
    ) -> Result<VoiceModelHandle, AppError> {
        install_crypto_provider();
        let settings = &config.openai;
        let api_key = settings.api_key.as_ref().ok_or_else(|| {
            AppError::Unavailable("OpenAI credentials are not configured".to_owned())
        })?;

        let mut url = Url::parse(&settings.base_url)
            .map_err(|err| AppError::BadRequest(format!("invalid OpenAI URL: {err}")))?;
        url.query_pairs_mut().append_pair("model", &spec.model);

        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|err| AppError::Provider(format!("cannot build OpenAI request: {err}")))?;
        let authorization = format!("Bearer {}", api_key.expose_secret())
            .parse()
            .map_err(|_| AppError::Provider("invalid OpenAI API key header".to_owned()))?;
        request.headers_mut().insert("authorization", authorization);
        if settings.send_beta_header {
            // Only for explicitly configured legacy-compatible gateways. GA
            // Realtime does not require or expect this header.
            request.headers_mut().insert(
                "openai-beta",
                "realtime=v1"
                    .parse()
                    .map_err(|_| AppError::Provider("invalid OpenAI beta header".to_owned()))?,
            );
        }

        let (socket, _) = timeout(
            config.limits.provider_connect_timeout,
            tokio_tungstenite::connect_async(request),
        )
        .await
        .map_err(|_| AppError::Provider("OpenAI connection timed out".to_owned()))?
        .map_err(|err| AppError::Provider(format!("OpenAI connection failed: {err}")))?;

        let (socket_sink, stream) = socket.split();
        let session_update = build_session_update(settings, spec, config);
        let mut sink = socket_sink;
        send_json(
            &mut sink,
            &session_update,
            config.limits.provider_write_timeout,
        )
        .await
        .map_err(|error| AppError::Provider(format!("OpenAI session update failed: {error}")))?;

        let channels = provider_channels(config);
        let queue_depth = channels.queue_depth.clone();
        let limits = config.limits.clone();
        let settings = settings.clone();
        let task_spec = spec.clone();
        let task = tokio::spawn(async move {
            run_provider(
                sink,
                stream,
                channels.audio_rx,
                channels.control_rx,
                channels.event_tx,
                limits,
                settings,
                task_spec,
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

fn build_session_update(config: &OpenAiConfig, spec: &SessionSpec, app: &AppConfig) -> Value {
    let voice = spec.voice.clone().unwrap_or_else(|| config.voice.clone());
    let mut instructions = spec
        .instructions
        .clone()
        .unwrap_or_else(|| "You are a helpful, concise voice assistant.".to_owned());
    if let Some(language) = &spec.language {
        instructions.push_str(&format!("\nRespond in the language tag {language}."));
    }
    let turn_detection = match spec.turn_detection {
        TurnDetection::ServerVad => json!({
            "type": "server_vad",
            "threshold": spec.vad.threshold,
            "prefix_padding_ms": spec.vad.prefix_padding_ms,
            "silence_duration_ms": spec.vad.silence_duration_ms,
            "create_response": true,
            "interrupt_response": spec.vad.interruption_sensitivity >= 0.5,
        }),
        TurnDetection::ClientVad | TurnDetection::Continuous => Value::Null,
    };
    let mut input = json!({
        "format": {"type": "audio/pcm", "rate": spec.audio.input_sample_rate},
        "turn_detection": turn_detection,
    });
    if config.enable_input_transcription {
        input["transcription"] = json!({"model": config.transcription_model});
    }
    if let Some(noise_reduction) = &config.noise_reduction {
        input["noise_reduction"] = json!({"type": noise_reduction});
    }
    let mut session = json!({
        "type": "realtime",
        "model": spec.model,
        "instructions": instructions,
        "output_modalities": if spec.text_only { json!(["text"]) } else { json!(["audio"]) },
        "audio": {
            "input": input,
            "output": {
                "format": {"type": "audio/pcm", "rate": spec.audio.output_sample_rate},
                "voice": voice,
            }
        }
    });
    let tools = filtered_tools(app, spec);
    if !tools.is_empty() {
        session["tools"] = Value::Array(tools);
        session["tool_choice"] = json!("auto");
    }
    json!({"type": "session.update", "session": session})
}

fn filtered_tools(config: &AppConfig, spec: &SessionSpec) -> Vec<Value> {
    if !spec.tools.enabled || !config.tools.enabled {
        return Vec::new();
    }
    config
        .tools
        .definitions
        .iter()
        .filter(|definition| {
            spec.tools
                .allowed
                .iter()
                .any(|name| name == &definition.name)
        })
        .map(|definition| {
            json!({
                "type": "function",
                "name": definition.name,
                "description": definition.description,
                "parameters": definition.parameters,
            })
        })
        .collect()
}

async fn send_json<S>(
    sink: &mut futures_util::stream::SplitSink<tokio_tungstenite::WebSocketStream<S>, Message>,
    value: &Value,
    write_timeout: Duration,
) -> Result<(), String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    timeout(
        write_timeout,
        sink.send(Message::Text(value.to_string().into())),
    )
    .await
    .map_err(|_| "provider write timed out".to_owned())?
    .map_err(|error| error.to_string())
}

#[derive(Default)]
struct ResponseBudget {
    text_bytes: HashMap<String, usize>,
    audio_bytes: HashMap<String, usize>,
    text_limited: HashMap<String, bool>,
    audio_limited: HashMap<String, bool>,
}

impl ResponseBudget {
    fn note_text(&mut self, response_id: &str, bytes: usize, max: usize) -> bool {
        let counter = self.text_bytes.entry(response_id.to_owned()).or_default();
        *counter = counter.saturating_add(bytes);
        if *counter > max {
            if !self.text_limited.contains_key(response_id) {
                self.text_limited.insert(response_id.to_owned(), true);
                return false;
            }
            return false;
        }
        true
    }

    fn note_audio(&mut self, response_id: &str, bytes: usize, max: usize) -> bool {
        let counter = self.audio_bytes.entry(response_id.to_owned()).or_default();
        *counter = counter.saturating_add(bytes);
        if *counter > max {
            if !self.audio_limited.contains_key(response_id) {
                self.audio_limited.insert(response_id.to_owned(), true);
                return false;
            }
            return false;
        }
        true
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_provider<S>(
    mut sink: futures_util::stream::SplitSink<tokio_tungstenite::WebSocketStream<S>, Message>,
    mut stream: futures_util::stream::SplitStream<tokio_tungstenite::WebSocketStream<S>>,
    mut audio_commands: mpsc::Receiver<ProviderCommand>,
    mut control_commands: mpsc::UnboundedReceiver<ProviderCommand>,
    events: mpsc::Sender<ModelEvent>,
    limits: LimitsConfig,
    _settings: OpenAiConfig,
    spec: SessionSpec,
    queue_depth: Arc<AtomicI64>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut heartbeat = interval(Duration::from_secs(20));
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_activity = Instant::now();
    let mut budget = ResponseBudget::default();
    let mut tool_calls_this_turn = 0usize;

    'provider: loop {
        tokio::select! {
            biased;
            control = control_commands.recv() => {
                let Some(command) = control else {
                    let _ = sink.send(Message::Close(None)).await;
                    break;
                };
                match command {
                    ProviderCommand::Audio(_) => continue,
                    ProviderCommand::SpeechStarted => {}
                    ProviderCommand::FlushInput => {
                        // OpenAI's server VAD owns pause detection. A manual
                        // commit here would create an empty turn, so keep this
                        // a no-op for server VAD and commit for client VAD.
                        if spec.turn_detection == TurnDetection::ClientVad
                            && send_json(&mut sink, &json!({"type": "input_audio_buffer.commit"}), limits.provider_write_timeout).await.is_err()
                        {
                            let _ = fail(&events, "provider_connection", "OpenAI socket write failed").await;
                            break 'provider;
                        }
                    }
                    ProviderCommand::Commit => {
                        if send_json(&mut sink, &json!({"type": "input_audio_buffer.commit"}), limits.provider_write_timeout).await.is_err() {
                            let _ = fail(&events, "provider_connection", "OpenAI socket write failed").await;
                            break 'provider;
                        }
                        tool_calls_this_turn = 0;
                        if send_json(&mut sink, &json!({"type": "response.create"}), limits.provider_write_timeout).await.is_err() {
                            let _ = fail(&events, "provider_connection", "OpenAI socket write failed").await;
                            break 'provider;
                        }
                    }
                    ProviderCommand::Interrupt { response_id, .. } => {
                        let message = match response_id {
                            Some(response_id) => json!({"type": "response.cancel", "response_id": response_id}),
                            None => json!({"type": "response.cancel"}),
                        };
                        if send_json(&mut sink, &message, limits.provider_write_timeout).await.is_err() {
                            break 'provider;
                        }
                    }
                    ProviderCommand::CreateResponse { instructions } => {
                        let message = match instructions {
                            Some(instructions) => json!({
                                "type": "response.create",
                                "response": {"instructions": instructions}
                            }),
                            None => json!({"type": "response.create"}),
                        };
                        if send_json(&mut sink, &message, limits.provider_write_timeout).await.is_err() {
                            break 'provider;
                        }
                    }
                    ProviderCommand::TextInput { text } => {
                        let item = json!({
                            "type": "conversation.item.create",
                            "item": {
                                "type": "message",
                                "role": "user",
                                "content": [{"type": "input_text", "text": text}]
                            }
                        });
                        if send_json(&mut sink, &item, limits.provider_write_timeout).await.is_err() {
                            break 'provider;
                        }
                        if send_json(&mut sink, &json!({"type": "response.create"}), limits.provider_write_timeout).await.is_err() {
                            break 'provider;
                        }
                    }
                    ProviderCommand::ToolResult { call_id, output, is_error } => {
                        let output = if is_error {
                            json!({"error": output}).to_string()
                        } else {
                            output.to_string()
                        };
                        let item = json!({
                            "type": "conversation.item.create",
                            "item": {
                                "type": "function_call_output",
                                "call_id": call_id,
                                "output": output
                            }
                        });
                        if send_json(&mut sink, &item, limits.provider_write_timeout).await.is_err() {
                            break 'provider;
                        }
                        if send_json(&mut sink, &json!({"type": "response.create"}), limits.provider_write_timeout).await.is_err() {
                            break 'provider;
                        }
                    }
                    ProviderCommand::Close => {
                        let _ = sink.send(Message::Close(None)).await;
                        let _ = sink.flush().await;
                        break;
                    }
                }
            }
            audio = audio_commands.recv() => {
                let Some(ProviderCommand::Audio(audio)) = audio else {
                    let _ = sink.send(Message::Close(None)).await;
                    break;
                };
                queue_depth.fetch_sub(1, Ordering::Relaxed);
                let message = json!({
                    "type": "input_audio_buffer.append",
                    "audio": STANDARD.encode(audio.pcm)
                });
                if send_json(&mut sink, &message, limits.provider_write_timeout).await.is_err() {
                    let _ = fail(&events, "provider_connection", "OpenAI socket write failed").await;
                    break 'provider;
                }
            }
            incoming = timeout(limits.provider_read_timeout, stream.next()) => {
                let incoming = match incoming {
                    Ok(incoming) => incoming,
                    Err(_) => {
                        let _ = fail(&events, "provider_read_timeout", "OpenAI stopped responding").await;
                        break 'provider;
                    }
                };
                let Some(incoming) = incoming else {
                    let _ = fail(&events, "provider_closed", "OpenAI closed the connection").await;
                    break;
                };
                last_activity = Instant::now();
                match incoming {
                    Ok(Message::Text(text)) => {
                        if text.len() > limits.max_text_frame_bytes {
                            let _ = events.send(ModelEvent::Error {
                                code: "provider_protocol".to_owned(),
                                message: "OpenAI event exceeded the configured text limit".to_owned(),
                                fatal: true,
                            }).await;
                            break 'provider;
                        }
                        let value: Value = match serde_json::from_str(&text) {
                            Ok(value) => value,
                            Err(err) => {
                                let _ = events.send(ModelEvent::Error {
                                    code: "provider_protocol".to_owned(),
                                    message: format!("Invalid OpenAI event JSON: {err}"),
                                    fatal: true,
                                }).await;
                                break 'provider;
                            }
                        };
                        let event_type = value.get("type").and_then(Value::as_str).unwrap_or("unknown");
                        tracing::debug!(provider = "openai", event_type, "provider event");
                        let mapped = map_openai_event(
                            &value,
                            &limits,
                            &mut budget,
                            &mut tool_calls_this_turn,
                        );
                        for event in mapped {
                            let fatal = matches!(&event, ModelEvent::Error { fatal: true, .. });
                            if events.send(event).await.is_err() {
                                return;
                            }
                            if fatal {
                                break 'provider;
                            }
                        }
                    }
                    Ok(Message::Ping(payload)) => {
                        if timeout(limits.provider_write_timeout, sink.send(Message::Pong(payload))).await.is_err() {
                            break;
                        }
                    }
                    Ok(Message::Pong(_)) | Ok(Message::Frame(_)) => {}
                    Ok(Message::Close(frame)) => {
                        let message = frame
                            .map(|frame| format!("OpenAI closed the connection with code {}", frame.code))
                            .unwrap_or_else(|| "OpenAI closed the connection".to_owned());
                        let _ = fail(&events, "provider_closed", &message).await;
                        break;
                    }
                    Ok(Message::Binary(_)) => {
                        let _ = events.send(ModelEvent::Error {
                            code: "provider_protocol".to_owned(),
                            message: "OpenAI sent an unexpected binary message".to_owned(),
                            fatal: true,
                        }).await;
                        break;
                    }
                    Err(err) => {
                        let _ = fail(&events, "provider_connection", &format!("OpenAI socket read failed: {err}")).await;
                        break;
                    }
                }
            }
            _ = heartbeat.tick() => {
                if last_activity.elapsed() > limits.provider_pong_timeout {
                    let _ = fail(&events, "provider_pong_timeout", "OpenAI did not answer heartbeats").await;
                    break;
                }
                if timeout(limits.provider_write_timeout, sink.send(Message::Ping(Bytes::new()))).await.is_err() {
                    break;
                }
            }
        }
    }
}

async fn fail(events: &mpsc::Sender<ModelEvent>, code: &str, message: &str) {
    let _ = events
        .send(ModelEvent::Error {
            code: code.to_owned(),
            message: message.to_owned(),
            fatal: true,
        })
        .await;
}

fn map_openai_event(
    value: &Value,
    limits: &LimitsConfig,
    budget: &mut ResponseBudget,
    tool_calls_this_turn: &mut usize,
) -> Vec<ModelEvent> {
    let mut events = Vec::new();
    let Some(event_type) = value.get("type").and_then(Value::as_str) else {
        return events;
    };
    match event_type {
        "session.created" | "session.updated" => events.push(ModelEvent::Ready),
        "input_audio_buffer.speech_started" => events.push(ModelEvent::SpeechStarted),
        "input_audio_buffer.speech_stopped" => events.push(ModelEvent::SpeechStopped),
        "response.created" => {
            if let Some(response_id) = value
                .get("response")
                .and_then(|value| value.get("id"))
                .and_then(Value::as_str)
            {
                events.push(ModelEvent::ResponseStarted {
                    response_id: response_id.to_owned(),
                });
            }
        }
        "response.output_audio.delta" | "response.audio.delta" => {
            let response_id = value
                .get("response_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let Some(encoded) = value.get("delta").and_then(Value::as_str) else {
                return events;
            };
            let Ok(pcm) = STANDARD.decode(encoded) else {
                events.push(protocol_error("OpenAI returned invalid base64 audio"));
                return events;
            };
            if pcm.is_empty() {
                return events;
            }
            if pcm.len() % 2 != 0 {
                events.push(protocol_error("OpenAI returned an incomplete PCM16 sample"));
                return events;
            }
            if pcm.len() > limits.max_upstream_audio_frame_bytes {
                events.push(protocol_error(
                    "OpenAI audio frame exceeded the configured limit",
                ));
                return events;
            }
            if let Some(response_id) = &response_id {
                if !budget.note_audio(response_id, pcm.len(), limits.max_response_audio_bytes) {
                    events.push(ModelEvent::Error {
                        code: "provider_response_limit".to_owned(),
                        message: "OpenAI response audio exceeded the configured limit".to_owned(),
                        fatal: false,
                    });
                    return events;
                }
            }
            events.push(ModelEvent::Audio {
                response_id,
                pcm: Bytes::from(pcm),
            });
        }
        "response.output_audio_transcript.delta"
        | "response.audio_transcript.delta"
        | "response.output_text.delta" => {
            let response_id = value
                .get("response_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let Some(text) = value.get("delta").and_then(Value::as_str) else {
                return events;
            };
            if text.is_empty() {
                return events;
            }
            if let Some(response_id) = &response_id {
                if !budget.note_text(response_id, text.len(), limits.max_response_text_bytes) {
                    events.push(ModelEvent::Error {
                        code: "provider_response_limit".to_owned(),
                        message: "OpenAI response text exceeded the configured limit".to_owned(),
                        fatal: false,
                    });
                    return events;
                }
            }
            events.push(ModelEvent::Transcript {
                response_id,
                role: TranscriptRole::Assistant,
                text: text.to_owned(),
                final_chunk: false,
            });
        }
        "response.output_audio_transcript.done" | "response.audio_transcript.done" => {
            let response_id = value
                .get("response_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            events.push(ModelEvent::Transcript {
                response_id,
                role: TranscriptRole::Assistant,
                text: String::new(),
                final_chunk: true,
            });
        }
        "conversation.item.input_audio_transcription.delta" => {
            let text = value
                .get("delta")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if !text.is_empty() {
                events.push(ModelEvent::Transcript {
                    response_id: None,
                    role: TranscriptRole::User,
                    text: text.to_owned(),
                    final_chunk: false,
                });
            }
        }
        "conversation.item.input_audio_transcription.completed" => {
            let text = value
                .get("transcript")
                .and_then(Value::as_str)
                .unwrap_or_default();
            events.push(ModelEvent::Transcript {
                response_id: None,
                role: TranscriptRole::User,
                text: text.to_owned(),
                final_chunk: true,
            });
        }
        "response.function_call_arguments.done" => {
            *tool_calls_this_turn = (*tool_calls_this_turn).saturating_add(1);
            if *tool_calls_this_turn > limits.max_tool_calls_per_turn {
                events.push(ModelEvent::Error {
                    code: "tool_call_limit".to_owned(),
                    message: "the model requested too many tool calls in one turn".to_owned(),
                    fatal: false,
                });
                return events;
            }
            let call_id = value
                .get("call_id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let name = value
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let arguments = value
                .get("arguments")
                .and_then(Value::as_str)
                .and_then(|arguments| serde_json::from_str(arguments).ok())
                .unwrap_or(Value::Null);
            if !call_id.is_empty() && !name.is_empty() {
                events.push(ModelEvent::ToolCall {
                    call_id: call_id.to_owned(),
                    name: name.to_owned(),
                    arguments,
                });
            }
        }
        "response.done" => {
            let Some(response) = value.get("response") else {
                return events;
            };
            let Some(response_id) = response.get("id").and_then(Value::as_str) else {
                return events;
            };
            let status = response
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("completed")
                .to_owned();
            events.push(ModelEvent::ResponseDone {
                response_id: response_id.to_owned(),
                status,
            });
        }
        "error" => {
            let Some(error) = value.get("error") else {
                return events;
            };
            let code = error
                .get("code")
                .and_then(Value::as_str)
                .unwrap_or("provider_error");
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("OpenAI returned an error");
            // A barge-in can race with response completion. Cancelling an
            // already-finished response is harmless.
            if message.to_ascii_lowercase().contains("no active response")
                || code == "response_cancel_not_active"
            {
                return events;
            }
            let fatal = matches!(
                code,
                "invalid_api_key"
                    | "rate_limit_exceeded"
                    | "insufficient_quota"
                    | "session_expired"
                    | "server_error"
            );
            events.push(ModelEvent::Error {
                code: code.to_owned(),
                message: message.to_owned(),
                fatal,
            });
        }
        _ => {}
    }
    events
}

fn protocol_error(message: &str) -> ModelEvent {
    ModelEvent::Error {
        code: "provider_protocol".to_owned(),
        message: message.to_owned(),
        fatal: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> LimitsConfig {
        LimitsConfig::default()
    }

    #[test]
    fn session_update_uses_ga_shape_and_removes_beta() {
        let config = crate::config::test_config();
        let spec = SessionSpec {
            provider: crate::protocol::ProviderKind::OpenAIRealtime,
            model: "gpt-realtime".to_owned(),
            ..SessionSpec::default()
        };
        let update = build_session_update(&config.openai, &spec, &config);
        assert_eq!(update["type"], "session.update");
        assert_eq!(update["session"]["type"], "realtime");
        assert_eq!(
            update["session"]["audio"]["input"]["format"]["type"],
            "audio/pcm"
        );
        assert!(update["session"]["audio"]["input"]["transcription"].is_object());
        assert!(update["session"].get("input_audio_format").is_none());
        assert!(!config.openai.send_beta_header);
    }

    #[test]
    fn maps_ga_audio_and_transcript_events() {
        let mut budget = ResponseBudget::default();
        let mut calls = 0usize;
        let value = json!({
            "type": "response.output_audio.delta",
            "response_id": "resp_1",
            "delta": STANDARD.encode([0u8, 0])
        });
        let events = map_openai_event(&value, &limits(), &mut budget, &mut calls);
        let ModelEvent::Audio { response_id, pcm } = &events[0] else {
            panic!("expected audio");
        };
        assert_eq!(response_id.as_deref(), Some("resp_1"));
        assert_eq!(pcm.len(), 2);

        let transcript = json!({
            "type": "response.output_audio_transcript.delta",
            "response_id": "resp_1",
            "delta": "hello"
        });
        let events = map_openai_event(&transcript, &limits(), &mut budget, &mut calls);
        assert!(matches!(
            &events[0],
            ModelEvent::Transcript { role: TranscriptRole::Assistant, text, .. } if text == "hello"
        ));
    }

    #[test]
    fn maps_legacy_event_names_for_gateway_compatibility() {
        let mut budget = ResponseBudget::default();
        let mut calls = 0usize;
        let value = json!({
            "type": "response.audio.delta",
            "response_id": "resp_1",
            "delta": STANDARD.encode([0u8, 0])
        });
        let events = map_openai_event(&value, &limits(), &mut budget, &mut calls);
        assert!(matches!(events[0], ModelEvent::Audio { .. }));
    }

    #[test]
    fn maps_response_completion_and_cancellation_race() {
        let mut budget = ResponseBudget::default();
        let mut calls = 0usize;
        let value = json!({
            "type": "response.done",
            "response": {"id": "resp_1", "status": "cancelled"}
        });
        let events = map_openai_event(&value, &limits(), &mut budget, &mut calls);
        assert!(matches!(
            events[0],
            ModelEvent::ResponseDone { status: ref value, .. } if value == "cancelled"
        ));

        let race = json!({
            "type": "error",
            "error": {
                "code": "response_cancel_not_active",
                "message": "Cancellation failed: no active response."
            }
        });
        assert!(map_openai_event(&race, &limits(), &mut budget, &mut calls).is_empty());
    }

    #[test]
    fn maps_tool_calls() {
        let mut budget = ResponseBudget::default();
        let mut calls = 0usize;
        let value = json!({
            "type": "response.function_call_arguments.done",
            "call_id": "call_1",
            "name": "lookup",
            "arguments": "{\"topic\":\"trees\"}"
        });
        let events = map_openai_event(&value, &limits(), &mut budget, &mut calls);
        assert!(matches!(&events[0], ModelEvent::ToolCall { name, .. } if name == "lookup"));
    }
}
