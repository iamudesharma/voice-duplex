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

use crate::config::{AppConfig, GeminiConfig, LimitsConfig};
use crate::error::AppError;
use crate::metrics::Metrics;
use crate::model::{
    ModelEvent, ProviderCommand, VoiceModelHandle, install_crypto_provider, provider_channels,
};
use crate::protocol::{SessionSpec, TranscriptRole, TurnDetection};

pub struct GeminiLiveAdapter;

#[derive(Debug, Default)]
struct GeminiTurnState {
    next_response: u64,
    current_response_id: Option<String>,
    cancelled: bool,
}

impl GeminiTurnState {
    fn ensure_response(&mut self) -> String {
        if let Some(response_id) = &self.current_response_id {
            return response_id.clone();
        }
        self.next_response = self.next_response.wrapping_add(1).max(1);
        let response_id = format!("gemini-response-{}", self.next_response);
        self.current_response_id = Some(response_id.clone());
        self.cancelled = false;
        response_id
    }

    fn cancel(&mut self) {
        self.current_response_id = None;
        self.cancelled = true;
    }
}

impl GeminiLiveAdapter {
    pub async fn connect(
        config: &AppConfig,
        spec: &SessionSpec,
        permit: OwnedSemaphorePermit,
        metrics: Arc<Metrics>,
    ) -> Result<VoiceModelHandle, AppError> {
        install_crypto_provider();
        let settings = &config.gemini;
        let api_key = settings.api_key.as_ref().ok_or_else(|| {
            AppError::Unavailable("Gemini credentials are not configured".to_owned())
        })?;

        let mut url = Url::parse(&settings.base_url)
            .map_err(|err| AppError::BadRequest(format!("invalid Gemini URL: {err}")))?;
        url.query_pairs_mut()
            .append_pair("key", api_key.expose_secret());

        let request = url
            .as_str()
            .into_client_request()
            .map_err(|err| AppError::Provider(format!("cannot build Gemini request: {err}")))?;
        let (socket, _) = timeout(
            config.limits.provider_connect_timeout,
            tokio_tungstenite::connect_async(request),
        )
        .await
        .map_err(|_| AppError::Provider("Gemini connection timed out".to_owned()))?
        .map_err(|err| AppError::Provider(format!("Gemini connection failed: {err}")))?;

        let (socket_sink, stream) = socket.split();
        let setup = build_setup_message(settings, spec, config);
        let mut sink = socket_sink;
        send_json(&mut sink, &setup, config.limits.provider_write_timeout)
            .await
            .map_err(|error| AppError::Provider(format!("Gemini session setup failed: {error}")))?;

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

fn build_setup_message(settings: &GeminiConfig, spec: &SessionSpec, config: &AppConfig) -> Value {
    let automatic_activity_detection = match spec.turn_detection {
        TurnDetection::ServerVad => {
            let start = if spec.vad.interruption_sensitivity >= 0.66 {
                "START_SENSITIVITY_HIGH"
            } else if spec.vad.interruption_sensitivity <= 0.33 {
                "START_SENSITIVITY_LOW"
            } else {
                "START_SENSITIVITY_UNSPECIFIED"
            };
            json!({
                "disabled": false,
                "prefixPaddingMs": spec.vad.prefix_padding_ms,
                "silenceDurationMs": spec.vad.silence_duration_ms,
                "startOfSpeechSensitivity": start,
                "endOfSpeechSensitivity": "END_SENSITIVITY_UNSPECIFIED"
            })
        }
        TurnDetection::ClientVad | TurnDetection::Continuous => json!({"disabled": true}),
    };
    let model = spec.model.strip_prefix("models/").unwrap_or(&spec.model);
    let voice = spec.voice.clone().unwrap_or_else(|| settings.voice.clone());
    let mut instructions = spec
        .instructions
        .clone()
        .unwrap_or_else(|| settings.system_instruction.clone());
    if let Some(language) = &spec.language {
        instructions.push_str(&format!("\nRespond in the language tag {language}."));
    }
    let mut setup = json!({
        "setup": {
            "model": format!("models/{model}"),
            "generationConfig": {
                "responseModalities": if spec.text_only { json!(["TEXT"]) } else { json!(["AUDIO"]) }
            },
            "systemInstruction": {
                "parts": [{"text": instructions}]
            },
            "speechConfig": {
                "voiceConfig": {
                    "prebuiltVoiceConfig": {"voiceName": voice}
                }
            },
            "inputAudioTranscription": {},
            "outputAudioTranscription": {},
            "realtimeInputConfig": {
                "automaticActivityDetection": automatic_activity_detection
            }
        }
    });
    if spec.tools.enabled && config.tools.enabled {
        let declarations: Vec<Value> = config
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
                    "name": definition.name,
                    "description": definition.description,
                    "parameters": definition.parameters,
                })
            })
            .collect();
        if !declarations.is_empty() {
            setup["setup"]["tools"] = json!([{"functionDeclarations": declarations}]);
        }
    }
    setup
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
struct GeminiBudget {
    text_bytes: HashMap<String, usize>,
    audio_bytes: HashMap<String, usize>,
}

impl GeminiBudget {
    fn note(map: &mut HashMap<String, usize>, key: &str, bytes: usize, max: usize) -> bool {
        let counter = map.entry(key.to_owned()).or_default();
        *counter = counter.saturating_add(bytes);
        *counter <= max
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
    settings: GeminiConfig,
    spec: SessionSpec,
    queue_depth: Arc<AtomicI64>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut heartbeat = interval(Duration::from_secs(20));
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut turn_state = GeminiTurnState::default();
    let mut budget = GeminiBudget::default();
    let mut last_activity = Instant::now();
    let mut tool_calls_this_turn = 0usize;

    'provider: loop {
        tokio::select! {
            biased;
            control = control_commands.recv() => {
                let Some(command) = control else {
                    let _ = sink.send(Message::Close(None)).await;
                    break;
                };
                let message = match command {
                    ProviderCommand::Audio(_) => continue,
                    ProviderCommand::SpeechStarted => {
                        if spec.turn_detection == TurnDetection::ClientVad {
                            json!({"realtimeInput": {"activityStart": {}}})
                        } else {
                            continue;
                        }
                    }
                    ProviderCommand::Commit => {
                        if spec.turn_detection == TurnDetection::ClientVad {
                            json!({"realtimeInput": {"activityEnd": {}}})
                        } else {
                            json!({"realtimeInput": {"audioStreamEnd": true}})
                        }
                    }
                    ProviderCommand::FlushInput => {
                        if settings.flush_on_input_pause {
                            json!({"realtimeInput": {"audioStreamEnd": true}})
                        } else {
                            continue;
                        }
                    }
                    ProviderCommand::Interrupt { .. } => {
                        turn_state.cancel();
                        // Gemini has no response.cancel event. An explicit
                        // activityStart/activityEnd pair flushes and discards the
                        // in-flight generation; late audio is dropped locally
                        // until a new model turn begins.
                        json!({
                            "realtimeInput": {
                                "activityStart": {},
                                "activityEnd": {}
                            }
                        })
                    }
                    ProviderCommand::CreateResponse { instructions } => {
                        let text = instructions.unwrap_or_else(|| "Greet the user briefly.".to_owned());
                        json!({
                            "clientContent": {
                                "turns": [{"role": "user", "parts": [{"text": text}]}],
                                "turnComplete": true
                            }
                        })
                    }
                    ProviderCommand::TextInput { text } => {
                        json!({
                            "clientContent": {
                                "turns": [{"role": "user", "parts": [{"text": text}]}],
                                "turnComplete": true
                            }
                        })
                    }
                    ProviderCommand::ToolResult { call_id, output, is_error } => {
                        let response = if is_error {
                            json!({"error": output})
                        } else {
                            output
                        };
                        json!({
                            "toolResponse": {
                                "functionResponses": [{
                                    "id": call_id,
                                    "response": response
                                }]
                            }
                        })
                    }
                    ProviderCommand::Close => {
                        let _ = sink.send(Message::Close(None)).await;
                        let _ = sink.flush().await;
                        break;
                    }
                };
                if send_json(&mut sink, &message, limits.provider_write_timeout).await.is_err() {
                    let _ = fail(&events, "provider_connection", "Gemini socket write failed").await;
                    break 'provider;
                }
            }
            audio = audio_commands.recv() => {
                let Some(ProviderCommand::Audio(audio)) = audio else {
                    let _ = sink.send(Message::Close(None)).await;
                    break;
                };
                queue_depth.fetch_sub(1, Ordering::Relaxed);
                let message = json!({
                    "realtimeInput": {
                        "audio": {
                            "data": STANDARD.encode(audio.pcm),
                            "mimeType": format!("audio/pcm;rate={}", spec.audio.input_sample_rate)
                        }
                    }
                });
                if send_json(&mut sink, &message, limits.provider_write_timeout).await.is_err() {
                    let _ = fail(&events, "provider_connection", "Gemini socket write failed").await;
                    break 'provider;
                }
            }
            incoming = timeout(limits.provider_read_timeout, stream.next()) => {
                let incoming = match incoming {
                    Ok(incoming) => incoming,
                    Err(_) => {
                        let _ = fail(&events, "provider_read_timeout", "Gemini stopped responding").await;
                        break 'provider;
                    }
                };
                let Some(incoming) = incoming else {
                    let _ = fail(&events, "provider_closed", "Gemini closed the connection").await;
                    break;
                };
                last_activity = Instant::now();
                match incoming {
                    Ok(Message::Text(text)) => {
                        if text.len() > limits.max_text_frame_bytes {
                            let _ = events.send(ModelEvent::Error {
                                code: "provider_protocol".to_owned(),
                                message: "Gemini event exceeded the configured text limit".to_owned(),
                                fatal: true,
                            }).await;
                            break 'provider;
                        }
                        let value: Value = match serde_json::from_str(&text) {
                            Ok(value) => value,
                            Err(err) => {
                                let _ = events.send(ModelEvent::Error {
                                    code: "provider_protocol".to_owned(),
                                    message: format!("invalid Gemini event JSON: {err}"),
                                    fatal: true,
                                }).await;
                                break 'provider;
                            }
                        };
                        tracing::debug!(provider = "gemini", "provider event");
                        for event in map_gemini_event(
                            &value,
                            &mut turn_state,
                            &limits,
                            &mut budget,
                            &mut tool_calls_this_turn,
                        ) {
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
                            .map(|frame| format!(
                                "Gemini closed the connection with code {}: {}",
                                frame.code, frame.reason
                            ))
                            .unwrap_or_else(|| "Gemini closed the connection".to_owned());
                        let _ = fail(&events, "provider_closed", &message).await;
                        break;
                    }
                    Ok(Message::Binary(_)) => {
                        let _ = events.send(ModelEvent::Error {
                            code: "provider_protocol".to_owned(),
                            message: "Gemini sent an unexpected binary message".to_owned(),
                            fatal: true,
                        }).await;
                        break;
                    }
                    Err(err) => {
                        let _ = fail(&events, "provider_connection", &format!("Gemini socket read failed: {err}")).await;
                        break;
                    }
                }
            }
            _ = heartbeat.tick() => {
                if last_activity.elapsed() > limits.provider_pong_timeout {
                    let _ = fail(&events, "provider_pong_timeout", "Gemini did not answer heartbeats").await;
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

fn map_gemini_event(
    value: &Value,
    state: &mut GeminiTurnState,
    limits: &LimitsConfig,
    budget: &mut GeminiBudget,
    tool_calls_this_turn: &mut usize,
) -> Vec<ModelEvent> {
    let mut events = Vec::new();

    if value.get("setupComplete").is_some() {
        events.push(ModelEvent::Ready);
    }

    if let Some(error) = value.get("error") {
        let code = error
            .get("code")
            .and_then(Value::as_str)
            .unwrap_or("provider_error");
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("Gemini returned an error");
        let fatal = matches!(
            code,
            "UNAUTHENTICATED" | "PERMISSION_DENIED" | "RESOURCE_EXHAUSTED"
        );
        events.push(ModelEvent::Error {
            code: code.to_owned(),
            message: message.to_owned(),
            fatal,
        });
        return events;
    }

    if value.get("goAway").is_some() {
        events.push(ModelEvent::Error {
            code: "provider_go_away".to_owned(),
            message: "Gemini requested session migration; reconnect with a new ticket".to_owned(),
            fatal: true,
        });
        return events;
    }

    if let Some(calls) = value
        .get("toolCall")
        .and_then(|call| call.get("functionCalls"))
        .and_then(Value::as_array)
    {
        for call in calls {
            *tool_calls_this_turn = (*tool_calls_this_turn).saturating_add(1);
            if *tool_calls_this_turn > limits.max_tool_calls_per_turn {
                events.push(ModelEvent::Error {
                    code: "tool_call_limit".to_owned(),
                    message: "the model requested too many tool calls in one turn".to_owned(),
                    fatal: false,
                });
                continue;
            }
            let call_id = call
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let name = call
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let arguments = call.get("args").cloned().unwrap_or(Value::Null);
            if !call_id.is_empty() && !name.is_empty() {
                events.push(ModelEvent::ToolCall {
                    call_id,
                    name,
                    arguments,
                });
            }
        }
    }

    let Some(server_content) = value.get("serverContent") else {
        return events;
    };

    if server_content
        .get("interrupted")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        state.cancel();
        events.push(ModelEvent::SpeechStarted);
        events.push(ModelEvent::Interrupted);
    }

    if let Some(parts) = server_content
        .get("modelTurn")
        .and_then(|turn| turn.get("parts"))
        .and_then(Value::as_array)
    {
        if !parts.is_empty() && state.current_response_id.is_none() {
            let response_id = state.ensure_response();
            events.push(ModelEvent::ResponseStarted { response_id });
        }
        let response_id = state.current_response_id.clone();
        for part in parts {
            if let Some(inline_data) = part.get("inlineData") {
                let Some(encoded) = inline_data.get("data").and_then(Value::as_str) else {
                    continue;
                };
                match STANDARD.decode(encoded) {
                    Ok(pcm) if pcm.is_empty() => {}
                    Ok(pcm) if pcm.len() % 2 != 0 => {
                        events.push(protocol_error("Gemini returned an incomplete PCM16 sample"))
                    }
                    Ok(pcm) if pcm.len() > limits.max_upstream_audio_frame_bytes => {
                        events.push(protocol_error(
                            "Gemini audio frame exceeded the configured limit",
                        ));
                    }
                    Ok(pcm) => {
                        if let Some(response_id) = &response_id {
                            if !GeminiBudget::note(
                                &mut budget.audio_bytes,
                                response_id,
                                pcm.len(),
                                limits.max_response_audio_bytes,
                            ) {
                                events.push(ModelEvent::Error {
                                    code: "provider_response_limit".to_owned(),
                                    message: "Gemini response audio exceeded the configured limit"
                                        .to_owned(),
                                    fatal: false,
                                });
                                continue;
                            }
                        }
                        events.push(ModelEvent::Audio {
                            response_id: response_id.clone(),
                            pcm: Bytes::from(pcm),
                        });
                    }
                    Err(_) => events.push(protocol_error("invalid Gemini audio encoding")),
                }
            }
            if let Some(text) = part.get("text").and_then(Value::as_str) {
                if !text.is_empty() {
                    let bounded = if let Some(response_id) = &response_id {
                        GeminiBudget::note(
                            &mut budget.text_bytes,
                            response_id,
                            text.len(),
                            limits.max_response_text_bytes,
                        )
                    } else {
                        true
                    };
                    if bounded {
                        events.push(ModelEvent::Transcript {
                            response_id: response_id.clone(),
                            role: TranscriptRole::Assistant,
                            text: text.to_owned(),
                            final_chunk: false,
                        });
                    } else {
                        events.push(ModelEvent::Error {
                            code: "provider_response_limit".to_owned(),
                            message: "Gemini response text exceeded the configured limit"
                                .to_owned(),
                            fatal: false,
                        });
                    }
                }
            }
        }
    }

    if let Some(text) = server_content
        .get("inputTranscription")
        .and_then(|transcript| transcript.get("text"))
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        events.push(ModelEvent::Transcript {
            response_id: None,
            role: TranscriptRole::User,
            text: text.to_owned(),
            final_chunk: true,
        });
    }

    if let Some(text) = server_content
        .get("interimInputTranscription")
        .and_then(|transcript| transcript.get("text"))
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        events.push(ModelEvent::Transcript {
            response_id: None,
            role: TranscriptRole::User,
            text: text.to_owned(),
            final_chunk: false,
        });
    }

    if let Some(text) = server_content
        .get("outputTranscription")
        .and_then(|transcript| transcript.get("text"))
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        if state.current_response_id.is_none() {
            let response_id = state.ensure_response();
            events.push(ModelEvent::ResponseStarted { response_id });
        }
        if let Some(response_id) = &state.current_response_id {
            if GeminiBudget::note(
                &mut budget.text_bytes,
                response_id,
                text.len(),
                limits.max_response_text_bytes,
            ) {
                events.push(ModelEvent::Transcript {
                    response_id: state.current_response_id.clone(),
                    role: TranscriptRole::Assistant,
                    text: text.to_owned(),
                    final_chunk: false,
                });
            }
        }
    }

    if server_content
        .get("turnComplete")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        events.push(ModelEvent::SpeechStopped);
        if let Some(response_id) = state.current_response_id.take() {
            events.push(ModelEvent::ResponseDone {
                response_id,
                status: "completed".to_owned(),
            });
        }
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

    fn budget() -> GeminiBudget {
        GeminiBudget::default()
    }

    #[test]
    fn setup_uses_ga_shape_and_session_overrides() {
        let config = crate::config::test_config();
        let spec = SessionSpec {
            provider: crate::protocol::ProviderKind::GeminiLive,
            model: "gemini-2.5-flash-native-audio-preview-12-2025".to_owned(),
            voice: Some("Puck".to_owned()),
            instructions: Some("Be terse.".to_owned()),
            language: Some("ja-JP".to_owned()),
            ..SessionSpec::default()
        };
        let setup = build_setup_message(&config.gemini, &spec, &config);
        assert_eq!(
            setup["setup"]["generationConfig"]["responseModalities"],
            json!(["AUDIO"])
        );
        assert_eq!(
            setup["setup"]["speechConfig"]["voiceConfig"]["prebuiltVoiceConfig"]["voiceName"],
            "Puck"
        );
        assert!(
            setup["setup"]["systemInstruction"]["parts"][0]["text"]
                .as_str()
                .unwrap()
                .contains("ja-JP")
        );
        assert!(setup["setup"].get("responseModalities").is_none());
    }

    #[test]
    fn setup_and_model_turn_map_to_streaming_events() {
        let mut calls = 0usize;
        let mut state = GeminiTurnState::default();
        let setup = json!({"setupComplete": {}});
        assert!(matches!(
            map_gemini_event(&setup, &mut state, &limits(), &mut budget(), &mut calls)[0],
            ModelEvent::Ready
        ));

        let audio = STANDARD.encode([0u8, 0, 1, 0]);
        let value = json!({
            "serverContent": {
                "modelTurn": {
                    "parts": [{"inlineData": {"data": audio, "mimeType": "audio/pcm;rate=24000"}}]
                }
            }
        });
        let events = map_gemini_event(&value, &mut state, &limits(), &mut budget(), &mut calls);
        assert!(matches!(events[0], ModelEvent::ResponseStarted { .. }));
        assert!(matches!(events[1], ModelEvent::Audio { .. }));

        let complete = json!({"serverContent": {"turnComplete": true}});
        assert!(matches!(
            map_gemini_event(&complete, &mut state, &limits(), &mut budget(), &mut calls)[1],
            ModelEvent::ResponseDone { .. }
        ));
        assert!(state.current_response_id.is_none());
    }

    #[test]
    fn interruptions_invalidate_the_current_response() {
        let mut calls = 0usize;
        let mut state = GeminiTurnState {
            current_response_id: Some("gemini-response-1".to_owned()),
            ..GeminiTurnState::default()
        };
        let value = json!({"serverContent": {"interrupted": true}});
        let events = map_gemini_event(&value, &mut state, &limits(), &mut budget(), &mut calls);
        assert!(
            events
                .iter()
                .any(|event| matches!(event, ModelEvent::Interrupted))
        );
        assert!(
            events
                .iter()
                .any(|event| matches!(event, ModelEvent::SpeechStarted))
        );
        assert!(state.current_response_id.is_none());
    }

    #[test]
    fn cancelled_turn_starts_a_new_generation() {
        let mut calls = 0usize;
        let mut state = GeminiTurnState::default();
        let audio = STANDARD.encode([0u8, 0, 1, 0]);
        let first = json!({
            "serverContent": {"modelTurn": {"parts": [{"inlineData": {"data": audio}}]}}
        });
        let events = map_gemini_event(&first, &mut state, &limits(), &mut budget(), &mut calls);
        let ModelEvent::ResponseStarted {
            response_id: first_id,
        } = &events[0]
        else {
            panic!("expected response");
        };
        state.cancel();
        let events = map_gemini_event(&first, &mut state, &limits(), &mut budget(), &mut calls);
        let ModelEvent::ResponseStarted {
            response_id: second_id,
        } = &events[0]
        else {
            panic!("expected a replacement response");
        };
        assert_ne!(first_id, second_id);
    }

    #[test]
    fn transcriptions_preserve_speaker_roles() {
        let mut calls = 0usize;
        let mut state = GeminiTurnState::default();
        let value = json!({
            "serverContent": {
                "inputTranscription": {"text": "Hello"},
                "outputTranscription": {"text": "Hi there"}
            }
        });
        let events = map_gemini_event(&value, &mut state, &limits(), &mut budget(), &mut calls);
        assert!(events.iter().any(|event| matches!(
            event,
            ModelEvent::Transcript { role: TranscriptRole::User, text, .. } if text == "Hello"
        )));
        assert!(events.iter().any(|event| matches!(
            event,
            ModelEvent::Transcript { role: TranscriptRole::Assistant, text, .. } if text == "Hi there"
        )));
    }

    #[test]
    fn maps_tool_calls() {
        let mut calls = 0usize;
        let mut state = GeminiTurnState::default();
        let value = json!({
            "toolCall": {
                "functionCalls": [{"id": "c1", "name": "lookup", "args": {"topic": "trees"}}]
            }
        });
        let events = map_gemini_event(&value, &mut state, &limits(), &mut budget(), &mut calls);
        assert!(matches!(&events[0], ModelEvent::ToolCall { name, .. } if name == "lookup"));
    }
}
