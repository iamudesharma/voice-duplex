use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use secrecy::ExposeSecret;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::time::{MissedTickBehavior, interval, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use crate::config::{AppConfig, LimitsConfig};
use crate::error::AppError;
use crate::metrics::Metrics;
use crate::model::{
    ModelEvent, ProviderCommand, VoiceModelHandle, install_crypto_provider, provider_channels,
};
use crate::protocol::{
    LocalClientMessage, PROTOCOL_VERSION, ServerMessage, SessionSpec, decode_audio_frame,
    encode_audio_frame,
};

pub struct LocalAdapter;

impl LocalAdapter {
    pub async fn connect(
        config: &AppConfig,
        spec: &SessionSpec,
        permit: OwnedSemaphorePermit,
        metrics: Arc<Metrics>,
    ) -> Result<VoiceModelHandle, AppError> {
        install_crypto_provider();
        let mut request = config
            .local
            .base_url
            .as_str()
            .into_client_request()
            .map_err(|err| {
                AppError::Provider(format!("cannot build local provider request: {err}"))
            })?;
        if let Some(token) = &config.local.bearer_token {
            let authorization = format!("Bearer {}", token.expose_secret())
                .parse()
                .map_err(|_| {
                    AppError::Provider("invalid local provider token header".to_owned())
                })?;
            request.headers_mut().insert("authorization", authorization);
        }

        let (socket, _) = timeout(
            config.limits.provider_connect_timeout,
            tokio_tungstenite::connect_async(request),
        )
        .await
        .map_err(|_| AppError::Provider("local provider connection timed out".to_owned()))?
        .map_err(|err| AppError::Provider(format!("local provider connection failed: {err}")))?;

        let (socket_sink, stream) = socket.split();
        let start = LocalClientMessage::SessionStart {
            protocol_version: PROTOCOL_VERSION,
            model: spec.model.clone(),
            audio: spec.audio,
            turn_detection: spec.turn_detection,
            instructions: spec.instructions.clone(),
            language: spec.language.clone(),
            tools: Vec::new(),
        };
        let mut sink = socket_sink;
        send_json(&mut sink, &start, config.limits.provider_write_timeout)
            .await
            .map_err(|error| AppError::Provider(format!("local session start failed: {error}")))?;

        let channels = provider_channels(config);
        let queue_depth = channels.queue_depth.clone();
        let limits = config.limits.clone();
        let task_spec = spec.clone();
        let task = tokio::spawn(async move {
            run_provider(
                sink,
                stream,
                channels.audio_rx,
                channels.control_rx,
                channels.event_tx,
                limits,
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

async fn send_json<S>(
    sink: &mut futures_util::stream::SplitSink<tokio_tungstenite::WebSocketStream<S>, Message>,
    message: &LocalClientMessage,
    write_timeout: Duration,
) -> Result<(), String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let encoded = serde_json::to_string(message).map_err(|error| error.to_string())?;
    timeout(write_timeout, sink.send(Message::Text(encoded.into())))
        .await
        .map_err(|_| "provider write timed out".to_owned())?
        .map_err(|error| error.to_string())
}

#[allow(clippy::too_many_arguments)]
async fn run_provider<S>(
    mut sink: futures_util::stream::SplitSink<tokio_tungstenite::WebSocketStream<S>, Message>,
    mut stream: futures_util::stream::SplitStream<tokio_tungstenite::WebSocketStream<S>>,
    mut audio_commands: mpsc::Receiver<ProviderCommand>,
    mut control_commands: mpsc::UnboundedReceiver<ProviderCommand>,
    events: mpsc::Sender<ModelEvent>,
    limits: LimitsConfig,
    _spec: SessionSpec,
    queue_depth: Arc<AtomicI64>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut heartbeat = interval(Duration::from_secs(20));
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut active_response: Option<(u64, String)> = None;
    let mut last_activity = Instant::now();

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
                    ProviderCommand::SpeechStarted => LocalClientMessage::VadSpeechStarted,
                    ProviderCommand::Commit => LocalClientMessage::VadSpeechEnded,
                    ProviderCommand::FlushInput => LocalClientMessage::InputFlush,
                    ProviderCommand::Interrupt { generation, response_id } => {
                        active_response = None;
                        LocalClientMessage::ResponseCancel {
                            generation,
                            response_id,
                        }
                    }
                    ProviderCommand::CreateResponse { instructions } => {
                        LocalClientMessage::CreateResponse { instructions }
                    }
                    ProviderCommand::TextInput { text } => LocalClientMessage::TextInput { text },
                    ProviderCommand::ToolResult { call_id, output, is_error } => {
                        LocalClientMessage::ToolResult { call_id, output, is_error }
                    }
                    ProviderCommand::Close => {
                        let _ = send_json(&mut sink, &LocalClientMessage::SessionEnd, limits.provider_write_timeout).await;
                        let _ = sink.send(Message::Close(None)).await;
                        let _ = sink.flush().await;
                        break;
                    }
                };
                if send_json(&mut sink, &message, limits.provider_write_timeout).await.is_err() {
                    let _ = fail(&events, "provider_connection", "local provider socket write failed").await;
                    break 'provider;
                }
            }
            audio = audio_commands.recv() => {
                let Some(ProviderCommand::Audio(audio)) = audio else {
                    let _ = sink.send(Message::Close(None)).await;
                    break;
                };
                queue_depth.fetch_sub(1, Ordering::Relaxed);
                if timeout(
                    limits.provider_write_timeout,
                    sink.send(Message::Binary(encode_audio_frame(&audio))),
                ).await.is_err() {
                    let _ = fail(&events, "provider_connection", "local provider socket write failed").await;
                    break 'provider;
                }
            }
            incoming = timeout(limits.provider_read_timeout, stream.next()) => {
                let incoming = match incoming {
                    Ok(incoming) => incoming,
                    Err(_) => {
                        let _ = fail(&events, "provider_read_timeout", "local provider stopped responding").await;
                        break 'provider;
                    }
                };
                let Some(incoming) = incoming else {
                    let _ = fail(&events, "provider_closed", "local provider closed the connection").await;
                    break;
                };
                last_activity = Instant::now();
                let event = match incoming {
                    Ok(Message::Text(text)) => {
                        if text.len() > limits.max_text_frame_bytes {
                            Some(ModelEvent::Error {
                                code: "provider_protocol".to_owned(),
                                message: "local provider text frame is too large".to_owned(),
                                fatal: true,
                            })
                        } else {
                            match serde_json::from_str::<ServerMessage>(text.as_str()) {
                                Ok(message) => map_local_message(message, &mut active_response),
                                Err(err) => Some(ModelEvent::Error {
                                    code: "provider_protocol".to_owned(),
                                    message: format!("invalid local provider JSON: {err}"),
                                    fatal: true,
                                }),
                            }
                        }
                    }
                    Ok(Message::Binary(frame)) => {
                        match decode_audio_frame(frame, limits.max_upstream_audio_frame_bytes) {
                            Ok(audio) => match response_for_audio(audio.generation, &active_response) {
                                Some(response_id) => Some(ModelEvent::Audio {
                                    response_id: Some(response_id),
                                    pcm: audio.pcm,
                                }),
                                // Unscoped/stale audio is rejected instead of
                                // being attributed to the active response.
                                None => None,
                            },
                            Err(err) => Some(ModelEvent::Error {
                                code: "provider_protocol".to_owned(),
                                message: format!("invalid local provider audio: {err}"),
                                fatal: true,
                            }),
                        }
                    }
                    Ok(Message::Ping(payload)) => {
                        if timeout(limits.provider_write_timeout, sink.send(Message::Pong(payload))).await.is_err() {
                            break;
                        }
                        None
                    }
                    Ok(Message::Pong(_)) | Ok(Message::Frame(_)) => None,
                    Ok(Message::Close(frame)) => {
                        let message = frame
                            .map(|frame| format!("local provider closed with code {}", frame.code))
                            .unwrap_or_else(|| "local provider closed the connection".to_owned());
                        let _ = fail(&events, "provider_closed", &message).await;
                        break;
                    }
                    Err(err) => {
                        let _ = fail(&events, "provider_connection", &format!("local provider socket read failed: {err}")).await;
                        break;
                    }
                };
                if let Some(event) = event {
                    let fatal = matches!(&event, ModelEvent::Error { fatal: true, .. });
                    if events.send(event).await.is_err() {
                        break;
                    }
                    if fatal {
                        break 'provider;
                    }
                }
            }
            _ = heartbeat.tick() => {
                if last_activity.elapsed() > limits.provider_pong_timeout {
                    let _ = fail(&events, "provider_pong_timeout", "local provider did not answer heartbeats").await;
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

fn map_local_message(
    message: ServerMessage,
    active_response: &mut Option<(u64, String)>,
) -> Option<ModelEvent> {
    match message {
        ServerMessage::SessionCreated { .. } | ServerMessage::SessionReady { .. } => {
            Some(ModelEvent::Ready)
        }
        ServerMessage::InputAudioStarted => Some(ModelEvent::SpeechStarted),
        ServerMessage::InputAudioStopped => Some(ModelEvent::SpeechStopped),
        ServerMessage::TranscriptDelta {
            response_id,
            role,
            text,
            final_chunk,
            ..
        } => Some(ModelEvent::Transcript {
            response_id,
            role,
            text,
            final_chunk,
        }),
        ServerMessage::ResponseCreated {
            generation,
            response_id,
            ..
        } => {
            *active_response = Some((generation, response_id.clone()));
            Some(ModelEvent::ResponseStarted { response_id })
        }
        ServerMessage::ResponseDone {
            generation,
            response_id,
            status,
            ..
        } => {
            if matches!(
                active_response,
                Some((active_generation, active_id))
                    if *active_generation == generation && *active_id == response_id
            ) {
                *active_response = None;
            }
            Some(ModelEvent::ResponseDone {
                response_id,
                status,
            })
        }
        ServerMessage::AudioCleared { .. } => {
            *active_response = None;
            None
        }
        ServerMessage::ToolCall { .. }
        | ServerMessage::ToolResult { .. }
        | ServerMessage::ToolApprovalRequired { .. }
        | ServerMessage::TextFallback { .. } => None,
        ServerMessage::SessionClosing {
            reason, retryable, ..
        } => Some(ModelEvent::Error {
            code: "provider_closing".to_owned(),
            message: reason,
            fatal: retryable,
        }),
        ServerMessage::Error { code, message, .. } => Some(ModelEvent::Error {
            code,
            message,
            fatal: false,
        }),
    }
}

fn response_for_audio(generation: u64, active_response: &Option<(u64, String)>) -> Option<String> {
    match active_response {
        Some((active_generation, response_id)) if *active_generation == generation => {
            Some(response_id.clone())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::TranscriptRole;

    #[test]
    fn maps_local_response_events() {
        let mut active_response = None;
        let event = map_local_message(
            ServerMessage::ResponseCreated {
                generation: 1,
                response_id: "local-1".to_owned(),
            },
            &mut active_response,
        )
        .unwrap();
        assert!(matches!(
            event,
            ModelEvent::ResponseStarted { response_id } if response_id == "local-1"
        ));
        assert_eq!(
            response_for_audio(1, &active_response).as_deref(),
            Some("local-1")
        );
        assert!(response_for_audio(2, &active_response).is_none());

        let event = map_local_message(
            ServerMessage::TranscriptDelta {
                generation: 1,
                response_id: Some("local-1".to_owned()),
                role: TranscriptRole::Assistant,
                text: "hello".to_owned(),
                final_chunk: false,
            },
            &mut active_response,
        )
        .unwrap();
        assert!(matches!(
            event,
            ModelEvent::Transcript { text, .. } if text == "hello"
        ));

        map_local_message(
            ServerMessage::ResponseDone {
                generation: 1,
                response_id: "local-1".to_owned(),
                status: "completed".to_owned(),
            },
            &mut active_response,
        );
        assert!(active_response.is_none());
        assert!(response_for_audio(1, &active_response).is_none());
    }
}
