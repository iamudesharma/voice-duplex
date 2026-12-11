use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};

use crate::config::ToolDefinition;
use crate::error::AppError;
use crate::metrics::Metrics;
use crate::model::{ModelEvent, VoiceModelHandle, connect};
use crate::protocol::{
    AUDIO_HEADER_LEN, AudioChunk, ClientMessage, PROTOCOL_VERSION, ServerMessage, TranscriptRole,
    now_ms,
};
use crate::security::{TicketClaims, audit_event};
use crate::service::ServiceContext;
use crate::session::{SequenceDecision, SessionState};
use crate::store::{PlaybackCursor, SessionStatus, TranscriptRow, TurnTransition, UsageEvent};
use crate::tools::{ToolOutput, ToolRegistry};
use crate::transcripts::TranscriptEvent;

enum Outbound {
    Json(ServerMessage),
    Audio {
        frame: Bytes,
        written_pcm: Option<Arc<AtomicU64>>,
    },
    Pong(Bytes),
    Close(u16, String),
}

struct PendingApproval {
    name: String,
    arguments: Value,
    deadline: Instant,
}

struct ToolCompletion {
    call_id: String,
    name: String,
    result: Result<ToolOutput, String>,
}

#[derive(Clone, Copy, Debug, Default)]
struct SessionUsage {
    audio_ms: u64,
    tts_chars: u64,
    tool_calls: u64,
}

pub async fn run_session(
    socket: WebSocket,
    claims: TicketClaims,
    context: Arc<ServiceContext>,
) -> Result<(), AppError> {
    let session_id = claims.session_id.clone();
    let request_id = context
        .registry
        .get(&session_id)
        .map(|record| record.request_id)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let spec = claims.spec.clone();
    let config = context.config.clone();
    let metrics = context.metrics.clone();

    let (sink, mut stream) = socket.split();
    let (outbound_tx, outbound_rx) = mpsc::channel(config.limits.outbound_capacity);
    let (writer_error_tx, mut writer_error_rx) = oneshot::channel();
    let writer_task = tokio::spawn(writer_loop(sink, outbound_rx, writer_error_tx));

    // Verify the requested session is satisfiable before connecting; the
    // effective provider may differ after fallback and reports its own set.
    crate::capabilities::negotiate(&config, &spec)?;
    let transcript_storage = context.transcripts.enabled() && spec.recording_consent;
    let started_at = Instant::now();

    let connect_timeout = if spec.provider == crate::protocol::ProviderKind::Haru {
        config.haru.as_ref().map(|haru| haru.connect_timeout)
    } else {
        None
    }
    .unwrap_or(config.limits.provider_connect_timeout);
    let connected = match timeout(connect_timeout, connect(&context, &spec)).await {
        Ok(Ok(model)) => model,
        Ok(Err(err)) => {
            if matches!(&err, AppError::Provider(_)) {
                metrics.provider_error(spec.provider.as_str(), &spec.model);
            }
            finish_session(
                outbound_tx,
                writer_task,
                None,
                Err(err),
                &metrics,
                &session_id,
                &request_id,
            )
            .await;
            cleanup_session(
                &context,
                &claims,
                &session_id,
                started_at,
                true,
                false,
                false,
                false,
                spec.provider,
                &spec.model,
                SessionUsage::default(),
            )
            .await;
            return Err(AppError::Closed);
        }
        Err(_) => {
            metrics.provider_error(spec.provider.as_str(), &spec.model);
            finish_session(
                outbound_tx,
                writer_task,
                None,
                Err(AppError::Provider(
                    "voice provider connection timed out".to_owned(),
                )),
                &metrics,
                &session_id,
                &request_id,
            )
            .await;
            cleanup_session(
                &context,
                &claims,
                &session_id,
                started_at,
                true,
                false,
                false,
                false,
                spec.provider,
                &spec.model,
                SessionUsage::default(),
            )
            .await;
            return Err(AppError::Closed);
        }
    };
    let effective_provider = connected.provider;
    let effective_model = connected.model.clone();
    if effective_provider != spec.provider || effective_model != spec.model {
        audit_event(
            "session.fallback",
            "allow",
            Some(&claims.sub),
            Some(&claims.tenant),
            Some(&session_id),
            &format!(
                "requested={}/{} effective={}/{}",
                spec.provider.as_str(),
                spec.model,
                effective_provider.as_str(),
                effective_model
            ),
        );
    }

    let session_duration = if spec.turn_detection == crate::protocol::TurnDetection::Continuous {
        config
            .limits
            .max_session_duration
            .min(Duration::from_secs(crate::model::HARU_MAX_SESSION_SECONDS))
    } else {
        config.limits.max_session_duration
    };
    // Claim the durable turn epoch before accepting media for this attachment.
    let attached = async {
        let turns = context
            .store
            .open_turn_stream(
                &session_id,
                spec.context_id.as_deref().unwrap_or(&session_id),
                session_duration.as_secs(),
            )
            .await?;
        let playback_cursor = if turns.is_some() {
            context.store.playback_cursor(&session_id).await?
        } else {
            None
        };
        Ok::<_, AppError>((turns, playback_cursor))
    }
    .await;
    let (turns, playback_cursor) = match attached {
        Ok(attached) => attached,
        Err(err) => {
            finish_session(
                outbound_tx,
                writer_task,
                Some(connected.handle),
                Err(err),
                &metrics,
                &session_id,
                &request_id,
            )
            .await;
            return Err(AppError::Closed);
        }
    };

    enqueue_json(
        &outbound_tx,
        ServerMessage::SessionCreated {
            protocol_version: PROTOCOL_VERSION,
            session_id: session_id.clone(),
            provider: effective_provider,
            model: effective_model.clone(),
            audio: spec.audio,
            turn_detection: spec.turn_detection,
            request_id: Some(request_id.clone()),
            capabilities: crate::capabilities::names_for(effective_provider),
            transcript_storage,
            playback_cursor,
        },
    )?;
    let mut model = connected.handle;

    // Record the resolved transport and mark the session live before any media
    // is accepted. A store hiccup is logged, not fatal: the call stays usable
    // and usage is still recorded at teardown.
    let transport = context
        .store
        .get_session(&session_id)
        .await
        .ok()
        .flatten()
        .and_then(|session| session.transport)
        .unwrap_or_else(|| crate::capabilities::transport_for(effective_provider).to_owned());
    if let Err(err) = context
        .store
        .set_transport(
            &session_id,
            &transport,
            effective_provider,
            &effective_model,
        )
        .await
    {
        tracing::error!(session_id = %session_id, error = %err, "session transport not persisted");
    }
    if let Err(err) = context
        .store
        .mark_live(&session_id, effective_provider, &effective_model, now_ms())
        .await
    {
        tracing::error!(session_id = %session_id, error = %err, "session live state not persisted");
    }

    let mut state = SessionState::default();
    let mut started = false;
    let mut provider_ready = false;
    let mut input_speech_active = false;
    let mut output_sequence = 0u32;
    let mut playback: Option<(PlaybackCursor, Arc<AtomicU64>)> = None;
    let mut completed_generation = None;
    let output_bytes_per_second =
        u64::from(spec.audio.channels) * 2 * u64::from(spec.audio.output_sample_rate);
    let mut response_started_at: Option<Instant> = None;
    let mut greeting_sent = false;
    let mut resumed = false;
    let mut explicit_end = false;
    let mut tool_calls_this_turn = 0usize;
    let mut pending_approvals: HashMap<String, PendingApproval> = HashMap::new();
    let (tool_tx, mut tool_rx) = mpsc::channel::<ToolCompletion>(8);
    let mut approval_tick = interval(Duration::from_millis(500));
    approval_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut drain_tick = interval(Duration::from_secs(1));
    drain_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut drain_deadline: Option<Instant> = None;
    let mut usage = SessionUsage::default();

    let session_deadline = sleep(session_duration);
    tokio::pin!(session_deadline);
    let start_deadline = sleep(config.limits.start_timeout);
    tokio::pin!(start_deadline);
    let idle_deadline = sleep(config.limits.idle_timeout);
    tokio::pin!(idle_deadline);

    let outcome = loop {
        tokio::select! {
            _ = async {
                if let Some(turns) = &turns {
                    turns.closed().await;
                }
            }, if turns.is_some() => {
                break Err(AppError::Unavailable("durable voice session lost its fence".into()));
            }
            incoming = stream.next() => {
                let Some(incoming) = incoming else {
                    break Ok(());
                };
                let incoming = match incoming {
                    Ok(message) => message,
                    Err(err) => {
                        break Err(AppError::Protocol(format!(
                            "client WebSocket read failed: {err}"
                        )));
                    }
                };
                idle_deadline
                    .as_mut()
                    .reset(tokio::time::Instant::now() + config.limits.idle_timeout);

                match incoming {
                    Message::Text(text) => {
                        if text.len() > config.limits.max_text_frame_bytes {
                            break Err(AppError::Protocol(
                                "client text frame exceeds the configured limit".to_owned(),
                            ));
                        }
                        let message: ClientMessage = match serde_json::from_slice(text.as_ref()) {
                            Ok(message) => message,
                            Err(err) => {
                                break Err(AppError::Protocol(format!(
                                    "invalid client message: {err}"
                                )));
                            }
                        };
                        match message {
                            ClientMessage::SessionStart {
                                protocol_version,
                                resume_token,
                                capabilities: _client_capabilities,
                            } => {
                                if protocol_version != PROTOCOL_VERSION {
                                    break Err(AppError::Protocol(format!(
                                        "unsupported protocol version {protocol_version}"
                                    )));
                                }
                                if started {
                                    continue;
                                }
                                if let Some(token) = resume_token {
                                    if spec.turn_detection == crate::protocol::TurnDetection::Continuous {
                                        break Err(AppError::Protocol("continuous sessions cannot be resumed".to_owned()));
                                    }
                                    let resumed_claims = match context.tickets.verify_resume(&token) {
                                        Ok(claims) => claims,
                                        Err(_) => {
                                            audit_event(
                                                "session.resume",
                                                "deny",
                                                Some(&claims.sub),
                                                Some(&claims.tenant),
                                                Some(&session_id),
                                                "resume token rejected",
                                            );
                                            break Err(AppError::Protocol(
                                                "resume token is invalid or expired".to_owned(),
                                            ));
                                        }
                                    };
                                    if resumed_claims.session_id != claims.session_id
                                        || resumed_claims.sub != claims.sub
                                        || resumed_claims.tenant != claims.tenant
                                    {
                                        audit_event(
                                            "session.resume",
                                            "deny",
                                            Some(&claims.sub),
                                            Some(&claims.tenant),
                                            Some(&session_id),
                                            "resume token scope mismatch",
                                        );
                                        break Err(AppError::Protocol(
                                            "resume token does not belong to this session".to_owned(),
                                        ));
                                    }
                                    resumed = true;
                                    metrics.reconnect_request();
                                    audit_event(
                                        "session.resume",
                                        "allow",
                                        Some(&claims.sub),
                                        Some(&claims.tenant),
                                        Some(&session_id),
                                        "session resumed",
                                    );
                                }
                                started = true;
                                if provider_ready {
                                    if let Err(err) = on_ready(
                                        &outbound_tx,
                                        &model,
                                        &session_id,
                                        &spec,
                                        &mut greeting_sent,
                                        &config,
                                    ) {
                                        break Err(err);
                                    }
                                }
                            }
                            ClientMessage::VadSpeechStarted | ClientMessage::VadSpeechEnded
                                if spec.turn_detection == crate::protocol::TurnDetection::Continuous => {}
                            ClientMessage::VadSpeechStarted => {
                                if !started {
                                    break Err(AppError::Protocol(
                                        "session.start must be sent first".to_owned(),
                                    ));
                                }
                                if let Err(err) = interrupt_active(
                                    &mut state,
                                    &model,
                                    &outbound_tx,
                                    &metrics,
                                    turns.as_ref(),
                                ) {
                                    break Err(err);
                                }
                                if !input_speech_active {
                                    if spec.turn_detection
                                        == crate::protocol::TurnDetection::ClientVad
                                        && let Err(err) = model.speech_started()
                                    {
                                        break Err(err.into());
                                    }
                                    input_speech_active = true;
                                    if let Err(err) = enqueue_json(
                                        &outbound_tx,
                                        ServerMessage::InputAudioStarted,
                                    ) {
                                        break Err(err);
                                    }
                                }
                            }
                            ClientMessage::VadSpeechEnded => {
                                if !started {
                                    break Err(AppError::Protocol(
                                        "session.start must be sent first".to_owned(),
                                    ));
                                }
                                if input_speech_active {
                                    if spec.turn_detection
                                        == crate::protocol::TurnDetection::ClientVad
                                        && let Err(err) = model.commit()
                                    {
                                        break Err(err.into());
                                    }
                                    input_speech_active = false;
                                    if let Err(err) = enqueue_json(
                                        &outbound_tx,
                                        ServerMessage::InputAudioStopped,
                                    ) {
                                        break Err(err);
                                    }
                                }
                            }
                            ClientMessage::ResponseCancel {
                                generation,
                                response_id,
                            } => {
                                if !started {
                                    break Err(AppError::Protocol(
                                        "session.start must be sent first".to_owned(),
                                    ));
                                }
                                if spec.turn_detection == crate::protocol::TurnDetection::Continuous {
                                    let _ = enqueue_json(&outbound_tx, ServerMessage::Error {
                                        code: "unsupported_control".to_owned(),
                                        message: "Haru handles interruptions from microphone audio".to_owned(),
                                        retryable: false,
                                        request_id: Some(request_id.clone()),
                                    });
                                    continue;
                                }
                                if cancel_matches(&state, generation, response_id.as_deref()) {
                                    if let Err(err) = interrupt_active(
                                        &mut state,
                                        &model,
                                        &outbound_tx,
                                        &metrics,
                                        turns.as_ref(),
                                    ) {
                                        break Err(err);
                                    }
                                }
                            }
                            ClientMessage::TextInput { text } => {
                                if !started {
                                    break Err(AppError::Protocol(
                                        "session.start must be sent first".to_owned(),
                                    ));
                                }
                                if spec.turn_detection == crate::protocol::TurnDetection::Continuous {
                                    let _ = enqueue_json(&outbound_tx, ServerMessage::Error {
                                        code: "unsupported_control".to_owned(),
                                        message: "Haru accepts microphone audio only".to_owned(),
                                        retryable: false,
                                        request_id: Some(request_id.clone()),
                                    });
                                    continue;
                                }
                                let text = text.trim().to_owned();
                                if text.is_empty() {
                                    break Err(AppError::Protocol(
                                        "text.input cannot be empty".to_owned(),
                                    ));
                                }
                                if text.len() > config.limits.max_response_text_bytes {
                                    break Err(AppError::Protocol(
                                        "text.input exceeds the configured limit".to_owned(),
                                    ));
                                }
                                if let Err(err) = interrupt_active(
                                    &mut state,
                                    &model,
                                    &outbound_tx,
                                    &metrics,
                                    turns.as_ref(),
                                ) {
                                    break Err(err);
                                }
                                if let Err(err) = model.text_input(text) {
                                    metrics.provider_error(effective_provider.as_str(), &effective_model);
                                    break Err(err.into());
                                }
                            }
                            ClientMessage::ToolApproval {
                                call_id,
                                approved,
                                reason,
                            } => {
                                let Some(pending) = pending_approvals.remove(&call_id) else {
                                    let _ = enqueue_json(
                                        &outbound_tx,
                                        ServerMessage::Error {
                                            code: "unknown_tool_call".to_owned(),
                                            message: "no tool call is awaiting approval".to_owned(),
                                            retryable: false,
                                            request_id: Some(request_id.clone()),
                                        },
                                    );
                                    continue;
                                };
                                if approved {
                                    let Some(definition) =
                                        context.tools.definition(&pending.name).cloned()
                                    else {
                                        reject_tool(
                                            &model,
                                            &outbound_tx,
                                            &call_id,
                                            &pending.name,
                                            "tool is no longer configured",
                                         );
                                        continue;
                                    };
                                    spawn_tool(
                                        context.tools.clone(),
                                        definition,
                                        call_id,
                                        pending.arguments,
                                        tool_tx.clone(),
                                        metrics.clone(),
                                    );
                                } else {
                                    metrics.tool_rejected();
                                    audit_event(
                                        "tool.approval",
                                        "deny",
                                        Some(&claims.sub),
                                        Some(&claims.tenant),
                                        Some(&session_id),
                                        reason
                                            .as_deref()
                                            .unwrap_or("tool call rejected by client"),
                                    );
                                    reject_tool(
                                        &model,
                                        &outbound_tx,
                                        &call_id,
                                        &pending.name,
                                        "tool call was rejected",
                                    );
                                }
                            }
                            ClientMessage::PlaybackAck { generation, response_id, played_ms } => {
                                let Some((cursor, written_pcm)) = playback.as_mut() else {
                                    continue;
                                };
                                let written_ms = written_pcm.load(Ordering::Relaxed)
                                    .saturating_mul(1_000) / output_bytes_per_second.max(1);
                                if cursor.generation == generation
                                    && cursor.response_id == response_id
                                    && (state.generation_for(Some(&response_id)) == Some(generation)
                                        || completed_generation == Some(generation))
                                    && played_ms > cursor.played_ms
                                    && u64::from(played_ms) <= written_ms
                                {
                                    cursor.played_ms = played_ms;
                                    if let Err(err) = queue_turn_transition(
                                        turns.as_ref(),
                                        TurnTransition::Playback(cursor.clone()),
                                    ) {
                                        break Err(err);
                                    }
                                }
                            }
                            ClientMessage::SessionEnd => {
                                explicit_end = true;
                                break Ok(());
                            }
                        }
                    }
                    Message::Binary(frame) => {
                        if !started {
                            break Err(AppError::Protocol(
                                "session.start must be sent before audio".to_owned(),
                            ));
                        }
                        let audio = match crate::protocol::decode_audio_frame(
                            frame,
                            config.limits.max_audio_frame_bytes,
                        ) {
                            Ok(audio) => audio,
                            Err(err) => break Err(AppError::Protocol(err)),
                        };
                        if audio.generation != 0 {
                            break Err(AppError::Protocol(
                                "client audio generation must be zero".to_owned(),
                            ));
                        }
                        match state.observe_input_sequence(audio.sequence) {
                            SequenceDecision::Accepted => {}
                            _ => {
                                metrics.dropped_input();
                                continue;
                            }
                        }
                        metrics.input_audio(audio.pcm.len());
                        if let Err(err) = model.try_send_audio(audio) {
                            metrics.provider_error(effective_provider.as_str(), &effective_model);
                            break Err(err.into());
                        }
                    }
                    Message::Ping(payload) => {
                        let _ = outbound_tx.try_send(Outbound::Pong(payload));
                    }
                    Message::Pong(_) => {}
                    Message::Close(_) => break Ok(()),
                }
            }
            event = model.next_event() => {
                let Some(event) = event else {
                    metrics.provider_error(effective_provider.as_str(), &effective_model);
                    break Err(AppError::Provider(
                        "voice provider stopped sending events".to_owned(),
                    ));
                };
                match event {
                    ModelEvent::Ready => {
                        let first_ready = !provider_ready;
                        provider_ready = true;
                        if started && first_ready {
                            if let Err(err) = on_ready(
                                &outbound_tx,
                                &model,
                                &session_id,
                                &spec,
                                &mut greeting_sent,
                                &config,
                            ) {
                                break Err(err);
                            }
                        }
                    }
                    ModelEvent::SpeechStarted => {
                        if !started {
                            continue;
                        }
                        if let Err(err) = interrupt_active(
                            &mut state,
                            &model,
                            &outbound_tx,
                            &metrics,
                            turns.as_ref(),
                        ) {
                            break Err(err);
                        }
                        if !input_speech_active {
                            input_speech_active = true;
                            if let Err(err) = enqueue_json(
                                &outbound_tx,
                                ServerMessage::InputAudioStarted,
                            ) {
                                break Err(err);
                            }
                        }
                    }
                    ModelEvent::SpeechStopped => {
                        if started && input_speech_active {
                            input_speech_active = false;
                            if let Err(err) = enqueue_json(
                                &outbound_tx,
                                ServerMessage::InputAudioStopped,
                            ) {
                                break Err(err);
                            }
                        }
                    }
                    ModelEvent::Interrupted => {
                        if started {
                            if let Err(err) = interrupt_active(
                                &mut state,
                                &model,
                                &outbound_tx,
                                &metrics,
                                turns.as_ref(),
                            ) {
                                break Err(err);
                            }
                        }
                    }
                    ModelEvent::ResponseStarted { response_id } => {
                        if !started {
                            continue;
                        }
                        if response_id.is_empty() {
                            break Err(AppError::Provider(
                                "provider returned an empty response ID".to_owned(),
                            ));
                        }
                        tool_calls_this_turn = 0;
                        let (generation, replaced) = state.begin_response(response_id.clone());
                        if turns.is_some()
                            && playback.as_ref().is_none_or(|(cursor, _)| cursor.generation != generation)
                        {
                            playback = Some((PlaybackCursor {
                                generation,
                                response_id: response_id.clone(),
                                played_ms: 0,
                            }, Arc::new(AtomicU64::new(0))));
                            completed_generation = None;
                        }
                        if let Some(old) = replaced {
                            if let Err(err) = queue_turn_transition(
                                turns.as_ref(),
                                TurnTransition::Interrupt(old.generation),
                            ) {
                                break Err(err);
                            }
                            metrics.interruption();
                            if let Err(err) = enqueue_json(
                                &outbound_tx,
                                ServerMessage::AudioCleared {
                                    generation: old.generation,
                                    response_id: Some(old.response_id),
                                },
                            ) {
                                break Err(err);
                            }
                        }
                        response_started_at = Some(Instant::now());
                        if let Err(err) = enqueue_json(
                            &outbound_tx,
                            ServerMessage::ResponseCreated {
                                generation,
                                response_id,
                            },
                        ) {
                            break Err(err);
                        }
                    }
                    ModelEvent::Audio { response_id, pcm } => {
                        if !started || spec.text_only {
                            continue;
                        }
                        let Some(generation) = state.generation_for(response_id.as_deref()) else {
                            continue;
                        };
                        if let Some(started_at) = response_started_at.take() {
                            metrics.first_audio_latency(started_at.elapsed().as_micros() as u64);
                        }
                        let frame = AudioChunk::new(
                            output_sequence,
                            now_ms(),
                            generation,
                            pcm.clone(),
                        )
                        .encode();
                        output_sequence = output_sequence.wrapping_add(1);
                        let written_pcm = playback.as_ref().map(|(_, written_pcm)| {
                            Arc::clone(written_pcm)
                        });
                        match timeout(
                            Duration::from_millis(250),
                            outbound_tx.send(Outbound::Audio { frame, written_pcm }),
                        )
                        .await
                        {
                            Ok(Ok(())) => {
                                metrics.output_audio(pcm.len());
                                usage.audio_ms += (pcm.len() as u64 * 1_000)
                                    / ((spec.audio.channels as u64)
                                        * 2
                                        * spec.audio.output_sample_rate as u64)
                                        .max(1);
                            }
                            Ok(Err(_)) => break Err(AppError::Closed),
                            Err(_) => {
                                metrics.dropped_output();
                                break Err(AppError::Protocol(
                                    "client is not consuming audio quickly enough".to_owned(),
                                ));
                            }
                        }
                    }
                    ModelEvent::Transcript {
                        response_id,
                        role,
                        text,
                        final_chunk,
                    } => {
                        if !started {
                            continue;
                        }
                        let generation = match role {
                            TranscriptRole::User => 0,
                            TranscriptRole::Assistant => {
                                let Some(generation) =
                                    state.generation_for(response_id.as_deref())
                                else {
                                    continue;
                                };
                                generation
                            }
                        };
                        if transcript_storage {
                            let event = TranscriptEvent {
                                ts_ms: now_ms(),
                                role,
                                text: text.clone(),
                                generation,
                                response_id: response_id.clone(),
                                sources: None,
                            };
                            if let Err(err) = context.transcripts.append(
                                &claims.tenant,
                                &claims.sub,
                                &session_id,
                                &event,
                            ) {
                                tracing::warn!(
                                    session_id = %session_id,
                                    error = %err,
                                    "transcript append failed"
                                );
                            } else {
                                metrics.transcript_event(text.len());
                            }
                            if let Err(err) = context
                                .store
                                .append_transcript(&TranscriptRow {
                                    session_id: session_id.clone(),
                                    generation,
                                    role,
                                    text: text.clone(),
                                    final_chunk,
                                    response_id: response_id.clone(),
                                    ts_ms: now_ms(),
                                })
                                .await
                            {
                                tracing::warn!(
                                    session_id = %session_id,
                                    error = %err,
                                    "transcript row not persisted"
                                );
                            }
                        }
                        if role == TranscriptRole::Assistant {
                            usage.tts_chars += text.len() as u64;
                        }
                        if let Err(err) = enqueue_json(
                            &outbound_tx,
                            ServerMessage::TranscriptDelta {
                                generation,
                                response_id,
                                role,
                                text,
                                final_chunk,
                            },
                        ) {
                            break Err(err);
                        }
                    }
                    ModelEvent::ResponseDone { response_id, status } => {
                        if let Some(generation) = state.finish_response(&response_id) {
                            completed_generation = Some(generation);
                            if let Err(err) = queue_turn_transition(
                                turns.as_ref(),
                                TurnTransition::Advance(generation),
                            ) {
                                break Err(err);
                            }
                            response_started_at = None;
                            if let Err(err) = enqueue_json(
                                &outbound_tx,
                                ServerMessage::ResponseDone {
                                    generation,
                                    response_id,
                                    status,
                                },
                            ) {
                                break Err(err);
                            }
                        }
                    }
                    ModelEvent::ToolCall {
                        call_id,
                        name,
                        arguments,
                    } => {
                        if !started {
                            continue;
                        }
                        if !spec.tools.enabled
                            || !spec.tools.allowed.iter().any(|allowed| allowed == &name)
                        {
                            metrics.tool_rejected();
                            reject_tool(
                                &model,
                                &outbound_tx,
                                &call_id,
                                &name,
                                "tool is not allowed for this session",
                            );
                            continue;
                        }
                        let max_calls = config
                            .tools
                            .max_calls_per_turn
                            .min(config.limits.max_tool_calls_per_turn);
                        if tool_calls_this_turn >= max_calls {
                            metrics.tool_rejected();
                            reject_tool(
                                &model,
                                &outbound_tx,
                                &call_id,
                                &name,
                                "tool call limit reached for this turn",
                            );
                            continue;
                        }
                        let Some(definition) = context.tools.definition(&name).cloned() else {
                            metrics.tool_rejected();
                            reject_tool(
                                &model,
                                &outbound_tx,
                                &call_id,
                                &name,
                                "tool is not configured",
                            );
                            continue;
                        };
                        if let Err(err) = context.tools.validate_arguments(&definition, &arguments) {
                            metrics.tool_rejected();
                            reject_tool(
                                &model,
                                &outbound_tx,
                                &call_id,
                                &name,
                                &err.to_string(),
                            );
                            continue;
                        }
                        tool_calls_this_turn += 1;
                        if definition.require_approval {
                            if pending_approvals.contains_key(&call_id) {
                                continue;
                            }
                            pending_approvals.insert(
                                call_id.clone(),
                                PendingApproval {
                                    name: name.clone(),
                                    arguments: arguments.clone(),
                                    deadline: Instant::now() + config.tools.approval_timeout,
                                },
                            );
                            if let Err(err) = enqueue_json(
                                &outbound_tx,
                                ServerMessage::ToolApprovalRequired {
                                    call_id,
                                    name,
                                    arguments,
                                    expires_in_ms: config.tools.approval_timeout.as_millis() as u64,
                                },
                            ) {
                                break Err(err);
                            }
                        } else {
                            spawn_tool(
                                context.tools.clone(),
                                definition,
                                call_id,
                                arguments,
                                tool_tx.clone(),
                                metrics.clone(),
                            );
                        }
                    }
                    ModelEvent::StageLatency {
                        stage,
                        microseconds,
                    } => metrics.stage_latency(stage, microseconds),
                    ModelEvent::TextFallback {
                        generation,
                        response_id,
                        text,
                    } => {
                        if !started {
                            continue;
                        }
                        if let Err(err) = enqueue_json(
                            &outbound_tx,
                            ServerMessage::TextFallback {
                                generation,
                                response_id,
                                text,
                            },
                        ) {
                            break Err(err);
                        }
                    }
                    ModelEvent::Error {
                        code,
                        message,
                        fatal,
                    } => {
                        metrics.provider_error(effective_provider.as_str(), &effective_model);
                        tracing::warn!(
                            session_id = %session_id,
                            provider = ?effective_provider,
                            error_code = %code,
                            error = %message,
                            "voice provider error"
                        );
                        if fatal {
                            break Err(AppError::Provider(message));
                        }
                        if let Err(err) = enqueue_json(
                            &outbound_tx,
                            ServerMessage::Error {
                                code,
                                message: "The voice provider reported a recoverable error."
                                    .to_owned(),
                                retryable: true,
                                request_id: Some(request_id.clone()),
                            },
                        ) {
                            break Err(err);
                        }
                    }
                }
            }
            Some(completion) = tool_rx.recv() => {
                let (output, is_error, status) = match completion.result {
                    Ok(output) => (output.value, false, "ok"),
                    Err(message) => (json!({"error": message}), true, "error"),
                };
                if let Err(err) = model.tool_result(
                    completion.call_id.clone(),
                    output,
                    is_error,
                ) {
                    metrics.provider_error(effective_provider.as_str(), &effective_model);
                    break Err(err.into());
                }
                if is_error {
                    metrics.tool_call(false);
                } else {
                    metrics.tool_call(true);
                    usage.tool_calls += 1;
                }
                if let Err(err) = enqueue_json(
                    &outbound_tx,
                    ServerMessage::ToolResult {
                        call_id: completion.call_id,
                        name: completion.name,
                        status: status.to_owned(),
                    },
                ) {
                    break Err(err);
                }
            }
            _ = approval_tick.tick() => {
                if pending_approvals.is_empty() {
                    continue;
                }
                let now = Instant::now();
                let expired: Vec<String> = pending_approvals
                    .iter()
                    .filter(|(_, pending)| pending.deadline <= now)
                    .map(|(call_id, _)| call_id.clone())
                    .collect();
                for call_id in expired {
                    if let Some(pending) = pending_approvals.remove(&call_id) {
                        metrics.tool_rejected();
                        reject_tool(
                            &model,
                            &outbound_tx,
                            &call_id,
                            &pending.name,
                            "tool approval timed out",
                        );
                    }
                }
            }
            _ = drain_tick.tick() => {
                if drain_deadline.is_none() && context.is_shutting_down() {
                    drain_deadline = Some(Instant::now() + config.limits.drain_timeout);
                    if let Err(err) = enqueue_json(
                        &outbound_tx,
                        ServerMessage::SessionClosing {
                            reason: "service_restart".to_owned(),
                            retryable: true,
                            reconnect_delay_ms: Some(config.limits.drain_timeout.as_millis() as u64),
                        },
                    ) {
                        break Err(err);
                    }
                }
                if let Some(deadline) = drain_deadline
                    && Instant::now() >= deadline
                {
                    break Err(AppError::Unavailable(
                        "the voice service is draining".to_owned(),
                    ));
                }
            }
            writer_error = &mut writer_error_rx => {
                match writer_error {
                    Ok(message) => {
                        break Err(AppError::Protocol(format!(
                            "client WebSocket write failed: {message}"
                        )));
                    }
                    Err(_) => break Err(AppError::Closed),
                }
            }
            _ = &mut session_deadline => {
                break Err(AppError::Protocol(
                    "maximum session duration reached".to_owned(),
                ));
            }
            _ = &mut start_deadline, if !started => {
                break Err(AppError::Protocol(
                    "session.start was not received in time".to_owned(),
                ));
            }
            _ = &mut idle_deadline => {
                break Err(AppError::Protocol("idle timeout reached".to_owned()));
            }
        }
    };

    let succeeded = outcome.is_ok();
    finish_session(
        outbound_tx,
        writer_task,
        Some(model),
        outcome,
        &metrics,
        &session_id,
        &request_id,
    )
    .await;

    cleanup_session(
        &context,
        &claims,
        &session_id,
        started_at,
        turns.as_ref().is_none_or(|turns| !turns.is_closed()),
        succeeded,
        resumed,
        explicit_end,
        effective_provider,
        &effective_model,
        usage,
    )
    .await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn cleanup_session(
    context: &ServiceContext,
    claims: &TicketClaims,
    session_id: &str,
    started_at: Instant,
    owns_session: bool,
    succeeded: bool,
    resumed: bool,
    explicit_end: bool,
    provider: crate::protocol::ProviderKind,
    model: &str,
    usage: SessionUsage,
) {
    let elapsed_ms = started_at
        .elapsed()
        .as_millis()
        .min(u64::MAX as u128)
        .max(1) as u64;
    let ended_at = now_ms();
    // An explicit session.end is final. A dropped transport leaves a resumable
    // window; maintenance ends it if the client never returns.
    let (status, reason) = if !succeeded {
        (SessionStatus::Failed, "error")
    } else if explicit_end {
        (SessionStatus::Ended, "completed")
    } else if provider == crate::protocol::ProviderKind::Haru {
        (SessionStatus::Ended, "disconnected")
    } else {
        (SessionStatus::Draining, "awaiting_resume")
    };
    // A rejected durable worker may have been replaced by a reconnect.
    if owns_session
        && let Err(err) = context
            .store
            .finish_session(session_id, status, reason, ended_at)
            .await
    {
        tracing::error!(session_id = %session_id, error = %err, "session end not persisted");
    }
    let minutes = elapsed_ms.div_ceil(60_000);
    let cents = minutes.saturating_mul(context.config.quotas.estimated_cents_per_minute);
    let event = UsageEvent {
        tenant: claims.tenant.clone(),
        session_id: session_id.to_owned(),
        generation: 0,
        provider,
        model: model.to_owned(),
        input_tokens: 0,
        output_tokens: 0,
        audio_ms: usage.audio_ms,
        tts_chars: usage.tts_chars,
        tool_calls: usage.tool_calls,
        session_ms: elapsed_ms,
        cents,
        ts_ms: ended_at,
    };
    if let Err(err) = context.store.record_usage(&event).await {
        tracing::error!(session_id = %session_id, error = %err, "usage not persisted");
    }
    context
        .quotas
        .record_session_end(&claims.tenant, &claims.sub, started_at.elapsed().as_secs());
    if owns_session {
        context.registry.remove(session_id);
    }
    audit_event(
        "session.ended",
        if succeeded { "allow" } else { "error" },
        Some(&claims.sub),
        Some(&claims.tenant),
        Some(session_id),
        if resumed {
            "resumed session ended"
        } else {
            "session ended"
        },
    );
}

fn on_ready(
    outbound: &mpsc::Sender<Outbound>,
    model: &VoiceModelHandle,
    session_id: &str,
    spec: &crate::protocol::SessionSpec,
    greeting_sent: &mut bool,
    config: &crate::config::AppConfig,
) -> Result<(), AppError> {
    enqueue_json(
        outbound,
        ServerMessage::SessionReady {
            session_id: session_id.to_owned(),
        },
    )?;
    if !*greeting_sent {
        if let Some(greeting) = &spec.greeting {
            if greeting.len() <= config.limits.max_response_text_bytes {
                *greeting_sent = true;
                if let Err(err) = model.create_response(Some(greeting.clone())) {
                    tracing::warn!(error = %err, "greeting could not be sent");
                }
            }
        } else {
            *greeting_sent = true;
        }
    }
    Ok(())
}

fn cancel_matches(
    state: &SessionState,
    generation: Option<u64>,
    response_id: Option<&str>,
) -> bool {
    let Some(active) = state.active_response() else {
        return false;
    };
    match (response_id, generation) {
        (Some(response_id), _) => active.response_id == response_id,
        (None, Some(generation)) => active.generation == generation,
        (None, None) => true,
    }
}

fn spawn_tool(
    tools: Arc<ToolRegistry>,
    definition: ToolDefinition,
    call_id: String,
    arguments: Value,
    completions: mpsc::Sender<ToolCompletion>,
    _metrics: Arc<Metrics>,
) {
    let name = definition.name.clone();
    let tool_timeout = definition.timeout;
    tokio::spawn(async move {
        let result = match timeout(tool_timeout, tools.execute(&definition, &arguments)).await {
            Ok(Ok(output)) => Ok(output),
            Ok(Err(err)) => Err(err.to_string()),
            Err(_) => Err("tool request timed out".to_owned()),
        };
        let _ = completions
            .send(ToolCompletion {
                call_id,
                name,
                result,
            })
            .await;
    });
}

fn reject_tool(
    model: &VoiceModelHandle,
    outbound: &mpsc::Sender<Outbound>,
    call_id: &str,
    name: &str,
    reason: &str,
) {
    // Rejection is best effort: the session continues even if the provider or
    // client socket has already gone away.
    if let Err(err) = model.tool_result(call_id.to_owned(), json!({"error": reason}), true) {
        tracing::warn!(call_id = %call_id, error = %err, "tool rejection could not be delivered");
    }
    let _ = enqueue_json(
        outbound,
        ServerMessage::ToolResult {
            call_id: call_id.to_owned(),
            name: name.to_owned(),
            status: "rejected".to_owned(),
        },
    );
}

fn interrupt_active(
    state: &mut SessionState,
    model: &VoiceModelHandle,
    outbound: &mpsc::Sender<Outbound>,
    metrics: &Metrics,
    turns: Option<&mpsc::Sender<TurnTransition>>,
) -> Result<(), AppError> {
    let Some(active) = state.interrupt() else {
        return Ok(());
    };
    metrics.interruption();
    enqueue_json(
        outbound,
        ServerMessage::AudioCleared {
            generation: active.generation,
            response_id: Some(active.response_id.clone()),
        },
    )?;
    model
        .interrupt(active.generation, Some(active.response_id))
        .map_err(|err| AppError::Provider(err.message))?;
    queue_turn_transition(turns, TurnTransition::Interrupt(active.generation))
}

fn queue_turn_transition(
    turns: Option<&mpsc::Sender<TurnTransition>>,
    transition: TurnTransition,
) -> Result<(), AppError> {
    if let Some(turns) = turns {
        turns.try_send(transition).map_err(|_| {
            AppError::Unavailable("durable voice transition queue unavailable".into())
        })?;
    }
    Ok(())
}

fn enqueue_json(outbound: &mpsc::Sender<Outbound>, message: ServerMessage) -> Result<(), AppError> {
    outbound
        .try_send(Outbound::Json(message))
        .map_err(|_| AppError::Protocol("client output queue is full".to_owned()))?;
    Ok(())
}

async fn writer_loop(
    mut sink: futures_util::stream::SplitSink<WebSocket, Message>,
    mut outbound: mpsc::Receiver<Outbound>,
    error_tx: oneshot::Sender<String>,
) {
    let mut heartbeat = interval(Duration::from_secs(20));
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        let item = tokio::select! {
            item = outbound.recv() => item,
            _ = heartbeat.tick() => {
                if sink.send(Message::Ping(Bytes::new())).await.is_err() {
                    let _ = error_tx.send("heartbeat write failed".to_owned());
                    return;
                }
                continue;
            }
        };
        let Some(item) = item else {
            break;
        };
        let mut written_audio = None;
        let (message, close_after_send) = match item {
            Outbound::Json(message) => (
                Message::Text(
                    serde_json::to_string(&message)
                        .expect("server messages are serializable")
                        .into(),
                ),
                false,
            ),
            Outbound::Audio { frame, written_pcm } => {
                written_audio =
                    written_pcm.map(|written_pcm| (written_pcm, frame.len() - AUDIO_HEADER_LEN));
                (Message::Binary(frame), false)
            }
            Outbound::Pong(payload) => (Message::Pong(payload), false),
            Outbound::Close(code, reason) => (
                Message::Close(Some(CloseFrame {
                    code,
                    reason: truncate_reason(reason).into(),
                })),
                true,
            ),
        };
        if let Err(err) = sink.send(message).await {
            let _ = error_tx.send(err.to_string());
            return;
        }
        if let Some((written_pcm, bytes)) = written_audio {
            written_pcm.fetch_add(bytes as u64, Ordering::Relaxed);
        }
        if close_after_send {
            let _ = sink.flush().await;
            return;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn finish_session(
    outbound: mpsc::Sender<Outbound>,
    mut writer_task: tokio::task::JoinHandle<()>,
    model: Option<VoiceModelHandle>,
    outcome: Result<(), AppError>,
    metrics: &Metrics,
    session_id: &str,
    request_id: &str,
) {
    if let Err(err) = &outcome {
        metrics.session_error();
        tracing::warn!(session_id = %session_id, error = ?err, "voice session error");
        let message = ServerMessage::Error {
            code: err.code().to_owned(),
            message: err.safe_message(),
            retryable: err.retryable(),
            request_id: Some(request_id.to_owned()),
        };
        let _ = enqueue_json(&outbound, message);
    }

    let (close_code, reason) = match &outcome {
        Ok(()) => (1000, "session complete".to_owned()),
        Err(AppError::Protocol(_)) => (1008, "session policy or protocol error".to_owned()),
        Err(AppError::Provider(_)) => (1011, "voice provider error".to_owned()),
        Err(_) => (1011, "voice service error".to_owned()),
    };
    let _ = timeout(
        Duration::from_secs(2),
        outbound.send(Outbound::Close(close_code, reason)),
    )
    .await;
    drop(outbound);
    if timeout(Duration::from_secs(3), &mut writer_task)
        .await
        .is_err()
    {
        writer_task.abort();
        tracing::warn!(session_id = %session_id, "client writer did not stop promptly");
    }
    if let Some(model) = model {
        model.close().await;
    }
}

fn truncate_reason(mut reason: String) -> String {
    if reason.len() > 123 {
        let mut end = 123;
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        reason.truncate(end);
    }
    reason
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_reasons_fit_the_websocket_limit() {
        let reason = truncate_reason("é".repeat(100));
        assert!(reason.len() <= 123);
        assert!(reason.is_char_boundary(reason.len()));
    }

    #[test]
    fn cancel_matching_prefers_response_id_then_generation() {
        let mut state = SessionState::default();
        let (generation, _) = state.begin_response("resp_1".to_owned());
        assert!(cancel_matches(&state, Some(generation), None));
        assert!(cancel_matches(&state, None, Some("resp_1")));
        assert!(!cancel_matches(&state, None, Some("resp_other")));
        assert!(!cancel_matches(&state, Some(generation + 1), None));
    }
}
