use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::time::{MissedTickBehavior, interval};

use crate::config::AppConfig;
use crate::metrics::Metrics;
use crate::model::{ModelEvent, ProviderCommand, VoiceModelHandle, provider_channels};
use crate::protocol::{SessionSpec, TranscriptRole};

pub struct MockAdapter;

struct MockResponse {
    response_id: String,
    remaining_frames: usize,
}

impl MockAdapter {
    pub fn connect(
        config: &AppConfig,
        spec: &SessionSpec,
        permit: OwnedSemaphorePermit,
        metrics: Arc<Metrics>,
    ) -> VoiceModelHandle {
        let channels = provider_channels(config);
        let queue_depth = channels.queue_depth.clone();
        let response_after_frames = config.mock.response_after_frames;
        let response_audio_frames = config.mock.response_audio_frames;
        let frame_duration = Duration::from_millis(config.mock.frame_duration_ms.max(1));
        let sample_rate = spec.audio.output_sample_rate;
        let session_id = uuid::Uuid::new_v4().to_string();
        // The mock requests the first allowed tool once so tool approval,
        // execution and result delivery can be exercised end to end.
        let tool_name = spec
            .tools
            .enabled
            .then(|| spec.tools.allowed.first().cloned())
            .flatten();

        let task = tokio::spawn(async move {
            run_provider(
                channels.audio_rx,
                channels.control_rx,
                channels.event_tx,
                response_after_frames,
                response_audio_frames,
                frame_duration,
                sample_rate,
                session_id,
                queue_depth,
                tool_name,
            )
            .await;
        });

        VoiceModelHandle::new(
            channels.audio_tx,
            channels.control_tx,
            channels.event_rx,
            task,
            Some(permit),
            metrics,
            channels.queue_depth,
        )
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_provider(
    mut audio_commands: mpsc::Receiver<ProviderCommand>,
    mut control_commands: mpsc::UnboundedReceiver<ProviderCommand>,
    events: mpsc::Sender<ModelEvent>,
    response_after_frames: usize,
    response_audio_frames: usize,
    frame_duration: Duration,
    sample_rate: u32,
    session_id: String,
    queue_depth: Arc<AtomicI64>,
    mut tool_name: Option<String>,
) {
    if events.send(ModelEvent::Ready).await.is_err() {
        return;
    }

    let mut ticker = interval(frame_duration);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut frames_since_response = 0usize;
    let mut speech_active = false;
    let mut response: Option<MockResponse> = None;
    let mut response_counter = 0u64;
    let mut pending_call: Option<(String, String)> = None;

    loop {
        tokio::select! {
            biased;
            control = control_commands.recv() => {
                let Some(command) = control else {
                    break;
                };
                let command = match command {
                    ProviderCommand::TextInput { text } => ProviderCommand::CreateResponse {
                        instructions: Some(text),
                    },
                    other => other,
                };
                match command {
                    ProviderCommand::Audio(_) => continue,
                    ProviderCommand::SpeechStarted | ProviderCommand::Commit | ProviderCommand::FlushInput => {}
                    ProviderCommand::TextInput { .. } => {}
                    ProviderCommand::Interrupt { .. } => {
                        if let Some(interrupted) = response.take() {
                            if events
                                .send(ModelEvent::ResponseDone {
                                    response_id: interrupted.response_id,
                                    status: "cancelled".to_owned(),
                                })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        frames_since_response = 0;
                    }
                    ProviderCommand::CreateResponse { instructions } => {
                        response_counter = response_counter.wrapping_add(1).max(1);
                        let response_id = format!("{session_id}-response-{response_counter}");
                        let text = instructions.unwrap_or_else(|| "Mock voice response.".to_owned());
                        if events.send(ModelEvent::ResponseStarted { response_id: response_id.clone() }).await.is_err() {
                            break;
                        }
                        if let Some(name) = tool_name.take() {
                            let call_id = format!("{session_id}-tool-{response_counter}");
                            pending_call = Some((call_id.clone(), response_id));
                            if events.send(ModelEvent::ToolCall {
                                call_id,
                                name,
                                arguments: serde_json::json!({}),
                            }).await.is_err() {
                                break;
                            }
                            continue;
                        }
                        if events.send(ModelEvent::Transcript {
                            response_id: Some(response_id.clone()),
                            role: TranscriptRole::Assistant,
                            text,
                            final_chunk: true,
                        }).await.is_err() {
                            break;
                        }
                        response = Some(MockResponse { response_id, remaining_frames: response_audio_frames });
                    }
                    ProviderCommand::ToolResult { .. } => {
                        if let Some((_, response_id)) = pending_call.take() {
                            if events.send(ModelEvent::Transcript {
                                response_id: Some(response_id.clone()),
                                role: TranscriptRole::Assistant,
                                text: "Tool completed.".to_owned(),
                                final_chunk: true,
                            }).await.is_err() {
                                break;
                            }
                            response = Some(MockResponse {
                                response_id,
                                remaining_frames: response_audio_frames,
                            });
                        }
                    }
                    ProviderCommand::Close => break,
                }
            }
            audio = audio_commands.recv() => {
                let Some(ProviderCommand::Audio(_)) = audio else {
                    break;
                };
                queue_depth.fetch_sub(1, Ordering::Relaxed);
                if !speech_active {
                    speech_active = true;
                    if events.send(ModelEvent::SpeechStarted).await.is_err() {
                        break;
                    }
                }
                frames_since_response = frames_since_response.saturating_add(1);
                if response.is_none()
                    && frames_since_response >= response_after_frames
                {
                    response_counter = response_counter.wrapping_add(1);
                    let response_id = format!(
                        "{session_id}-response-{response_counter}"
                    );
                    speech_active = false;
                    frames_since_response = 0;
                    if events.send(ModelEvent::SpeechStopped).await.is_err() {
                        break;
                    }
                    if events
                        .send(ModelEvent::ResponseStarted {
                            response_id: response_id.clone(),
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                    if events
                        .send(ModelEvent::Transcript {
                            response_id: Some(response_id.clone()),
                            role: TranscriptRole::Assistant,
                            text: "Mock voice response.".to_owned(),
                            final_chunk: true,
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                    response = Some(MockResponse {
                        response_id,
                        remaining_frames: response_audio_frames,
                    });
                }
            }
            _ = ticker.tick() => {
                let Some(current) = response.as_mut() else {
                    continue;
                };
                if current.remaining_frames == 0 {
                    let completed = response.take().expect("response exists");
                    if events
                        .send(ModelEvent::ResponseDone {
                            response_id: completed.response_id,
                            status: "completed".to_owned(),
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                    continue;
                }

                current.remaining_frames -= 1;
                let samples = (sample_rate / 50).max(1) as usize;
                let pcm = Bytes::from(vec![0u8; samples * 2]);
                if events
                    .send(ModelEvent::Audio {
                        response_id: Some(current.response_id.clone()),
                        pcm,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
    }
}
