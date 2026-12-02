//! Opt-in local-model pipeline test. No network provider or model download is used.
//!
//! Requires:
//! - llama-server on 127.0.0.1:18088 with the existing Qwen 0.5B model
//! - Pocket TTS on 127.0.0.1:18013
//! - DYLD_LIBRARY_PATH pointing at voice_agents' sherpa-onnx shared libraries

use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, header};
use bytes::Bytes;
use futures_util::{SinkExt, Stream, StreamExt};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tower::ServiceExt;

use voice_duplex::config::test_config;
use voice_duplex::metrics::Metrics;
use voice_duplex::protocol::{AudioChunk, CreateSessionResponse, ServerMessage, now_ms};
use voice_duplex::server::build_router;

#[tokio::test]
#[ignore = "requires the configured local STT, LLM, and TTS services"]
async fn local_models_end_to_end_smoke() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,voice_duplex=debug")),
        )
        .try_init();

    let sample_path = std::env::var("VOICE_DUPLEX_LOCAL_SAMPLE_WAV").unwrap_or_else(|_| {
        "../voice_agents/models/stt/zipformer-streaming-en-20m/test_wavs/0.wav".to_owned()
    });
    let pcm = read_pcm16_wav(&sample_path).expect("read 16 kHz PCM16 WAV");
    let app = build_router(Arc::new(smoke_config()), Arc::new(Metrics::default()));

    let session_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/sessions")
                .header(header::AUTHORIZATION, "Bearer test-api-key-123456")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "provider": "local_models",
                        "model": "local",
                        "audio": {
                            "input_sample_rate": 16000,
                            "output_sample_rate": 24000,
                            "channels": 1
                        },
                        "turn_detection": "server_vad"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(session_response.status(), 200);
    let body = to_bytes(session_response.into_body(), 64 * 1024)
        .await
        .unwrap();
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let url = format!("ws://{address}{}", created.websocket_url);
    let (mut websocket, _) = connect_async(url).await.unwrap();
    websocket
        .send(Message::Text(
            serde_json::json!({"type": "session.start", "protocol_version": 2})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let ready = collect_until(&mut websocket, false, |message| {
        matches!(message, ServerMessage::SessionReady { .. })
    })
    .await
    .unwrap();
    assert!(matches!(ready, ServerMessage::SessionReady { .. }));

    let second_pcm = pcm.clone();
    let second_start_sequence = (second_pcm.len() / 640) as u32 + 1;
    let (mut sender, mut receiver) = websocket.split();
    let send_task = tokio::spawn(async move {
        for (sequence, chunk) in pcm.chunks(640).enumerate() {
            let frame =
                AudioChunk::new(sequence as u32, now_ms(), 0, Bytes::copy_from_slice(chunk))
                    .encode();
            sender.send(Message::Binary(frame)).await.unwrap();
            sleep(Duration::from_millis(20)).await;
        }
        sender
    });

    let first_response = collect_until(&mut receiver, false, |message| {
        matches!(message, ServerMessage::ResponseCreated { .. })
    })
    .await
    .unwrap();
    let ServerMessage::ResponseCreated {
        generation: first_generation,
        ..
    } = first_response
    else {
        unreachable!()
    };
    let mut sender = send_task.await.unwrap();

    // Speak over the active assistant response. The service must clear the old
    // playback generation and complete a new response from the second turn.
    let second_send_task = tokio::spawn(async move {
        for (offset, chunk) in second_pcm.chunks(640).enumerate() {
            let frame = AudioChunk::new(
                second_start_sequence + offset as u32,
                now_ms(),
                0,
                Bytes::copy_from_slice(chunk),
            )
            .encode();
            sender.send(Message::Binary(frame)).await.unwrap();
            sleep(Duration::from_millis(20)).await;
        }
        sender
    });

    let cleared = collect_until(&mut receiver, false, |message| {
        matches!(message, ServerMessage::AudioCleared { .. })
    })
    .await
    .unwrap();
    let ServerMessage::AudioCleared { generation, .. } = cleared else {
        unreachable!()
    };
    assert_eq!(generation, first_generation);

    let response = collect_until(&mut receiver, true, |message| {
        matches!(message, ServerMessage::ResponseDone { .. })
    })
    .await
    .unwrap();
    let ServerMessage::ResponseDone {
        generation: next_generation,
        status,
        ..
    } = response
    else {
        unreachable!()
    };
    assert_eq!(status, "completed");
    assert!(next_generation > first_generation);

    let mut sender = second_send_task.await.unwrap();
    sender.send(Message::Close(None)).await.unwrap();
    server.abort();
}

fn smoke_config() -> voice_duplex::config::AppConfig {
    let mut config = test_config();
    if let Ok(value) = std::env::var("VOICE_DUPLEX_LOCAL_STT_PROVIDER") {
        config.local_models.stt_provider = value;
    }
    if let Ok(value) = std::env::var("VOICE_DUPLEX_LOCAL_ZIPFORMER_DIR") {
        config.local_models.zipformer_model_dir = value;
    }
    if let Ok(value) = std::env::var("VOICE_DUPLEX_LOCAL_TTS_PROVIDER") {
        config.local_models.tts_provider = value;
    }
    if let Ok(value) = std::env::var("VOICE_DUPLEX_LOCAL_TTS_URL") {
        config.local_models.tts_base_url = value;
    }
    if let Ok(value) = std::env::var("VOICE_DUPLEX_LOCAL_LLM_URL") {
        config.local_models.llm_base_url = value;
    }
    if let Ok(value) = std::env::var("VOICE_DUPLEX_LOCAL_VAD_SILENCE_MS") {
        if let Ok(value) = value.parse() {
            config.local_models.vad_silence_ms = value;
        }
    }
    // Keep the first response active long enough to exercise real barge-in,
    // even with the very fast Pocket TTS backend.
    config.local_models.system_instruction =
        "Answer in at least six short, detailed sentences.".to_owned();
    config.local_models.llm_max_tokens = 120;
    config
}

fn read_pcm16_wav(path: &str) -> Result<Vec<u8>, String> {
    let wav = std::fs::read(path).map_err(|err| format!("read {path}: {err}"))?;
    if wav.len() < 44 || &wav[..4] != b"RIFF" || &wav[8..12] != b"WAVE" {
        return Err("not a RIFF WAV file".to_owned());
    }
    let channels = u16::from_le_bytes([wav[22], wav[23]]);
    let sample_rate = u32::from_le_bytes(wav[24..28].try_into().unwrap());
    let bits_per_sample = u16::from_le_bytes([wav[34], wav[35]]);
    if channels != 1 || sample_rate != 16_000 || bits_per_sample != 16 {
        return Err(format!(
            "expected 16 kHz mono PCM16, got {sample_rate} Hz {channels}ch {bits_per_sample}-bit"
        ));
    }
    Ok(wav[44..].to_vec())
}

async fn collect_until<S, F>(
    stream: &mut S,
    require_audio: bool,
    mut predicate: F,
) -> Result<ServerMessage, String>
where
    S: Stream<Item = Result<Message, WsError>> + Unpin,
    F: FnMut(&ServerMessage) -> bool,
{
    let operation = async {
        let mut received_audio = false;
        while let Some(message) = stream.next().await {
            match message.map_err(|err| err.to_string())? {
                Message::Text(text) => {
                    let message: ServerMessage =
                        serde_json::from_str(&text).map_err(|err| err.to_string())?;
                    if let ServerMessage::Error { code, message, .. } = &message {
                        return Err(format!("server error {code}: {message}"));
                    }
                    if predicate(&message) {
                        if require_audio && !received_audio {
                            return Err("response completed without audio".to_owned());
                        }
                        return Ok(message);
                    }
                }
                Message::Binary(frame) if frame.len() > 20 => received_audio = true,
                Message::Binary(_) => {}
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
                Message::Close(frame) => {
                    return Err(format!("WebSocket closed early: {frame:?}"));
                }
            }
        }
        Err("WebSocket ended before the expected event".to_owned())
    };

    timeout(Duration::from_secs(90), operation)
        .await
        .map_err(|_| "timed out waiting for local model response".to_owned())?
}
