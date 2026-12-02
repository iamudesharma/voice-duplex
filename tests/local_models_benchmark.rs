//! Opt-in local-pipeline latency benchmark. Requires the local model services.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{Body, to_bytes};
use axum::http::{Request, header};
use bytes::Bytes;
use futures_util::{SinkExt, Stream, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tower::ServiceExt;

use voice_duplex::config::test_config;
use voice_duplex::metrics::Metrics;
use voice_duplex::protocol::{AudioChunk, CreateSessionResponse, ServerMessage, now_ms};
use voice_duplex::server::build_router;

#[tokio::test]
#[ignore = "requires the configured local STT, LLM, and TTS services"]
async fn local_pipeline_latency_benchmark() {
    let sample_path = std::env::var("VOICE_DUPLEX_LOCAL_SAMPLE_WAV").unwrap_or_else(|_| {
        "../voice_agents/models/stt/zipformer-streaming-en-20m/test_wavs/0.wav".to_owned()
    });
    let mut pcm = read_pcm16_wav(&sample_path).expect("read 16 kHz PCM16 WAV");
    let audio_ms = std::env::var("VOICE_DUPLEX_BENCHMARK_AUDIO_MS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(8_000)
        .clamp(500, 15_000);
    pcm.truncate(audio_ms * 32); // 16 kHz mono PCM16.
    let turns = std::env::var("VOICE_DUPLEX_BENCHMARK_TURNS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(3)
        .clamp(1, 10);
    let app = build_router(Arc::new(benchmark_config()), Arc::new(Metrics::default()));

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
    wait_for_ready(&mut websocket).await.unwrap();

    let (mut sender, mut receiver) = websocket.split();
    let mut sequence = 0u32;
    for turn in 1..=turns {
        let turn_pcm = pcm.clone();
        let mut turn_sequence = sequence;
        sequence = sequence.wrapping_add((pcm.len() / 640) as u32 + 1);
        let (stop_tx, mut stop_rx) = oneshot::channel();
        let send_task = tokio::spawn(async move {
            for chunk in turn_pcm.chunks(640) {
                let frame =
                    AudioChunk::new(turn_sequence, now_ms(), 0, Bytes::copy_from_slice(chunk))
                        .encode();
                turn_sequence = turn_sequence.wrapping_add(1);
                tokio::select! {
                    _ = &mut stop_rx => break,
                    result = sender.send(Message::Binary(frame)) => result.unwrap(),
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            sender
        });

        let operation = async {
            let mut first_audio_ms = None;
            let mut audio_bytes = 0usize;
            let mut speech_end: Option<Instant> = None;
            let mut stop_tx = Some(stop_tx);
            loop {
                let message = receiver
                    .next()
                    .await
                    .ok_or("WebSocket ended")?
                    .map_err(|err| err.to_string())?;
                match message {
                    Message::Text(text) => {
                        let event: ServerMessage =
                            serde_json::from_str(&text).map_err(|err| err.to_string())?;
                        if let ServerMessage::Error { code, message, .. } = &event {
                            return Err(format!("server error {code}: {message}"));
                        }
                        if matches!(event, ServerMessage::InputAudioStopped) {
                            speech_end = Some(Instant::now());
                            if let Some(stop) = stop_tx.take() {
                                let _ = stop.send(());
                            }
                        }
                        if matches!(event, ServerMessage::ResponseDone { .. }) {
                            let end = speech_end.ok_or("speech-end timestamp missing")?;
                            let response_done_ms = Instant::now().duration_since(end).as_millis();
                            return Ok((first_audio_ms, response_done_ms, audio_bytes));
                        }
                    }
                    Message::Binary(frame) if frame.len() > 20 => {
                        audio_bytes += frame.len() - 20;
                        if first_audio_ms.is_none() {
                            let end = speech_end.ok_or("speech-end timestamp missing")?;
                            first_audio_ms = Some(Instant::now().duration_since(end).as_millis());
                        }
                    }
                    Message::Ping(_)
                    | Message::Pong(_)
                    | Message::Frame(_)
                    | Message::Binary(_) => {}
                    Message::Close(frame) => {
                        return Err(format!("WebSocket closed early: {frame:?}"));
                    }
                }
            }
        };

        let (first_audio_ms, response_done_ms, audio_bytes) =
            timeout(Duration::from_secs(60), operation)
                .await
                .expect("turn timed out")
                .unwrap();
        sender = send_task.await.unwrap();
        assert!(first_audio_ms.is_some(), "turn produced no audio");
        assert!(audio_bytes > 0, "turn produced empty audio");
        println!(
            "{}",
            serde_json::json!({
                "turn": turn,
                "first_audio_ms": first_audio_ms,
                "response_done_ms": response_done_ms,
                "audio_bytes": audio_bytes
            })
        );
    }

    sender.send(Message::Close(None)).await.unwrap();
    server.abort();
}

async fn wait_for_ready<S>(stream: &mut S) -> Result<(), String>
where
    S: Stream<Item = Result<Message, WsError>> + Unpin,
{
    let operation = async {
        while let Some(message) = stream.next().await {
            match message.map_err(|err| err.to_string())? {
                Message::Text(text) => {
                    let event: ServerMessage =
                        serde_json::from_str(&text).map_err(|err| err.to_string())?;
                    if matches!(event, ServerMessage::SessionReady { .. }) {
                        return Ok(());
                    }
                    if let ServerMessage::Error { code, message, .. } = event {
                        return Err(format!("server error {code}: {message}"));
                    }
                }
                Message::Ping(_) | Message::Pong(_) | Message::Binary(_) | Message::Frame(_) => {}
                Message::Close(frame) => return Err(format!("WebSocket closed early: {frame:?}")),
            }
        }
        Err("WebSocket ended before ready".to_owned())
    };
    timeout(Duration::from_secs(30), operation)
        .await
        .map_err(|_| "ready timeout".to_owned())?
}

fn benchmark_config() -> voice_duplex::config::AppConfig {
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
        return Err("expected 16 kHz mono PCM16".to_owned());
    }
    Ok(wav[44..].to_vec())
}
