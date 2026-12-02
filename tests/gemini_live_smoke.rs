//! Opt-in live Gemini test. No provider request is made by the default test suite.
//!
//! Required:
//! - GEMINI_API_KEY or VOICE_DUPLEX_GEMINI_API_KEY
//! - VOICE_DUPLEX_GEMINI_SAMPLE_PCM pointing to 16 kHz mono PCM16 speech

use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, header};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use secrecy::SecretString;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{WebSocketStream, connect_async};
use tower::ServiceExt;

use voice_duplex::config::test_config;
use voice_duplex::metrics::Metrics;
use voice_duplex::protocol::{AudioChunk, CreateSessionResponse, ServerMessage, now_ms};
use voice_duplex::server::build_router;

#[tokio::test]
#[ignore = "requires a Gemini API key and VOICE_DUPLEX_GEMINI_SAMPLE_PCM"]
async fn gemini_live_free_tier_smoke() {
    // Keep provider error details in this explicitly opt-in diagnostic test.
    // The public client protocol still receives redacted provider errors.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,voice_duplex=debug")),
        )
        .try_init();

    let key = std::env::var("VOICE_DUPLEX_GEMINI_API_KEY")
        .or_else(|_| std::env::var("GEMINI_API_KEY"))
        .expect("set GEMINI_API_KEY for the live smoke test");
    let sample_path = std::env::var("VOICE_DUPLEX_GEMINI_SAMPLE_PCM")
        .expect("set VOICE_DUPLEX_GEMINI_SAMPLE_PCM to a 16 kHz mono PCM16 file");
    let pcm = tokio::fs::read(&sample_path)
        .await
        .expect("read speech sample");
    assert!(
        !pcm.is_empty() && pcm.len() % 2 == 0,
        "invalid PCM16 sample"
    );
    let model = std::env::var("VOICE_DUPLEX_GEMINI_MODEL")
        .unwrap_or_else(|_| "gemini-2.5-flash-native-audio-preview-12-2025".to_owned());

    let mut config = test_config();
    config.gemini.api_key = Some(SecretString::from(key));
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));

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
                        "provider": "gemini_live",
                        "model": model,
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

    // Gemini recommends 20-40 ms chunks. This sample path is raw 16 kHz PCM16,
    // so 640 bytes represent 20 ms.
    for (sequence, chunk) in pcm.chunks(640).enumerate() {
        let frame =
            AudioChunk::new(sequence as u32, now_ms(), 0, Bytes::copy_from_slice(chunk)).encode();
        websocket.send(Message::Binary(frame)).await.unwrap();
        sleep(Duration::from_millis(20)).await;
    }

    let response = collect_until(&mut websocket, true, |message| {
        matches!(message, ServerMessage::ResponseDone { .. })
    })
    .await
    .unwrap();
    let ServerMessage::ResponseDone { status, .. } = response else {
        unreachable!()
    };
    assert_eq!(status, "completed");

    websocket.send(Message::Close(None)).await.unwrap();
    server.abort();
}

async fn collect_until<S, F>(
    websocket: &mut WebSocketStream<S>,
    require_audio: bool,
    mut predicate: F,
) -> Result<ServerMessage, String>
where
    S: AsyncRead + AsyncWrite + Unpin,
    F: FnMut(&ServerMessage) -> bool,
{
    let operation = async {
        let mut received_audio = false;
        while let Some(message) = websocket.next().await {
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
                Message::Binary(frame) => {
                    if frame.len() > 20 {
                        received_audio = true;
                    }
                }
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
                Message::Close(frame) => {
                    return Err(format!("WebSocket closed early: {frame:?}"));
                }
            }
        }
        Err("WebSocket ended before the expected event".to_owned())
    };

    timeout(Duration::from_secs(60), operation)
        .await
        .map_err(|_| "timed out waiting for Gemini".to_owned())?
}
