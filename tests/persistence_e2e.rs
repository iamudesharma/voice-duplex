use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, header};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tower::ServiceExt;

use voice_duplex::config::test_config;
use voice_duplex::metrics::Metrics;
use voice_duplex::protocol::{AudioChunk, CreateSessionResponse, PROTOCOL_VERSION, now_ms};
use voice_duplex::server::build_router;
use voice_duplex::store::{SessionStatus, SqliteVoiceStore, VoiceStore};

#[tokio::test]
async fn sessions_and_usage_are_persisted_to_sqlite() {
    let directory =
        std::env::temp_dir().join(format!("voice-duplex-persist-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("voice.db");
    let url = format!("sqlite://{}?mode=rwc", database.display());

    let mut config = test_config();
    config.store.database_url = Some(url.clone());
    config.store.max_connections = 1;
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/sessions")
                .header(header::AUTHORIZATION, "Bearer test-api-key-123456")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"provider":"mock","model":"default"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let (mut websocket, _) = connect_async(format!("ws://{address}{}", created.websocket_url))
        .await
        .unwrap();
    websocket
        .send(Message::Text(
            serde_json::json!({"type": "session.start", "protocol_version": PROTOCOL_VERSION})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    websocket
        .send(Message::Binary(
            AudioChunk::new(1, now_ms(), 0, bytes::Bytes::from(vec![0u8; 960])).encode(),
        ))
        .await
        .unwrap();
    websocket
        .send(Message::Binary(
            AudioChunk::new(2, now_ms(), 0, bytes::Bytes::from(vec![0u8; 960])).encode(),
        ))
        .await
        .unwrap();
    websocket
        .send(Message::Text(
            serde_json::json!({"type": "session.end"})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();

    // Drain until the service closes the socket so teardown has run.
    let drain = async {
        while let Some(message) = websocket.next().await {
            if matches!(message, Ok(Message::Close(_)) | Err(_)) {
                break;
            }
        }
    };
    let _ = timeout(Duration::from_secs(5), drain).await;
    server.abort();

    // The store is authoritative after the process-local registry is gone.
    let store = SqliteVoiceStore::new(&url, 1).expect("sqlite store");
    let mut stored = None;
    for _ in 0..50 {
        if let Ok(Some(session)) = store.get_session(&created.session_id).await {
            if session.status == SessionStatus::Ended {
                stored = Some(session);
                break;
            }
        }
        sleep(Duration::from_millis(20)).await;
    }
    let stored = stored.expect("session must be finalized in the store");
    assert_eq!(stored.tenant, "test");
    assert_eq!(stored.transport.as_deref(), Some("local_ws"));
    assert!(stored.started_at_ms.is_some());

    let mut totals = None;
    for _ in 0..50 {
        let candidate = store
            .usage_totals("test", &created.session_id)
            .await
            .expect("usage totals");
        if candidate.events > 0 {
            totals = Some(candidate);
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    let totals = totals.expect("usage must be recorded");
    assert_eq!(totals.events, 1, "one usage row per session");
    assert!(totals.session_ms > 0 || totals.audio_ms > 0, "{totals:?}");

    let _ = timeout(Duration::from_secs(1), server).await;
    let _ = std::fs::remove_dir_all(directory);
}
