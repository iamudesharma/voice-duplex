use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, header};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt, future::join_all};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{WebSocketStream, connect_async};
use tower::ServiceExt;

use voice_duplex::config::test_config;
use voice_duplex::metrics::Metrics;
use voice_duplex::protocol::{
    AudioChunk, CreateSessionResponse, PROTOCOL_VERSION, ServerMessage, now_ms,
};
use voice_duplex::server::build_router;

#[tokio::test]
async fn mock_provider_streams_audio_and_supports_barge_in() {
    let mut config = test_config();
    // The client must have time to observe response.created and interrupt
    // while the mock response is still playing, including on Linux loopback.
    config.mock.frame_duration_ms = 100;
    config.store.database_url = std::env::var("VOICE_DUPLEX_TEST_DATABASE_URL").ok();
    let config = Arc::new(config);
    let metrics = Arc::new(Metrics::default());
    let app = build_router(config, metrics);
    let api_key = "test-api-key-123456";

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/sessions")
                .header(header::AUTHORIZATION, format!("Bearer {api_key}"))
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
    let server: JoinHandle<()> = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let ws_url = format!("ws://{address}{}", created.websocket_url);
    let (mut websocket, _) = timeout(Duration::from_secs(3), connect_async(ws_url))
        .await
        .unwrap()
        .unwrap();

    websocket
        .send(Message::Text(
            serde_json::json!({
                "type": "session.start",
                "protocol_version": PROTOCOL_VERSION
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let ready = collect_until_json(&mut websocket, |message| {
        matches!(message, ServerMessage::SessionReady { .. })
    })
    .await
    .unwrap();
    assert!(matches!(ready, ServerMessage::SessionReady { .. }));

    websocket
        .send(Message::Binary(audio_frame(1)))
        .await
        .unwrap();
    websocket
        .send(Message::Binary(audio_frame(2)))
        .await
        .unwrap();

    let completed = collect_until_json(&mut websocket, |message| {
        matches!(
            message,
            ServerMessage::ResponseDone { status, .. } if status == "completed"
        )
    })
    .await
    .unwrap();
    let ServerMessage::ResponseDone {
        generation: first_generation,
        ..
    } = completed
    else {
        unreachable!()
    };

    // Start a second response, then speak over it. The service must clear the
    // old playback generation before accepting the next response.
    websocket
        .send(Message::Binary(audio_frame(3)))
        .await
        .unwrap();
    websocket
        .send(Message::Binary(audio_frame(4)))
        .await
        .unwrap();
    let second = collect_until_json(&mut websocket, |message| {
        matches!(message, ServerMessage::ResponseCreated { .. })
    })
    .await
    .unwrap();
    let ServerMessage::ResponseCreated {
        generation: second_generation,
        ..
    } = second
    else {
        unreachable!()
    };
    assert!(second_generation > first_generation);

    websocket
        .send(Message::Binary(audio_frame(5)))
        .await
        .unwrap();
    let cleared = collect_until_json(&mut websocket, |message| {
        assert!(
            !matches!(message, ServerMessage::ResponseDone { generation, status, .. }
                if *generation == second_generation && status == "completed"),
            "mock playback ended before the barge-in reached the active generation"
        );
        matches!(message, ServerMessage::AudioCleared { generation, .. }
            if *generation == second_generation)
    })
    .await
    .unwrap();
    assert!(matches!(cleared, ServerMessage::AudioCleared { .. }));

    websocket
        .send(Message::Binary(audio_frame(6)))
        .await
        .unwrap();
    websocket
        .send(Message::Binary(audio_frame(7)))
        .await
        .unwrap();
    let next = collect_until_json(&mut websocket, |message| {
        matches!(
            message,
            ServerMessage::ResponseDone { status, .. } if status == "completed"
        )
    })
    .await
    .unwrap();
    assert!(matches!(
        next,
        ServerMessage::ResponseDone { generation, .. } if generation > first_generation
    ));

    websocket.send(Message::Close(None)).await.unwrap();
    server.abort();
}

#[tokio::test]
async fn concurrent_mock_sessions_are_isolated() {
    let mut config = test_config();
    config.store.database_url = std::env::var("VOICE_DUPLEX_TEST_DATABASE_URL").ok();
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server_app = app.clone();
    let server: JoinHandle<()> = tokio::spawn(async move {
        axum::serve(listener, server_app).await.unwrap();
    });

    let mut sockets = Vec::new();
    for _ in 0..6 {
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
        let ws_url = format!("ws://{address}{}", created.websocket_url);
        let (mut websocket, _) = connect_async(ws_url).await.unwrap();
        websocket
            .send(Message::Text(
                serde_json::json!({
                    "type": "session.start",
                    "protocol_version": PROTOCOL_VERSION
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        collect_until_json(&mut websocket, |event| {
            matches!(event, ServerMessage::SessionReady { .. })
        })
        .await
        .expect("ready before streaming");
        websocket
            .send(Message::Binary(audio_frame(1)))
            .await
            .unwrap();
        websocket
            .send(Message::Binary(audio_frame(2)))
            .await
            .unwrap();
        sockets.push(websocket);
    }

    let completed = join_all(sockets.into_iter().map(|mut websocket| async move {
        let result = collect_until_json(&mut websocket, |message| {
            matches!(
                message,
                ServerMessage::ResponseDone { status, .. } if status == "completed"
            )
        })
        .await;
        let _ = websocket.send(Message::Close(None)).await;
        result
    }))
    .await;

    let mut response_ids = HashSet::new();
    for result in completed {
        let ServerMessage::ResponseDone { response_id, .. } = result.unwrap() else {
            unreachable!()
        };
        assert!(
            response_ids.insert(response_id),
            "response IDs must be isolated"
        );
    }
    assert_eq!(response_ids.len(), 6);
    server.abort();
}

fn audio_frame(sequence: u32) -> Bytes {
    AudioChunk::new(
        sequence,
        now_ms(),
        0,
        Bytes::from(vec![0u8; 960]), // 20 ms of mono PCM16 at 24 kHz.
    )
    .encode()
}

async fn collect_until_json<S, F>(
    websocket: &mut WebSocketStream<S>,
    mut predicate: F,
) -> Result<ServerMessage, String>
where
    S: AsyncRead + AsyncWrite + Unpin,
    F: FnMut(&ServerMessage) -> bool,
{
    let operation = async {
        while let Some(message) = websocket.next().await {
            match message.map_err(|err| err.to_string())? {
                Message::Text(text) => {
                    let message: ServerMessage =
                        serde_json::from_str(&text).map_err(|err| err.to_string())?;
                    if let ServerMessage::Error { code, message, .. } = &message {
                        return Err(format!("server error {code}: {message}"));
                    }
                    if predicate(&message) {
                        return Ok(message);
                    }
                }
                Message::Binary(_) | Message::Ping(_) | Message::Pong(_) => {}
                Message::Close(frame) => {
                    return Err(format!("WebSocket closed early: {frame:?}"));
                }
                Message::Frame(_) => return Err("unexpected WebSocket frame".to_owned()),
            }
        }
        Err("WebSocket ended before the expected event".to_owned())
    };

    timeout(Duration::from_secs(3), operation)
        .await
        .map_err(|_| "timed out waiting for event".to_owned())?
}

#[tokio::test]
async fn tool_calls_require_approval_then_execute_server_side() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use voice_duplex::config::{ToolDefinition, ToolsConfig};

    // A real HTTP tool endpoint so approval, execution and result delivery are
    // exercised end to end.
    let calls = Arc::new(AtomicUsize::new(0));
    let tool_calls = calls.clone();
    let tool_app = axum::Router::new().route(
        "/echo",
        axum::routing::post(move || {
            let tool_calls = tool_calls.clone();
            async move {
                tool_calls.fetch_add(1, Ordering::SeqCst);
                axum::Json(serde_json::json!({"ok": true}))
            }
        }),
    );
    let tool_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tool_address = tool_listener.local_addr().unwrap();
    let tool_server = tokio::spawn(async move {
        axum::serve(tool_listener, tool_app).await.unwrap();
    });

    let mut config = test_config();
    config.tools = ToolsConfig {
        enabled: true,
        definitions: vec![ToolDefinition {
            name: "echo".to_owned(),
            description: "Echo a value".to_owned(),
            parameters: serde_json::json!({"type": "object", "properties": {}}),
            endpoint: format!("http://{tool_address}/echo"),
            method: "POST".to_owned(),
            require_approval: true,
            timeout: Duration::from_secs(2),
            max_response_bytes: 8 * 1024,
            headers: Default::default(),
        }],
        approval_timeout: Duration::from_secs(5),
        allow_private_endpoints: true,
        max_calls_per_turn: 4,
    };
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/sessions")
                .header(header::AUTHORIZATION, "Bearer test-api-key-123456")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"provider":"mock","model":"default","tools":{"enabled":true,"allowed":["echo"]}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
    assert!(
        created
            .capabilities
            .iter()
            .any(|name| name == "tool_calling"),
        "{:?}",
        created.capabilities
    );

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
        .send(Message::Text(
            serde_json::json!({"type": "text.input", "text": "run the tool"})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();

    let approval = collect_until_json(&mut websocket, |message| {
        matches!(message, ServerMessage::ToolApprovalRequired { .. })
    })
    .await
    .unwrap();
    let ServerMessage::ToolApprovalRequired { call_id, name, .. } = approval else {
        unreachable!()
    };
    assert_eq!(name, "echo");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "tool must not run before approval"
    );

    websocket
        .send(Message::Text(
            serde_json::json!({
                "type": "tool.approval",
                "call_id": call_id,
                "approved": true
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let result = collect_until_json(
        &mut websocket,
        |message| matches!(message, ServerMessage::ToolResult { status, .. } if status == "ok"),
    )
    .await
    .unwrap();
    assert!(matches!(result, ServerMessage::ToolResult { .. }));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let done = collect_until_json(&mut websocket, |message| {
        matches!(message, ServerMessage::ResponseDone { status, .. } if status == "completed")
    })
    .await
    .unwrap();
    assert!(matches!(done, ServerMessage::ResponseDone { .. }));

    let _ = websocket.send(Message::Close(None)).await;
    server.abort();
    tool_server.abort();
}

#[tokio::test]
async fn rejected_tool_calls_are_not_executed() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use voice_duplex::config::{ToolDefinition, ToolsConfig};

    let calls = Arc::new(AtomicUsize::new(0));
    let tool_calls = calls.clone();
    let tool_app = axum::Router::new().route(
        "/echo",
        axum::routing::post(move || {
            let tool_calls = tool_calls.clone();
            async move {
                tool_calls.fetch_add(1, Ordering::SeqCst);
                axum::Json(serde_json::json!({"ok": true}))
            }
        }),
    );
    let tool_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tool_address = tool_listener.local_addr().unwrap();
    let tool_server = tokio::spawn(async move {
        axum::serve(tool_listener, tool_app).await.unwrap();
    });

    let mut config = test_config();
    config.tools = ToolsConfig {
        enabled: true,
        definitions: vec![ToolDefinition {
            name: "echo".to_owned(),
            description: "Echo a value".to_owned(),
            parameters: serde_json::json!({"type": "object", "properties": {}}),
            endpoint: format!("http://{tool_address}/echo"),
            method: "POST".to_owned(),
            require_approval: true,
            timeout: Duration::from_secs(2),
            max_response_bytes: 8 * 1024,
            headers: Default::default(),
        }],
        approval_timeout: Duration::from_secs(5),
        allow_private_endpoints: true,
        max_calls_per_turn: 4,
    };
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/sessions")
                .header(header::AUTHORIZATION, "Bearer test-api-key-123456")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"provider":"mock","model":"default","tools":{"enabled":true,"allowed":["echo"]}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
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
        .send(Message::Text(
            serde_json::json!({"type": "text.input", "text": "run the tool"})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();

    let approval = collect_until_json(&mut websocket, |message| {
        matches!(message, ServerMessage::ToolApprovalRequired { .. })
    })
    .await
    .unwrap();
    let ServerMessage::ToolApprovalRequired { call_id, .. } = approval else {
        unreachable!()
    };
    websocket
        .send(Message::Text(
            serde_json::json!({
                "type": "tool.approval",
                "call_id": call_id,
                "approved": false,
                "reason": "not allowed by the user"
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let result = collect_until_json(&mut websocket, |message| {
        matches!(message, ServerMessage::ToolResult { status, .. } if status == "rejected")
    })
    .await
    .unwrap();
    assert!(matches!(result, ServerMessage::ToolResult { .. }));
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let _ = websocket.send(Message::Close(None)).await;
    server.abort();
    tool_server.abort();
}

#[tokio::test]
async fn sessions_resume_with_a_signed_resume_token() {
    let mut config = test_config();
    config.store.database_url = std::env::var("VOICE_DUPLEX_TEST_DATABASE_URL").ok();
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
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
    let resume_token = created.resume_token.clone().expect("resume token");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let ws_url = format!("ws://{address}{}", created.websocket_url);
    let (mut websocket, _) = connect_async(ws_url).await.unwrap();
    websocket
        .send(Message::Text(
            serde_json::json!({"type": "session.start", "protocol_version": PROTOCOL_VERSION})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    websocket
        .send(Message::Binary(audio_frame(1)))
        .await
        .unwrap();
    websocket
        .send(Message::Binary(audio_frame(2)))
        .await
        .unwrap();
    collect_until_json(&mut websocket, |message| {
        matches!(message, ServerMessage::ResponseDone { status, .. } if status == "completed")
    })
    .await
    .unwrap();
    let _ = websocket.send(Message::Close(None)).await;
    // Let the dropped transport settle into its resumable state.
    sleep(Duration::from_millis(50)).await;

    // The one-shot ticket is spent; the resume token reconnects to the same
    // session and replays a usable conversation.
    let (mut resumed, _) =
        connect_async(format!("ws://{address}/v1/voice/ws?resume={resume_token}"))
            .await
            .unwrap();
    let created_event = collect_until_json(&mut resumed, |message| {
        matches!(message, ServerMessage::SessionCreated { .. })
    })
    .await
    .unwrap();
    let ServerMessage::SessionCreated {
        session_id,
        capabilities,
        ..
    } = created_event
    else {
        unreachable!()
    };
    assert_eq!(session_id, created.session_id);
    assert!(capabilities.iter().any(|name| name == "resume"));

    resumed
        .send(Message::Text(
            serde_json::json!({
                "type": "session.start",
                "protocol_version": PROTOCOL_VERSION,
                "resume_token": resume_token
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let ready = collect_until_json(&mut resumed, |message| {
        matches!(message, ServerMessage::SessionReady { .. })
    })
    .await
    .unwrap();
    assert!(matches!(ready, ServerMessage::SessionReady { .. }));

    resumed.send(Message::Binary(audio_frame(1))).await.unwrap();
    resumed.send(Message::Binary(audio_frame(2))).await.unwrap();
    collect_until_json(&mut resumed, |message| {
        matches!(message, ServerMessage::ResponseDone { status, .. } if status == "completed")
    })
    .await
    .unwrap();

    let _ = resumed.send(Message::Close(None)).await;
    server.abort();
}

#[tokio::test]
async fn consented_transcripts_are_stored_and_exported() {
    use voice_duplex::config::TranscriptConfig;
    use voice_duplex::transcripts::TranscriptStore;

    let directory =
        std::env::temp_dir().join(format!("voice-duplex-transcripts-{}", uuid::Uuid::new_v4()));
    let transcripts = TranscriptConfig {
        enabled: true,
        directory: directory.clone(),
        retention_days: 1,
        require_consent: true,
        max_transcript_bytes: 1024 * 1024,
        summary_max_chars: 500,
    };
    let mut config = test_config();
    config.transcripts = transcripts.clone();
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/sessions")
                .header(header::AUTHORIZATION, "Bearer test-api-key-123456")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"provider":"mock","model":"default","recording_consent":true}"#,
                ))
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
        .send(Message::Binary(audio_frame(1)))
        .await
        .unwrap();
    websocket
        .send(Message::Binary(audio_frame(2)))
        .await
        .unwrap();
    collect_until_json(&mut websocket, |message| {
        matches!(message, ServerMessage::ResponseDone { status, .. } if status == "completed")
    })
    .await
    .unwrap();

    let store = TranscriptStore::new(&transcripts).expect("store");
    let events = store
        .read("test", "tester", &created.session_id)
        .expect("persisted transcript");
    assert!(
        events
            .iter()
            .any(|event| event.text.contains("Mock voice response")),
        "{events:?}"
    );
    assert!(
        store
            .export_text("test", "tester", &created.session_id)
            .unwrap()
            .contains("Assistant:")
    );

    let _ = websocket.send(Message::Close(None)).await;
    server.abort();
    let _ = std::fs::remove_dir_all(directory);
}

#[tokio::test]
async fn transcript_storage_requires_consent_when_configured() {
    use voice_duplex::config::TranscriptConfig;

    let directory =
        std::env::temp_dir().join(format!("voice-duplex-transcripts-{}", uuid::Uuid::new_v4()));
    let mut config = test_config();
    config.transcripts = TranscriptConfig {
        enabled: true,
        directory,
        retention_days: 1,
        require_consent: true,
        max_transcript_bytes: 1024 * 1024,
        summary_max_chars: 500,
    };
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));
    let response = app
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
    assert_eq!(response.status(), 400);
}

#[tokio::test]
async fn explicit_session_end_blocks_resume() {
    let app = build_router(Arc::new(test_config()), Arc::new(Metrics::default()));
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
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
    let resume_token = created.resume_token.clone().expect("resume token");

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
        .send(Message::Text(
            serde_json::json!({"type": "session.end"})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    // Drain the close handshake, then wait for teardown to persist the end.
    let _ = timeout(Duration::from_secs(3), async {
        while let Some(message) = websocket.next().await {
            if matches!(message, Ok(Message::Close(_)) | Err(_)) {
                break;
            }
        }
    })
    .await;
    sleep(Duration::from_millis(50)).await;

    let result = connect_async(format!("ws://{address}/v1/voice/ws?resume={resume_token}")).await;
    assert!(result.is_err(), "explicitly ended sessions must not resume");

    server.abort();
}
