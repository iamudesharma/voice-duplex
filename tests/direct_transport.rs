use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use secrecy::SecretString;
use tokio::net::TcpListener;
use tower::ServiceExt;

use voice_duplex::config::test_config;
use voice_duplex::metrics::Metrics;
use voice_duplex::protocol::CreateSessionResponse;
use voice_duplex::server::build_router;

async fn post_json(
    app: axum::Router,
    uri: &str,
    authorization: Option<&str>,
    body: &str,
) -> (StatusCode, Vec<u8>) {
    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(token) = authorization {
        builder = builder.header(header::AUTHORIZATION, token);
    }
    let response = app
        .oneshot(builder.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 256 * 1024).await.unwrap();
    (status, bytes.to_vec())
}

async fn fake_http(router: axum::Router) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (address, task)
}

fn openai_config() -> voice_duplex::config::AppConfig {
    let mut config = test_config();
    config.openai.api_key = Some(SecretString::from("sk-server"));
    config.openai.allowed_models = vec!["gpt-realtime".to_owned()];
    config.openai.input_sample_rate = 24_000;
    config.openai.output_sample_rate = 24_000;
    config
}

#[tokio::test]
async fn openai_direct_webrtc_mints_a_client_secret() {
    let (address, credential_server) = fake_http(axum::Router::new().route(
        "/v1/realtime/client_secrets",
        axum::routing::post(|| async {
            axum::Json(serde_json::json!({
                "value": "ek_test",
                "expires_at": 1_900_000_000i64
            }))
        }),
    ))
    .await;

    let mut config = openai_config();
    config.openai.client_secret_url = format!("http://{address}/v1/realtime/client_secrets");
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));

    let (status, body) = post_json(
        app,
        "/v1/sessions",
        Some("Bearer test-api-key-123456"),
        r#"{"provider":"openai_realtime","model":"gpt-realtime"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(created.transport, "direct_webrtc");
    assert!(created.websocket_url.is_empty());
    assert!(created.resume_token.is_none());
    let credential = created.credential.expect("client credential");
    assert_eq!(credential.kind, "openai_client_secret");
    assert_eq!(credential.token, "ek_test");
    assert!(credential.endpoint.starts_with("https://api.openai.com"));
    assert!(created.access_token.is_some());
    assert!(
        created
            .capabilities
            .iter()
            .any(|name| name == "transport:direct_webrtc")
    );

    credential_server.abort();
}

#[tokio::test]
async fn gemini_direct_ws_mints_an_ephemeral_token() {
    let (address, credential_server) = fake_http(axum::Router::new().route(
        "/v1alpha/auth_tokens",
        axum::routing::post(|| async {
            axum::Json(serde_json::json!({"name": "auth_tokens/abc123"}))
        }),
    ))
    .await;

    let mut config = test_config();
    config.gemini.api_key = Some(SecretString::from("gemini-server-key"));
    config.gemini.direct_enabled = true;
    config.gemini.auth_token_url = format!("http://{address}/v1alpha/auth_tokens");
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));

    let (status, body) = post_json(
        app,
        "/v1/sessions",
        Some("Bearer test-api-key-123456"),
        r#"{
            "provider":"gemini_live",
            "model":"gemini-2.5-flash-native-audio-preview-12-2025",
            "audio":{"input_sample_rate":16000,"output_sample_rate":24000,"channels":1}
        }"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(created.transport, "direct_ws");
    let credential = created.credential.expect("ephemeral token");
    assert_eq!(credential.kind, "gemini_ephemeral_token");
    assert_eq!(credential.token, "auth_tokens/abc123");
    assert!(
        credential
            .endpoint
            .contains("access_token=auth_tokens/abc123")
    );

    credential_server.abort();
}

#[tokio::test]
async fn default_gemini_stays_on_hairpin_even_when_direct_is_supported() {
    let mut config = test_config();
    config.gemini.api_key = Some(SecretString::from("gemini-server-key"));
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));
    let (status, body) = post_json(
        app,
        "/v1/sessions",
        Some("Bearer test-api-key-123456"),
        r#"{
            "provider":"gemini_live",
            "model":"gemini-2.5-flash-native-audio-preview-12-2025",
            "audio":{"input_sample_rate":16000,"output_sample_rate":24000,"channels":1}
        }"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(created.transport, "hairpin_ws");
    assert!(created.credential.is_none());
    assert!(!created.websocket_url.is_empty());
}

#[tokio::test]
async fn auto_mode_falls_back_to_hairpin_when_minting_fails() {
    let (address, credential_server) = fake_http(axum::Router::new().route(
        "/v1/realtime/client_secrets",
        axum::routing::post(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
    ))
    .await;

    let mut config = openai_config();
    config.openai.client_secret_url = format!("http://{address}/v1/realtime/client_secrets");
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));
    let (status, body) = post_json(
        app,
        "/v1/sessions",
        Some("Bearer test-api-key-123456"),
        r#"{"provider":"openai_realtime","model":"gpt-realtime"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(created.transport, "hairpin_ws");
    assert!(created.credential.is_none());
    assert!(!created.websocket_url.is_empty());

    credential_server.abort();
}

#[tokio::test]
async fn explicit_direct_preference_fails_when_minting_fails() {
    let (address, credential_server) = fake_http(axum::Router::new().route(
        "/v1/realtime/client_secrets",
        axum::routing::post(|| async { StatusCode::UNAUTHORIZED }),
    ))
    .await;
    let mut config = openai_config();
    config.openai.client_secret_url = format!("http://{address}/v1/realtime/client_secrets");
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));
    let (status, _) = post_json(
        app,
        "/v1/sessions",
        Some("Bearer test-api-key-123456"),
        r#"{
            "provider":"openai_realtime",
            "model":"gpt-realtime",
            "transport_preference":"direct"
        }"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    credential_server.abort();
}

#[tokio::test]
async fn direct_sessions_expose_an_idempotent_tool_bridge_and_endpoint() {
    use voice_duplex::config::{ToolDefinition, ToolsConfig};

    let tool_hits = Arc::new(AtomicUsize::new(0));
    let hits = tool_hits.clone();
    let (tool_address, tool_server) = fake_http(axum::Router::new().route(
        "/lookup",
        axum::routing::post(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                axum::Json(serde_json::json!({"order": "A-1"}))
            }
        }),
    ))
    .await;
    let (credential_address, credential_server) = fake_http(axum::Router::new().route(
        "/v1/realtime/client_secrets",
        axum::routing::post(|| async {
            axum::Json(serde_json::json!({"value": "ek_test", "expires_at": 1_900_000_000i64}))
        }),
    ))
    .await;

    let mut config = openai_config();
    config.openai.client_secret_url =
        format!("http://{credential_address}/v1/realtime/client_secrets");
    config.tools = ToolsConfig {
        enabled: true,
        definitions: vec![ToolDefinition {
            name: "lookup".to_owned(),
            description: "Look up an order".to_owned(),
            parameters: serde_json::json!({"type": "object", "properties": {}}),
            endpoint: format!("http://{tool_address}/lookup"),
            method: "POST".to_owned(),
            require_approval: false,
            timeout: Duration::from_secs(2),
            max_response_bytes: 8 * 1024,
            headers: Default::default(),
        }],
        approval_timeout: Duration::from_secs(5),
        allow_private_endpoints: true,
        max_calls_per_turn: 4,
    };
    let app = build_router(Arc::new(config), Arc::new(Metrics::default()));
    let (status, body) = post_json(
        app.clone(),
        "/v1/sessions",
        Some("Bearer test-api-key-123456"),
        r#"{
            "provider":"openai_realtime",
            "model":"gpt-realtime",
            "tools":{"enabled":true,"allowed":["lookup"]}
        }"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
    let access = created.access_token.clone().expect("access token");
    let authorization = format!("Bearer {access}");

    let uri = format!("/v1/voice/sessions/{}/tools/call_1", created.session_id);
    let (status, body) = post_json(
        app.clone(),
        &uri,
        Some(&authorization),
        r#"{"name":"lookup","arguments":{}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let bridge: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(bridge["status"], "ok");
    assert_eq!(bridge["output"]["order"], "A-1");
    assert_eq!(tool_hits.load(Ordering::SeqCst), 1);

    // Replaying the same call ID returns the cached output without re-running.
    let (status, body) = post_json(
        app.clone(),
        &uri,
        Some(&authorization),
        r#"{"name":"lookup","arguments":{}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let bridge: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(bridge["status"], "ok");
    assert_eq!(tool_hits.load(Ordering::SeqCst), 1);

    // Tools outside the session allowlist are refused.
    let (status, _) = post_json(
        app.clone(),
        &format!("/v1/voice/sessions/{}/tools/call_2", created.session_id),
        Some(&authorization),
        r#"{"name":"delete_everything","arguments":{}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, body) = post_json(
        app,
        &format!("/v1/voice/sessions/{}/end", created.session_id),
        Some(&authorization),
        r#"{"audio_ms":1200,"tts_chars":40}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let ended: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(ended["status"], "ended");

    credential_server.abort();
    tool_server.abort();
}

#[tokio::test]
async fn direct_sessions_reject_websocket_media_upgrades() {
    use futures_util::StreamExt;
    use tokio_tungstenite::connect_async;
    use voice_duplex::protocol::{ProviderKind, SessionSpec};
    use voice_duplex::security::{Principal, TicketStore};

    let (address, credential_server) = fake_http(axum::Router::new().route(
        "/v1/realtime/client_secrets",
        axum::routing::post(|| async {
            axum::Json(serde_json::json!({"value": "ek_test", "expires_at": 1_900_000_000i64}))
        }),
    ))
    .await;
    let mut config = openai_config();
    config.openai.client_secret_url = format!("http://{address}/v1/realtime/client_secrets");
    let config = Arc::new(config);
    let app = build_router(config.clone(), Arc::new(Metrics::default()));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_address = listener.local_addr().unwrap();
    let server_app = app.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, server_app).await.unwrap();
    });
    let (_, body) = post_json(
        app,
        "/v1/sessions",
        Some("Bearer test-api-key-123456"),
        r#"{"provider":"openai_realtime","model":"gpt-realtime"}"#,
    )
    .await;
    let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(created.transport, "direct_webrtc");

    // Even a validly signed ticket for the same session cannot open a media
    // socket: direct sessions only use the REST control plane.
    let tickets = TicketStore::new(&config.security).expect("ticket store");
    let spec = SessionSpec {
        provider: ProviderKind::OpenAIRealtime,
        model: "gpt-realtime".to_owned(),
        ..SessionSpec::default()
    };
    let principal = Principal {
        id: "tester".to_owned(),
        tenant: "test".to_owned(),
        scopes: vec!["voice:session".to_owned()],
    };
    let (ticket, _) = tickets
        .issue_session(spec, &principal, created.session_id.clone())
        .expect("ticket");
    let result = connect_async(format!("ws://{server_address}/v1/voice/ws?ticket={ticket}")).await;
    match result {
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
        Err(other) => panic!("unexpected websocket error: {other}"),
        Ok((mut socket, _)) => {
            let message = socket.next().await;
            panic!("direct session upgraded unexpectedly: {message:?}");
        }
    }
    server.abort();
    credential_server.abort();
}
