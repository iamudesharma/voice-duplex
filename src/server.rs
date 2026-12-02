use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, Query, Request, State, WebSocketUpgrade};
use axum::http::{HeaderMap, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use tower_http::cors::{AllowOrigin, CorsLayer};

use crate::capabilities;
use crate::config::{ApiKeyPrincipal, AppConfig};
use crate::error::AppError;
use crate::metrics::{ActiveSessionGuard, Metrics};
use crate::protocol::{
    CreateSessionRequest, CreateSessionResponse, PROTOCOL_VERSION, ProviderKind,
    TransportPreference,
};
use crate::security::{Principal, constant_time_api_key_match};
use crate::service::{ServiceContext, SessionRecord};
use crate::session::run_session;
use crate::store::{SessionStatus, StoredSession, StoredTicket, StoredToolCall, TicketOutcome};
use crate::tools::ToolError;

#[derive(Clone)]
pub struct AppState {
    pub context: Arc<ServiceContext>,
    pub session_limiter: Arc<Semaphore>,
    pub local_model_limiter: Arc<Semaphore>,
}

pub fn build_router(config: Arc<AppConfig>, metrics: Arc<Metrics>) -> Router {
    try_build_router(config, metrics)
        .expect("configuration must be valid before building the router")
}

pub fn try_build_router(config: Arc<AppConfig>, metrics: Arc<Metrics>) -> Result<Router, AppError> {
    let context = ServiceContext::new(config, metrics)?;
    context.spawn_maintenance();
    let session_limiter = Arc::new(Semaphore::new(context.config.limits.max_sessions));
    let local_model_limiter = Arc::new(Semaphore::new(
        context.config.limits.max_local_model_sessions,
    ));
    let max_text_frame_bytes = context.config.limits.max_text_frame_bytes;
    let development = context.config.environment == crate::config::Environment::Development;
    let state = AppState {
        context,
        session_limiter,
        local_model_limiter,
    };

    let mut cors = CorsLayer::new()
        .allow_methods([
            axum::http::Method::GET,
            axum::http::Method::POST,
            axum::http::Method::OPTIONS,
        ])
        .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE]);
    for origin in &state.context.config.cors_origins {
        if let Ok(origin) = origin.parse() {
            cors = cors.allow_origin(AllowOrigin::exact(origin));
        }
    }

    let mut router = Router::new();
    if development {
        let call_mode = match std::env::var("VOICE_DUPLEX_CALL_MODE").as_deref() {
            Ok("haru") if state.context.config.haru.is_some() => "haru",
            _ if state.context.config.haru.is_none() => "local_models",
            _ => "both",
        };
        router = router
            .route(
                "/call",
                get(move || async move {
                    axum::response::Html(
                        include_str!("../web/call/index.html").replace("__CALL_MODE__", call_mode),
                    )
                }),
            )
            .route(
                "/call/style.css",
                get(|| async {
                    (
                        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                        include_str!("../web/call/style.css"),
                    )
                }),
            )
            .route(
                "/call/client.js",
                get(|| async {
                    (
                        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                        include_str!("../web/call/client.js"),
                    )
                }),
            )
            .route(
                "/call/capture.js",
                get(|| async {
                    (
                        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                        include_str!("../web/call/capture.js"),
                    )
                }),
            );
    }

    Ok(router
        .route("/healthz", get(health))
        .route("/readyz", get(ready))
        .route("/metrics", get(metrics_handler))
        .route("/v1/sessions", post(create_session))
        .route("/v1/voice/ws", get(websocket_handler))
        .route(
            "/v1/voice/sessions/{session_id}/tools/{call_id}",
            post(tool_bridge),
        )
        .route("/v1/voice/sessions/{session_id}/end", post(end_session))
        .layer(DefaultBodyLimit::max(max_text_frame_bytes))
        .layer(cors)
        .layer(middleware::from_fn(request_logging))
        .with_state(state))
}

async fn request_logging(request: Request<axum::body::Body>, next: Next) -> Response {
    // Never log the query string: WebSocket tickets are passed there.
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let started = std::time::Instant::now();
    let response = next.run(request).await;
    let status = response.status().as_u16();
    let latency_ms = started.elapsed().as_secs_f64() * 1000.0;
    if path != "/healthz" {
        tracing::info!(
            method = %method,
            path = %path,
            status,
            latency_ms,
            "http request"
        );
    }
    response
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

async fn ready(State(state): State<AppState>) -> Response {
    let report = state.context.readiness();
    let status = if report.ready() {
        axum::http::StatusCode::OK
    } else {
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(report)).into_response()
}

#[derive(serde::Serialize)]
struct HealthResponse {
    status: &'static str,
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.context.metrics.render_prometheus(),
    )
}

/// Resolve the caller to a principal. Every configured key is compared in
/// constant time and no early return reveals which entry matched.
fn authenticate(config: &AppConfig, provided: &str) -> Option<Principal> {
    let mut matched: Option<&ApiKeyPrincipal> = None;
    for entry in &config.security.api_keys {
        if constant_time_api_key_match(provided, &entry.key) {
            matched = Some(entry);
        }
    }
    if let Some(entry) = matched {
        return Some(Principal {
            id: entry.principal.clone(),
            tenant: entry.tenant.clone(),
            scopes: entry.scopes.clone(),
        });
    }
    if constant_time_api_key_match(provided, &config.security.api_key) {
        return Some(Principal {
            id: "default".to_owned(),
            tenant: "default".to_owned(),
            scopes: vec!["voice:session".to_owned(), "session:renew".to_owned()],
        });
    }
    None
}

async fn create_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<CreateSessionRequest>,
) -> Result<Json<CreateSessionResponse>, AppError> {
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            value
                .strip_prefix("Bearer ")
                .or_else(|| value.strip_prefix("bearer "))
        })
        .unwrap_or_default();
    let Some(principal) = authenticate(&state.context.config, provided) else {
        state.context.metrics.auth_failure();
        return Err(AppError::Unauthorized);
    };
    if !principal.has_scope("voice:session") {
        state.context.metrics.auth_failure();
        return Err(AppError::Forbidden);
    }
    if !state
        .context
        .api_limiter
        .check(&format!("{}:{}", principal.tenant, principal.id))
    {
        state.context.metrics.rate_limit_rejection("api");
        return Err(AppError::RateLimited);
    }
    if state.context.is_shutting_down() {
        return Err(AppError::Unavailable(
            "the voice service is draining".to_owned(),
        ));
    }
    if !state
        .context
        .ticket_limiter
        .check(&format!("{}:{}", principal.tenant, principal.id))
    {
        state.context.metrics.rate_limit_rejection("ticket");
        return Err(AppError::RateLimited);
    }

    let spec = request;
    state.context.config.validate_session(&spec)?;
    let plan = capabilities::negotiate(&state.context.config, &spec)?;

    // Resolve the transport and, for direct paths, mint a short-lived client
    // credential. Auto mode degrades to hairpin if minting fails; an explicit
    // direct request is an error instead.
    let mut transport = plan.transport;
    let mut credential = None;
    if transport.starts_with("direct") {
        match state
            .context
            .credentials
            .mint(spec.provider, &spec, transport)
            .await
        {
            Ok(minted) => credential = Some(minted),
            Err(_) if spec.transport_preference == TransportPreference::Auto => {
                crate::security::audit_event(
                    "session.transport_fallback",
                    "allow",
                    Some(&principal.id),
                    Some(&principal.tenant),
                    None,
                    "direct credential minting failed; using hairpin",
                );
                transport = "hairpin_ws";
            }
            Err(err) => return Err(err),
        }
    }
    let direct = transport.starts_with("direct");

    let session_id = uuid::Uuid::new_v4().to_string();
    let request_id = uuid::Uuid::new_v4().to_string();
    let record = SessionRecord {
        session_id: session_id.clone(),
        principal: principal.id.clone(),
        tenant: principal.tenant.clone(),
        provider: spec.provider,
        model: spec.model.clone(),
        context_id: spec.context_id.clone(),
        request_id: request_id.clone(),
        started_at: std::time::Instant::now(),
        started_unix_ms: ServiceContext::unix_ms(),
        spec: spec.clone(),
    };
    let limits = &state.context.config.limits;
    if limits.max_sessions_per_tenant > 0 {
        let active = state
            .context
            .store
            .active_sessions(&principal.tenant)
            .await?;
        if active >= limits.max_sessions_per_tenant as u64 {
            return Err(AppError::SessionLimit);
        }
    }
    state.context.registry.admit(
        record.clone(),
        limits.max_sessions_per_principal,
        limits.max_sessions_per_tenant,
    )?;
    if let Err(err) = state
        .context
        .quotas
        .reserve_session(&principal.tenant, &principal.id)
    {
        state.context.registry.remove(&session_id);
        state.context.metrics.quota_rejection();
        return Err(err);
    }

    let stored = StoredSession {
        session_id: session_id.clone(),
        principal: principal.id.clone(),
        tenant: principal.tenant.clone(),
        provider: spec.provider,
        model: spec.model.clone(),
        context_id: spec.context_id.clone(),
        request_id: request_id.clone(),
        status: if direct {
            SessionStatus::Live
        } else {
            SessionStatus::Created
        },
        transport: Some(transport.to_owned()),
        spec: spec.clone(),
        created_at_ms: ServiceContext::unix_ms(),
        started_at_ms: direct.then(ServiceContext::unix_ms),
        ended_at_ms: None,
        ended_reason: None,
    };
    if let Err(err) = state.context.store.create_session(&stored).await {
        state.context.registry.remove(&session_id);
        return Err(err.into());
    }

    let resolved_provider = spec.provider;
    let resolved_model = spec.model.clone();
    let (ticket, claims) = state
        .context
        .tickets
        .issue_session(spec, &principal, session_id)?;
    let resume_token = state.context.tickets.issue_resume(&claims)?;
    let access_token = if direct {
        Some(
            state
                .context
                .tickets
                .issue_access(&claims, state.context.config.limits.max_session_duration)?,
        )
    } else {
        None
    };
    state
        .context
        .store
        .put_ticket(&StoredTicket {
            jti: claims.jti.clone(),
            session_id: claims.session_id.clone(),
            tenant: claims.tenant.clone(),
            principal: claims.sub.clone(),
            expires_at_ms: claims.exp.max(0) as u64 * 1_000,
        })
        .await?;
    state.context.metrics.ticket_issued();
    crate::security::audit_event(
        "session.created",
        "allow",
        Some(&principal.id),
        Some(&principal.tenant),
        Some(&claims.session_id),
        &format!(
            "provider={} model={} transport={} maturity={}",
            claims.spec.provider.as_str(),
            claims.spec.model,
            transport,
            plan.capabilities.maturity.as_str()
        ),
    );

    Ok(Json(CreateSessionResponse {
        websocket_url: if direct {
            String::new()
        } else {
            state.context.config.websocket_url(&ticket)
        },
        session_id: claims.session_id,
        expires_at: claims.exp,
        protocol_version: PROTOCOL_VERSION,
        request_id,
        resume_token: if direct || plan.capabilities.resume == "none" {
            None
        } else {
            Some(resume_token)
        },
        capabilities: plan.names,
        transport: transport.to_owned(),
        provider: resolved_provider,
        model: resolved_model,
        credential,
        access_token,
    }))
}

#[derive(Debug, Deserialize)]
struct WebSocketQuery {
    ticket: Option<String>,
    resume: Option<String>,
}

async fn websocket_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<WebSocketQuery>,
    websocket: WebSocketUpgrade,
) -> Result<Response, AppError> {
    if state.context.config.security.require_origin {
        let origin = headers
            .get(header::ORIGIN)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        if origin.is_empty()
            || !state
                .context
                .config
                .cors_origins
                .iter()
                .any(|allowed| allowed == origin)
        {
            state.context.metrics.auth_failure();
            return Err(AppError::Forbidden);
        }
    }
    let claims = match (query.ticket.as_deref(), query.resume.as_deref()) {
        (Some(ticket), None) => match state.context.tickets.consume(ticket) {
            Ok(claims) => {
                state.context.metrics.ticket_consumed();
                claims
            }
            Err(err) => {
                state.context.metrics.auth_failure();
                return Err(err);
            }
        },
        (None, Some(resume)) => match state.context.tickets.verify_resume(resume) {
            Ok(claims) => {
                state.context.metrics.reconnect_request();
                claims
            }
            Err(err) => {
                state.context.metrics.auth_failure();
                return Err(err);
            }
        },
        _ => {
            state.context.metrics.auth_failure();
            return Err(AppError::Unauthorized);
        }
    };
    if query.resume.is_some() && claims.spec.provider == ProviderKind::Haru {
        return Err(AppError::BadRequest(
            "Haru sessions cannot be resumed".to_owned(),
        ));
    }
    if !state
        .context
        .connection_limiter
        .check(&format!("{}:{}", claims.tenant, claims.sub))
    {
        state.context.metrics.rate_limit_rejection("connection");
        return Err(AppError::RateLimited);
    }
    if query.ticket.is_some() {
        // Cross-replica single use: the HMAC replay store is per-process, so
        // the shared store is the durable authority when configured.
        match state
            .context
            .store
            .consume_ticket(&claims.jti, ServiceContext::unix_ms())
            .await?
        {
            TicketOutcome::Accepted | TicketOutcome::Unknown => {}
            TicketOutcome::Replayed | TicketOutcome::Expired => {
                state.context.metrics.auth_failure();
                return Err(AppError::Unauthorized);
            }
        }
    }
    if let Some(stored) = state.context.store.get_session(&claims.session_id).await? {
        if matches!(stored.status, SessionStatus::Ended | SessionStatus::Failed) {
            state.context.metrics.auth_failure();
            return Err(AppError::Unauthorized);
        }
        if stored
            .transport
            .as_deref()
            .is_some_and(|transport| transport.starts_with("direct"))
        {
            // Direct sessions never traverse Relay media; control calls go
            // through the REST bridge instead.
            return Err(AppError::Forbidden);
        }
    }
    state.context.config.validate_session(&claims.spec)?;
    capabilities::negotiate(&state.context.config, &claims.spec)?;

    // A resume may arrive after this replica restarted. Re-admit the session
    // from the signed ticket so ownership and limits stay enforced.
    if state.context.registry.get(&claims.session_id).is_none() {
        let limits = &state.context.config.limits;
        state.context.registry.admit(
            SessionRecord {
                session_id: claims.session_id.clone(),
                principal: claims.sub.clone(),
                tenant: claims.tenant.clone(),
                provider: claims.spec.provider,
                model: claims.spec.model.clone(),
                context_id: claims.spec.context_id.clone(),
                request_id: uuid::Uuid::new_v4().to_string(),
                started_at: std::time::Instant::now(),
                started_unix_ms: ServiceContext::unix_ms(),
                spec: claims.spec.clone(),
            },
            limits.max_sessions_per_principal,
            limits.max_sessions_per_tenant,
        )?;
    }

    let permit = state
        .session_limiter
        .clone()
        .try_acquire_owned()
        .map_err(|_| AppError::SessionLimit)?;
    let local_model_permit = if matches!(
        claims.spec.provider,
        ProviderKind::LocalModels | ProviderKind::Haru
    ) {
        Some(
            state
                .local_model_limiter
                .clone()
                .try_acquire_owned()
                .map_err(|_| AppError::SessionLimit)?,
        )
    } else {
        None
    };
    let active =
        ActiveSessionGuard::new(state.context.metrics.clone(), claims.spec.provider.as_str());
    let context = state.context.clone();

    Ok(websocket.on_upgrade(move |socket| async move {
        let session_id = claims.session_id.clone();
        if let Err(err) = run_session(socket, claims, context).await {
            tracing::warn!(session_id = %session_id, error = ?err, "voice session stopped");
        }
        drop(active);
        drop(local_model_permit);
        drop(permit);
    }))
}

fn bearer_token(headers: &HeaderMap) -> &str {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            value
                .strip_prefix("Bearer ")
                .or_else(|| value.strip_prefix("bearer "))
        })
        .unwrap_or_default()
}

fn authorize_session(
    state: &AppState,
    headers: &HeaderMap,
    scope: &str,
) -> Result<crate::security::TicketClaims, AppError> {
    match state
        .context
        .tickets
        .verify_access(bearer_token(headers), scope)
    {
        Ok(claims) => Ok(claims),
        Err(err) => {
            state.context.metrics.auth_failure();
            Err(err)
        }
    }
}

#[derive(Debug, Deserialize)]
struct ToolBridgeRequest {
    name: String,
    #[serde(default)]
    arguments: serde_json::Value,
}

#[derive(Debug, Serialize)]
struct ToolBridgeResponse {
    call_id: String,
    name: String,
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<serde_json::Value>,
}

async fn tool_bridge(
    State(state): State<AppState>,
    Path((session_id, call_id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(request): Json<ToolBridgeRequest>,
) -> Result<Json<ToolBridgeResponse>, AppError> {
    let claims = authorize_session(&state, &headers, "session:tools")?;
    if claims.session_id != session_id {
        return Err(AppError::Unauthorized);
    }
    if !state
        .context
        .api_limiter
        .check(&format!("{}:{}", claims.tenant, claims.sub))
    {
        state.context.metrics.rate_limit_rejection("tool");
        return Err(AppError::RateLimited);
    }
    let stored = state
        .context
        .store
        .get_session(&session_id)
        .await?
        .ok_or(AppError::NotFound)?;
    if !stored.status.is_active() {
        return Err(AppError::BadRequest(
            "session is no longer active".to_owned(),
        ));
    }
    if !stored
        .transport
        .as_deref()
        .is_some_and(|transport| transport.starts_with("direct"))
    {
        return Err(AppError::BadRequest(
            "tool bridge is only available for direct transports".to_owned(),
        ));
    }
    if !stored.spec.tools.enabled
        || !stored
            .spec
            .tools
            .allowed
            .iter()
            .any(|allowed| allowed == &request.name)
    {
        state.context.metrics.tool_rejected();
        return Err(AppError::Forbidden);
    }
    let definition = state
        .context
        .tools
        .definition(&request.name)
        .ok_or(AppError::NotFound)?
        .clone();
    state
        .context
        .tools
        .validate_arguments(&definition, &request.arguments)
        .map_err(tool_error)?;

    if let Some(existing) = state
        .context
        .store
        .get_tool_call(&session_id, &call_id)
        .await?
    {
        if existing.status == "running" {
            return Err(AppError::BadRequest(
                "tool call is already in progress".to_owned(),
            ));
        }
        state.context.metrics.tool_call(existing.status == "ok");
        return Ok(Json(ToolBridgeResponse {
            call_id: existing.call_id,
            name: existing.name,
            status: existing.status,
            output: existing.output,
        }));
    }

    let claimed = state
        .context
        .store
        .begin_tool_call(&StoredToolCall {
            session_id: session_id.clone(),
            call_id: call_id.clone(),
            name: request.name.clone(),
            status: "running".to_owned(),
            output: None,
            created_at_ms: ServiceContext::unix_ms(),
        })
        .await?;
    if !claimed {
        return Err(AppError::BadRequest(
            "tool call is already in progress".to_owned(),
        ));
    }

    let execution = tokio::time::timeout(
        definition.timeout,
        state.context.tools.execute(&definition, &request.arguments),
    )
    .await;
    let (status, output) = match execution {
        Ok(Ok(result)) => {
            state.context.metrics.tool_call(true);
            ("ok".to_owned(), result.value)
        }
        Ok(Err(error)) => {
            state.context.metrics.tool_call(false);
            (
                "error".to_owned(),
                serde_json::json!({"error": error.to_string()}),
            )
        }
        Err(_) => {
            state.context.metrics.tool_call(false);
            (
                "error".to_owned(),
                serde_json::json!({"error": "tool request timed out"}),
            )
        }
    };
    state
        .context
        .store
        .complete_tool_call(&session_id, &call_id, &status, &output)
        .await?;
    crate::security::audit_event(
        "tool.bridge",
        if status == "ok" { "allow" } else { "error" },
        Some(&claims.sub),
        Some(&claims.tenant),
        Some(&session_id),
        &format!("tool={} call_id={call_id}", definition.name),
    );
    Ok(Json(ToolBridgeResponse {
        call_id,
        name: definition.name,
        status,
        output: Some(output),
    }))
}

#[derive(Debug, Default, Deserialize)]
struct EndSessionRequest {
    #[serde(default)]
    audio_ms: u64,
    #[serde(default)]
    tts_chars: u64,
    #[serde(default)]
    tool_calls: u64,
    #[serde(default)]
    input_tokens: u64,
    #[serde(default)]
    output_tokens: u64,
}

#[derive(Debug, Serialize)]
struct EndSessionResponse {
    status: &'static str,
    session_ms: u64,
}

async fn end_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    body: Option<Json<EndSessionRequest>>,
) -> Result<Json<EndSessionResponse>, AppError> {
    let claims = authorize_session(&state, &headers, "session:end")?;
    if claims.session_id != session_id {
        return Err(AppError::Unauthorized);
    }
    let stored = state
        .context
        .store
        .get_session(&session_id)
        .await?
        .ok_or(AppError::NotFound)?;
    if !stored.tenant.eq(&claims.tenant) || !stored.principal.eq(&claims.sub) {
        return Err(AppError::Unauthorized);
    }
    if !stored
        .transport
        .as_deref()
        .is_some_and(|transport| transport.starts_with("direct"))
    {
        return Err(AppError::BadRequest(
            "session end is only available for direct transports".to_owned(),
        ));
    }
    if matches!(stored.status, SessionStatus::Ended | SessionStatus::Failed) {
        return Ok(Json(EndSessionResponse {
            status: "ended",
            session_ms: 0,
        }));
    }
    let report = body.map(|Json(body)| body).unwrap_or_default();
    let now = ServiceContext::unix_ms();
    let started = stored.started_at_ms.unwrap_or(stored.created_at_ms);
    let session_ms = now.saturating_sub(started).max(1);
    let cents = session_ms
        .div_ceil(60_000)
        .saturating_mul(state.context.config.quotas.estimated_cents_per_minute);
    state
        .context
        .store
        .record_usage(&crate::store::UsageEvent {
            tenant: stored.tenant.clone(),
            session_id: session_id.clone(),
            generation: 0,
            provider: stored.provider,
            model: stored.model.clone(),
            input_tokens: report.input_tokens,
            output_tokens: report.output_tokens,
            audio_ms: report.audio_ms,
            tts_chars: report.tts_chars,
            tool_calls: report.tool_calls,
            session_ms,
            cents,
            ts_ms: now,
        })
        .await?;
    state
        .context
        .store
        .finish_session(&session_id, SessionStatus::Ended, "client_ended", now)
        .await?;
    state.context.registry.remove(&session_id);
    state
        .context
        .quotas
        .record_session_end(&stored.tenant, &stored.principal, session_ms / 1_000);
    crate::security::audit_event(
        "session.ended",
        "allow",
        Some(&claims.sub),
        Some(&claims.tenant),
        Some(&session_id),
        "client ended direct session",
    );
    Ok(Json(EndSessionResponse {
        status: "ended",
        session_ms,
    }))
}

fn tool_error(error: ToolError) -> AppError {
    match error {
        ToolError::NotAllowed => AppError::Forbidden,
        ToolError::InvalidArguments(message) => AppError::BadRequest(message),
        ToolError::Request(message) => AppError::Provider(message),
        ToolError::TooLarge => AppError::PayloadTooLarge,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::test_config;
    use axum::http::StatusCode;
    use tower::ServiceExt;

    #[tokio::test]
    async fn health_and_metrics_are_public() {
        let config = Arc::new(test_config());
        let metrics = Arc::new(Metrics::default());
        let app = build_router(config, metrics);

        let health = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/healthz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(health.status(), StatusCode::OK);

        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/metrics")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn session_creation_requires_authentication() {
        let app = build_router(Arc::new(test_config()), Arc::new(Metrics::default()));
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/v1/sessions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(
                        r#"{"provider":"mock","model":"default"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn session_creation_returns_capabilities_and_resume_token() {
        let app = build_router(Arc::new(test_config()), Arc::new(Metrics::default()));
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/v1/sessions")
                    .header(header::AUTHORIZATION, "Bearer test-api-key-123456")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(
                        r#"{"provider":"mock","model":"default"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let created: CreateSessionResponse = serde_json::from_slice(&body).unwrap();
        assert!(created.resume_token.is_some());
        assert!(
            created
                .capabilities
                .iter()
                .any(|name| name == "tool_calling")
        );
        assert!(!created.request_id.is_empty());
    }
}
