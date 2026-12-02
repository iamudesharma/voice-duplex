use axum::Json;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("invalid request: {0}")]
    BadRequest(String),

    #[error("unauthorized")]
    Unauthorized,

    #[error("forbidden")]
    Forbidden,

    #[error("not found")]
    NotFound,

    #[error("rate limit exceeded")]
    RateLimited,

    #[error("quota exceeded: {0}")]
    Quota(String),

    #[error("session limit reached")]
    SessionLimit,

    #[error("payload too large")]
    PayloadTooLarge,

    #[error("service unavailable: {0}")]
    Unavailable(String),

    #[error("transport is not secure")]
    TlsRequired,

    #[error("websocket protocol error: {0}")]
    Protocol(String),

    #[error("voice provider error: {0}")]
    Provider(String),

    #[error("connection closed")]
    Closed,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
    message: String,
}

impl AppError {
    pub fn status(&self) -> StatusCode {
        match self {
            Self::BadRequest(_) | Self::Protocol(_) => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::Forbidden | Self::TlsRequired => StatusCode::FORBIDDEN,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::RateLimited => StatusCode::TOO_MANY_REQUESTS,
            Self::Quota(_) => StatusCode::TOO_MANY_REQUESTS,
            Self::SessionLimit | Self::Unavailable(_) | Self::Closed => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            Self::PayloadTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Provider(_) => StatusCode::BAD_GATEWAY,
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::BadRequest(_) => "bad_request",
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not_found",
            Self::RateLimited => "rate_limited",
            Self::Quota(_) => "quota_exceeded",
            Self::SessionLimit => "session_limit",
            Self::PayloadTooLarge => "payload_too_large",
            Self::Unavailable(_) => "service_unavailable",
            Self::TlsRequired => "tls_required",
            Self::Protocol(_) => "protocol_error",
            Self::Provider(_) => "provider_error",
            Self::Closed => "connection_closed",
        }
    }

    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::Provider(_)
                | Self::Unavailable(_)
                | Self::RateLimited
                | Self::SessionLimit
                | Self::Closed
        )
    }

    /// Returns a message that is safe to expose to an untrusted client.
    pub fn safe_message(&self) -> String {
        match self {
            Self::Provider(_) => "The voice provider could not complete the request.".to_owned(),
            Self::Unavailable(_) => "The voice service is temporarily unavailable.".to_owned(),
            Self::Closed => "The voice session has closed.".to_owned(),
            Self::Unauthorized => "Authentication failed.".to_owned(),
            Self::Forbidden => "The request is not permitted.".to_owned(),
            Self::RateLimited => "Too many requests. Retry later.".to_owned(),
            Self::Quota(_) => "The account quota has been exceeded.".to_owned(),
            Self::TlsRequired => "A secure transport is required.".to_owned(),
            Self::NotFound => "The requested resource was not found.".to_owned(),
            Self::PayloadTooLarge => "The request payload is too large.".to_owned(),
            Self::SessionLimit => "The service is at capacity. Retry later.".to_owned(),
            other => other.to_string(),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let retryable = self.retryable();
        let body = ErrorBody {
            error: self.code().to_owned(),
            message: self.safe_message(),
        };
        let mut response = (self.status(), Json(body)).into_response();
        if retryable {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, "1".parse().expect("static header"));
        }
        response
    }
}
