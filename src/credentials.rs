//! Short-lived provider credentials.
//!
//! Relay never hands a permanent provider key to a client. Direct transports
//! receive a narrowly scoped, expiring credential minted here after auth,
//! entitlement and capability negotiation.

use std::time::Duration;

use secrecy::ExposeSecret;
use serde_json::{Value, json};

use crate::config::{GeminiConfig, OpenAiConfig};
use crate::error::AppError;
use crate::protocol::{ProviderKind, SessionCredential, SessionSpec};

const MINT_TIMEOUT: Duration = Duration::from_secs(10);
/// Client secrets for Realtime are short-lived by design. The provider response
/// normally carries the real expiry; this is the fallback.
const DEFAULT_OPENAI_TTL_SECONDS: i64 = 60;
const DEFAULT_GEMINI_TTL_SECONDS: i64 = 1_800;

#[derive(Clone)]
pub struct CredentialService {
    client: reqwest::Client,
    openai: OpenAiConfig,
    gemini: GeminiConfig,
}

impl CredentialService {
    pub fn new(openai: OpenAiConfig, gemini: GeminiConfig) -> Result<Self, AppError> {
        let client = reqwest::Client::builder()
            .user_agent("voice-duplex/0.1")
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| {
                AppError::Unavailable(format!("cannot create credential client: {error}"))
            })?;
        Ok(Self {
            client,
            openai,
            gemini,
        })
    }

    pub async fn mint(
        &self,
        provider: ProviderKind,
        spec: &SessionSpec,
        transport: &str,
    ) -> Result<SessionCredential, AppError> {
        match (provider, transport) {
            (ProviderKind::OpenAIRealtime, "direct_webrtc") => {
                self.mint_openai_client_secret(spec).await
            }
            (ProviderKind::GeminiLive, "direct_ws") => self.mint_gemini_token(spec).await,
            _ => Err(AppError::BadRequest(format!(
                "no credential can be minted for {provider:?} over {transport}"
            ))),
        }
    }

    async fn mint_openai_client_secret(
        &self,
        spec: &SessionSpec,
    ) -> Result<SessionCredential, AppError> {
        let key = self.openai.api_key.as_ref().ok_or_else(|| {
            AppError::Unavailable("OpenAI credentials are not configured".to_owned())
        })?;
        let body = json!({
            "session": {
                "type": "realtime",
                "model": spec.model,
                "instructions": spec.instructions,
                "voice": spec.voice,
                "audio": {
                    "input": {
                        "format": {
                            "type": "audio/pcm",
                            "rate": spec.audio.input_sample_rate
                        }
                    },
                    "output": {
                        "format": {
                            "type": "audio/pcm",
                            "rate": spec.audio.output_sample_rate
                        }
                    }
                }
            }
        });
        let response = self
            .client
            .post(&self.openai.client_secret_url)
            .bearer_auth(key.expose_secret())
            .timeout(MINT_TIMEOUT)
            .json(&body)
            .send()
            .await
            .map_err(|error| {
                AppError::Provider(format!("OpenAI client secret request failed: {error}"))
            })?;
        if !response.status().is_success() {
            return Err(AppError::Provider(format!(
                "OpenAI client secret request was rejected with status {}",
                response.status().as_u16()
            )));
        }
        let payload: Value = response.json().await.map_err(|error| {
            AppError::Provider(format!("invalid OpenAI client secret response: {error}"))
        })?;
        let token = payload
            .get("value")
            .and_then(Value::as_str)
            .or_else(|| {
                payload
                    .pointer("/client_secret/value")
                    .and_then(Value::as_str)
            })
            .ok_or_else(|| {
                AppError::Provider("OpenAI client secret response has no value".to_owned())
            })?;
        let expires_at = payload
            .get("expires_at")
            .and_then(Value::as_i64)
            .unwrap_or_else(|| {
                crate::service::ServiceContext::unix_ms() as i64 / 1_000
                    + DEFAULT_OPENAI_TTL_SECONDS
            });
        let endpoint = format!(
            "{}?model={}",
            websocket_http_url(&self.openai.base_url),
            spec.model
        );
        Ok(SessionCredential {
            kind: "openai_client_secret".to_owned(),
            token: token.to_owned(),
            endpoint,
            expires_at,
            transport: "direct_webrtc".to_owned(),
        })
    }

    async fn mint_gemini_token(&self, _spec: &SessionSpec) -> Result<SessionCredential, AppError> {
        if !self.gemini.direct_enabled {
            return Err(AppError::Unavailable(
                "direct Gemini media is disabled".to_owned(),
            ));
        }
        let key = self.gemini.api_key.as_ref().ok_or_else(|| {
            AppError::Unavailable("Gemini credentials are not configured".to_owned())
        })?;
        let body = json!({ "uses": 1 });
        let response = self
            .client
            .post(&self.gemini.auth_token_url)
            .header("x-goog-api-key", key.expose_secret())
            .timeout(MINT_TIMEOUT)
            .json(&body)
            .send()
            .await
            .map_err(|error| {
                AppError::Provider(format!("Gemini ephemeral token request failed: {error}"))
            })?;
        if !response.status().is_success() {
            return Err(AppError::Provider(format!(
                "Gemini ephemeral token request was rejected with status {}",
                response.status().as_u16()
            )));
        }
        let payload: Value = response.json().await.map_err(|error| {
            AppError::Provider(format!("invalid Gemini ephemeral token response: {error}"))
        })?;
        let token = payload
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| AppError::Provider("Gemini token response has no name".to_owned()))?;
        let separator = if self.gemini.base_url.contains('?') {
            '&'
        } else {
            '?'
        };
        Ok(SessionCredential {
            kind: "gemini_ephemeral_token".to_owned(),
            token: token.to_owned(),
            endpoint: format!("{}{separator}access_token={token}", self.gemini.base_url),
            expires_at: crate::service::ServiceContext::unix_ms() as i64 / 1_000
                + DEFAULT_GEMINI_TTL_SECONDS,
            transport: "direct_ws".to_owned(),
        })
    }
}

fn websocket_http_url(base: &str) -> String {
    base.replacen("wss://", "https://", 1)
        .replacen("ws://", "http://", 1)
}
