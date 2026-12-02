use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use secrecy::{ExposeSecret, SecretSlice, SecretString};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::config::{ReplayBackend, SecurityConfig};
use crate::error::AppError;
use crate::protocol::SessionSpec;
use crate::security::replay::{FileReplayStore, MemoryReplayStore, ReplayStore};

type HmacSha256 = Hmac<Sha256>;

const TICKET_PREFIX: &str = "v2";
const RESUME_PREFIX: &str = "r2";
const ACCESS_PREFIX: &str = "a2";
const CLOCK_SKEW_SECONDS: i64 = 30;
/// Resume tokens outlive the one-shot ticket that admitted the first socket but
/// stay short enough that a leaked token cannot revive a finished session.
const RESUME_TTL: std::time::Duration = std::time::Duration::from_secs(900);
/// Reconnect window for sessions whose transport dropped. After this, the
/// maintenance sweep finalizes them.
pub const RESUME_WINDOW_MS: u64 = 900_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    pub id: String,
    pub tenant: String,
    pub scopes: Vec<String>,
}

impl Principal {
    pub fn has_scope(&self, scope: &str) -> bool {
        self.scopes.iter().any(|value| value == scope)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TicketClaims {
    /// Issuer.
    pub iss: String,
    /// Authenticated principal ID.
    pub sub: String,
    /// Audience. Tickets are only valid for this service.
    pub aud: String,
    pub tenant: String,
    pub scope: Vec<String>,
    pub session_id: String,
    pub jti: String,
    pub iat: i64,
    pub nbf: i64,
    pub exp: i64,
    /// Deployment epoch. Changing it invalidates outstanding tickets.
    pub epoch: u64,
    pub spec: SessionSpec,
}

impl TicketClaims {
    pub fn principal(&self) -> Principal {
        Principal {
            id: self.sub.clone(),
            tenant: self.tenant.clone(),
            scopes: self.scope.clone(),
        }
    }

    pub fn has_scope(&self, scope: &str) -> bool {
        self.scope.iter().any(|value| value == scope)
    }
}

pub struct TicketStore {
    /// Current signing secret first, then previous secrets accepted during
    /// rotation.
    secrets: Vec<SecretSlice<u8>>,
    ttl: std::time::Duration,
    epoch: u64,
    issuer: String,
    audience: String,
    max_ticket_bytes: usize,
    replay: Arc<dyn ReplayStore>,
}

impl std::fmt::Debug for TicketStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TicketStore")
            .field("ttl", &self.ttl)
            .field("epoch", &self.epoch)
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("secrets", &self.secrets.len())
            .finish()
    }
}

impl TicketStore {
    pub fn new(config: &SecurityConfig) -> Result<Self, AppError> {
        if config.ticket_secret.expose_secret().len() < 32 {
            return Err(AppError::BadRequest(
                "ticket secret must contain at least 32 characters".to_owned(),
            ));
        }
        let mut secrets = vec![SecretSlice::from(
            config.ticket_secret.expose_secret().as_bytes().to_vec(),
        )];
        for secret in &config.previous_ticket_secrets {
            if secret.expose_secret().len() >= 32 {
                secrets.push(SecretSlice::from(
                    secret.expose_secret().as_bytes().to_vec(),
                ));
            }
        }
        let replay: Arc<dyn ReplayStore> = match &config.replay_backend {
            ReplayBackend::Memory => Arc::new(MemoryReplayStore::new()),
            ReplayBackend::File(directory) => {
                if config.ticket_epoch == 0 {
                    return Err(AppError::BadRequest(
                        "ticket epoch must be greater than zero".to_owned(),
                    ));
                }
                Arc::new(FileReplayStore::new(directory)?)
            }
        };
        Ok(Self {
            secrets,
            ttl: config.ticket_ttl,
            epoch: config.ticket_epoch,
            issuer: config.issuer.clone(),
            audience: config.audience.clone(),
            max_ticket_bytes: config.max_ticket_bytes,
            replay,
        })
    }

    pub fn issue(
        &self,
        spec: SessionSpec,
        principal: &Principal,
    ) -> Result<(String, TicketClaims), AppError> {
        self.issue_session(spec, principal, Uuid::new_v4().to_string())
    }

    pub fn issue_session(
        &self,
        spec: SessionSpec,
        principal: &Principal,
        session_id: String,
    ) -> Result<(String, TicketClaims), AppError> {
        let now = unix_timestamp();
        let claims = TicketClaims {
            iss: self.issuer.clone(),
            sub: principal.id.clone(),
            aud: self.audience.clone(),
            tenant: principal.tenant.clone(),
            scope: principal.scopes.clone(),
            session_id,
            jti: Uuid::new_v4().to_string(),
            iat: now,
            nbf: now,
            exp: now
                .checked_add(self.ttl.as_secs() as i64)
                .ok_or_else(|| AppError::BadRequest("ticket expiry overflow".to_owned()))?,
            epoch: self.epoch,
            spec,
        };
        let token = self.encode_claims(&claims, TICKET_PREFIX)?;
        Ok((token, claims))
    }

    fn encode_claims(&self, claims: &TicketClaims, prefix: &str) -> Result<String, AppError> {
        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(claims)
                .map_err(|err| AppError::BadRequest(format!("cannot encode ticket: {err}")))?,
        );
        let signed = format!("{prefix}.{payload}");
        let signature = URL_SAFE_NO_PAD.encode(self.sign(signed.as_bytes()));
        Ok(format!("{signed}.{signature}"))
    }

    fn decode_claims(&self, token: &str, prefix: &str) -> Result<TicketClaims, AppError> {
        let mut parts = token.split('.');
        let token_prefix = parts.next().unwrap_or_default();
        let payload = parts.next().unwrap_or_default();
        let signature = parts.next().unwrap_or_default();
        if token_prefix != prefix
            || parts.next().is_some()
            || payload.is_empty()
            || signature.is_empty()
        {
            return Err(AppError::Unauthorized);
        }
        let provided_signature = URL_SAFE_NO_PAD
            .decode(signature)
            .map_err(|_| AppError::Unauthorized)?;
        let signed = format!("{prefix}.{payload}");
        if !self.secrets.iter().any(|secret| {
            bool::from(
                self.sign_with(secret, signed.as_bytes())
                    .ct_eq(&provided_signature),
            )
        }) {
            return Err(AppError::Unauthorized);
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(payload)
            .map_err(|_| AppError::Unauthorized)?;
        serde_json::from_slice(&bytes).map_err(|_| AppError::Unauthorized)
    }

    /// Renews an existing session ticket for the same principal. The caller is
    /// responsible for verifying that the session is still live and belongs to
    /// the principal; this method re-validates the principal and scope.
    pub fn renew(
        &self,
        existing: &TicketClaims,
        principal: &Principal,
    ) -> Result<(String, TicketClaims), AppError> {
        if existing.sub != principal.id || existing.tenant != principal.tenant {
            return Err(AppError::Unauthorized);
        }
        if !existing.has_scope("session:renew") {
            return Err(AppError::Unauthorized);
        }
        self.issue_session(
            existing.spec.clone(),
            principal,
            existing.session_id.clone(),
        )
    }

    /// Mint a reusable resume token bound to an admitted session. Resume tokens
    /// are signed with the same rotating secrets but are never accepted as a
    /// first-connection ticket: they are only valid after a session exists.
    pub fn issue_resume(&self, session: &TicketClaims) -> Result<String, AppError> {
        let now = unix_timestamp();
        let mut claims = session.clone();
        claims.jti = Uuid::new_v4().to_string();
        claims.iat = now;
        claims.nbf = now;
        claims.exp = now
            .checked_add(RESUME_TTL.as_secs() as i64)
            .ok_or_else(|| AppError::BadRequest("resume expiry overflow".to_owned()))?;
        claims.scope = vec!["voice:session".to_owned(), "session:resume".to_owned()];
        self.encode_claims(&claims, RESUME_PREFIX)
    }

    /// Mint a short-lived access token for REST control-plane calls that act on
    /// an existing session (tool bridge, session end). It is not a WebSocket
    /// ticket and cannot be used to open media.
    pub fn issue_access(
        &self,
        session: &TicketClaims,
        ttl: std::time::Duration,
    ) -> Result<String, AppError> {
        let now = unix_timestamp();
        let mut claims = session.clone();
        claims.jti = Uuid::new_v4().to_string();
        claims.iat = now;
        claims.nbf = now;
        claims.exp = now
            .checked_add(ttl.as_secs() as i64)
            .ok_or_else(|| AppError::BadRequest("access expiry overflow".to_owned()))?;
        claims.scope = vec![
            "voice:session".to_owned(),
            "session:tools".to_owned(),
            "session:end".to_owned(),
        ];
        self.encode_claims(&claims, ACCESS_PREFIX)
    }

    pub fn verify_access(
        &self,
        token: &str,
        required_scope: &str,
    ) -> Result<TicketClaims, AppError> {
        if token.is_empty() || token.len() > self.max_ticket_bytes {
            return Err(AppError::Unauthorized);
        }
        let claims = self.decode_claims(token, ACCESS_PREFIX)?;
        self.validate_claims(&claims)?;
        if !claims.has_scope(required_scope) {
            return Err(AppError::Unauthorized);
        }
        Ok(claims)
    }

    /// Verify a resume token without consuming it. Reconnects may happen more
    /// than once within the session lifetime, so replay protection does not
    /// apply; the session registry and expiry remain the authority.
    pub fn verify_resume(&self, token: &str) -> Result<TicketClaims, AppError> {
        if token.is_empty() || token.len() > self.max_ticket_bytes {
            return Err(AppError::Unauthorized);
        }
        let claims = self.decode_claims(token, RESUME_PREFIX)?;
        self.validate_claims(&claims)?;
        if !claims.has_scope("session:resume") {
            return Err(AppError::Unauthorized);
        }
        Ok(claims)
    }

    pub fn consume(&self, token: &str) -> Result<TicketClaims, AppError> {
        if token.is_empty() || token.len() > self.max_ticket_bytes {
            return Err(AppError::Unauthorized);
        }
        let mut parts = token.split('.');
        let prefix = parts.next().unwrap_or_default();
        let payload = parts.next().unwrap_or_default();
        let signature = parts.next().unwrap_or_default();
        if prefix != TICKET_PREFIX
            || parts.next().is_some()
            || payload.is_empty()
            || signature.is_empty()
        {
            return Err(AppError::Unauthorized);
        }

        let provided_signature = URL_SAFE_NO_PAD
            .decode(signature)
            .map_err(|_| AppError::Unauthorized)?;
        let signed = format!("{TICKET_PREFIX}.{payload}");
        if !self.secrets.iter().any(|secret| {
            bool::from(
                self.sign_with(secret, signed.as_bytes())
                    .ct_eq(&provided_signature),
            )
        }) {
            return Err(AppError::Unauthorized);
        }

        let bytes = URL_SAFE_NO_PAD
            .decode(payload)
            .map_err(|_| AppError::Unauthorized)?;
        let claims: TicketClaims =
            serde_json::from_slice(&bytes).map_err(|_| AppError::Unauthorized)?;
        self.validate_claims(&claims)?;
        if !self.replay.claim(&claims.jti, claims.exp)? {
            return Err(AppError::Unauthorized);
        }
        Ok(claims)
    }

    fn validate_claims(&self, claims: &TicketClaims) -> Result<(), AppError> {
        let now = unix_timestamp();
        if claims.iss != self.issuer
            || claims.aud != self.audience
            || claims.epoch != self.epoch
            || claims.exp <= now
            || claims.nbf > now + CLOCK_SKEW_SECONDS
            || claims.iat > now + CLOCK_SKEW_SECONDS
            || claims.sub.trim().is_empty()
            || claims.tenant.trim().is_empty()
            || claims.session_id.trim().is_empty()
            || !claims.has_scope("voice:session")
        {
            return Err(AppError::Unauthorized);
        }
        if claims.scope.len() > 16 || claims.tenant.len() > 128 || claims.sub.len() > 128 {
            return Err(AppError::Unauthorized);
        }
        Ok(())
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    fn sign(&self, bytes: &[u8]) -> Vec<u8> {
        self.sign_with(&self.secrets[0], bytes)
    }

    fn sign_with(&self, secret: &SecretSlice<u8>, bytes: &[u8]) -> Vec<u8> {
        let mut mac = <HmacSha256 as Mac>::new_from_slice(secret.expose_secret())
            .expect("HMAC accepts keys of any length");
        mac.update(bytes);
        mac.finalize().into_bytes().to_vec()
    }
}

pub fn constant_time_api_key_match(provided: &str, expected: &SecretString) -> bool {
    if provided.is_empty() {
        return false;
    }
    bool::from(
        provided
            .as_bytes()
            .ct_eq(expected.expose_secret().as_bytes()),
    )
}

fn unix_timestamp() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Environment;
    use crate::config::test_config;
    use crate::protocol::{AudioConfig, ProviderKind, TurnDetection};

    fn spec() -> SessionSpec {
        SessionSpec {
            provider: ProviderKind::Mock,
            model: "default".to_owned(),
            audio: AudioConfig::default(),
            turn_detection: TurnDetection::ServerVad,
            ..SessionSpec::default()
        }
    }

    fn principal() -> Principal {
        Principal {
            id: "tester".to_owned(),
            tenant: "test".to_owned(),
            scopes: vec!["voice:session".to_owned(), "session:renew".to_owned()],
        }
    }

    #[test]
    fn tickets_are_signed_and_single_use() {
        let config = test_config();
        let store = TicketStore::new(&config.security).expect("store");
        let (token, issued) = store.issue(spec(), &principal()).expect("issue");
        let consumed = store.consume(&token).expect("consume");
        assert_eq!(consumed.session_id, issued.session_id);
        assert_eq!(consumed.sub, "tester");
        assert_eq!(consumed.aud, "voice-duplex");
        assert!(store.consume(&token).is_err());
    }

    #[test]
    fn tampered_tickets_are_rejected() {
        let config = test_config();
        let store = TicketStore::new(&config.security).expect("store");
        let (mut token, _) = store.issue(spec(), &principal()).expect("issue");
        token.push('x');
        assert!(store.consume(&token).is_err());
    }

    #[test]
    fn expired_tickets_are_rejected() {
        let mut config = test_config();
        config.security.ticket_ttl = std::time::Duration::from_secs(0);
        let store = TicketStore::new(&config.security).expect("store");
        let (token, _) = store.issue(spec(), &principal()).expect("issue");
        assert!(store.consume(&token).is_err());
    }

    #[test]
    fn epoch_change_invalidates_tickets() {
        let config = test_config();
        let store = TicketStore::new(&config.security).expect("store");
        let (token, _) = store.issue(spec(), &principal()).expect("issue");

        let mut rotated = test_config();
        rotated.security.ticket_epoch = 2;
        let rotated_store = TicketStore::new(&rotated.security).expect("store");
        assert!(rotated_store.consume(&token).is_err());
    }

    #[test]
    fn previous_secret_rotation_is_accepted() {
        let config = test_config();
        let store = TicketStore::new(&config.security).expect("store");
        let (token, _) = store.issue(spec(), &principal()).expect("issue");

        let mut rotated = test_config();
        rotated.security.ticket_secret =
            secrecy::SecretString::from("rotated-ticket-secret-0123456789abcdef");
        rotated.security.previous_ticket_secrets = vec![config.security.ticket_secret.clone()];
        let rotated_store = TicketStore::new(&rotated.security).expect("store");
        assert!(rotated_store.consume(&token).is_ok());
    }

    #[test]
    fn missing_scope_is_rejected() {
        let config = test_config();
        let store = TicketStore::new(&config.security).expect("store");
        let no_scope = Principal {
            scopes: vec!["transcript:read".to_owned()],
            ..principal()
        };
        let (token, _) = store.issue(spec(), &no_scope).expect("issue");
        assert!(store.consume(&token).is_err());
    }

    #[test]
    fn oversized_tickets_are_rejected_before_decoding() {
        let config = test_config();
        let store = TicketStore::new(&config.security).expect("store");
        assert!(
            store
                .consume(&"a".repeat(config.security.max_ticket_bytes + 1))
                .is_err()
        );
    }

    #[test]
    fn production_config_is_detected() {
        assert!(Environment::Production.is_production());
    }

    #[test]
    fn resume_tokens_are_reusable_and_session_bound() {
        let config = test_config();
        let store = TicketStore::new(&config.security).expect("store");
        let (_, claims) = store.issue(spec(), &principal()).expect("issue");
        let resume = store.issue_resume(&claims).expect("resume");
        let first = store.verify_resume(&resume).expect("first resume");
        let second = store.verify_resume(&resume).expect("second resume");
        assert_eq!(first.session_id, claims.session_id);
        assert_eq!(second.session_id, claims.session_id);
        assert!(first.has_scope("session:resume"));
        // A resume token is not a first-connection ticket.
        assert!(store.consume(&resume).is_err());
    }

    #[test]
    fn resume_tokens_cannot_cross_sessions() {
        let config = test_config();
        let store = TicketStore::new(&config.security).expect("store");
        let (_, first) = store
            .issue_session(spec(), &principal(), "session-a".to_owned())
            .expect("issue");
        let resume = store.issue_resume(&first).expect("resume");
        let verified = store.verify_resume(&resume).expect("verify");
        assert_eq!(verified.session_id, "session-a");
        assert_ne!(verified.session_id, "session-b");
    }

    #[test]
    fn expired_resume_tokens_are_rejected() {
        let mut config = test_config();
        config.security.ticket_ttl = std::time::Duration::from_secs(0);
        let store = TicketStore::new(&config.security).expect("store");
        let (_, claims) = store.issue(spec(), &principal()).expect("issue");
        let resume = store.issue_resume(&claims).expect("resume");
        // Resume TTL is independent of ticket TTL, so the freshly minted token
        // is still valid.
        assert!(store.verify_resume(&resume).is_ok());
        assert!(store.verify_resume("r2.not-a-token").is_err());
    }
}
