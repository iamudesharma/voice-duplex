//! Durable voice state behind one boundary.
//!
//! Production uses Postgres, tests and single-node development use SQLite (or
//! the in-memory implementation). RelayDB provides scoped remote durability.
//! The orchestration layer only sees the trait. SQL is intentionally not shared between backends: placeholders,
//! types and upsert syntax differ.

mod memory;
mod postgres;
#[cfg(feature = "relaydb")]
mod relaydb;
mod sqlite;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::config::StoreConfig;
use crate::protocol::{ProviderKind, SessionSpec, TranscriptRole};

pub use memory::MemoryVoiceStore;
pub use postgres::PostgresVoiceStore;
#[cfg(feature = "relaydb")]
pub use relaydb::RelayDBVoiceStore;
pub use sqlite::SqliteVoiceStore;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("voice store is unavailable: {0}")]
    Unavailable(String),
    #[error("voice store operation failed: {0}")]
    Operation(String),
    #[cfg(feature = "relaydb")]
    #[error("voice store operation failed: RATE_LIMITED")]
    RateLimited { retry_after_ms: Option<u64> },
}

impl From<sqlx::Error> for StoreError {
    fn from(value: sqlx::Error) -> Self {
        Self::Operation(value.to_string())
    }
}

impl From<StoreError> for crate::error::AppError {
    fn from(value: StoreError) -> Self {
        crate::error::AppError::Unavailable(value.to_string())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Created,
    Live,
    Draining,
    Ended,
    Failed,
}

impl SessionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Live => "live",
            Self::Draining => "draining",
            Self::Ended => "ended",
            Self::Failed => "failed",
        }
    }

    pub fn parse(value: &str) -> Self {
        match value {
            "live" => Self::Live,
            "draining" => Self::Draining,
            "ended" => Self::Ended,
            "failed" => Self::Failed,
            _ => Self::Created,
        }
    }

    pub fn is_active(self) -> bool {
        matches!(self, Self::Created | Self::Live | Self::Draining)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoredSession {
    pub session_id: String,
    pub principal: String,
    pub tenant: String,
    pub provider: ProviderKind,
    pub model: String,
    pub context_id: Option<String>,
    pub request_id: String,
    pub status: SessionStatus,
    pub transport: Option<String>,
    pub spec: SessionSpec,
    pub created_at_ms: u64,
    pub started_at_ms: Option<u64>,
    pub ended_at_ms: Option<u64>,
    pub ended_reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoredTicket {
    pub jti: String,
    pub session_id: String,
    pub tenant: String,
    pub principal: String,
    pub expires_at_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TicketOutcome {
    Accepted,
    Replayed,
    Expired,
    Unknown,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoredToolCall {
    pub session_id: String,
    pub call_id: String,
    pub name: String,
    pub status: String,
    pub output: Option<serde_json::Value>,
    pub created_at_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TranscriptRow {
    pub session_id: String,
    pub generation: u64,
    pub role: TranscriptRole,
    pub text: String,
    pub final_chunk: bool,
    pub response_id: Option<String>,
    pub ts_ms: u64,
}

/// One metered dimension for a session. Missing dimensions are zero; the row is
/// keyed by `(tenant, session_id, generation, provider, model)` plus `ts_ms` so
/// reconnects cannot double-bill a generation.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UsageEvent {
    pub tenant: String,
    pub session_id: String,
    pub generation: u64,
    pub provider: ProviderKind,
    pub model: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub audio_ms: u64,
    pub tts_chars: u64,
    pub tool_calls: u64,
    pub session_ms: u64,
    pub cents: u64,
    pub ts_ms: u64,
}

impl Default for UsageEvent {
    fn default() -> Self {
        Self {
            tenant: String::new(),
            session_id: String::new(),
            generation: 0,
            provider: ProviderKind::Mock,
            model: String::new(),
            input_tokens: 0,
            output_tokens: 0,
            audio_ms: 0,
            tts_chars: 0,
            tool_calls: 0,
            session_ms: 0,
            cents: 0,
            ts_ms: 0,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UsageTotals {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub audio_ms: u64,
    pub tts_chars: u64,
    pub tool_calls: u64,
    pub session_ms: u64,
    pub cents: u64,
    pub events: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlaybackCursor {
    pub generation: u64,
    pub response_id: String,
    pub played_ms: u32,
}

#[derive(Debug)]
pub enum TurnTransition {
    Interrupt(u64),
    Advance(u64),
    Playback(PlaybackCursor),
}

#[async_trait]
pub trait VoiceStore: Send + Sync {
    async fn playback_cursor(&self, _session: &str) -> Result<Option<PlaybackCursor>, StoreError> {
        Ok(None)
    }

    async fn open_turn_stream(
        &self,
        _session: &str,
        _conversation: &str,
        _ttl: u64,
    ) -> Result<Option<tokio::sync::mpsc::Sender<TurnTransition>>, StoreError> {
        Ok(None)
    }

    fn backend(&self) -> &'static str;

    /// Creates the schema if needed. Implementations call this lazily, so
    /// callers never observe a half-migrated store.
    async fn migrate(&self) -> Result<(), StoreError>;

    async fn create_session(&self, session: &StoredSession) -> Result<(), StoreError>;

    async fn set_transport(
        &self,
        session_id: &str,
        transport: &str,
        provider: ProviderKind,
        model: &str,
    ) -> Result<(), StoreError>;

    async fn mark_live(
        &self,
        session_id: &str,
        provider: ProviderKind,
        model: &str,
        now_ms: u64,
    ) -> Result<(), StoreError>;

    async fn finish_session(
        &self,
        session_id: &str,
        status: SessionStatus,
        reason: &str,
        now_ms: u64,
    ) -> Result<(), StoreError>;

    async fn get_session(&self, session_id: &str) -> Result<Option<StoredSession>, StoreError>;

    async fn active_sessions(&self, tenant: &str) -> Result<u64, StoreError>;

    /// Finalizes stale sessions: resumable sessions whose reconnect window
    /// elapsed, and live sessions that exceeded their maximum duration.
    /// Returns the number of sessions ended.
    async fn expire_stale(
        &self,
        now_ms: u64,
        live_ttl_ms: u64,
        drain_ttl_ms: u64,
    ) -> Result<u64, StoreError>;

    async fn put_ticket(&self, ticket: &StoredTicket) -> Result<(), StoreError>;

    async fn consume_ticket(&self, jti: &str, now_ms: u64) -> Result<TicketOutcome, StoreError>;

    async fn expire_transcripts(&self, _before_ms: u64) -> Result<(), StoreError> {
        Ok(())
    }

    async fn append_transcript(&self, row: &TranscriptRow) -> Result<(), StoreError>;

    /// Inserts a running tool call. Returns false when `(session, call)` was
    /// already claimed, which makes the HTTP bridge idempotent.
    async fn begin_tool_call(&self, call: &StoredToolCall) -> Result<bool, StoreError>;

    async fn get_tool_call(
        &self,
        session_id: &str,
        call_id: &str,
    ) -> Result<Option<StoredToolCall>, StoreError>;

    async fn complete_tool_call(
        &self,
        session_id: &str,
        call_id: &str,
        status: &str,
        output: &serde_json::Value,
    ) -> Result<(), StoreError>;

    async fn record_usage(&self, event: &UsageEvent) -> Result<(), StoreError>;

    async fn usage_totals(&self, tenant: &str, session_id: &str)
    -> Result<UsageTotals, StoreError>;
}

/// Chooses a backend from configuration. `None` keeps the in-memory store so
/// tests and single-process development need no infrastructure.
pub fn from_config(config: &StoreConfig) -> Result<std::sync::Arc<dyn VoiceStore>, StoreError> {
    let Some(url) = config.database_url.as_deref() else {
        return Ok(std::sync::Arc::new(MemoryVoiceStore::new()));
    };
    #[cfg(feature = "relaydb")]
    if let Some(addr) = url.strip_prefix("relaydb://") {
        return Ok(std::sync::Arc::new(RelayDBVoiceStore::from_env(addr)?));
    }
    if url.starts_with("sqlite:") {
        return Ok(std::sync::Arc::new(SqliteVoiceStore::new(
            url,
            config.max_connections,
        )?));
    }
    if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        return Ok(std::sync::Arc::new(PostgresVoiceStore::new(
            url,
            config.max_connections,
        )?));
    }
    Err(StoreError::Unavailable(format!(
        "unsupported database URL scheme (expected sqlite:, postgres:// or postgresql://): {}",
        url.split(':').next().unwrap_or_default()
    )))
}

pub(crate) fn role_text(role: TranscriptRole) -> &'static str {
    match role {
        TranscriptRole::User => "user",
        TranscriptRole::Assistant => "assistant",
    }
}

pub(crate) fn provider_from_str(value: &str) -> ProviderKind {
    match value {
        "openai_realtime" => ProviderKind::OpenAIRealtime,
        "gemini_live" => ProviderKind::GeminiLive,
        "local_models" => ProviderKind::LocalModels,
        "haru" => ProviderKind::Haru,
        "local" => ProviderKind::Local,
        _ => ProviderKind::Mock,
    }
}
