use async_trait::async_trait;
use sqlx::Row;
use sqlx::postgres::{PgPool, PgPoolOptions};
use tokio::sync::OnceCell;

use super::{
    SessionStatus, StoreError, StoredSession, StoredTicket, StoredToolCall, TicketOutcome,
    TranscriptRow, UsageEvent, UsageTotals, VoiceStore, provider_from_str, role_text,
};

pub struct PostgresVoiceStore {
    pool: PgPool,
    migrated: OnceCell<()>,
}

impl PostgresVoiceStore {
    pub fn new(url: &str, max_connections: u32) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections.max(1))
            .connect_lazy(url)
            .map_err(StoreError::from)?;
        Ok(Self {
            pool,
            migrated: OnceCell::new(),
        })
    }

    async fn ready(&self) -> Result<(), StoreError> {
        self.migrated
            .get_or_try_init(|| async { self.migrate_schema().await })
            .await
            .map(|_| ())
    }

    async fn migrate_schema(&self) -> Result<(), StoreError> {
        for statement in SCHEMA {
            sqlx::query(statement).execute(&self.pool).await?;
        }
        Ok(())
    }
}

const SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS voice_sessions (
        session_id TEXT PRIMARY KEY,
        principal TEXT NOT NULL,
        tenant TEXT NOT NULL,
        provider TEXT NOT NULL,
        model TEXT NOT NULL,
        context_id TEXT,
        request_id TEXT NOT NULL,
        status TEXT NOT NULL,
        transport TEXT,
        spec_json JSONB NOT NULL,
        created_at_ms BIGINT NOT NULL,
        started_at_ms BIGINT,
        ended_at_ms BIGINT,
        ended_reason TEXT
    )",
    "CREATE INDEX IF NOT EXISTS voice_sessions_tenant_status
        ON voice_sessions (tenant, status)",
    "CREATE TABLE IF NOT EXISTS voice_tickets (
        jti TEXT PRIMARY KEY,
        session_id TEXT NOT NULL,
        tenant TEXT NOT NULL,
        principal TEXT NOT NULL,
        expires_at_ms BIGINT NOT NULL,
        consumed_at_ms BIGINT
    )",
    "CREATE TABLE IF NOT EXISTS voice_transcripts (
        id BIGSERIAL PRIMARY KEY,
        session_id TEXT NOT NULL,
        generation BIGINT NOT NULL,
        role TEXT NOT NULL,
        text TEXT NOT NULL,
        final BOOLEAN NOT NULL,
        response_id TEXT,
        ts_ms BIGINT NOT NULL
    )",
    "CREATE INDEX IF NOT EXISTS voice_transcripts_session
        ON voice_transcripts (session_id, generation)",
    "CREATE TABLE IF NOT EXISTS voice_usage (
        id BIGSERIAL PRIMARY KEY,
        tenant TEXT NOT NULL,
        session_id TEXT NOT NULL,
        generation BIGINT NOT NULL,
        provider TEXT NOT NULL,
        model TEXT NOT NULL,
        input_tokens BIGINT NOT NULL DEFAULT 0,
        output_tokens BIGINT NOT NULL DEFAULT 0,
        audio_ms BIGINT NOT NULL DEFAULT 0,
        tts_chars BIGINT NOT NULL DEFAULT 0,
        tool_calls BIGINT NOT NULL DEFAULT 0,
        session_ms BIGINT NOT NULL DEFAULT 0,
        cents BIGINT NOT NULL DEFAULT 0,
        ts_ms BIGINT NOT NULL,
        UNIQUE (tenant, session_id, generation, provider, model)
    )",
    "CREATE INDEX IF NOT EXISTS voice_usage_session
        ON voice_usage (tenant, session_id)",
    "CREATE TABLE IF NOT EXISTS voice_tool_calls (
        session_id TEXT NOT NULL,
        call_id TEXT NOT NULL,
        name TEXT NOT NULL,
        status TEXT NOT NULL,
        output_json JSONB,
        created_at_ms BIGINT NOT NULL,
        PRIMARY KEY (session_id, call_id)
    )",
];

fn i64_of(value: u64) -> i64 {
    value.min(i64::MAX as u64) as i64
}

#[async_trait]
impl VoiceStore for PostgresVoiceStore {
    fn backend(&self) -> &'static str {
        "postgres"
    }

    async fn migrate(&self) -> Result<(), StoreError> {
        self.ready().await
    }

    async fn create_session(&self, session: &StoredSession) -> Result<(), StoreError> {
        self.ready().await?;
        let spec_json = serde_json::to_value(&session.spec)
            .map_err(|error| StoreError::Operation(error.to_string()))?;
        sqlx::query(
            "INSERT INTO voice_sessions (
                session_id, principal, tenant, provider, model, context_id, request_id,
                status, transport, spec_json, created_at_ms, started_at_ms, ended_at_ms,
                ended_reason
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
            ON CONFLICT (session_id) DO UPDATE SET
                provider = EXCLUDED.provider,
                model = EXCLUDED.model,
                context_id = EXCLUDED.context_id,
                request_id = EXCLUDED.request_id,
                status = EXCLUDED.status,
                transport = EXCLUDED.transport,
                spec_json = EXCLUDED.spec_json",
        )
        .bind(&session.session_id)
        .bind(&session.principal)
        .bind(&session.tenant)
        .bind(session.provider.as_str())
        .bind(&session.model)
        .bind(session.context_id.as_deref())
        .bind(&session.request_id)
        .bind(session.status.as_str())
        .bind(session.transport.as_deref())
        .bind(spec_json)
        .bind(i64_of(session.created_at_ms))
        .bind(session.started_at_ms.map(i64_of))
        .bind(session.ended_at_ms.map(i64_of))
        .bind(session.ended_reason.as_deref())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn set_transport(
        &self,
        session_id: &str,
        transport: &str,
        provider: crate::protocol::ProviderKind,
        model: &str,
    ) -> Result<(), StoreError> {
        self.ready().await?;
        sqlx::query(
            "UPDATE voice_sessions SET transport = $1, provider = $2, model = $3
             WHERE session_id = $4",
        )
        .bind(transport)
        .bind(provider.as_str())
        .bind(model)
        .bind(session_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn mark_live(
        &self,
        session_id: &str,
        provider: crate::protocol::ProviderKind,
        model: &str,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        self.ready().await?;
        sqlx::query(
            "UPDATE voice_sessions
             SET status = 'live', provider = $1, model = $2,
                 started_at_ms = COALESCE(started_at_ms, $3),
                 ended_at_ms = NULL, ended_reason = NULL
             WHERE session_id = $4",
        )
        .bind(provider.as_str())
        .bind(model)
        .bind(i64_of(now_ms))
        .bind(session_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn finish_session(
        &self,
        session_id: &str,
        status: SessionStatus,
        reason: &str,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        self.ready().await?;
        sqlx::query(
            "UPDATE voice_sessions
             SET status = $1, ended_at_ms = $2, ended_reason = $3
             WHERE session_id = $4",
        )
        .bind(status.as_str())
        .bind(i64_of(now_ms))
        .bind(reason)
        .bind(session_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_session(&self, session_id: &str) -> Result<Option<StoredSession>, StoreError> {
        self.ready().await?;
        let row = sqlx::query(
            "SELECT session_id, principal, tenant, provider, model, context_id, request_id,
                    status, transport, spec_json, created_at_ms, started_at_ms, ended_at_ms,
                    ended_reason
             FROM voice_sessions WHERE session_id = $1",
        )
        .bind(session_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(row_to_session).transpose()
    }

    async fn active_sessions(&self, tenant: &str) -> Result<u64, StoreError> {
        self.ready().await?;
        let row = sqlx::query(
            "SELECT COUNT(*) AS total FROM voice_sessions
             WHERE tenant = $1 AND status IN ('created', 'live', 'draining')",
        )
        .bind(tenant)
        .fetch_one(&self.pool)
        .await?;
        Ok(row.try_get::<i64, _>("total")?.max(0) as u64)
    }

    async fn expire_stale(
        &self,
        now_ms: u64,
        live_ttl_ms: u64,
        drain_ttl_ms: u64,
    ) -> Result<u64, StoreError> {
        self.ready().await?;
        let result = sqlx::query(
            "UPDATE voice_sessions
             SET status = 'ended',
                 ended_reason = CASE
                     WHEN status = 'draining' THEN 'resume_expired'
                     ELSE 'session_timeout'
                 END
             WHERE (status = 'draining' AND ended_at_ms IS NOT NULL
                    AND ended_at_ms + $1 < $2)
                OR (status = 'live' AND started_at_ms IS NOT NULL
                    AND started_at_ms + $3 < $4)",
        )
        .bind(i64_of(drain_ttl_ms))
        .bind(i64_of(now_ms))
        .bind(i64_of(live_ttl_ms))
        .bind(i64_of(now_ms))
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    async fn put_ticket(&self, ticket: &StoredTicket) -> Result<(), StoreError> {
        self.ready().await?;
        sqlx::query(
            "INSERT INTO voice_tickets (jti, session_id, tenant, principal, expires_at_ms)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (jti) DO NOTHING",
        )
        .bind(&ticket.jti)
        .bind(&ticket.session_id)
        .bind(&ticket.tenant)
        .bind(&ticket.principal)
        .bind(i64_of(ticket.expires_at_ms))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn consume_ticket(&self, jti: &str, now_ms: u64) -> Result<TicketOutcome, StoreError> {
        self.ready().await?;
        let updated = sqlx::query(
            "UPDATE voice_tickets SET consumed_at_ms = $1
             WHERE jti = $2 AND consumed_at_ms IS NULL AND expires_at_ms > $3",
        )
        .bind(i64_of(now_ms))
        .bind(jti)
        .bind(i64_of(now_ms))
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 1 {
            return Ok(TicketOutcome::Accepted);
        }
        let row =
            sqlx::query("SELECT consumed_at_ms, expires_at_ms FROM voice_tickets WHERE jti = $1")
                .bind(jti)
                .fetch_optional(&self.pool)
                .await?;
        let Some(row) = row else {
            return Ok(TicketOutcome::Unknown);
        };
        if row.try_get::<Option<i64>, _>("consumed_at_ms")?.is_some() {
            return Ok(TicketOutcome::Replayed);
        }
        let expires_at: i64 = row.try_get("expires_at_ms")?;
        if expires_at <= i64_of(now_ms) {
            Ok(TicketOutcome::Expired)
        } else {
            Ok(TicketOutcome::Unknown)
        }
    }

    async fn append_transcript(&self, row: &TranscriptRow) -> Result<(), StoreError> {
        self.ready().await?;
        sqlx::query(
            "INSERT INTO voice_transcripts
                (session_id, generation, role, text, final, response_id, ts_ms)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(&row.session_id)
        .bind(i64_of(row.generation))
        .bind(role_text(row.role))
        .bind(&row.text)
        .bind(row.final_chunk)
        .bind(row.response_id.as_deref())
        .bind(i64_of(row.ts_ms))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn begin_tool_call(&self, call: &StoredToolCall) -> Result<bool, StoreError> {
        self.ready().await?;
        let result = sqlx::query(
            "INSERT INTO voice_tool_calls
                (session_id, call_id, name, status, output_json, created_at_ms)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (session_id, call_id) DO NOTHING",
        )
        .bind(&call.session_id)
        .bind(&call.call_id)
        .bind(&call.name)
        .bind(&call.status)
        .bind(call.output.clone())
        .bind(i64_of(call.created_at_ms))
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn get_tool_call(
        &self,
        session_id: &str,
        call_id: &str,
    ) -> Result<Option<StoredToolCall>, StoreError> {
        self.ready().await?;
        let row = sqlx::query(
            "SELECT session_id, call_id, name, status, output_json, created_at_ms
             FROM voice_tool_calls WHERE session_id = $1 AND call_id = $2",
        )
        .bind(session_id)
        .bind(call_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            let output_json: Option<serde_json::Value> = row.try_get("output_json")?;
            Ok(StoredToolCall {
                session_id: row.try_get("session_id")?,
                call_id: row.try_get("call_id")?,
                name: row.try_get("name")?,
                status: row.try_get("status")?,
                output: output_json,
                created_at_ms: row.try_get::<i64, _>("created_at_ms")?.max(0) as u64,
            })
        })
        .transpose()
    }

    async fn complete_tool_call(
        &self,
        session_id: &str,
        call_id: &str,
        status: &str,
        output: &serde_json::Value,
    ) -> Result<(), StoreError> {
        self.ready().await?;
        sqlx::query(
            "UPDATE voice_tool_calls SET status = $1, output_json = $2
             WHERE session_id = $3 AND call_id = $4",
        )
        .bind(status)
        .bind(output)
        .bind(session_id)
        .bind(call_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn record_usage(&self, event: &UsageEvent) -> Result<(), StoreError> {
        self.ready().await?;
        sqlx::query(
            "INSERT INTO voice_usage
                (tenant, session_id, generation, provider, model, input_tokens, output_tokens,
                 audio_ms, tts_chars, tool_calls, session_ms, cents, ts_ms)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
             ON CONFLICT (tenant, session_id, generation, provider, model) DO UPDATE SET
                input_tokens = voice_usage.input_tokens + EXCLUDED.input_tokens,
                output_tokens = voice_usage.output_tokens + EXCLUDED.output_tokens,
                audio_ms = voice_usage.audio_ms + EXCLUDED.audio_ms,
                tts_chars = voice_usage.tts_chars + EXCLUDED.tts_chars,
                tool_calls = voice_usage.tool_calls + EXCLUDED.tool_calls,
                session_ms = voice_usage.session_ms + EXCLUDED.session_ms,
                cents = voice_usage.cents + EXCLUDED.cents,
                ts_ms = EXCLUDED.ts_ms",
        )
        .bind(&event.tenant)
        .bind(&event.session_id)
        .bind(i64_of(event.generation))
        .bind(event.provider.as_str())
        .bind(&event.model)
        .bind(i64_of(event.input_tokens))
        .bind(i64_of(event.output_tokens))
        .bind(i64_of(event.audio_ms))
        .bind(i64_of(event.tts_chars))
        .bind(i64_of(event.tool_calls))
        .bind(i64_of(event.session_ms))
        .bind(i64_of(event.cents))
        .bind(i64_of(event.ts_ms))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn usage_totals(
        &self,
        tenant: &str,
        session_id: &str,
    ) -> Result<UsageTotals, StoreError> {
        self.ready().await?;
        let row = sqlx::query(
            "SELECT
                COALESCE(SUM(input_tokens), 0) AS input_tokens,
                COALESCE(SUM(output_tokens), 0) AS output_tokens,
                COALESCE(SUM(audio_ms), 0) AS audio_ms,
                COALESCE(SUM(tts_chars), 0) AS tts_chars,
                COALESCE(SUM(tool_calls), 0) AS tool_calls,
                COALESCE(SUM(session_ms), 0) AS session_ms,
                COALESCE(SUM(cents), 0) AS cents,
                COUNT(*) AS events
             FROM voice_usage WHERE tenant = $1 AND session_id = $2",
        )
        .bind(tenant)
        .bind(session_id)
        .fetch_one(&self.pool)
        .await?;
        Ok(UsageTotals {
            input_tokens: row.try_get::<i64, _>("input_tokens")?.max(0) as u64,
            output_tokens: row.try_get::<i64, _>("output_tokens")?.max(0) as u64,
            audio_ms: row.try_get::<i64, _>("audio_ms")?.max(0) as u64,
            tts_chars: row.try_get::<i64, _>("tts_chars")?.max(0) as u64,
            tool_calls: row.try_get::<i64, _>("tool_calls")?.max(0) as u64,
            session_ms: row.try_get::<i64, _>("session_ms")?.max(0) as u64,
            cents: row.try_get::<i64, _>("cents")?.max(0) as u64,
            events: row.try_get::<i64, _>("events")?.max(0) as u64,
        })
    }
}

fn row_to_session(row: sqlx::postgres::PgRow) -> Result<StoredSession, StoreError> {
    let provider: String = row.try_get("provider")?;
    let spec_json: serde_json::Value = row.try_get("spec_json")?;
    let spec = serde_json::from_value(spec_json)
        .map_err(|error| StoreError::Operation(error.to_string()))?;
    Ok(StoredSession {
        session_id: row.try_get("session_id")?,
        principal: row.try_get("principal")?,
        tenant: row.try_get("tenant")?,
        provider: provider_from_str(&provider),
        model: row.try_get("model")?,
        context_id: row.try_get("context_id")?,
        request_id: row.try_get("request_id")?,
        status: SessionStatus::parse(&row.try_get::<String, _>("status")?),
        transport: row.try_get("transport")?,
        spec,
        created_at_ms: row.try_get::<i64, _>("created_at_ms")?.max(0) as u64,
        started_at_ms: row
            .try_get::<Option<i64>, _>("started_at_ms")?
            .map(|value| value.max(0) as u64),
        ended_at_ms: row
            .try_get::<Option<i64>, _>("ended_at_ms")?
            .map(|value| value.max(0) as u64),
        ended_reason: row.try_get("ended_reason")?,
    })
}
