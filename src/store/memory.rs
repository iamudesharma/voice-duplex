use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;

use super::{
    SessionStatus, StoreError, StoredSession, StoredTicket, StoredToolCall, TicketOutcome,
    TranscriptRow, UsageEvent, UsageTotals, VoiceStore,
};

#[derive(Default)]
struct State {
    sessions: HashMap<String, StoredSession>,
    tickets: HashMap<String, (StoredTicket, Option<u64>)>,
    transcripts: Vec<TranscriptRow>,
    usage: Vec<UsageEvent>,
    tool_calls: HashMap<(String, String), StoredToolCall>,
}

/// Process-local store used when no database is configured. It has the same
/// semantics as the SQL backends, which keeps contract tests honest.
#[derive(Default)]
pub struct MemoryVoiceStore {
    state: Mutex<State>,
}

impl MemoryVoiceStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, State>, StoreError> {
        self.state
            .lock()
            .map_err(|_| StoreError::Unavailable("voice store lock is poisoned".to_owned()))
    }
}

#[async_trait]
impl VoiceStore for MemoryVoiceStore {
    fn backend(&self) -> &'static str {
        "memory"
    }

    async fn migrate(&self) -> Result<(), StoreError> {
        Ok(())
    }

    async fn create_session(&self, session: &StoredSession) -> Result<(), StoreError> {
        let mut state = self.lock()?;
        state
            .sessions
            .insert(session.session_id.clone(), session.clone());
        Ok(())
    }

    async fn set_transport(
        &self,
        session_id: &str,
        transport: &str,
        provider: crate::protocol::ProviderKind,
        model: &str,
    ) -> Result<(), StoreError> {
        let mut state = self.lock()?;
        if let Some(session) = state.sessions.get_mut(session_id) {
            session.transport = Some(transport.to_owned());
            session.provider = provider;
            session.model = model.to_owned();
        }
        Ok(())
    }

    async fn mark_live(
        &self,
        session_id: &str,
        provider: crate::protocol::ProviderKind,
        model: &str,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        let mut state = self.lock()?;
        if let Some(session) = state.sessions.get_mut(session_id) {
            session.status = SessionStatus::Live;
            session.provider = provider;
            session.model = model.to_owned();
            session.started_at_ms.get_or_insert(now_ms);
            session.ended_at_ms = None;
            session.ended_reason = None;
        }
        Ok(())
    }

    async fn finish_session(
        &self,
        session_id: &str,
        status: SessionStatus,
        reason: &str,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        let mut state = self.lock()?;
        if let Some(session) = state.sessions.get_mut(session_id) {
            session.status = status;
            session.ended_at_ms = Some(now_ms);
            session.ended_reason = Some(reason.to_owned());
        }
        Ok(())
    }

    async fn get_session(&self, session_id: &str) -> Result<Option<StoredSession>, StoreError> {
        Ok(self.lock()?.sessions.get(session_id).cloned())
    }

    async fn active_sessions(&self, tenant: &str) -> Result<u64, StoreError> {
        let state = self.lock()?;
        Ok(state
            .sessions
            .values()
            .filter(|session| session.tenant == tenant && session.status.is_active())
            .count() as u64)
    }

    async fn expire_stale(
        &self,
        now_ms: u64,
        live_ttl_ms: u64,
        drain_ttl_ms: u64,
    ) -> Result<u64, StoreError> {
        let mut state = self.lock()?;
        let mut expired = 0;
        for session in state.sessions.values_mut() {
            let drain_stale = session.status == SessionStatus::Draining
                && session
                    .ended_at_ms
                    .map(|ended| ended.saturating_add(drain_ttl_ms) < now_ms)
                    .unwrap_or(false);
            let live_stale = session.status == SessionStatus::Live
                && session
                    .started_at_ms
                    .map(|started| started.saturating_add(live_ttl_ms) < now_ms)
                    .unwrap_or(false);
            if drain_stale {
                session.status = SessionStatus::Ended;
                session.ended_reason = Some("resume_expired".to_owned());
                expired += 1;
            } else if live_stale {
                session.status = SessionStatus::Ended;
                session.ended_reason = Some("session_timeout".to_owned());
                expired += 1;
            }
        }
        Ok(expired)
    }

    async fn put_ticket(&self, ticket: &StoredTicket) -> Result<(), StoreError> {
        self.lock()?
            .tickets
            .insert(ticket.jti.clone(), (ticket.clone(), None));
        Ok(())
    }

    async fn consume_ticket(&self, jti: &str, now_ms: u64) -> Result<TicketOutcome, StoreError> {
        let mut state = self.lock()?;
        let Some((ticket, consumed)) = state.tickets.get_mut(jti) else {
            return Ok(TicketOutcome::Unknown);
        };
        if consumed.is_some() {
            return Ok(TicketOutcome::Replayed);
        }
        if ticket.expires_at_ms <= now_ms {
            return Ok(TicketOutcome::Expired);
        }
        *consumed = Some(now_ms);
        Ok(TicketOutcome::Accepted)
    }

    async fn append_transcript(&self, row: &TranscriptRow) -> Result<(), StoreError> {
        self.lock()?.transcripts.push(row.clone());
        Ok(())
    }

    async fn begin_tool_call(&self, call: &StoredToolCall) -> Result<bool, StoreError> {
        let mut state = self.lock()?;
        let key = (call.session_id.clone(), call.call_id.clone());
        if state.tool_calls.contains_key(&key) {
            return Ok(false);
        }
        state.tool_calls.insert(key, call.clone());
        Ok(true)
    }

    async fn get_tool_call(
        &self,
        session_id: &str,
        call_id: &str,
    ) -> Result<Option<StoredToolCall>, StoreError> {
        Ok(self
            .lock()?
            .tool_calls
            .get(&(session_id.to_owned(), call_id.to_owned()))
            .cloned())
    }

    async fn complete_tool_call(
        &self,
        session_id: &str,
        call_id: &str,
        status: &str,
        output: &serde_json::Value,
    ) -> Result<(), StoreError> {
        let mut state = self.lock()?;
        if let Some(call) = state
            .tool_calls
            .get_mut(&(session_id.to_owned(), call_id.to_owned()))
        {
            call.status = status.to_owned();
            call.output = Some(output.clone());
        }
        Ok(())
    }

    async fn record_usage(&self, event: &UsageEvent) -> Result<(), StoreError> {
        let mut state = self.lock()?;
        if let Some(existing) = state.usage.iter_mut().find(|candidate| {
            candidate.tenant == event.tenant
                && candidate.session_id == event.session_id
                && candidate.generation == event.generation
                && candidate.provider == event.provider
                && candidate.model == event.model
        }) {
            existing.input_tokens += event.input_tokens;
            existing.output_tokens += event.output_tokens;
            existing.audio_ms += event.audio_ms;
            existing.tts_chars += event.tts_chars;
            existing.tool_calls += event.tool_calls;
            existing.session_ms += event.session_ms;
            existing.cents += event.cents;
            existing.ts_ms = event.ts_ms;
        } else {
            state.usage.push(event.clone());
        }
        Ok(())
    }

    async fn usage_totals(
        &self,
        tenant: &str,
        session_id: &str,
    ) -> Result<UsageTotals, StoreError> {
        let state = self.lock()?;
        let mut totals = UsageTotals::default();
        for event in state
            .usage
            .iter()
            .filter(|event| event.tenant == tenant && event.session_id == session_id)
        {
            totals.input_tokens += event.input_tokens;
            totals.output_tokens += event.output_tokens;
            totals.audio_ms += event.audio_ms;
            totals.tts_chars += event.tts_chars;
            totals.tool_calls += event.tool_calls;
            totals.session_ms += event.session_ms;
            totals.cents += event.cents;
            totals.events += 1;
        }
        Ok(totals)
    }
}
