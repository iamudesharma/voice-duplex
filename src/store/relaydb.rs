use super::*;
use relay_client::{Client, Command, Message};
use relay_core::{Document, Mutation, VersionedDocument};
use secrecy::{ExposeSecret, SecretString};
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::sync::OnceCell;

const SESSIONS: &str = "duplex_sessions";
const TICKETS: &str = "duplex_tickets";
const TOOLS: &str = "duplex_tools";
const USAGE: &str = "duplex_usage";
const TRANSCRIPTS: &str = "duplex_transcripts";

#[derive(Serialize, Deserialize)]
struct TicketState {
    ticket: StoredTicket,
    used: bool,
}

#[derive(Clone)]
pub struct RelayDBVoiceStore {
    addr: SocketAddr,
    token: SecretString,
    tenant: String,
    project: String,
    identity_verified: Arc<OnceCell<()>>,
}

fn error(msg: impl ToString) -> StoreError {
    StoreError::Operation(msg.to_string())
}

fn key(parts: &[&str]) -> String {
    let mut digest = Sha256::new();
    for part in parts {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part.as_bytes());
    }
    format!("{:x}", digest.finalize())
}

impl RelayDBVoiceStore {
    pub fn from_env(addr: &str) -> Result<Self, StoreError> {
        let required = |name| {
            std::env::var(name)
                .ok()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| error(format!("missing {name}")))
        };
        let addr: SocketAddr = addr
            .parse()
            .map_err(|_| error("invalid RelayDB socket address"))?;
        if !addr.ip().is_loopback() {
            return Err(error("RelayDB requires loopback"));
        }
        Ok(Self {
            addr,
            token: required("VOICE_DUPLEX_RELAYDB_TOKEN")?.into(),
            tenant: required("VOICE_DUPLEX_RELAYDB_TENANT")?,
            project: std::env::var("VOICE_DUPLEX_RELAYDB_PARTITION")
                .unwrap_or_else(|_| "default".into()),
            identity_verified: Arc::new(OnceCell::new()),
        })
    }

    fn authorize(&self, tenant: &str) -> Result<(), StoreError> {
        if tenant == self.tenant {
            Ok(())
        } else {
            Err(error("tenant outside configured partition"))
        }
    }
    async fn verify_identity(&self) -> Result<(), StoreError> {
        self.identity_verified
            .get_or_try_init(|| async {
                #[derive(Deserialize)]
                struct Scope {
                    tenant: String,
                    project: String,
                }

                let client = reqwest::Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(Duration::from_secs(3))
                    .build()
                    .map_err(error)?;
                let response = client
                    .get(format!("http://{}/v1/agent/capabilities", self.addr))
                    .bearer_auth(self.token.expose_secret())
                    .send()
                    .await
                    .map_err(error)?;
                if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    tracing::warn!(
                        stage = "scope_discovery",
                        refusal = "relaydb_tenant_admission",
                        "RelayDB refused a Voice Duplex request before execution"
                    );
                    return Err(StoreError::RateLimited {
                        retry_after_ms: None,
                    });
                }
                let mut response = response.error_for_status().map_err(error)?;
                let mut body = Vec::new();
                while let Some(chunk) = response.chunk().await.map_err(error)? {
                    if body.len() + chunk.len() > 128 * 1024 {
                        return Err(error("RelayDB capabilities exceed the scope check budget"));
                    }
                    body.extend_from_slice(&chunk);
                }
                let scope: Scope = serde_json::from_slice(&body).map_err(error)?;
                if scope.tenant != self.tenant || scope.project != self.project {
                    return Err(error(
                        "RelayDB credential does not match the configured tenant and partition",
                    ));
                }
                Ok(())
            })
            .await?;
        Ok(())
    }

    async fn request(&self, cmd: Command) -> Result<Value, StoreError> {
        let retry = serde_json::to_value(&cmd).map_err(error)?;
        let operation = retry.get("op").and_then(Value::as_str).unwrap_or("unknown");
        match self.request_once(cmd).await {
            Err(StoreError::RateLimited { retry_after_ms }) => {
                let retry_ms = retry_after_ms.unwrap_or(1_000).clamp(1, 1_000);
                tracing::warn!(
                    operation,
                    retry_ms,
                    refusal = "relaydb_tenant_admission",
                    "RelayDB rate limit reached before execution"
                );
                tokio::time::sleep(Duration::from_millis(retry_ms)).await;
                let original = serde_json::from_value(retry).map_err(error)?;
                self.request_once(original).await
            }
            result => result,
        }
    }

    async fn request_once(&self, cmd: Command) -> Result<Value, StoreError> {
        self.verify_identity().await?;
        let mut client = Client::connect(self.addr, self.token.expose_secret())
            .await
            .map_err(error)?;
        let id = uuid::Uuid::new_v4().to_string();
        client.send(&id, cmd).await.map_err(error)?;
        match tokio::time::timeout(Duration::from_secs(5), client.recv())
            .await
            .map_err(error)?
            .map_err(error)?
        {
            Message::Response {
                request_id, result, ..
            } if request_id.as_deref() == Some(id.as_str()) => Ok(result),
            Message::Error {
                request_id,
                error: response,
                ..
            } if request_id.as_deref() == Some(id.as_str()) => {
                if response.code == "RATE_LIMITED" {
                    Err(StoreError::RateLimited {
                        retry_after_ms: response.retry_after_ms,
                    })
                } else {
                    Err(error(response.code))
                }
            }
            _ => Err(error("unexpected RelayDB response")),
        }
    }

    async fn read(&self, c: &str, id: &str) -> Result<Option<VersionedDocument>, StoreError> {
        serde_json::from_value(
            self.request(Command::Get {
                collection: c.into(),
                id: id.into(),
            })
            .await?,
        )
        .map_err(error)
    }
    async fn load<T: DeserializeOwned>(&self, c: &str, id: &str) -> Result<Option<T>, StoreError> {
        self.read(c, id)
            .await?
            .map(|row| serde_json::from_value(row.document.body).map_err(error))
            .transpose()
    }
    async fn write<T: Serialize>(
        &self,
        c: &str,
        id: &str,
        body: &T,
        version: Option<i64>,
    ) -> Result<bool, StoreError> {
        let document = Document {
            id: id.into(),
            body: serde_json::to_value(body).map_err(error)?,
        };
        let collection = c.to_owned();
        let op = match version {
            Some(expected_version) => Mutation::CompareAndSwap {
                collection,
                document,
                expected_version,
            },
            None => Mutation::Insert {
                collection,
                document,
            },
        };
        match self
            .request(Command::Transact {
                mutations: vec![op],
                priority: Default::default(),
                idempotency_key: None,
            })
            .await
        {
            Ok(_) => Ok(true),
            Err(StoreError::Operation(code))
                if code == "CONFLICT" || code == "VERSION_CONFLICT" =>
            {
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }
    async fn change<T: Serialize + DeserializeOwned>(
        &self,
        c: &str,
        id: &str,
        mut update: impl FnMut(Option<T>) -> Result<Option<T>, StoreError> + Send,
    ) -> Result<bool, StoreError> {
        for _ in 0..16 {
            let row = self.read(c, id).await?;
            let version = row.as_ref().map(|r| r.version);
            let prior = row
                .map(|r| serde_json::from_value(r.document.body))
                .transpose()
                .map_err(error)?;
            let Some(next) = update(prior)? else {
                return Ok(false);
            };
            if self.write(c, id, &next, version).await? {
                return Ok(true);
            }
        }
        Err(error("RelayDB contention limit"))
    }
    async fn session_change(
        &self,
        id: &str,
        update: impl Fn(&mut StoredSession) + Send,
    ) -> Result<(), StoreError> {
        self.change(SESSIONS, id, move |s: Option<StoredSession>| {
            Ok(s.map(|mut s| {
                update(&mut s);
                s
            }))
        })
        .await?;
        Ok(())
    }
    async fn page(&self, after_id: Option<String>) -> Result<Vec<VersionedDocument>, StoreError> {
        serde_json::from_value(
            self.request(Command::List {
                collection: SESSIONS.into(),
                after_id,
                limit: 8,
            })
            .await?,
        )
        .map_err(error)
    }
}

#[async_trait]
impl VoiceStore for RelayDBVoiceStore {
    async fn playback_cursor(&self, session: &str) -> Result<Option<PlaybackCursor>, StoreError> {
        let value = self
            .request(Command::VoiceManage {
                request: relay_core::VoiceAction::SnapshotRead {
                    session_id: session.into(),
                },
            })
            .await?;
        match serde_json::from_value::<relay_core::VoiceResult>(value).map_err(error)? {
            relay_core::VoiceResult::Snapshot(snapshot) => snapshot
                .and_then(|s| s.value.get("duplex_playback").cloned())
                .map(|v| serde_json::from_value(v).map_err(error))
                .transpose(),
            _ => Err(error("unexpected playback snapshot")),
        }
    }
    async fn open_turn_stream(
        &self,
        session: &str,
        conversation: &str,
        ttl: u64,
    ) -> Result<Option<tokio::sync::mpsc::Sender<TurnTransition>>, StoreError> {
        let opened: relay_core::VoiceSession = serde_json::from_value(
            self.request(Command::VoiceOpen {
                session_id: session.into(),
                conversation_id: conversation.into(),
                ttl_seconds: ttl,
            })
            .await?,
        )
        .map_err(error)?;
        // Opening a live session can return its existing epoch. Claim a fresh epoch for
        // this media attachment so a disconnected writer cannot advance the new turn.
        let attachment = uuid::Uuid::new_v4();
        let attach = Command::VoiceAdvance {
            fence: opened.fence,
            request_id: format!("attach-{attachment}"),
        };
        let mut fence: relay_core::SessionFence =
            serde_json::from_value(self.request(attach).await?).map_err(error)?;
        let store = self.clone();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            while let Some(event) = rx.recv().await {
                let cmd = match event {
                    TurnTransition::Playback(cursor) => {
                        let cmd = Command::VoiceManage {
                            request: relay_core::VoiceAction::SnapshotPut {
                                fence: fence.clone(),
                                lease: None,
                                expected_version: None,
                                value: serde_json::json!({"duplex_playback":cursor,"attachment":attachment.to_string()}),
                            },
                        };
                        if let Err(err) = store.request(cmd).await {
                            tracing::warn!(error=%err,"playback snapshot rejected");
                            break;
                        }
                        continue;
                    }
                    TurnTransition::Interrupt(generation) => Command::VoiceInterrupt {
                        fence,
                        request_id: format!("{attachment}-interrupt-{generation}"),
                    },
                    TurnTransition::Advance(generation) => Command::VoiceAdvance {
                        fence,
                        request_id: format!("{attachment}-advance-{generation}"),
                    },
                };

                match store.request(cmd).await.and_then(|value| {
                    serde_json::from_value::<relay_core::SessionFence>(value).map_err(error)
                }) {
                    Ok(next) => fence = next,
                    Err(err) => {
                        tracing::warn!(error = %err, "RelayDB voice fence transition rejected");
                        break;
                    }
                }
            }
        });
        Ok(Some(tx))
    }

    fn backend(&self) -> &'static str {
        "relaydb"
    }

    async fn migrate(&self) -> Result<(), StoreError> {
        self.page(None).await?;
        Ok(())
    }
    async fn create_session(&self, s: &StoredSession) -> Result<(), StoreError> {
        self.authorize(&s.tenant)?;
        if !self.write(SESSIONS, &s.session_id, s, None).await? {
            return Err(error("duplicate session"));
        }
        Ok(())
    }
    async fn get_session(&self, id: &str) -> Result<Option<StoredSession>, StoreError> {
        self.load(SESSIONS, id).await
    }
    async fn set_transport(
        &self,
        id: &str,
        t: &str,
        p: ProviderKind,
        m: &str,
    ) -> Result<(), StoreError> {
        self.session_change(id, |s| {
            s.transport = Some(t.into());
            s.provider = p;
            s.model = m.into()
        })
        .await
    }
    async fn mark_live(
        &self,
        id: &str,
        p: ProviderKind,
        m: &str,
        now: u64,
    ) -> Result<(), StoreError> {
        self.session_change(id, |s| {
            s.status = SessionStatus::Live;
            s.provider = p;
            s.model = m.into();
            s.started_at_ms.get_or_insert(now);
            s.ended_at_ms = None;
            s.ended_reason = None
        })
        .await
    }
    async fn finish_session(
        &self,
        id: &str,
        status: SessionStatus,
        reason: &str,
        now: u64,
    ) -> Result<(), StoreError> {
        self.session_change(id, |s| {
            s.status = status;
            s.ended_at_ms = Some(now);
            s.ended_reason = Some(reason.into())
        })
        .await
    }
    async fn active_sessions(&self, tenant: &str) -> Result<u64, StoreError> {
        self.authorize(tenant)?;
        let mut after = None;
        let mut count = 0;
        loop {
            let page = self.page(after).await?;
            if page.is_empty() {
                return Ok(count);
            }
            after = page.last().map(|r| r.document.id.clone());
            for row in page {
                let s: StoredSession = serde_json::from_value(row.document.body).map_err(error)?;
                count += u64::from(s.tenant == tenant && s.status.is_active());
            }
        }
    }
    async fn expire_stale(&self, now: u64, live: u64, drain: u64) -> Result<u64, StoreError> {
        let mut after = None;
        let mut count = 0;
        loop {
            let page = self.page(after).await?;
            if page.is_empty() {
                return Ok(count);
            }
            after = page.last().map(|r| r.document.id.clone());
            for row in page {
                let mut s: StoredSession =
                    serde_json::from_value(row.document.body).map_err(error)?;
                let reason = match s.status {
                    SessionStatus::Draining
                        if s.ended_at_ms.is_some_and(|t| t.saturating_add(drain) < now) =>
                    {
                        "resume_expired"
                    }
                    SessionStatus::Live
                        if s.started_at_ms
                            .is_some_and(|t| t.saturating_add(live) < now) =>
                    {
                        "session_timeout"
                    }
                    _ => continue,
                };
                self.authorize(&s.tenant)?;
                s.status = SessionStatus::Ended;
                s.ended_reason = Some(reason.into());
                count += u64::from(
                    self.write(SESSIONS, &row.document.id, &s, Some(row.version))
                        .await?,
                );
            }
        }
    }
    async fn put_ticket(&self, t: &StoredTicket) -> Result<(), StoreError> {
        self.authorize(&t.tenant)?;
        if !self
            .write(
                TICKETS,
                &t.jti,
                &TicketState {
                    ticket: t.clone(),
                    used: false,
                },
                None,
            )
            .await?
        {
            return Err(error("duplicate ticket"));
        }
        Ok(())
    }
    async fn consume_ticket(&self, id: &str, now: u64) -> Result<TicketOutcome, StoreError> {
        let mut outcome = TicketOutcome::Unknown;
        self.change(TICKETS, id, |row: Option<TicketState>| {
            let Some(TicketState { ticket: t, used }) = row else {
                return Ok(None);
            };
            self.authorize(&t.tenant)?;
            outcome = if used {
                TicketOutcome::Replayed
            } else if t.expires_at_ms <= now {
                TicketOutcome::Expired
            } else {
                TicketOutcome::Accepted
            };
            Ok((outcome == TicketOutcome::Accepted).then_some(TicketState {
                ticket: t,
                used: true,
            }))
        })
        .await?;
        Ok(outcome)
    }
    async fn expire_transcripts(&self, before_ms: u64) -> Result<(), StoreError> {
        let mut after_id = None;
        loop {
            let page: Vec<VersionedDocument> = serde_json::from_value(
                self.request(Command::List {
                    collection: TRANSCRIPTS.into(),
                    after_id,
                    limit: 8,
                })
                .await?,
            )
            .map_err(error)?;
            if page.is_empty() {
                break;
            }
            after_id = page.last().map(|r| r.document.id.clone());
            let mut mutations = Vec::new();
            for item in page {
                let timestamp = item.document.body["ts_ms"]
                    .as_u64()
                    .ok_or_else(|| error("retained record lacks timestamp"))?;
                if timestamp < before_ms {
                    mutations.push(Mutation::Delete {
                        collection: TRANSCRIPTS.into(),
                        id: item.document.id,
                    });
                }
            }
            if !mutations.is_empty() {
                self.request(Command::Transact {
                    mutations,
                    priority: relay_core::WritePriority::Bulk,
                    idempotency_key: None,
                })
                .await?;
            }
        }
        Ok(())
    }
    async fn append_transcript(&self, row: &TranscriptRow) -> Result<(), StoreError> {
        if !row.final_chunk {
            return Ok(());
        }
        let encoded = serde_json::to_string(row).map_err(error)?;
        self.write(TRANSCRIPTS, &key(&[&encoded]), row, None)
            .await?;
        Ok(())
    }
    async fn begin_tool_call(&self, c: &StoredToolCall) -> Result<bool, StoreError> {
        self.write(TOOLS, &key(&[&c.session_id, &c.call_id]), c, None)
            .await
    }
    async fn get_tool_call(&self, s: &str, c: &str) -> Result<Option<StoredToolCall>, StoreError> {
        self.load(TOOLS, &key(&[s, c])).await
    }
    async fn complete_tool_call(
        &self,
        s: &str,
        c: &str,
        status: &str,
        out: &Value,
    ) -> Result<(), StoreError> {
        self.change(TOOLS, &key(&[s, c]), |prior: Option<StoredToolCall>| {
            Ok(prior.map(|mut c| {
                c.status = status.into();
                c.output = Some(out.clone());
                c
            }))
        })
        .await?;
        Ok(())
    }
    async fn record_usage(&self, e: &UsageEvent) -> Result<(), StoreError> {
        self.authorize(&e.tenant)?;
        let id = key(&[
            &e.session_id,
            &e.generation.to_string(),
            e.provider.as_str(),
            &e.model,
        ]);
        self.change(USAGE, &id, |prior: Option<UsageEvent>| {
            let mut v = prior.unwrap_or_else(|| UsageEvent {
                tenant: e.tenant.clone(),
                session_id: e.session_id.clone(),
                generation: e.generation,
                provider: e.provider,
                model: e.model.clone(),
                ..Default::default()
            });
            v.input_tokens += e.input_tokens;
            v.output_tokens += e.output_tokens;
            v.audio_ms += e.audio_ms;
            v.tts_chars += e.tts_chars;
            v.tool_calls += e.tool_calls;
            v.session_ms += e.session_ms;
            v.cents += e.cents;
            v.ts_ms = e.ts_ms;
            Ok(Some(v))
        })
        .await?;
        Ok(())
    }
    async fn usage_totals(&self, t: &str, s: &str) -> Result<UsageTotals, StoreError> {
        self.authorize(t)?;
        let mut totals = UsageTotals::default();
        let mut after = None;
        loop {
            let page: Vec<VersionedDocument> = serde_json::from_value(
                self.request(Command::List {
                    collection: USAGE.into(),
                    after_id: after,
                    limit: 8,
                })
                .await?,
            )
            .map_err(error)?;
            if page.is_empty() {
                return Ok(totals);
            }
            after = page.last().map(|r| r.document.id.clone());
            for row in page {
                let e: UsageEvent = serde_json::from_value(row.document.body).map_err(error)?;
                if e.tenant == t && e.session_id == s {
                    totals.events += 1;
                    totals.input_tokens += e.input_tokens;
                    totals.output_tokens += e.output_tokens;
                    totals.audio_ms += e.audio_ms;
                    totals.tts_chars += e.tts_chars;
                    totals.tool_calls += e.tool_calls;
                    totals.session_ms += e.session_ms;
                    totals.cents += e.cents;
                }
            }
        }
    }
}
