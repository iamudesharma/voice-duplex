use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::config::AppConfig;
use crate::credentials::CredentialService;
use crate::error::AppError;
use crate::metrics::Metrics;
use crate::protocol::{ProviderKind, SessionSpec};
use crate::resilience::{ModelLifecycle, ProviderHealth, ProviderLimits};
use crate::security::{QuotaTracker, RateLimiter, TicketStore};
use crate::store::VoiceStore;
use crate::tools::ToolRegistry;
use crate::transcripts::TranscriptStore;

#[derive(Clone, Debug)]
pub struct SessionRecord {
    pub session_id: String,
    pub principal: String,
    pub tenant: String,
    pub provider: ProviderKind,
    pub model: String,
    pub context_id: Option<String>,
    pub request_id: String,
    pub started_at: Instant,
    pub started_unix_ms: u64,
    pub spec: SessionSpec,
}

#[derive(Debug, Default)]
pub struct SessionRegistry {
    sessions: Mutex<HashMap<String, SessionRecord>>,
}

impl SessionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn admit(
        &self,
        record: SessionRecord,
        max_principal: usize,
        max_tenant: usize,
    ) -> Result<(), AppError> {
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| AppError::Unavailable("session registry lock is poisoned".to_owned()))?;
        let principal_count = sessions
            .values()
            .filter(|existing| {
                existing.principal == record.principal && existing.tenant == record.tenant
            })
            .count();
        if max_principal > 0 && principal_count >= max_principal {
            return Err(AppError::SessionLimit);
        }
        let tenant_count = sessions
            .values()
            .filter(|existing| existing.tenant == record.tenant)
            .count();
        if max_tenant > 0 && tenant_count >= max_tenant {
            return Err(AppError::SessionLimit);
        }
        sessions.insert(record.session_id.clone(), record);
        Ok(())
    }

    pub fn remove(&self, session_id: &str) -> Option<SessionRecord> {
        self.sessions.lock().ok()?.remove(session_id)
    }

    pub fn get(&self, session_id: &str) -> Option<SessionRecord> {
        self.sessions.lock().ok()?.get(session_id).cloned()
    }

    pub fn count(&self) -> usize {
        self.sessions
            .lock()
            .map(|sessions| sessions.len())
            .unwrap_or(0)
    }

    pub fn snapshot(&self) -> Vec<SessionRecord> {
        self.sessions
            .lock()
            .map(|sessions| sessions.values().cloned().collect())
            .unwrap_or_default()
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ReadinessCheck {
    pub name: &'static str,
    pub ok: bool,
    pub detail: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct ReadinessReport {
    pub status: &'static str,
    pub checks: Vec<ReadinessCheck>,
}

impl ReadinessReport {
    pub fn ready(&self) -> bool {
        self.status == "ready"
    }
}

pub struct ServiceContext {
    pub config: Arc<AppConfig>,
    pub metrics: Arc<Metrics>,
    pub tickets: Arc<TicketStore>,
    pub quotas: Arc<QuotaTracker>,
    pub transcripts: Arc<TranscriptStore>,
    pub tools: Arc<ToolRegistry>,
    pub health: Arc<ProviderHealth>,
    pub provider_limits: ProviderLimits,
    pub(crate) haru: Arc<crate::model::HaruRuntime>,
    pub lifecycle: Arc<ModelLifecycle>,
    pub registry: Arc<SessionRegistry>,
    pub api_limiter: RateLimiter,
    pub ticket_limiter: RateLimiter,
    pub connection_limiter: RateLimiter,
    pub store: Arc<dyn VoiceStore>,
    pub credentials: Arc<CredentialService>,
    store_ready: AtomicBool,
    shutting_down: AtomicBool,
    started_at: Instant,
}

impl ServiceContext {
    pub fn new(config: Arc<AppConfig>, metrics: Arc<Metrics>) -> Result<Arc<Self>, AppError> {
        config.validate()?;
        let tickets = Arc::new(TicketStore::new(&config.security)?);
        let quotas = Arc::new(QuotaTracker::new(config.quotas.clone()));
        let transcripts = Arc::new(TranscriptStore::new(&config.transcripts)?);
        let tools = Arc::new(ToolRegistry::new(&config.tools)?);
        let health = Arc::new(ProviderHealth::new(config.resilience.clone()));
        let provider_limits = ProviderLimits::new(config.resilience.max_provider_concurrency);
        let api_limiter = RateLimiter::per_second(
            config.rate_limits.api_requests_per_second,
            config.rate_limits.api_burst,
        );
        let ticket_limiter = RateLimiter::per_minute(
            config.rate_limits.ticket_requests_per_minute,
            config.rate_limits.ticket_burst,
        );
        let connection_limiter = RateLimiter::per_minute(
            config.rate_limits.connections_per_minute,
            config.rate_limits.connection_burst,
        );
        let store = crate::store::from_config(&config.store)?;
        let store_ready = AtomicBool::new(store.backend() == "memory");
        let credentials = Arc::new(CredentialService::new(
            config.openai.clone(),
            config.gemini.clone(),
        )?);
        Ok(Arc::new(Self {
            config,
            metrics,
            tickets,
            quotas,
            transcripts,
            tools,
            health,
            provider_limits,
            haru: Arc::default(),
            lifecycle: Arc::new(ModelLifecycle::default()),
            registry: Arc::new(SessionRegistry::new()),
            api_limiter,
            ticket_limiter,
            connection_limiter,
            store,
            credentials,
            store_ready,
            shutting_down: AtomicBool::new(false),
            started_at: Instant::now(),
        }))
    }

    pub fn begin_shutdown(&self) {
        if !self.shutting_down.swap(true, Ordering::SeqCst) {
            self.metrics.set_draining(true);
            tracing::info!("graceful shutdown started; readiness is now draining");
        }
    }

    /// Schedules retention enforcement. Transcript cleanup is a background
    /// concern so request handling never pays for directory scans.
    pub fn spawn_maintenance(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let context = self.clone();
        tokio::spawn(async move {
            match context.store.migrate().await {
                Ok(()) => {
                    context.store_ready.store(true, Ordering::SeqCst);
                    tracing::info!(backend = context.store.backend(), "voice store ready");
                }
                Err(error) => {
                    tracing::error!(backend = context.store.backend(), %error, "voice store migration failed");
                }
            }
            let mut ticker = tokio::time::interval(Duration::from_secs(3_600));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                match context
                    .store
                    .expire_stale(
                        ServiceContext::unix_ms(),
                        context.config.limits.max_session_duration.as_millis() as u64,
                        crate::security::RESUME_WINDOW_MS,
                    )
                    .await
                {
                    Ok(0) => {}
                    Ok(expired) => {
                        tracing::info!(expired, "expired resumable sessions finalized");
                    }
                    Err(error) => {
                        tracing::error!(%error, "session expiry sweep failed");
                    }
                }
                let cutoff = ServiceContext::unix_ms().saturating_sub(
                    context
                        .config
                        .transcripts
                        .retention_days
                        .saturating_mul(86_400_000),
                );
                if let Err(error) = context.store.expire_transcripts(cutoff).await {
                    tracing::error!(%error, "durable transcript expiry failed");
                }
                if !context.transcripts.enabled() {
                    continue;
                }
                let removed = context.transcripts.cleanup_expired();
                if removed > 0 {
                    tracing::info!(removed, "expired transcripts removed");
                }
            }
        })
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    pub fn store_ready(&self) -> bool {
        self.store_ready.load(Ordering::SeqCst)
    }

    pub fn uptime_seconds(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    pub fn readiness(&self) -> ReadinessReport {
        let mut checks = Vec::new();
        checks.push(ReadinessCheck {
            name: "shutdown",
            ok: !self.is_shutting_down(),
            detail: if self.is_shutting_down() {
                "draining".to_owned()
            } else {
                "accepting".to_owned()
            },
        });
        checks.push(ReadinessCheck {
            name: "configuration",
            ok: self.config.validate().is_ok(),
            detail: "validated".to_owned(),
        });
        checks.push(ReadinessCheck {
            name: "voice_store",
            ok: self.store_ready.load(Ordering::SeqCst),
            detail: format!("backend={}", self.store.backend()),
        });
        checks.push(ReadinessCheck {
            name: "provider_health",
            ok: self.health.ready(),
            detail: format!("{} observed provider paths", self.health.snapshot().len()),
        });
        if self.config.transcripts.enabled {
            let ok = self.config.transcripts.directory.exists();
            checks.push(ReadinessCheck {
                name: "transcript_storage",
                ok,
                detail: if ok {
                    "writable directory present".to_owned()
                } else {
                    "transcript directory is missing".to_owned()
                },
            });
        }
        if !self.config.required_providers.is_empty() {
            for provider in &self.config.required_providers {
                let (ok, detail) = self.provider_available(*provider);
                checks.push(ReadinessCheck {
                    name: "required_provider",
                    ok,
                    detail: format!("{}: {detail}", provider.as_str()),
                });
            }
        } else {
            let usable = [
                ProviderKind::OpenAIRealtime,
                ProviderKind::GeminiLive,
                ProviderKind::LocalModels,
                ProviderKind::Haru,
                ProviderKind::Local,
                ProviderKind::Mock,
            ]
            .into_iter()
            .any(|provider| self.provider_available(provider).0);
            checks.push(ReadinessCheck {
                name: "provider_availability",
                ok: usable,
                detail: if usable {
                    "at least one provider is configured".to_owned()
                } else {
                    "no provider is configured".to_owned()
                },
            });
        }
        let ready = checks.iter().all(|check| check.ok);
        ReadinessReport {
            status: if ready { "ready" } else { "not_ready" },
            checks,
        }
    }

    fn provider_available(&self, provider: ProviderKind) -> (bool, String) {
        match provider {
            ProviderKind::OpenAIRealtime => (
                self.config.openai.api_key.is_some(),
                if self.config.openai.api_key.is_some() {
                    "credentials configured".to_owned()
                } else {
                    "missing credentials".to_owned()
                },
            ),
            ProviderKind::GeminiLive => (
                self.config.gemini.api_key.is_some(),
                if self.config.gemini.api_key.is_some() {
                    "credentials configured".to_owned()
                } else {
                    "missing credentials".to_owned()
                },
            ),
            ProviderKind::Haru => match &self.config.haru {
                Some(_) => (
                    true,
                    "Haru native library and weights configured".to_owned(),
                ),
                None => (false, "Haru native runtime disabled".to_owned()),
            },
            ProviderKind::LocalModels => {
                let directory = if self.config.local_models.stt_provider == "zipformer" {
                    &self.config.local_models.zipformer_model_dir
                } else {
                    &self.config.local_models.stt_model_dir
                };
                let ok = std::path::Path::new(directory).is_dir();
                (
                    ok,
                    if ok {
                        "STT model directory present".to_owned()
                    } else {
                        format!("STT model directory missing: {directory}")
                    },
                )
            }
            ProviderKind::Local => (
                !self.config.local.base_url.is_empty(),
                "sidecar URL configured".to_owned(),
            ),
            ProviderKind::Mock => (
                self.config.mock.enabled,
                if self.config.mock.enabled {
                    "mock provider enabled".to_owned()
                } else {
                    "mock provider disabled".to_owned()
                },
            ),
        }
    }

    pub fn unix_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::test_config;

    fn context() -> Arc<ServiceContext> {
        ServiceContext::new(Arc::new(test_config()), Arc::new(Metrics::default())).unwrap()
    }

    #[test]
    fn readiness_reports_configuration_and_providers() {
        let context = context();
        let report = context.readiness();
        assert!(report.ready(), "{report:?}");
        context.begin_shutdown();
        assert!(!context.readiness().ready());
    }

    #[test]
    fn session_registry_enforces_principal_limits() {
        let registry = SessionRegistry::new();
        let record = |id: &str| SessionRecord {
            session_id: id.to_owned(),
            principal: "p".to_owned(),
            tenant: "t".to_owned(),
            provider: ProviderKind::Mock,
            model: "default".to_owned(),
            context_id: None,
            request_id: "r".to_owned(),
            started_at: Instant::now(),
            started_unix_ms: 0,
            spec: SessionSpec::default(),
        };
        registry.admit(record("a"), 1, 10).unwrap();
        assert!(registry.admit(record("b"), 1, 10).is_err());
        registry.remove("a");
        assert!(registry.admit(record("b"), 1, 10).is_ok());
    }
}
