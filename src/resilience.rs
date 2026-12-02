use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::ResilienceConfig;
use crate::error::AppError;

#[derive(Clone, Debug, Default)]
struct Breaker {
    failures: u32,
    open_until: Option<Instant>,
    /// The circuit just moved to half-open and is waiting for its probe.
    half_open_trial: bool,
    /// A half-open probe is currently in flight; concurrent requests must not
    /// also probe.
    probe_in_flight: bool,
    last_error: Option<String>,
    opened_total: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ProviderHealthSnapshot {
    pub provider: String,
    pub state: &'static str,
    pub failures: u32,
    pub opened_total: u64,
    pub last_error: Option<String>,
}

#[derive(Debug)]
pub struct ProviderHealth {
    config: ResilienceConfig,
    breakers: Mutex<HashMap<String, Breaker>>,
}

impl ProviderHealth {
    pub fn new(config: ResilienceConfig) -> Self {
        Self {
            config,
            breakers: Mutex::new(HashMap::new()),
        }
    }

    pub fn key(provider: &str, model: &str) -> String {
        format!("{provider}/{model}")
    }

    /// Returns true when a new attempt may be made. Closed circuits allow
    /// everything; an open circuit allows a single half-open probe.
    pub fn allow(&self, key: &str) -> bool {
        let Ok(mut breakers) = self.breakers.lock() else {
            return false;
        };
        let breaker = breakers.entry(key.to_owned()).or_default();
        match breaker.open_until {
            None => !breaker.probe_in_flight,
            Some(until) if Instant::now() >= until => {
                breaker.open_until = None;
                breaker.half_open_trial = true;
                true
            }
            Some(_) => false,
        }
    }

    /// Mark that a half-open probe is in flight. Returns false if another
    /// probe is already running.
    pub fn begin_probe(&self, key: &str) -> bool {
        let Ok(mut breakers) = self.breakers.lock() else {
            return false;
        };
        let breaker = breakers.entry(key.to_owned()).or_default();
        if breaker.half_open_trial {
            breaker.half_open_trial = false;
            breaker.probe_in_flight = true;
            return true;
        }
        if breaker.open_until.is_none() && !breaker.probe_in_flight {
            return true;
        }
        false
    }

    pub fn record_success(&self, key: &str) {
        if let Ok(mut breakers) = self.breakers.lock() {
            breakers.insert(key.to_owned(), Breaker::default());
        }
    }

    pub fn record_failure(&self, key: &str, message: &str) {
        if let Ok(mut breakers) = self.breakers.lock() {
            let breaker = breakers.entry(key.to_owned()).or_default();
            breaker.failures = breaker.failures.saturating_add(1);
            breaker.last_error = Some(message.chars().take(240).collect());
            if breaker.failures >= self.config.circuit_failure_threshold {
                breaker.open_until = Some(Instant::now() + self.config.circuit_open_for);
                breaker.opened_total = breaker.opened_total.saturating_add(1);
                breaker.failures = 0;
                breaker.probe_in_flight = false;
                breaker.half_open_trial = false;
            }
        }
    }

    pub fn snapshot(&self) -> Vec<ProviderHealthSnapshot> {
        let Ok(breakers) = self.breakers.lock() else {
            return Vec::new();
        };
        let mut snapshots: Vec<ProviderHealthSnapshot> = breakers
            .iter()
            .map(|(provider, breaker)| ProviderHealthSnapshot {
                provider: provider.clone(),
                state: match breaker.open_until {
                    Some(until) if Instant::now() < until => "open",
                    Some(_) => "half_open",
                    None => "closed",
                },
                failures: breaker.failures,
                opened_total: breaker.opened_total,
                last_error: breaker.last_error.clone(),
            })
            .collect();
        snapshots.sort_by(|left, right| left.provider.cmp(&right.provider));
        snapshots
    }

    /// Readiness fails only when every observed provider path is open. A single
    /// degraded provider should not remove the whole service from rotation.
    pub fn ready(&self) -> bool {
        let snapshot = self.snapshot();
        if snapshot.is_empty() {
            return true;
        }
        snapshot.iter().any(|entry| entry.state != "open")
    }
}

#[derive(Debug)]
pub struct ProviderLimits {
    max: usize,
    limiters: Mutex<HashMap<String, Arc<Semaphore>>>,
}

impl ProviderLimits {
    pub fn new(max: usize) -> Self {
        Self {
            max: max.max(1),
            limiters: Mutex::new(HashMap::new()),
        }
    }

    pub fn try_acquire(&self, key: &str) -> Result<OwnedSemaphorePermit, AppError> {
        let mut limiters = self
            .limiters
            .lock()
            .map_err(|_| AppError::Unavailable("provider limiter lock is poisoned".to_owned()))?;
        let semaphore = limiters
            .entry(key.to_owned())
            .or_insert_with(|| Arc::new(Semaphore::new(self.max)))
            .clone();
        semaphore
            .try_acquire_owned()
            .map_err(|_| AppError::SessionLimit)
    }

    pub fn available(&self, key: &str) -> usize {
        self.limiters
            .lock()
            .ok()
            .and_then(|limiters| {
                limiters
                    .get(key)
                    .map(|semaphore| semaphore.available_permits())
            })
            .unwrap_or(self.max)
    }
}

/// A lightweight warmup/eviction tracker for lazily loaded local models.
#[derive(Debug, Default)]
pub struct ModelLifecycle {
    last_used: Mutex<HashMap<String, Instant>>,
}

impl ModelLifecycle {
    pub fn touch(&self, key: &str) {
        if let Ok(mut last_used) = self.last_used.lock() {
            last_used.insert(key.to_owned(), Instant::now());
        }
    }

    pub fn idle(&self, key: &str) -> Option<Duration> {
        self.last_used
            .lock()
            .ok()
            .and_then(|last_used| last_used.get(key).map(Instant::elapsed))
    }

    pub fn evict_idle(&self, max_idle: Duration) -> Vec<String> {
        let mut evicted = Vec::new();
        if let Ok(mut last_used) = self.last_used.lock() {
            last_used.retain(|key, instant| {
                if instant.elapsed() >= max_idle {
                    evicted.push(key.clone());
                    false
                } else {
                    true
                }
            });
        }
        evicted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn health() -> ProviderHealth {
        ProviderHealth::new(ResilienceConfig {
            circuit_failure_threshold: 2,
            circuit_open_for: Duration::from_millis(20),
            ..ResilienceConfig::default()
        })
    }

    #[test]
    fn circuit_opens_after_threshold_and_probes() {
        let health = health();
        let key = "openai/gpt-realtime";
        assert!(health.allow(key));
        health.record_failure(key, "boom");
        assert!(health.allow(key));
        health.record_failure(key, "boom");
        assert!(!health.allow(key));
        std::thread::sleep(Duration::from_millis(25));
        assert!(health.allow(key));
    }

    #[test]
    fn only_one_half_open_probe_is_admitted() {
        let health = health();
        let key = "openai/gpt-realtime";
        health.record_failure(key, "boom");
        health.record_failure(key, "boom");
        std::thread::sleep(Duration::from_millis(25));
        assert!(health.allow(key));
        assert!(health.begin_probe(key));
        // While the probe is in flight the circuit admits nothing else.
        assert!(!health.allow(key));
        assert!(!health.begin_probe(key));
        health.record_success(key);
        assert!(health.allow(key));
        assert!(health.begin_probe(key));
    }

    #[test]
    fn readiness_survives_a_single_open_provider() {
        let health = health();
        health.record_failure("a/x", "boom");
        health.record_failure("a/x", "boom");
        health.record_failure("b/y", "boom");
        assert!(health.ready());
        health.record_failure("b/y", "boom");
        assert!(!health.ready());
    }

    #[test]
    fn provider_limits_are_per_key() {
        let limits = ProviderLimits::new(1);
        let first = limits.try_acquire("a").unwrap();
        assert!(limits.try_acquire("a").is_err());
        assert!(limits.try_acquire("b").is_ok());
        drop(first);
    }
}
