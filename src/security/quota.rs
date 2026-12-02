use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::config::QuotaConfig;
use crate::error::AppError;

#[derive(Clone, Debug, Default)]
struct Usage {
    hour_start: u64,
    day_start: u64,
    sessions_this_hour: u64,
    minutes_today: u64,
    cents_today: u64,
}

#[derive(Debug)]
pub struct QuotaTracker {
    config: QuotaConfig,
    usage: Mutex<HashMap<String, Usage>>,
}

impl QuotaTracker {
    pub fn new(config: QuotaConfig) -> Self {
        Self {
            config,
            usage: Mutex::new(HashMap::new()),
        }
    }

    /// Atomically checks and reserves one session for a principal/tenant pair.
    pub fn reserve_session(&self, tenant: &str, principal: &str) -> Result<(), AppError> {
        if !self.config.enforce {
            return Ok(());
        }
        let key = format!("{tenant}:{principal}");
        let now = unix_timestamp();
        let mut usage = self
            .usage
            .lock()
            .map_err(|_| AppError::Unavailable("quota tracker lock is poisoned".to_owned()))?;
        let entry = usage.entry(key).or_default();
        roll_windows(entry, now);
        if self.config.sessions_per_hour > 0
            && entry.sessions_this_hour >= self.config.sessions_per_hour
        {
            return Err(AppError::Quota("hourly session quota exceeded".to_owned()));
        }
        if self.config.session_minutes_per_day > 0
            && entry.minutes_today >= self.config.session_minutes_per_day
        {
            return Err(AppError::Quota(
                "daily session-minute quota exceeded".to_owned(),
            ));
        }
        if self.config.provider_cents_per_day > 0
            && entry.cents_today >= self.config.provider_cents_per_day
        {
            return Err(AppError::Quota(
                "daily provider spend quota exceeded".to_owned(),
            ));
        }
        entry.sessions_this_hour = entry.sessions_this_hour.saturating_add(1);
        Ok(())
    }

    /// Records completed session duration and estimated provider spend.
    pub fn record_session_end(&self, tenant: &str, principal: &str, seconds: u64) {
        if !self.config.enforce {
            return;
        }
        let key = format!("{tenant}:{principal}");
        let now = unix_timestamp();
        if let Ok(mut usage) = self.usage.lock() {
            let entry = usage.entry(key).or_default();
            roll_windows(entry, now);
            let minutes = seconds.div_ceil(60);
            entry.minutes_today = entry.minutes_today.saturating_add(minutes);
            entry.cents_today = entry
                .cents_today
                .saturating_add(minutes.saturating_mul(self.config.estimated_cents_per_minute));
        }
    }

    pub fn snapshot(&self, tenant: &str, principal: &str) -> Option<(u64, u64, u64)> {
        let usage = self.usage.lock().ok()?;
        usage.get(&format!("{tenant}:{principal}")).map(|entry| {
            (
                entry.sessions_this_hour,
                entry.minutes_today,
                entry.cents_today,
            )
        })
    }
}

fn roll_windows(entry: &mut Usage, now: u64) {
    if now.saturating_sub(entry.hour_start) >= 3_600 {
        entry.hour_start = now;
        entry.sessions_this_hour = 0;
    }
    if now.saturating_sub(entry.day_start) >= 86_400 {
        entry.day_start = now;
        entry.minutes_today = 0;
        entry.cents_today = 0;
    }
}

fn unix_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> QuotaConfig {
        QuotaConfig {
            sessions_per_hour: 2,
            session_minutes_per_day: 10,
            provider_cents_per_day: 100,
            estimated_cents_per_minute: 6,
            enforce: true,
        }
    }

    #[test]
    fn session_quota_is_enforced_per_principal() {
        let tracker = QuotaTracker::new(config());
        assert!(tracker.reserve_session("t", "a").is_ok());
        assert!(tracker.reserve_session("t", "a").is_ok());
        assert!(tracker.reserve_session("t", "a").is_err());
        assert!(tracker.reserve_session("t", "b").is_ok());
    }

    #[test]
    fn minutes_count_toward_daily_quota() {
        let tracker = QuotaTracker::new(config());
        tracker.reserve_session("t", "a").unwrap();
        tracker.record_session_end("t", "a", 600);
        assert!(tracker.reserve_session("t", "a").is_err());
    }
}
