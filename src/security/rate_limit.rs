use std::sync::Mutex;
use std::time::Instant;

#[derive(Debug)]
struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

#[derive(Debug)]
pub struct RateLimiter {
    rate_per_second: f64,
    burst: f64,
    buckets: Mutex<std::collections::HashMap<String, Bucket>>,
}

impl RateLimiter {
    /// `rate_per_minute` is converted to a per-second refill rate.
    pub fn per_minute(rate_per_minute: f64, burst: u32) -> Self {
        Self {
            rate_per_second: (rate_per_minute / 60.0).max(0.000_001),
            burst: burst.max(1) as f64,
            buckets: Mutex::new(std::collections::HashMap::new()),
        }
    }

    pub fn per_second(rate_per_second: f64, burst: u32) -> Self {
        Self {
            rate_per_second: rate_per_second.max(0.000_001),
            burst: burst.max(1) as f64,
            buckets: Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// Returns true when the request is allowed. The key is typically a
    /// principal ID, tenant, or remote address.
    pub fn check(&self, key: &str) -> bool {
        let Ok(mut buckets) = self.buckets.lock() else {
            // Fail closed: a poisoned limiter must not turn into allow-all.
            return false;
        };
        let now = Instant::now();
        if buckets.len() > 10_000 {
            buckets.retain(|_, bucket| now.duration_since(bucket.last_refill).as_secs() < 600);
        }
        let bucket = buckets.entry(key.to_owned()).or_insert(Bucket {
            tokens: self.burst,
            last_refill: now,
        });
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.rate_per_second).min(self.burst);
        bucket.last_refill = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Remaining tokens for a key, useful for diagnostics and tests.
    pub fn available(&self, key: &str) -> f64 {
        let Ok(buckets) = self.buckets.lock() else {
            return 0.0;
        };
        buckets
            .get(key)
            .map(|bucket| bucket.tokens)
            .unwrap_or(self.burst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limiter_enforces_burst_and_refills() {
        let limiter = RateLimiter::per_second(1_000.0, 2);
        assert!(limiter.check("a"));
        assert!(limiter.check("a"));
        assert!(!limiter.check("a"));
        assert!(limiter.check("b"));
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(limiter.check("a"));
    }

    #[test]
    fn limiter_is_per_key() {
        let limiter = RateLimiter::per_second(0.001, 1);
        assert!(limiter.check("one"));
        assert!(!limiter.check("one"));
        assert!(limiter.check("two"));
    }
}
