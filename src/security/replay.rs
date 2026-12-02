use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::AppError;

/// Single-use ticket replay protection.
///
/// A ticket is accepted exactly once. Implementations must be safe to call
/// concurrently and must not report success for an already-consumed `jti`
/// within its lifetime.
pub trait ReplayStore: Send + Sync {
    /// Returns `true` when the ticket was claimed for the first time.
    fn claim(&self, jti: &str, exp: i64) -> Result<bool, AppError>;
    /// Best-effort removal of expired entries.
    fn cleanup(&self);
}

#[derive(Debug, Default)]
pub struct MemoryReplayStore {
    consumed: Mutex<HashMap<String, i64>>,
    calls: AtomicU64,
}

impl MemoryReplayStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ReplayStore for MemoryReplayStore {
    fn claim(&self, jti: &str, exp: i64) -> Result<bool, AppError> {
        let now = unix_timestamp();
        let mut consumed = self
            .consumed
            .lock()
            .map_err(|_| AppError::Unavailable("ticket store lock is poisoned".to_owned()))?;
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        if call % 256 == 0 || consumed.len() > 100_000 {
            consumed.retain(|_, expiry| *expiry > now);
        }
        Ok(consumed.insert(jti.to_owned(), exp).is_none())
    }

    fn cleanup(&self) {
        if let Ok(mut consumed) = self.consumed.lock() {
            let now = unix_timestamp();
            consumed.retain(|_, expiry| *expiry > now);
        }
    }
}

/// File-backed replay store using exclusive file creation. This works across
/// processes/replicas that share a volume and survives restarts. It does not
/// solve replay protection for replicas that do not share storage; the
/// deployment must route ticket consumption through a shared store or a
/// sticky ingress in that case.
#[derive(Debug)]
pub struct FileReplayStore {
    directory: PathBuf,
    calls: AtomicU64,
}

impl FileReplayStore {
    pub fn new(directory: impl Into<PathBuf>) -> Result<Self, AppError> {
        let directory = directory.into();
        fs::create_dir_all(&directory).map_err(|error| {
            AppError::Unavailable(format!(
                "cannot create ticket replay directory {}: {error}",
                directory.display()
            ))
        })?;
        Ok(Self {
            directory,
            calls: AtomicU64::new(0),
        })
    }

    fn path_for(&self, jti: &str) -> Result<PathBuf, AppError> {
        if jti.is_empty()
            || jti.len() > 128
            || !jti
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '-')
        {
            return Err(AppError::Unauthorized);
        }
        Ok(self.directory.join(jti))
    }
}

impl ReplayStore for FileReplayStore {
    fn claim(&self, jti: &str, exp: i64) -> Result<bool, AppError> {
        let path = self.path_for(jti)?;
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(mut file) => {
                let _ = writeln!(file, "{exp}");
                let call = self.calls.fetch_add(1, Ordering::Relaxed);
                if call % 1024 == 0 {
                    self.cleanup();
                }
                Ok(true)
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(error) => Err(AppError::Unavailable(format!(
                "ticket replay store is unavailable: {error}"
            ))),
        }
    }

    fn cleanup(&self) {
        let Ok(entries) = fs::read_dir(&self.directory) else {
            return;
        };
        let now = unix_timestamp();
        for entry in entries.flatten() {
            let path = entry.path();
            let expired = fs::read_to_string(&path)
                .ok()
                .and_then(|contents| contents.trim().parse::<i64>().ok())
                .map(|expiry| expiry <= now)
                .unwrap_or_else(|| stale_file(&path, now));
            if expired {
                let _ = fs::remove_file(path);
            }
        }
    }
}

fn stale_file(path: &Path, now: i64) -> bool {
    fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
        .map(|age| now.saturating_sub(age.as_secs() as i64) > 86_400)
        .unwrap_or(false)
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

    #[test]
    fn memory_store_accepts_each_ticket_once() {
        let store = MemoryReplayStore::new();
        assert!(store.claim("jti-1", unix_timestamp() + 60).unwrap());
        assert!(!store.claim("jti-1", unix_timestamp() + 60).unwrap());
    }

    #[test]
    fn file_store_is_replay_safe_across_instances() {
        let directory = std::env::temp_dir().join(format!("vd-replay-{}", uuid::Uuid::new_v4()));
        let first = FileReplayStore::new(&directory).unwrap();
        let second = FileReplayStore::new(&directory).unwrap();
        assert!(first.claim("abc-123", unix_timestamp() + 60).unwrap());
        assert!(!second.claim("abc-123", unix_timestamp() + 60).unwrap());
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn file_store_rejects_path_traversal() {
        let directory = std::env::temp_dir().join(format!("vd-replay-{}", uuid::Uuid::new_v4()));
        let store = FileReplayStore::new(&directory).unwrap();
        assert!(
            store
                .claim("../../etc/passwd", unix_timestamp() + 60)
                .is_err()
        );
        let _ = fs::remove_dir_all(directory);
    }
}
