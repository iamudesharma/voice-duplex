use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::config::TranscriptConfig;
use crate::error::AppError;
use crate::protocol::TranscriptRole;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TranscriptEvent {
    pub ts_ms: u64,
    pub role: TranscriptRole,
    pub text: String,
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sources: Option<Vec<String>>,
}

#[derive(Clone, Debug, Serialize)]
pub struct TranscriptSummary {
    pub session_id: String,
    pub events: usize,
    pub bytes: u64,
    pub started_at_ms: Option<u64>,
    pub ended_at_ms: Option<u64>,
    pub user_chars: usize,
    pub assistant_chars: usize,
    pub summary: String,
}

pub struct TranscriptStore {
    enabled: bool,
    directory: PathBuf,
    retention_days: u64,
    max_bytes: usize,
    summary_chars: usize,
}

impl TranscriptStore {
    pub fn new(config: &TranscriptConfig) -> Result<Self, AppError> {
        if config.enabled {
            fs::create_dir_all(&config.directory).map_err(|error| {
                AppError::Unavailable(format!(
                    "cannot create transcript directory {}: {error}",
                    config.directory.display()
                ))
            })?;
        }
        Ok(Self {
            enabled: config.enabled,
            directory: config.directory.clone(),
            retention_days: config.retention_days,
            max_bytes: config.max_transcript_bytes,
            summary_chars: config.summary_max_chars,
        })
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn append(
        &self,
        tenant: &str,
        principal: &str,
        session_id: &str,
        event: &TranscriptEvent,
    ) -> Result<(), AppError> {
        if !self.enabled {
            return Ok(());
        }
        let path = self.session_path(tenant, principal, session_id)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(storage_error)?;
        }
        let existing = fs::metadata(&path)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        if existing >= self.max_bytes as u64 {
            return Ok(());
        }
        let mut line = serde_json::to_vec(event)
            .map_err(|error| AppError::Unavailable(format!("cannot encode transcript: {error}")))?;
        line.push(b'\n');
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(storage_error)?;
        file.write_all(&line).map_err(storage_error)?;
        Ok(())
    }

    pub fn read(
        &self,
        tenant: &str,
        principal: &str,
        session_id: &str,
    ) -> Result<Vec<TranscriptEvent>, AppError> {
        if !self.enabled {
            return Err(AppError::NotFound);
        }
        let path = self.session_path(tenant, principal, session_id)?;
        let contents = fs::read_to_string(&path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                AppError::NotFound
            } else {
                storage_error(error)
            }
        })?;
        Ok(parse_events(&contents))
    }

    pub fn export_text(
        &self,
        tenant: &str,
        principal: &str,
        session_id: &str,
    ) -> Result<String, AppError> {
        let events = self.read(tenant, principal, session_id)?;
        let mut output = String::new();
        let mut current_role: Option<TranscriptRole> = None;
        let mut current_response: Option<String> = None;
        for event in events {
            let continuation = current_role == Some(event.role)
                && current_response == event.response_id
                && event.role == TranscriptRole::Assistant;
            if continuation {
                output.push_str(&event.text);
            } else {
                if !output.is_empty() {
                    output.push('\n');
                }
                output.push_str(match event.role {
                    TranscriptRole::User => "User: ",
                    TranscriptRole::Assistant => "Assistant: ",
                });
                output.push_str(&event.text);
            }
            current_role = Some(event.role);
            current_response = event.response_id;
        }
        if output.is_empty() {
            output.push_str("(empty transcript)");
        }
        Ok(output)
    }

    pub fn delete(
        &self,
        tenant: &str,
        principal: &str,
        session_id: &str,
    ) -> Result<bool, AppError> {
        if !self.enabled {
            return Ok(false);
        }
        let path = self.session_path(tenant, principal, session_id)?;
        match fs::remove_file(path) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(storage_error(error)),
        }
    }

    pub fn list(&self, tenant: &str, principal: &str) -> Result<Vec<TranscriptSummary>, AppError> {
        if !self.enabled {
            return Ok(Vec::new());
        }
        let directory = self.principal_dir(tenant, principal)?;
        let Ok(entries) = fs::read_dir(&directory) else {
            return Ok(Vec::new());
        };
        let mut summaries = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if !name.ends_with(".jsonl") || name.starts_with("context-") {
                continue;
            }
            let session_id = name.trim_end_matches(".jsonl").to_owned();
            let Ok(contents) = fs::read_to_string(&path) else {
                continue;
            };
            let events = parse_events(&contents);
            let mut summary = build_summary(&session_id, &contents, &events, self.summary_chars);
            summary.bytes = contents.len() as u64;
            summaries.push(summary);
        }
        summaries.sort_by_key(|summary| std::cmp::Reverse(summary.ended_at_ms.unwrap_or(0)));
        Ok(summaries)
    }

    pub fn append_context(
        &self,
        tenant: &str,
        principal: &str,
        context_id: &str,
        role: TranscriptRole,
        text: &str,
    ) -> Result<(), AppError> {
        if !self.enabled || text.trim().is_empty() {
            return Ok(());
        }
        let path = self.context_path(tenant, principal, context_id)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(storage_error)?;
        }
        let event = ContextEvent {
            ts_ms: now_ms(),
            role,
            text: text.chars().take(4_000).collect(),
        };
        let mut line = serde_json::to_vec(&event)
            .map_err(|error| AppError::Unavailable(format!("cannot encode context: {error}")))?;
        line.push(b'\n');
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(storage_error)?;
        file.write_all(&line).map_err(storage_error)?;
        Ok(())
    }

    pub fn load_context(
        &self,
        tenant: &str,
        principal: &str,
        context_id: &str,
        max_chars: usize,
    ) -> String {
        if !self.enabled {
            return String::new();
        }
        let Ok(path) = self.context_path(tenant, principal, context_id) else {
            return String::new();
        };
        let Ok(contents) = fs::read_to_string(path) else {
            return String::new();
        };
        let mut turns = Vec::new();
        for line in contents.lines() {
            let Ok(event) = serde_json::from_str::<ContextEvent>(line) else {
                continue;
            };
            turns.push(format!(
                "{}: {}",
                match event.role {
                    TranscriptRole::User => "User",
                    TranscriptRole::Assistant => "Assistant",
                },
                event.text
            ));
        }
        let mut text = turns.join("\n");
        if text.len() > max_chars {
            let mut start = text.len() - max_chars;
            while !text.is_char_boundary(start) {
                start += 1;
            }
            text = text[start..].to_owned();
        }
        text
    }

    pub fn cleanup_expired(&self) -> usize {
        if !self.enabled {
            return 0;
        }
        let cutoff = now_ms().saturating_sub(self.retention_days.saturating_mul(86_400_000));
        let mut removed = 0;
        cleanup_directory(&self.directory, cutoff, &mut removed);
        removed
    }

    fn session_path(
        &self,
        tenant: &str,
        principal: &str,
        session_id: &str,
    ) -> Result<PathBuf, AppError> {
        let session_id = sanitize(session_id)?;
        Ok(self
            .principal_dir(tenant, principal)?
            .join(format!("{session_id}.jsonl")))
    }

    fn context_path(
        &self,
        tenant: &str,
        principal: &str,
        context_id: &str,
    ) -> Result<PathBuf, AppError> {
        let context_id = sanitize(context_id)?;
        Ok(self
            .principal_dir(tenant, principal)?
            .join(format!("context-{context_id}.jsonl")))
    }

    fn principal_dir(&self, tenant: &str, principal: &str) -> Result<PathBuf, AppError> {
        Ok(self
            .directory
            .join(sanitize(tenant)?)
            .join(sanitize(principal)?))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ContextEvent {
    ts_ms: u64,
    role: TranscriptRole,
    text: String,
}

fn parse_events(contents: &str) -> Vec<TranscriptEvent> {
    contents
        .lines()
        .filter_map(|line| serde_json::from_str::<TranscriptEvent>(line).ok())
        .collect()
}

fn build_summary(
    session_id: &str,
    _contents: &str,
    events: &[TranscriptEvent],
    max_chars: usize,
) -> TranscriptSummary {
    let mut user_chars = 0;
    let mut assistant_chars = 0;
    let mut text = String::new();
    for event in events {
        match event.role {
            TranscriptRole::User => user_chars += event.text.chars().count(),
            TranscriptRole::Assistant => assistant_chars += event.text.chars().count(),
        }
        if text.len() < max_chars {
            if !text.is_empty() {
                text.push(' ');
            }
            text.push_str(&event.text);
        }
    }
    if text.len() > max_chars {
        let mut end = max_chars;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        text.push('…');
    }
    TranscriptSummary {
        session_id: session_id.to_owned(),
        events: events.len(),
        bytes: 0,
        started_at_ms: events.first().map(|event| event.ts_ms),
        ended_at_ms: events.last().map(|event| event.ts_ms),
        user_chars,
        assistant_chars,
        summary: text,
    }
}

fn cleanup_directory(path: &Path, cutoff_ms: u64, removed: &mut usize) {
    let Ok(entries) = fs::read_dir(path) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            cleanup_directory(&path, cutoff_ms, removed);
            continue;
        }
        let modified_ms = fs::metadata(&path)
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(u64::MAX);
        if modified_ms < cutoff_ms && fs::remove_file(&path).is_ok() {
            *removed += 1;
        }
    }
}

fn sanitize(value: &str) -> Result<String, AppError> {
    if value.is_empty()
        || value.len() > 128
        || !value.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.')
        })
        || value.contains("..")
    {
        return Err(AppError::BadRequest(
            "invalid identifier for durable storage".to_owned(),
        ));
    }
    Ok(value.to_owned())
}

fn storage_error(error: std::io::Error) -> AppError {
    AppError::Unavailable(format!("durable transcript storage failed: {error}"))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (TranscriptStore, PathBuf) {
        let directory =
            std::env::temp_dir().join(format!("vd-transcripts-{}", uuid::Uuid::new_v4()));
        let config = TranscriptConfig {
            enabled: true,
            directory: directory.clone(),
            retention_days: 30,
            require_consent: true,
            max_transcript_bytes: 64 * 1024,
            summary_max_chars: 100,
        };
        (TranscriptStore::new(&config).unwrap(), directory)
    }

    fn event(role: TranscriptRole, text: &str, response: Option<&str>) -> TranscriptEvent {
        TranscriptEvent {
            ts_ms: now_ms(),
            role,
            text: text.to_owned(),
            generation: 1,
            response_id: response.map(str::to_owned),
            sources: None,
        }
    }

    #[test]
    fn transcripts_round_trip_and_export() {
        let (store, directory) = store();
        store
            .append("t", "p", "s1", &event(TranscriptRole::User, "Hello", None))
            .unwrap();
        store
            .append(
                "t",
                "p",
                "s1",
                &event(TranscriptRole::Assistant, "Hi ", Some("r1")),
            )
            .unwrap();
        store
            .append(
                "t",
                "p",
                "s1",
                &event(TranscriptRole::Assistant, "there", Some("r1")),
            )
            .unwrap();
        let export = store.export_text("t", "p", "s1").unwrap();
        assert!(export.contains("User: Hello"));
        assert!(export.contains("Assistant: Hi there"));
        let summaries = store.list("t", "p").unwrap();
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].events, 3);
        assert!(store.delete("t", "p", "s1").unwrap());
        assert!(!store.delete("t", "p", "s1").unwrap());
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn context_is_bounded_and_scoped() {
        let (store, directory) = store();
        for index in 0..50 {
            store
                .append_context(
                    "t",
                    "p",
                    "ctx",
                    if index % 2 == 0 {
                        TranscriptRole::User
                    } else {
                        TranscriptRole::Assistant
                    },
                    "message text",
                )
                .unwrap();
        }
        let context = store.load_context("t", "p", "ctx", 80);
        assert!(context.len() <= 80);
        assert!(context.contains("message text"));
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn path_components_are_sanitized() {
        let (store, directory) = store();
        assert!(
            store
                .append("..", "p", "s1", &event(TranscriptRole::User, "x", None))
                .is_err()
        );
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn disabled_store_is_a_noop() {
        let store = TranscriptStore::new(&TranscriptConfig::default()).unwrap();
        store
            .append("t", "p", "s", &event(TranscriptRole::User, "x", None))
            .unwrap();
        assert!(store.read("t", "p", "s").is_err());
    }
}
