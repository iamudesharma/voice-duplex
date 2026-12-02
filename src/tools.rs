use std::collections::BTreeMap;

use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::{Value, json};

use crate::config::{ToolDefinition, ToolsConfig};
use crate::error::AppError;
use crate::protocol::ToolPolicy;

#[derive(Debug, thiserror::Error)]
pub enum ToolError {
    #[error("tool is not configured or not allowed")]
    NotAllowed,
    #[error("invalid tool arguments: {0}")]
    InvalidArguments(String),
    #[error("tool request failed: {0}")]
    Request(String),
    #[error("tool response exceeded the configured limit")]
    TooLarge,
}

#[derive(Clone, Debug)]
pub struct ToolOutput {
    pub value: Value,
    pub sources: Vec<String>,
}

pub struct ToolRegistry {
    definitions: Vec<ToolDefinition>,
    client: reqwest::Client,
    allow_private: bool,
}

impl ToolRegistry {
    pub fn new(config: &ToolsConfig) -> Result<Self, AppError> {
        let client = reqwest::Client::builder()
            .user_agent("voice-duplex-tools/0.2")
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| {
                AppError::Unavailable(format!("cannot create tool client: {error}"))
            })?;
        Ok(Self {
            definitions: config.definitions.clone(),
            client,
            allow_private: config.allow_private_endpoints,
        })
    }

    pub fn definitions(&self, policy: &ToolPolicy) -> Vec<&ToolDefinition> {
        self.definitions
            .iter()
            .filter(|definition| policy.allowed.iter().any(|name| name == &definition.name))
            .collect()
    }

    pub fn definition(&self, name: &str) -> Option<&ToolDefinition> {
        self.definitions
            .iter()
            .find(|definition| definition.name == name)
    }

    /// OpenAI Realtime / Chat Completions function schema.
    pub fn openai_schema(&self, policy: &ToolPolicy) -> Vec<Value> {
        self.definitions(policy)
            .into_iter()
            .map(|definition| {
                json!({
                    "type": "function",
                    "name": definition.name,
                    "description": definition.description,
                    "parameters": definition.parameters,
                })
            })
            .collect()
    }

    /// Gemini Live `functionDeclarations` payload.
    pub fn gemini_schema(&self, policy: &ToolPolicy) -> Vec<Value> {
        self.definitions(policy)
            .into_iter()
            .map(|definition| {
                json!({
                    "name": definition.name,
                    "description": definition.description,
                    "parameters": definition.parameters,
                })
            })
            .collect()
    }

    pub fn validate_arguments(
        &self,
        definition: &ToolDefinition,
        arguments: &Value,
    ) -> Result<(), ToolError> {
        let encoded = arguments.to_string();
        if encoded.len() > 32 * 1024 {
            return Err(ToolError::InvalidArguments(
                "arguments exceed 32 KiB".to_owned(),
            ));
        }
        validate_schema(&definition.parameters, arguments, "arguments")
    }

    pub async fn execute(
        &self,
        definition: &ToolDefinition,
        arguments: &Value,
    ) -> Result<ToolOutput, ToolError> {
        self.validate_arguments(definition, arguments)?;
        if !self.allow_private && is_private_endpoint(&definition.endpoint) {
            return Err(ToolError::NotAllowed);
        }

        let mut request = match definition.method.as_str() {
            "GET" => {
                let mut request = self.client.get(&definition.endpoint);
                if let Some(object) = arguments.as_object() {
                    let query: Vec<(String, String)> = object
                        .iter()
                        .filter(|(_, value)| {
                            matches!(value, Value::String(_) | Value::Number(_) | Value::Bool(_))
                        })
                        .map(|(key, value)| (key.clone(), scalar_to_string(value)))
                        .collect();
                    request = request.query(&query);
                }
                request
            }
            "POST" => self.client.post(&definition.endpoint).json(arguments),
            "PUT" => self.client.put(&definition.endpoint).json(arguments),
            "PATCH" => self.client.patch(&definition.endpoint).json(arguments),
            _ => return Err(ToolError::NotAllowed),
        };
        request = request.timeout(definition.timeout);
        for (name, value) in &definition.headers {
            request = request.header(name, value);
        }

        let response = request
            .send()
            .await
            .map_err(|error| ToolError::Request(error.to_string()))?;
        let status = response.status();
        let bytes = read_bounded(response, definition.max_response_bytes).await?;
        if !status.is_success() {
            return Err(ToolError::Request(format!(
                "tool returned HTTP {}: {}",
                status.as_u16(),
                String::from_utf8_lossy(&bytes)
                    .chars()
                    .take(200)
                    .collect::<String>()
            )));
        }
        let value: Value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
        let sources = extract_sources(&value);
        Ok(ToolOutput { value, sources })
    }
}

fn scalar_to_string(value: &Value) -> String {
    match value {
        Value::String(value) => value.clone(),
        Value::Number(value) => value.to_string(),
        Value::Bool(value) => value.to_string(),
        _ => String::new(),
    }
}

async fn read_bounded(response: reqwest::Response, limit: usize) -> Result<Bytes, ToolError> {
    let mut stream = response.bytes_stream();
    let mut buffer = Vec::with_capacity(1024.min(limit));
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| ToolError::Request(error.to_string()))?;
        if buffer.len() + chunk.len() > limit {
            return Err(ToolError::TooLarge);
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(buffer))
}

fn extract_sources(value: &Value) -> Vec<String> {
    value
        .get("sources")
        .and_then(Value::as_array)
        .map(|sources| {
            sources
                .iter()
                .filter_map(|source| {
                    source.as_str().map(str::to_owned).or_else(|| {
                        source
                            .get("url")
                            .or_else(|| source.get("title"))
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                    })
                })
                .take(8)
                .collect()
        })
        .unwrap_or_default()
}

fn validate_schema(schema: &Value, value: &Value, path: &str) -> Result<(), ToolError> {
    let Some(object) = schema.as_object() else {
        return Ok(());
    };
    if let Some(expected) = object.get("type").and_then(Value::as_str) {
        let matches = match expected {
            "object" => value.is_object(),
            "array" => value.is_array(),
            "string" => value.is_string(),
            "number" => value.is_number(),
            "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
            "boolean" => value.is_boolean(),
            "null" => value.is_null(),
            _ => true,
        };
        if !matches {
            return Err(ToolError::InvalidArguments(format!(
                "{path} must be of type {expected}"
            )));
        }
    }
    if let Some(enum_values) = object.get("enum").and_then(Value::as_array) {
        if !enum_values.iter().any(|allowed| allowed == value) {
            return Err(ToolError::InvalidArguments(format!(
                "{path} is not one of the allowed values"
            )));
        }
    }
    if let Some(required) = object.get("required").and_then(Value::as_array) {
        if let Some(value) = value.as_object() {
            for name in required.iter().filter_map(Value::as_str) {
                if !value.contains_key(name) {
                    return Err(ToolError::InvalidArguments(format!(
                        "{path}.{name} is required"
                    )));
                }
            }
        }
    }
    if let (Some(properties), Some(value)) = (
        object.get("properties").and_then(Value::as_object),
        value.as_object(),
    ) {
        for (name, property) in properties {
            if let Some(field) = value.get(name) {
                validate_schema(property, field, &format!("{path}.{name}"))?;
            }
        }
        if object.get("additionalProperties").and_then(Value::as_bool) == Some(false) {
            for name in value.keys() {
                if !properties.contains_key(name) {
                    return Err(ToolError::InvalidArguments(format!(
                        "{path}.{name} is not an allowed property"
                    )));
                }
            }
        }
    }
    if let (Some(items), Some(values)) = (object.get("items"), value.as_array()) {
        for (index, item) in values.iter().enumerate() {
            validate_schema(items, item, &format!("{path}[{index}]"))?;
        }
    }
    Ok(())
}

fn is_private_endpoint(endpoint: &str) -> bool {
    let Ok(url) = url::Url::parse(endpoint) else {
        return true;
    };
    let host = url.host_str().unwrap_or_default().to_ascii_lowercase();
    host == "localhost"
        || host.ends_with(".internal")
        || host.ends_with(".local")
        || host == "host.docker.internal"
        || host
            .parse::<std::net::IpAddr>()
            .map(|address| match address {
                std::net::IpAddr::V4(address) => {
                    address.is_loopback() || address.is_private() || address.is_link_local()
                }
                std::net::IpAddr::V6(address) => address.is_loopback() || address.is_unique_local(),
            })
            .unwrap_or(false)
}

pub fn headers_map(headers: &[(&str, &str)]) -> BTreeMap<String, String> {
    headers
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn definition() -> ToolDefinition {
        ToolDefinition {
            name: "lookup".to_owned(),
            description: "Look up a topic".to_owned(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "topic": {"type": "string"},
                    "limit": {"type": "integer"}
                },
                "required": ["topic"],
                "additionalProperties": false
            }),
            endpoint: "http://127.0.0.1:9/tool".to_owned(),
            method: "POST".to_owned(),
            require_approval: false,
            timeout: Duration::from_millis(50),
            max_response_bytes: 1024,
            headers: BTreeMap::new(),
        }
    }

    fn registry() -> ToolRegistry {
        ToolRegistry::new(&ToolsConfig::default()).unwrap()
    }

    #[test]
    fn schema_validation_accepts_and_rejects_arguments() {
        let registry = registry();
        let definition = definition();
        assert!(
            registry
                .validate_arguments(&definition, &json!({"topic": "trees"}))
                .is_ok()
        );
        assert!(
            registry
                .validate_arguments(&definition, &json!({}))
                .is_err()
        );
        assert!(
            registry
                .validate_arguments(&definition, &json!({"topic": 4}))
                .is_err()
        );
        assert!(
            registry
                .validate_arguments(&definition, &json!({"topic": "x", "extra": 1}))
                .is_err()
        );
    }

    #[test]
    fn provider_schemas_only_include_policy_tools() {
        let config = ToolsConfig {
            enabled: true,
            definitions: vec![definition()],
            ..ToolsConfig::default()
        };
        let registry = ToolRegistry::new(&config).unwrap();
        let policy = ToolPolicy {
            enabled: true,
            allowed: vec!["lookup".to_owned()],
        };
        assert_eq!(registry.openai_schema(&policy).len(), 1);
        assert_eq!(registry.gemini_schema(&policy).len(), 1);
        let none = ToolPolicy::default();
        assert!(registry.openai_schema(&none).is_empty());
    }

    #[test]
    fn private_endpoints_are_detected() {
        assert!(is_private_endpoint("http://127.0.0.1:9000"));
        assert!(is_private_endpoint("http://localhost:9000"));
        assert!(!is_private_endpoint("https://example.com/tool"));
    }
}
