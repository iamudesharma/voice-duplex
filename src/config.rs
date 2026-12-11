use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use secrecy::{ExposeSecret, SecretString};
use url::Url;

use crate::error::AppError;
use crate::protocol::{AudioConfig, ProviderKind, SessionSpec, ToolPolicy};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Environment {
    Development,
    Test,
    Production,
}

impl Environment {
    fn from_env() -> Self {
        match std::env::var("VOICE_DUPLEX_ENV")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "development" | "dev" => Self::Development,
            "test" => Self::Test,
            "production" | "prod" => Self::Production,
            _ if env_bool("VOICE_DUPLEX_DEV_MODE", false) => Self::Development,
            _ => Self::Production,
        }
    }

    pub fn is_production(self) -> bool {
        self == Self::Production
    }
}

#[derive(Clone, Debug)]
pub struct AppConfig {
    pub environment: Environment,
    pub server: ServerConfig,
    pub security: SecurityConfig,
    pub limits: LimitsConfig,
    pub rate_limits: RateLimitConfig,
    pub quotas: QuotaConfig,
    pub store: StoreConfig,
    pub transcripts: TranscriptConfig,
    pub tools: ToolsConfig,
    pub resilience: ResilienceConfig,
    pub openai: OpenAiConfig,
    pub gemini: GeminiConfig,
    pub local_models: LocalModelsConfig,
    pub haru: Option<HaruConfig>,
    pub local: LocalConfig,
    pub mock: MockConfig,
    pub cors_origins: Vec<String>,
    /// Providers that must be usable before `/readyz` reports ready. Empty
    /// means "ready when at least one configured provider is usable".
    pub required_providers: Vec<ProviderKind>,
}

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    /// Public HTTPS base URL used to build absolute WebSocket URLs. Production
    /// deployments should terminate TLS at a trusted proxy and set this.
    pub public_base_url: Option<String>,
    /// Trust `X-Forwarded-Proto: https` from a loopback/private proxy.
    pub trust_proxy_tls: bool,
}

#[derive(Clone, Debug)]
pub struct ApiKeyPrincipal {
    pub key: SecretString,
    pub principal: String,
    pub tenant: String,
    pub scopes: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct SecurityConfig {
    /// Default service key retained for single-key deployments and tests.
    pub api_key: SecretString,
    pub api_keys: Vec<ApiKeyPrincipal>,
    pub ticket_secret: SecretString,
    /// Previous secrets accepted during rotation. New tickets are signed with
    /// `ticket_secret` only.
    pub previous_ticket_secrets: Vec<SecretString>,
    pub ticket_ttl: Duration,
    /// Deployment epoch. Bumping it invalidates every outstanding ticket.
    pub ticket_epoch: u64,
    pub issuer: String,
    pub audience: String,
    pub max_ticket_bytes: usize,
    pub replay_backend: ReplayBackend,
    /// Reject WebSocket upgrades without an allowlisted `Origin` header.
    pub require_origin: bool,
    /// Require loopback/private bind addresses unless explicitly allowed.
    pub allow_public_bind: bool,
}

#[derive(Clone, Debug)]
pub enum ReplayBackend {
    Memory,
    /// Exclusive file creation in a shared volume. Works across replicas that
    /// share the directory and survives restarts.
    File(PathBuf),
}

#[derive(Clone, Debug)]
pub struct StoreConfig {
    /// `None` uses the in-memory store. `sqlite:` and `postgres://` URLs select
    /// the durable backends.
    pub database_url: Option<String>,
    pub max_connections: u32,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            database_url: None,
            max_connections: 5,
        }
    }
}

#[derive(Clone, Debug)]
pub struct LimitsConfig {
    pub max_sessions: usize,
    pub max_local_model_sessions: usize,
    pub max_sessions_per_provider: usize,
    pub max_sessions_per_principal: usize,
    pub max_sessions_per_tenant: usize,
    pub max_session_duration: Duration,
    pub idle_timeout: Duration,
    pub start_timeout: Duration,
    pub provider_connect_timeout: Duration,
    pub provider_ready_timeout: Duration,
    pub provider_read_timeout: Duration,
    pub provider_write_timeout: Duration,
    pub provider_pong_timeout: Duration,
    pub client_pong_timeout: Duration,
    pub response_timeout: Duration,
    pub turn_completion_timeout: Duration,
    pub drain_timeout: Duration,
    pub max_audio_frame_bytes: usize,
    pub max_text_frame_bytes: usize,
    pub max_ws_message_bytes: usize,
    pub max_ws_frame_bytes: usize,
    pub max_control_queue: usize,
    pub provider_command_capacity: usize,
    pub provider_event_capacity: usize,
    pub outbound_capacity: usize,
    pub max_upstream_audio_frame_bytes: usize,
    pub max_response_text_bytes: usize,
    pub max_response_audio_bytes: usize,
    pub max_tool_calls_per_turn: usize,
    pub slow_client_grace: Duration,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_sessions: 100,
            max_local_model_sessions: 1,
            max_sessions_per_provider: 100,
            max_sessions_per_principal: 8,
            max_sessions_per_tenant: 64,
            max_session_duration: Duration::from_secs(15 * 60),
            idle_timeout: Duration::from_secs(60),
            start_timeout: Duration::from_secs(10),
            provider_connect_timeout: Duration::from_secs(10),
            provider_ready_timeout: Duration::from_secs(15),
            provider_read_timeout: Duration::from_secs(60),
            provider_write_timeout: Duration::from_secs(10),
            provider_pong_timeout: Duration::from_secs(45),
            client_pong_timeout: Duration::from_secs(45),
            response_timeout: Duration::from_secs(90),
            turn_completion_timeout: Duration::from_secs(30),
            drain_timeout: Duration::from_secs(30),
            max_audio_frame_bytes: 16 * 1024,
            max_text_frame_bytes: 64 * 1024,
            max_ws_message_bytes: 256 * 1024,
            max_ws_frame_bytes: 64 * 1024,
            max_control_queue: 4096,
            provider_command_capacity: 32,
            provider_event_capacity: 256,
            outbound_capacity: 64,
            max_upstream_audio_frame_bytes: 64 * 1024,
            max_response_text_bytes: 64 * 1024,
            max_response_audio_bytes: 16 * 1024 * 1024,
            max_tool_calls_per_turn: 8,
            slow_client_grace: Duration::from_millis(750),
        }
    }
}

#[derive(Clone, Debug)]
pub struct RateLimitConfig {
    pub api_requests_per_second: f64,
    pub api_burst: u32,
    pub ticket_requests_per_minute: f64,
    pub ticket_burst: u32,
    pub connections_per_minute: f64,
    pub connection_burst: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            api_requests_per_second: 10.0,
            api_burst: 20,
            ticket_requests_per_minute: 30.0,
            ticket_burst: 10,
            connections_per_minute: 30.0,
            connection_burst: 10,
        }
    }
}

#[derive(Clone, Debug)]
pub struct QuotaConfig {
    pub sessions_per_hour: u64,
    pub session_minutes_per_day: u64,
    /// Estimated provider spend budget per day, in US cents.
    pub provider_cents_per_day: u64,
    pub estimated_cents_per_minute: u64,
    pub enforce: bool,
}

impl Default for QuotaConfig {
    fn default() -> Self {
        Self {
            sessions_per_hour: 120,
            session_minutes_per_day: 240,
            provider_cents_per_day: 2_000,
            estimated_cents_per_minute: 6,
            enforce: true,
        }
    }
}

#[derive(Clone, Debug)]
pub struct TranscriptConfig {
    pub enabled: bool,
    pub directory: PathBuf,
    pub retention_days: u64,
    pub require_consent: bool,
    pub max_transcript_bytes: usize,
    pub summary_max_chars: usize,
}

impl Default for TranscriptConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            directory: PathBuf::from("./data/transcripts"),
            retention_days: 30,
            require_consent: true,
            max_transcript_bytes: 512 * 1024,
            summary_max_chars: 1_000,
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ToolDefinition {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_tool_parameters")]
    pub parameters: serde_json::Value,
    pub endpoint: String,
    #[serde(default = "default_tool_method")]
    pub method: String,
    #[serde(default)]
    pub require_approval: bool,
    #[serde(default = "default_tool_timeout", with = "duration_secs")]
    pub timeout: Duration,
    #[serde(default = "default_tool_max_response_bytes")]
    pub max_response_bytes: usize,
    /// Optional static headers, typically for an internal authorization token.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

fn default_tool_parameters() -> serde_json::Value {
    serde_json::json!({"type": "object", "properties": {}})
}

fn default_tool_method() -> String {
    "POST".to_owned()
}

fn default_tool_timeout() -> Duration {
    Duration::from_secs(10)
}

fn default_tool_max_response_bytes() -> usize {
    256 * 1024
}

mod duration_secs {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(value.as_secs())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
        Ok(Duration::from_secs(u64::deserialize(deserializer)?))
    }
}

#[derive(Clone, Debug)]
pub struct ToolsConfig {
    pub enabled: bool,
    pub definitions: Vec<ToolDefinition>,
    pub approval_timeout: Duration,
    pub allow_private_endpoints: bool,
    pub max_calls_per_turn: usize,
}

impl Default for ToolsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            definitions: Vec::new(),
            approval_timeout: Duration::from_secs(45),
            allow_private_endpoints: true,
            max_calls_per_turn: 8,
        }
    }
}

#[derive(Clone, Debug)]
pub struct FallbackTarget {
    pub provider: ProviderKind,
    pub model: String,
}

#[derive(Clone, Debug)]
pub struct ResilienceConfig {
    pub fallback_chain: Vec<FallbackTarget>,
    pub circuit_failure_threshold: u32,
    pub circuit_open_for: Duration,
    pub max_provider_concurrency: usize,
}

impl Default for ResilienceConfig {
    fn default() -> Self {
        Self {
            fallback_chain: Vec::new(),
            circuit_failure_threshold: 3,
            circuit_open_for: Duration::from_secs(20),
            max_provider_concurrency: 64,
        }
    }
}

#[derive(Clone, Debug)]
pub struct OpenAiConfig {
    pub api_key: Option<SecretString>,
    pub base_url: String,
    pub default_model: String,
    pub allowed_models: Vec<String>,
    pub allowed_voices: Vec<String>,
    pub voice: String,
    pub input_sample_rate: u32,
    pub output_sample_rate: u32,
    /// Deprecated: GA Realtime no longer needs a beta header. Kept only for
    /// explicitly configured legacy-compatible gateways.
    pub send_beta_header: bool,
    pub transcription_model: String,
    pub enable_input_transcription: bool,
    pub noise_reduction: Option<String>,
    /// Endpoint that mints short-lived Realtime client secrets.
    pub client_secret_url: String,
}

#[derive(Clone, Debug)]
pub struct GeminiConfig {
    pub api_key: Option<SecretString>,
    pub base_url: String,
    pub allowed_models: Vec<String>,
    pub allowed_voices: Vec<String>,
    pub voice: String,
    pub system_instruction: String,
    pub input_sample_rate: u32,
    pub output_sample_rate: u32,
    /// Send `audioStreamEnd` when the client pauses input so Gemini flushes
    /// partial audio instead of waiting for its internal timeout.
    pub flush_on_input_pause: bool,
    pub activity_handling: String,
    /// Endpoint that mints Gemini ephemeral auth tokens.
    pub auth_token_url: String,
    /// Direct client-to-Gemini media is a preview path and stays opt-in.
    pub direct_enabled: bool,
}

#[derive(Clone, Debug)]
pub struct HaruConfig {
    pub library: PathBuf,
    pub model: PathBuf,
    pub device: String,
    pub connect_timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct LocalModelsConfig {
    pub stt_provider: String,
    pub stt_model_dir: String,
    pub zipformer_model_dir: String,
    pub stt_threads: usize,
    pub vad_silence_ms: u64,
    pub llm_base_url: String,
    pub llm_model: String,
    pub llm_max_tokens: u32,
    pub llm_timeout: Duration,
    pub tts_provider: String,
    pub tts_base_url: String,
    pub tts_voice: String,
    pub tts_speed: f32,
    pub tts_timeout: Duration,
    pub system_instruction: String,
    pub max_history_turns: usize,
    pub input_sample_rate: u32,
    pub output_sample_rate: u32,
    pub normalize_spoken_text: bool,
    pub max_response_bytes: usize,
    pub warmup_on_start: bool,
    pub dedicated_inference_thread: bool,
}

#[derive(Clone, Debug)]
pub struct LocalConfig {
    pub base_url: String,
    pub allowed_models: Vec<String>,
    pub input_sample_rate: u32,
    pub output_sample_rate: u32,
    pub bearer_token: Option<SecretString>,
    pub require_tls: bool,
}

#[derive(Clone, Debug)]
pub struct MockConfig {
    pub enabled: bool,
    pub response_after_frames: usize,
    pub response_audio_frames: usize,
    pub frame_duration_ms: u64,
}

impl Default for MockConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            response_after_frames: 5,
            response_audio_frames: 5,
            frame_duration_ms: 20,
        }
    }
}

impl AppConfig {
    pub fn from_env() -> Result<Self, AppError> {
        let environment = Environment::from_env();
        let dev_mode = environment == Environment::Development;
        let api_key =
            env_required_or_dev("VOICE_DUPLEX_API_KEY", dev_mode, "dev-api-key-change-me")?;
        let ticket_secret = env_required_or_dev(
            "VOICE_DUPLEX_TICKET_SECRET",
            dev_mode,
            "dev-ticket-secret-at-least-32-characters",
        )?;

        let api_keys = parse_api_keys(env_string("VOICE_DUPLEX_API_KEYS", String::new()))
            .unwrap_or_else(|| {
                vec![ApiKeyPrincipal {
                    key: api_key.clone(),
                    principal: "service".to_owned(),
                    tenant: "default".to_owned(),
                    scopes: vec![
                        "voice:session".to_owned(),
                        "session:renew".to_owned(),
                        "transcript:read".to_owned(),
                        "transcript:delete".to_owned(),
                        "transcript:export".to_owned(),
                    ],
                }]
            });

        let previous_ticket_secrets = env_list("VOICE_DUPLEX_TICKET_SECRET_PREVIOUS", Vec::new())
            .into_iter()
            .filter(|value| value.len() >= 32)
            .map(SecretString::from)
            .collect();

        let openai_default_model =
            env_string("VOICE_DUPLEX_OPENAI_MODEL", "gpt-realtime".to_owned());
        let openai_allowed_models = env_list(
            "VOICE_DUPLEX_OPENAI_ALLOWED_MODELS",
            vec![openai_default_model.clone()],
        );
        let openai_allowed_voices = env_list(
            "VOICE_DUPLEX_OPENAI_ALLOWED_VOICES",
            vec![
                "alloy".to_owned(),
                "ash".to_owned(),
                "ballad".to_owned(),
                "coral".to_owned(),
                "echo".to_owned(),
                "sage".to_owned(),
                "shimmer".to_owned(),
                "verse".to_owned(),
            ],
        );
        let local_allowed_models = env_list(
            "VOICE_DUPLEX_LOCAL_ALLOWED_MODELS",
            vec!["default".to_owned()],
        );
        let local_stt_provider =
            env_string("VOICE_DUPLEX_LOCAL_STT_PROVIDER", "zipformer".to_owned());
        let local_tts_provider = env_string("VOICE_DUPLEX_LOCAL_TTS_PROVIDER", "kitten".to_owned());
        let local_tts_default_url = if local_tts_provider == "kitten" {
            "http://127.0.0.1:58014".to_owned()
        } else {
            "http://127.0.0.1:58013".to_owned()
        };
        let gemini_allowed_models = env_list(
            "VOICE_DUPLEX_GEMINI_ALLOWED_MODELS",
            vec![
                "gemini-2.5-flash-native-audio-preview-12-2025".to_owned(),
                "gemini-2.5-flash-preview-native-audio-dialog".to_owned(),
                "gemini-3.1-flash-live-preview".to_owned(),
            ],
        );
        let gemini_allowed_voices = env_list(
            "VOICE_DUPLEX_GEMINI_ALLOWED_VOICES",
            vec![
                "Puck".to_owned(),
                "Charon".to_owned(),
                "Kore".to_owned(),
                "Fenrir".to_owned(),
                "Aoede".to_owned(),
                "Leda".to_owned(),
                "Orus".to_owned(),
                "Zephyr".to_owned(),
            ],
        );
        let replay_backend =
            match env_string("VOICE_DUPLEX_TICKET_REPLAY_BACKEND", "memory".to_owned())
                .to_ascii_lowercase()
                .as_str()
            {
                "file" => ReplayBackend::File(PathBuf::from(env_string(
                    "VOICE_DUPLEX_TICKET_REPLAY_DIR",
                    "./data/tickets".to_owned(),
                ))),
                _ => ReplayBackend::Memory,
            };

        let tools = load_tools()?;
        let fallback_chain = env_list("VOICE_DUPLEX_FALLBACK_CHAIN", Vec::new())
            .into_iter()
            .filter_map(|entry| {
                let (provider, model) = entry.split_once(':')?;
                let provider = match provider.trim() {
                    "openai_realtime" => ProviderKind::OpenAIRealtime,
                    "gemini_live" => ProviderKind::GeminiLive,
                    "local_models" => ProviderKind::LocalModels,
                    "haru" => ProviderKind::Haru,
                    "local" => ProviderKind::Local,
                    "mock" => ProviderKind::Mock,
                    _ => return None,
                };
                Some(FallbackTarget {
                    provider,
                    model: model.trim().to_owned(),
                })
            })
            .collect();

        let config = Self {
            environment,
            server: ServerConfig {
                host: env_string("VOICE_DUPLEX_HOST", "0.0.0.0".to_owned()),
                port: env_u16("VOICE_DUPLEX_PORT", 8080),
                public_base_url: std::env::var("VOICE_DUPLEX_PUBLIC_BASE_URL")
                    .ok()
                    .filter(|value| !value.trim().is_empty()),
                trust_proxy_tls: env_bool("VOICE_DUPLEX_TRUST_PROXY_TLS", true),
            },
            security: SecurityConfig {
                api_key,
                api_keys,
                ticket_secret,
                previous_ticket_secrets,
                ticket_ttl: Duration::from_secs(env_u64("VOICE_DUPLEX_TICKET_TTL_SECONDS", 30)),
                ticket_epoch: env_u64("VOICE_DUPLEX_TICKET_EPOCH", 1),
                issuer: env_string("VOICE_DUPLEX_TICKET_ISSUER", "voice-duplex".to_owned()),
                audience: env_string("VOICE_DUPLEX_TICKET_AUDIENCE", "voice-duplex".to_owned()),
                max_ticket_bytes: env_usize("VOICE_DUPLEX_MAX_TICKET_BYTES", 8 * 1024),
                replay_backend,
                require_origin: env_bool("VOICE_DUPLEX_REQUIRE_ORIGIN", false),
                allow_public_bind: env_bool("VOICE_DUPLEX_ALLOW_PUBLIC_BIND", false),
            },
            limits: LimitsConfig {
                max_sessions: env_usize("VOICE_DUPLEX_MAX_SESSIONS", 100),
                max_local_model_sessions: env_usize("VOICE_DUPLEX_MAX_LOCAL_MODEL_SESSIONS", 1),
                max_sessions_per_provider: env_usize(
                    "VOICE_DUPLEX_MAX_SESSIONS_PER_PROVIDER",
                    100,
                ),
                max_sessions_per_principal: env_usize(
                    "VOICE_DUPLEX_MAX_SESSIONS_PER_PRINCIPAL",
                    8,
                ),
                max_sessions_per_tenant: env_usize(
                    "VOICE_DUPLEX_MAX_SESSIONS_PER_TENANT",
                    64,
                ),
                max_session_duration: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_MAX_SESSION_SECONDS",
                    900,
                )),
                idle_timeout: Duration::from_secs(env_u64("VOICE_DUPLEX_IDLE_TIMEOUT_SECONDS", 60)),
                start_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_START_TIMEOUT_SECONDS",
                    10,
                )),
                provider_connect_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_PROVIDER_CONNECT_TIMEOUT_SECONDS",
                    10,
                )),
                provider_ready_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_PROVIDER_READY_TIMEOUT_SECONDS",
                    15,
                )),
                provider_read_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_PROVIDER_READ_TIMEOUT_SECONDS",
                    60,
                )),
                provider_write_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_PROVIDER_WRITE_TIMEOUT_SECONDS",
                    10,
                )),
                provider_pong_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_PROVIDER_PONG_TIMEOUT_SECONDS",
                    45,
                )),
                client_pong_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_CLIENT_PONG_TIMEOUT_SECONDS",
                    45,
                )),
                response_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_RESPONSE_TIMEOUT_SECONDS",
                    90,
                )),
                turn_completion_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_TURN_COMPLETION_TIMEOUT_SECONDS",
                    30,
                )),
                drain_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_DRAIN_TIMEOUT_SECONDS",
                    30,
                )),
                max_audio_frame_bytes: env_usize("VOICE_DUPLEX_MAX_AUDIO_FRAME_BYTES", 16 * 1024),
                max_text_frame_bytes: env_usize("VOICE_DUPLEX_MAX_TEXT_FRAME_BYTES", 64 * 1024),
                max_ws_message_bytes: env_usize(
                    "VOICE_DUPLEX_MAX_WS_MESSAGE_BYTES",
                    256 * 1024,
                ),
                max_ws_frame_bytes: env_usize("VOICE_DUPLEX_MAX_WS_FRAME_BYTES", 64 * 1024),
                max_control_queue: env_usize("VOICE_DUPLEX_MAX_CONTROL_QUEUE", 4096),
                provider_command_capacity: env_usize("VOICE_DUPLEX_PROVIDER_COMMAND_CAPACITY", 32),
                provider_event_capacity: env_usize("VOICE_DUPLEX_PROVIDER_EVENT_CAPACITY", 256),
                outbound_capacity: env_usize("VOICE_DUPLEX_OUTBOUND_CAPACITY", 64),
                max_upstream_audio_frame_bytes: env_usize(
                    "VOICE_DUPLEX_MAX_UPSTREAM_AUDIO_FRAME_BYTES",
                    64 * 1024,
                ),
                max_response_text_bytes: env_usize(
                    "VOICE_DUPLEX_MAX_RESPONSE_TEXT_BYTES",
                    64 * 1024,
                ),
                max_response_audio_bytes: env_usize(
                    "VOICE_DUPLEX_MAX_RESPONSE_AUDIO_BYTES",
                    16 * 1024 * 1024,
                ),
                max_tool_calls_per_turn: env_usize("VOICE_DUPLEX_MAX_TOOL_CALLS_PER_TURN", 8),
                slow_client_grace: Duration::from_millis(env_u64(
                    "VOICE_DUPLEX_SLOW_CLIENT_GRACE_MS",
                    750,
                )),
            },
            rate_limits: RateLimitConfig {
                api_requests_per_second: env_f64("VOICE_DUPLEX_API_RPS", 10.0),
                api_burst: env_u32("VOICE_DUPLEX_API_BURST", 20),
                ticket_requests_per_minute: env_f64("VOICE_DUPLEX_TICKET_RPM", 30.0),
                ticket_burst: env_u32("VOICE_DUPLEX_TICKET_BURST", 10),
                connections_per_minute: env_f64("VOICE_DUPLEX_CONNECT_RPM", 30.0),
                connection_burst: env_u32("VOICE_DUPLEX_CONNECT_BURST", 10),
            },
            quotas: QuotaConfig {
                sessions_per_hour: env_u64("VOICE_DUPLEX_QUOTA_SESSIONS_PER_HOUR", 120),
                session_minutes_per_day: env_u64(
                    "VOICE_DUPLEX_QUOTA_SESSION_MINUTES_PER_DAY",
                    240,
                ),
                provider_cents_per_day: env_u64("VOICE_DUPLEX_QUOTA_PROVIDER_CENTS_PER_DAY", 2_000),
                estimated_cents_per_minute: env_u64(
                    "VOICE_DUPLEX_ESTIMATED_CENTS_PER_MINUTE",
                    6,
                ),
                enforce: env_bool("VOICE_DUPLEX_ENFORCE_QUOTAS", true),
            },
            store: StoreConfig {
                database_url: std::env::var("VOICE_DUPLEX_DATABASE_URL")
                    .ok()
                    .filter(|value| !value.trim().is_empty()),
                max_connections: env_u32("VOICE_DUPLEX_DB_MAX_CONNECTIONS", 5),
            },
            transcripts: TranscriptConfig {
                enabled: env_bool("VOICE_DUPLEX_TRANSCRIPTS_ENABLED", false),
                directory: PathBuf::from(env_string(
                    "VOICE_DUPLEX_TRANSCRIPT_DIR",
                    "./data/transcripts".to_owned(),
                )),
                retention_days: env_u64("VOICE_DUPLEX_TRANSCRIPT_RETENTION_DAYS", 30),
                require_consent: env_bool("VOICE_DUPLEX_TRANSCRIPT_REQUIRE_CONSENT", true),
                max_transcript_bytes: env_usize(
                    "VOICE_DUPLEX_TRANSCRIPT_MAX_BYTES",
                    512 * 1024,
                ),
                summary_max_chars: env_usize("VOICE_DUPLEX_TRANSCRIPT_SUMMARY_CHARS", 1_000),
            },
            tools,
            resilience: ResilienceConfig {
                fallback_chain,
                circuit_failure_threshold: env_u32(
                    "VOICE_DUPLEX_CIRCUIT_FAILURE_THRESHOLD",
                    3,
                ),
                circuit_open_for: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_CIRCUIT_OPEN_SECONDS",
                    20,
                )),
                max_provider_concurrency: env_usize(
                    "VOICE_DUPLEX_MAX_PROVIDER_CONCURRENCY",
                    64,
                ),
            },
            openai: OpenAiConfig {
                api_key: env_secret_optional("VOICE_DUPLEX_OPENAI_API_KEY", "OPENAI_API_KEY"),
                base_url: env_string(
                    "VOICE_DUPLEX_OPENAI_BASE_URL",
                    "wss://api.openai.com/v1/realtime".to_owned(),
                ),
                default_model: openai_default_model,
                allowed_models: openai_allowed_models,
                allowed_voices: openai_allowed_voices,
                voice: env_string("VOICE_DUPLEX_OPENAI_VOICE", "alloy".to_owned()),
                input_sample_rate: env_u32("VOICE_DUPLEX_OPENAI_INPUT_SAMPLE_RATE", 24_000),
                output_sample_rate: env_u32("VOICE_DUPLEX_OPENAI_OUTPUT_SAMPLE_RATE", 24_000),
                send_beta_header: env_bool("VOICE_DUPLEX_OPENAI_BETA_HEADER", false),
                transcription_model: env_string(
                    "VOICE_DUPLEX_OPENAI_TRANSCRIPTION_MODEL",
                    "gpt-4o-mini-transcribe".to_owned(),
                ),
                enable_input_transcription: env_bool(
                    "VOICE_DUPLEX_OPENAI_INPUT_TRANSCRIPTION",
                    true,
                ),
                noise_reduction: std::env::var("VOICE_DUPLEX_OPENAI_NOISE_REDUCTION")
                    .ok()
                    .filter(|value| !value.trim().is_empty()),
                client_secret_url: env_string(
                    "VOICE_DUPLEX_OPENAI_CLIENT_SECRET_URL",
                    derive_client_secret_url(&env_string(
                        "VOICE_DUPLEX_OPENAI_BASE_URL",
                        "wss://api.openai.com/v1/realtime".to_owned(),
                    )),
                ),
            },
            gemini: GeminiConfig {
                api_key: env_secret_optional("VOICE_DUPLEX_GEMINI_API_KEY", "GEMINI_API_KEY"),
                base_url: env_string(
                    "VOICE_DUPLEX_GEMINI_BASE_URL",
                    "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
                        .to_owned(),
                ),
                allowed_models: gemini_allowed_models,
                allowed_voices: gemini_allowed_voices,
                voice: env_string("VOICE_DUPLEX_GEMINI_VOICE", "Kore".to_owned()),
                system_instruction: env_string(
                    "VOICE_DUPLEX_GEMINI_SYSTEM_INSTRUCTION",
                    "You are a helpful, concise voice assistant.".to_owned(),
                ),
                input_sample_rate: env_u32("VOICE_DUPLEX_GEMINI_INPUT_SAMPLE_RATE", 16_000),
                output_sample_rate: env_u32("VOICE_DUPLEX_GEMINI_OUTPUT_SAMPLE_RATE", 24_000),
                flush_on_input_pause: env_bool("VOICE_DUPLEX_GEMINI_FLUSH_ON_PAUSE", true),
                activity_handling: env_string(
                    "VOICE_DUPLEX_GEMINI_ACTIVITY_HANDLING",
                    "start_of_activity_interrupts".to_owned(),
                ),
                auth_token_url: env_string(
                    "VOICE_DUPLEX_GEMINI_AUTH_TOKEN_URL",
                    "https://generativelanguage.googleapis.com/v1alpha/auth_tokens".to_owned(),
                ),
                direct_enabled: env_bool("VOICE_DUPLEX_GEMINI_DIRECT_ENABLED", false),
            },
            haru: match (
                std::env::var_os("VOICE_DUPLEX_HARU_LIBRARY").filter(|value| !value.is_empty()),
                std::env::var_os("VOICE_DUPLEX_HARU_MODEL").filter(|value| !value.is_empty()),
            ) {
                (Some(library), Some(model)) => Some(HaruConfig {
                    library: library.into(),
                    model: model.into(),
                    device: env_string("VOICE_DUPLEX_HARU_DEVICE", "gpu".to_owned()),
                    connect_timeout: Duration::from_secs(env_u64(
                        "VOICE_DUPLEX_HARU_CONNECT_TIMEOUT_SECONDS",
                        45,
                    )),
                }),
                (None, None) => None,
                _ => return Err(AppError::BadRequest(
                    "Haru requires both VOICE_DUPLEX_HARU_LIBRARY and VOICE_DUPLEX_HARU_MODEL".to_owned(),
                )),
            },
            local_models: LocalModelsConfig {
                stt_provider: local_stt_provider,
                stt_model_dir: env_string(
                    "VOICE_DUPLEX_LOCAL_STT_DIR",
                    "../voice_agents/models/stt/moonshine-tiny-int8".to_owned(),
                ),
                zipformer_model_dir: env_string(
                    "VOICE_DUPLEX_LOCAL_ZIPFORMER_DIR",
                    "../voice_agents/models/stt/zipformer-streaming-en-20m".to_owned(),
                ),
                stt_threads: env_usize("VOICE_DUPLEX_LOCAL_STT_THREADS", 2),
                vad_silence_ms: env_u64("VOICE_DUPLEX_LOCAL_VAD_SILENCE_MS", 200),
                llm_base_url: env_string(
                    "VOICE_DUPLEX_LOCAL_LLM_URL",
                    "http://127.0.0.1:18088/v1".to_owned(),
                ),
                llm_model: env_string("VOICE_DUPLEX_LOCAL_LLM_MODEL", "local".to_owned()),
                llm_max_tokens: env_u32("VOICE_DUPLEX_LOCAL_LLM_MAX_TOKENS", 160),
                llm_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_LOCAL_LLM_TIMEOUT_SECONDS",
                    30,
                )),
                tts_provider: local_tts_provider,
                tts_base_url: env_string("VOICE_DUPLEX_LOCAL_TTS_URL", local_tts_default_url),
                tts_voice: env_string("VOICE_DUPLEX_LOCAL_TTS_VOICE", "eleanor".to_owned()),
                tts_speed: env_f32("VOICE_DUPLEX_LOCAL_TTS_SPEED", 1.0),
                tts_timeout: Duration::from_secs(env_u64(
                    "VOICE_DUPLEX_LOCAL_TTS_TIMEOUT_SECONDS",
                    30,
                )),
                system_instruction: env_string(
                    "VOICE_DUPLEX_LOCAL_SYSTEM_INSTRUCTION",
                    "You are a helpful, concise voice assistant. Use short conversational sentences."
                        .to_owned(),
                ),
                max_history_turns: env_usize("VOICE_DUPLEX_LOCAL_HISTORY_TURNS", 8),
                input_sample_rate: env_u32("VOICE_DUPLEX_LOCAL_INPUT_SAMPLE_RATE", 16_000),
                output_sample_rate: env_u32("VOICE_DUPLEX_LOCAL_OUTPUT_SAMPLE_RATE", 24_000),
                normalize_spoken_text: env_bool(
                    "VOICE_DUPLEX_LOCAL_NORMALIZE_TEXT",
                    true,
                ),
                max_response_bytes: env_usize(
                    "VOICE_DUPLEX_LOCAL_MAX_RESPONSE_BYTES",
                    256 * 1024,
                ),
                warmup_on_start: env_bool("VOICE_DUPLEX_LOCAL_WARMUP", true),
                dedicated_inference_thread: env_bool(
                    "VOICE_DUPLEX_LOCAL_DEDICATED_INFERENCE_THREAD",
                    true,
                ),
            },
            local: LocalConfig {
                base_url: env_string(
                    "VOICE_DUPLEX_LOCAL_BASE_URL",
                    "ws://127.0.0.1:9001/voice".to_owned(),
                ),
                allowed_models: local_allowed_models,
                input_sample_rate: env_u32("VOICE_DUPLEX_LOCAL_INPUT_SAMPLE_RATE", 24_000),
                output_sample_rate: env_u32("VOICE_DUPLEX_LOCAL_OUTPUT_SAMPLE_RATE", 24_000),
                bearer_token: env_secret_optional(
                    "VOICE_DUPLEX_LOCAL_BEARER_TOKEN",
                    "VOICE_DUPLEX_LOCAL_BEARER_TOKEN",
                ),
                require_tls: env_bool("VOICE_DUPLEX_LOCAL_REQUIRE_TLS", false),
            },
            mock: MockConfig {
                enabled: env_bool("VOICE_DUPLEX_MOCK_ENABLED", false),
                response_after_frames: env_usize("VOICE_DUPLEX_MOCK_RESPONSE_AFTER_FRAMES", 5),
                response_audio_frames: env_usize("VOICE_DUPLEX_MOCK_RESPONSE_AUDIO_FRAMES", 5),
                frame_duration_ms: env_u64("VOICE_DUPLEX_MOCK_FRAME_DURATION_MS", 20),
            },
            cors_origins: env_list("VOICE_DUPLEX_CORS_ORIGINS", Vec::new()),
            required_providers: env_list("VOICE_DUPLEX_REQUIRED_PROVIDERS", Vec::new())
                .into_iter()
                .filter_map(|value| provider_from_str(&value))
                .collect(),
        };

        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), AppError> {
        if self.server.port == 0 {
            return Err(AppError::BadRequest(
                "server port cannot be zero".to_owned(),
            ));
        }
        if self.limits.max_sessions == 0
            || self.limits.max_local_model_sessions == 0
            || self.limits.max_sessions_per_provider == 0
            || self.limits.provider_command_capacity == 0
            || self.limits.provider_event_capacity == 0
            || self.limits.outbound_capacity == 0
            || self.limits.max_control_queue == 0
        {
            return Err(AppError::BadRequest(
                "session and channel capacities must be greater than zero".to_owned(),
            ));
        }
        if self.limits.max_audio_frame_bytes <= 20 {
            return Err(AppError::BadRequest(
                "maximum audio frame size must leave room for an audio payload".to_owned(),
            ));
        }
        if self.limits.max_ws_frame_bytes < self.limits.max_audio_frame_bytes
            || self.limits.max_ws_message_bytes < self.limits.max_ws_frame_bytes
        {
            return Err(AppError::BadRequest(
                "WebSocket frame/message limits must be at least the audio frame limit".to_owned(),
            ));
        }
        if self.limits.max_session_duration.is_zero()
            || self.limits.idle_timeout.is_zero()
            || self.limits.start_timeout.is_zero()
            || self.limits.provider_connect_timeout.is_zero()
            || self.limits.provider_ready_timeout.is_zero()
            || self.limits.provider_read_timeout.is_zero()
            || self.limits.provider_write_timeout.is_zero()
            || self.limits.response_timeout.is_zero()
            || self.limits.turn_completion_timeout.is_zero()
            || self.security.ticket_ttl.is_zero()
        {
            return Err(AppError::BadRequest(
                "session timeouts and ticket TTL must be greater than zero".to_owned(),
            ));
        }
        validate_ws_url("OpenAI base URL", &self.openai.base_url, true)?;
        validate_ws_url("Gemini base URL", &self.gemini.base_url, true)?;
        validate_ws_url("local base URL", &self.local.base_url, false)?;
        if let Some(haru) = &self.haru {
            if !haru.library.is_file()
                || !std::fs::metadata(&haru.model).is_ok_and(|model| {
                    model.is_file() && model.len() == crate::model::HARU_Q4_K_BYTES
                })
                || haru.device.trim().is_empty()
                || haru.connect_timeout.is_zero()
            {
                return Err(AppError::BadRequest(
                    "Haru requires a native library, a complete Q4_K GGUF file, a device and a positive startup timeout".to_owned(),
                ));
            }
        }
        validate_http_url("local LLM URL", &self.local_models.llm_base_url)?;
        validate_http_url("local TTS URL", &self.local_models.tts_base_url)?;
        if !matches!(
            self.local_models.stt_provider.as_str(),
            "zipformer" | "moonshine"
        ) {
            return Err(AppError::BadRequest(
                "VOICE_DUPLEX_LOCAL_STT_PROVIDER must be zipformer or moonshine".to_owned(),
            ));
        }
        if !matches!(self.local_models.tts_provider.as_str(), "kitten" | "pocket") {
            return Err(AppError::BadRequest(
                "VOICE_DUPLEX_LOCAL_TTS_PROVIDER must be kitten or pocket".to_owned(),
            ));
        }
        if !matches!(
            self.local_models.tts_voice.as_str(),
            "eleanor" | "edith" | "otis" | "frank"
        ) {
            return Err(AppError::BadRequest(
                "Kitten voice must be eleanor, edith, otis, or frank".to_owned(),
            ));
        }
        if !(0.7..=1.3).contains(&self.local_models.tts_speed) {
            return Err(AppError::BadRequest(
                "Kitten speech speed must be between 0.7 and 1.3".to_owned(),
            ));
        }
        if self.local_models.vad_silence_ms == 0
            || self.local_models.stt_threads == 0
            || self.local_models.llm_max_tokens == 0
            || self.local_models.max_history_turns == 0
            || self.local_models.llm_timeout.is_zero()
            || self.local_models.tts_timeout.is_zero()
            || self.local_models.max_response_bytes == 0
        {
            return Err(AppError::BadRequest(
                "local model thread, token, history, and timeout values must be greater than zero"
                    .to_owned(),
            ));
        }
        for origin in &self.cors_origins {
            http::HeaderValue::from_str(origin).map_err(|_| {
                AppError::BadRequest(format!("invalid CORS origin header value: {origin}"))
            })?;
        }
        if self.openai.allowed_models.is_empty()
            || self.gemini.allowed_models.is_empty()
            || self.local.allowed_models.is_empty()
        {
            return Err(AppError::BadRequest(
                "provider model allowlists cannot be empty".to_owned(),
            ));
        }
        if self.openai.allowed_voices.is_empty() || self.gemini.allowed_voices.is_empty() {
            return Err(AppError::BadRequest(
                "provider voice allowlists cannot be empty".to_owned(),
            ));
        }
        if self.security.api_keys.is_empty() {
            return Err(AppError::BadRequest(
                "at least one API key principal must be configured".to_owned(),
            ));
        }
        if self.security.ticket_ttl > Duration::from_secs(300) {
            return Err(AppError::BadRequest(
                "ticket TTL must not exceed 300 seconds".to_owned(),
            ));
        }
        if self.security.max_ticket_bytes < 256 || self.security.max_ticket_bytes > 64 * 1024 {
            return Err(AppError::BadRequest(
                "maximum ticket size must be between 256 bytes and 64 KiB".to_owned(),
            ));
        }
        if self.environment.is_production() && self.mock.enabled {
            return Err(AppError::BadRequest(
                "the mock provider cannot be enabled in production".to_owned(),
            ));
        }
        if self.environment.is_production() {
            self.validate_production()?;
        }
        if self.transcripts.enabled && self.transcripts.retention_days == 0 {
            return Err(AppError::BadRequest(
                "transcript retention must be greater than zero".to_owned(),
            ));
        }
        if let Some(url) = self.store.database_url.as_deref()
            && !(url.starts_with("sqlite:")
                || url.starts_with("postgres://")
                || url.starts_with("postgresql://")
                || (cfg!(feature = "relaydb") && url.starts_with("relaydb://")))
        {
            return Err(AppError::BadRequest(
                "VOICE_DUPLEX_DATABASE_URL must use sqlite:, postgres://, postgresql:// or an enabled relaydb:// backend"
                    .to_owned(),
            ));
        }
        if self.store.max_connections == 0 {
            return Err(AppError::BadRequest(
                "database max connections must be greater than zero".to_owned(),
            ));
        }
        if self.rate_limits.api_burst == 0
            || self.rate_limits.ticket_burst == 0
            || self.rate_limits.connection_burst == 0
        {
            return Err(AppError::BadRequest(
                "rate-limit bursts must be greater than zero".to_owned(),
            ));
        }
        for tool in &self.tools.definitions {
            if tool.name.trim().is_empty() || tool.endpoint.trim().is_empty() {
                return Err(AppError::BadRequest(
                    "tool definitions require a name and endpoint".to_owned(),
                ));
            }
            if !matches!(tool.method.as_str(), "GET" | "POST" | "PUT" | "PATCH") {
                return Err(AppError::BadRequest(format!(
                    "tool {} uses an unsupported method",
                    tool.name
                )));
            }
            validate_tool_endpoint(&tool.endpoint, self.tools.allow_private_endpoints)?;
        }
        if self.local.require_tls
            && !self.local.base_url.starts_with("wss://")
            && !is_loopback_url(&self.local.base_url)
        {
            return Err(AppError::BadRequest(
                "remote local sidecars must use wss://".to_owned(),
            ));
        }
        Ok(())
    }

    fn validate_production(&self) -> Result<(), AppError> {
        const FORBIDDEN: &[&str] = &[
            "dev-api-key-change-me",
            "dev-ticket-secret-at-least-32-characters",
            "test-api-key-123456",
            "test-ticket-secret-0123456789abcdef",
            "changeme",
            "change-me",
            "password",
            "secret",
        ];
        for principal in &self.security.api_keys {
            let key = principal.key.expose_secret();
            if key.len() < 24 || FORBIDDEN.iter().any(|value| key.contains(value)) {
                return Err(AppError::BadRequest(
                    "production API keys must be at least 24 random characters and not use documented defaults"
                        .to_owned(),
                ));
            }
        }
        let ticket = self.security.ticket_secret.expose_secret();
        if ticket.len() < 32 || FORBIDDEN.iter().any(|value| ticket.contains(value)) {
            return Err(AppError::BadRequest(
                "production ticket secrets must be at least 32 random characters and not use documented defaults"
                    .to_owned(),
            ));
        }
        if (self.server.host == "0.0.0.0" || self.server.host == "::")
            && !self.security.allow_public_bind
        {
            return Err(AppError::BadRequest(
                "production must bind a loopback/private address or set VOICE_DUPLEX_ALLOW_PUBLIC_BIND=true behind a trusted ingress"
                    .to_owned(),
            ));
        }
        if let Some(base) = &self.server.public_base_url {
            let url = Url::parse(base).map_err(|_| {
                AppError::BadRequest("VOICE_DUPLEX_PUBLIC_BASE_URL is not a valid URL".to_owned())
            })?;
            if url.scheme() != "https" && !is_loopback_host(url.host_str().unwrap_or_default()) {
                return Err(AppError::BadRequest(
                    "VOICE_DUPLEX_PUBLIC_BASE_URL must use https in production".to_owned(),
                ));
            }
        }
        if self.local.bearer_token.is_none() && !is_loopback_url(&self.local.base_url) {
            return Err(AppError::BadRequest(
                "remote local sidecars require VOICE_DUPLEX_LOCAL_BEARER_TOKEN".to_owned(),
            ));
        }
        if self.transcripts.enabled && !self.transcripts.require_consent {
            return Err(AppError::BadRequest(
                "production transcript storage requires consent enforcement".to_owned(),
            ));
        }
        Ok(())
    }

    pub fn validate_session(&self, spec: &SessionSpec) -> Result<(), AppError> {
        if spec.model.trim().is_empty() {
            return Err(AppError::BadRequest("model cannot be empty".to_owned()));
        }
        if spec.model.len() > 128 {
            return Err(AppError::BadRequest(
                "model name exceeds 128 characters".to_owned(),
            ));
        }
        if spec.audio.channels != 1 {
            return Err(AppError::BadRequest(
                "only mono audio is supported in protocol version 2".to_owned(),
            ));
        }
        validate_vad(&spec.vad)?;
        if let Some(instructions) = &spec.instructions {
            if instructions.len() > 16 * 1024 {
                return Err(AppError::BadRequest(
                    "session instructions exceed 16 KiB".to_owned(),
                ));
            }
        }
        if let Some(greeting) = &spec.greeting {
            if greeting.len() > 2_000 {
                return Err(AppError::BadRequest(
                    "session greeting exceeds 2000 bytes".to_owned(),
                ));
            }
        }
        if let Some(voice) = &spec.voice {
            if voice.len() > 64 {
                return Err(AppError::BadRequest(
                    "voice name exceeds 64 characters".to_owned(),
                ));
            }
        }
        if let Some(language) = &spec.language {
            if language.len() > 35
                || !language
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || character == '-')
            {
                return Err(AppError::BadRequest(
                    "language must be a BCP-47 tag of at most 35 characters".to_owned(),
                ));
            }
        }
        if spec.metadata.len() > 32 {
            return Err(AppError::BadRequest(
                "session metadata is limited to 32 entries".to_owned(),
            ));
        }
        for (key, value) in &spec.metadata {
            if key.len() > 64 || value.len() > 512 {
                return Err(AppError::BadRequest(
                    "session metadata keys/values are too large".to_owned(),
                ));
            }
        }
        if self.transcripts.enabled && self.transcripts.require_consent && !spec.recording_consent {
            return Err(AppError::BadRequest(
                "recording_consent is required for durable transcript storage".to_owned(),
            ));
        }
        if spec.tools.enabled && !self.tools.enabled {
            return Err(AppError::BadRequest(
                "tools are not enabled on this deployment".to_owned(),
            ));
        }
        if spec.tools.enabled {
            validate_tool_policy(&self.tools, &spec.tools)?;
        }

        match spec.provider {
            ProviderKind::OpenAIRealtime => {
                if self.openai.api_key.is_none() {
                    return Err(AppError::Unavailable(
                        "OpenAI credentials are not configured".to_owned(),
                    ));
                }
                if !self.openai.allowed_models.contains(&spec.model) {
                    return Err(AppError::BadRequest(
                        "model is not allowed for the OpenAI provider".to_owned(),
                    ));
                }
                self.validate_voice(spec, &self.openai.allowed_voices)?;
                validate_sample_rates(
                    "OpenAI",
                    spec.audio,
                    &[self.openai.input_sample_rate],
                    &[self.openai.output_sample_rate],
                )?;
            }
            ProviderKind::GeminiLive => {
                if self.gemini.api_key.is_none() {
                    return Err(AppError::Unavailable(
                        "Gemini credentials are not configured".to_owned(),
                    ));
                }
                if !self.gemini.allowed_models.contains(&spec.model) {
                    return Err(AppError::BadRequest(
                        "model is not allowed for the Gemini provider".to_owned(),
                    ));
                }
                self.validate_voice(spec, &self.gemini.allowed_voices)?;
                validate_sample_rates(
                    "Gemini",
                    spec.audio,
                    &[self.gemini.input_sample_rate],
                    &[self.gemini.output_sample_rate],
                )?;
            }
            ProviderKind::Haru => {
                if self.haru.is_none() {
                    return Err(AppError::Unavailable(
                        "Haru runtime is not configured".to_owned(),
                    ));
                }
                if spec.model != "haru-4b-q4_k" {
                    return Err(AppError::BadRequest(
                        "Haru requires model 'haru-4b-q4_k'".to_owned(),
                    ));
                }
                if spec.greeting.is_some() || spec.voice.is_some() {
                    return Err(AppError::BadRequest(
                        "Haru does not accept a scripted greeting or a custom voice".to_owned(),
                    ));
                }
                if let Some(language) = &spec.language
                    && !matches!(
                        language
                            .split('-')
                            .next()
                            .unwrap_or_default()
                            .to_ascii_lowercase()
                            .as_str(),
                        "de" | "en" | "es" | "fr" | "ja" | "ko" | "pt" | "ru" | "zh"
                    )
                {
                    return Err(AppError::BadRequest("unsupported Haru language".to_owned()));
                }
                if spec
                    .instructions
                    .as_ref()
                    .is_some_and(|text| text.contains('\0'))
                {
                    return Err(AppError::BadRequest(
                        "Haru instructions cannot contain NUL".to_owned(),
                    ));
                }
                validate_sample_rates("Haru", spec.audio, &[16_000, 24_000], &[24_000])?;
            }
            ProviderKind::LocalModels => {
                if spec.model != "local" {
                    return Err(AppError::BadRequest(
                        "local model sessions use the model name 'local'".to_owned(),
                    ));
                }
                let stt_dir = if self.local_models.stt_provider == "zipformer" {
                    &self.local_models.zipformer_model_dir
                } else {
                    &self.local_models.stt_model_dir
                };
                if !std::path::Path::new(stt_dir).is_dir() {
                    return Err(AppError::Unavailable(
                        "the configured local STT model directory does not exist".to_owned(),
                    ));
                }
                validate_sample_rates(
                    "local models",
                    spec.audio,
                    &[self.local_models.input_sample_rate],
                    &[self.local_models.output_sample_rate],
                )?;
            }
            ProviderKind::Local => {
                if !self.local.allowed_models.contains(&spec.model) {
                    return Err(AppError::BadRequest(
                        "model is not allowed for the local provider".to_owned(),
                    ));
                }
                validate_sample_rates(
                    "local",
                    spec.audio,
                    &[self.local.input_sample_rate],
                    &[self.local.output_sample_rate],
                )?;
            }
            ProviderKind::Mock => {
                if !self.mock.enabled && !self.environment.is_production() {
                    // Tests construct a mock-enabled config directly; the env
                    // profile still refuses mock in production above.
                    return Err(AppError::Unavailable(
                        "the mock provider is disabled".to_owned(),
                    ));
                }
                if self.mock.response_after_frames == 0 || self.mock.response_audio_frames == 0 {
                    return Err(AppError::BadRequest(
                        "mock response frame counts must be greater than zero".to_owned(),
                    ));
                }
                if !(8_000..=48_000).contains(&spec.audio.input_sample_rate)
                    || !(8_000..=48_000).contains(&spec.audio.output_sample_rate)
                {
                    return Err(AppError::BadRequest(
                        "sample rates must be between 8000 and 48000 Hz".to_owned(),
                    ));
                }
            }
        }
        Ok(())
    }

    fn validate_voice(&self, spec: &SessionSpec, allowed: &[String]) -> Result<(), AppError> {
        if let Some(voice) = &spec.voice {
            if !allowed.iter().any(|value| value == voice) {
                return Err(AppError::BadRequest(
                    "the requested voice is not allowed".to_owned(),
                ));
            }
        }
        Ok(())
    }

    pub fn principal_for_key(&self, provided: &str) -> Option<&ApiKeyPrincipal> {
        self.security.api_keys.iter().find(|principal| {
            crate::security::constant_time_api_key_match(provided, &principal.key)
        })
    }

    pub fn websocket_url(&self, ticket: &str) -> String {
        match &self.server.public_base_url {
            Some(base) => format!(
                "{}/v1/voice/ws?ticket={ticket}",
                base.trim_end_matches('/')
                    .replacen("https://", "wss://", 1)
                    .replacen("http://", "ws://", 1)
            ),
            None => format!("/v1/voice/ws?ticket={ticket}"),
        }
    }

    pub fn socket_addr(&self) -> Result<SocketAddr, AppError> {
        let host = if self.server.host.eq_ignore_ascii_case("localhost") {
            IpAddr::from([127, 0, 0, 1])
        } else {
            IpAddr::from_str(&self.server.host).map_err(|_| {
                AppError::BadRequest(
                    "VOICE_DUPLEX_HOST must be an IP address or localhost".to_owned(),
                )
            })?
        };
        Ok(SocketAddr::new(host, self.server.port))
    }

    pub fn is_private_bind(&self) -> bool {
        self.socket_addr()
            .map(|address| is_loopback_or_private(address.ip()))
            .unwrap_or(false)
    }

    pub fn tool_by_name(&self, name: &str) -> Option<&ToolDefinition> {
        self.tools.definitions.iter().find(|tool| tool.name == name)
    }
}

fn validate_tool_policy(config: &ToolsConfig, policy: &ToolPolicy) -> Result<(), AppError> {
    if policy.allowed.is_empty() {
        return Err(AppError::BadRequest(
            "tool policy requires at least one allowed tool".to_owned(),
        ));
    }
    for name in &policy.allowed {
        if config.definitions.iter().all(|tool| &tool.name != name) {
            return Err(AppError::BadRequest(format!(
                "requested tool is not configured: {name}"
            )));
        }
    }
    Ok(())
}

fn validate_vad(vad: &crate::protocol::VadConfig) -> Result<(), AppError> {
    if !(0.0..=1.0).contains(&vad.threshold) || !(0.0..=1.0).contains(&vad.interruption_sensitivity)
    {
        return Err(AppError::BadRequest(
            "VAD thresholds must be between 0.0 and 1.0".to_owned(),
        ));
    }
    if !(0..=2_000).contains(&vad.prefix_padding_ms)
        || !(100..=10_000).contains(&vad.silence_duration_ms)
    {
        return Err(AppError::BadRequest(
            "VAD timing values are outside the supported range".to_owned(),
        ));
    }
    Ok(())
}

fn validate_sample_rates(
    label: &str,
    audio: AudioConfig,
    input_rates: &[u32],
    output_rates: &[u32],
) -> Result<(), AppError> {
    if !input_rates.contains(&audio.input_sample_rate)
        || !output_rates.contains(&audio.output_sample_rate)
    {
        return Err(AppError::BadRequest(format!(
            "audio sample rates do not match the {label} provider capabilities"
        )));
    }
    Ok(())
}

fn validate_ws_url(label: &str, value: &str, require_tls: bool) -> Result<(), AppError> {
    let url = Url::parse(value)
        .map_err(|_| AppError::BadRequest(format!("{label} is not a valid URL")))?;
    let secure = url.scheme() == "wss";
    let allowed_scheme = secure || (!require_tls && url.scheme() == "ws");
    if !allowed_scheme || url.host_str().is_none() {
        return Err(AppError::BadRequest(format!(
            "{label} must use {}",
            if require_tls { "wss" } else { "ws or wss" }
        )));
    }
    Ok(())
}

fn validate_http_url(label: &str, value: &str) -> Result<(), AppError> {
    let url = Url::parse(value)
        .map_err(|_| AppError::BadRequest(format!("{label} is not a valid URL")))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(AppError::BadRequest(format!(
            "{label} must use http or https"
        )));
    }
    Ok(())
}

fn validate_tool_endpoint(value: &str, allow_private: bool) -> Result<(), AppError> {
    let url = Url::parse(value)
        .map_err(|_| AppError::BadRequest("tool endpoint is not a valid URL".to_owned()))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(AppError::BadRequest(
            "tool endpoints must use http or https".to_owned(),
        ));
    }
    let host = url.host_str().unwrap_or_default();
    if !allow_private && (is_loopback_host(host) || is_private_hostname(host)) {
        return Err(AppError::BadRequest(
            "tool endpoints must not target private addresses".to_owned(),
        ));
    }
    Ok(())
}

fn derive_client_secret_url(base_url: &str) -> String {
    let http = base_url
        .replacen("wss://", "https://", 1)
        .replacen("ws://", "http://", 1);
    format!("{}/client_secrets", http.trim_end_matches('/'))
}

fn is_loopback_url(value: &str) -> bool {
    Url::parse(value)
        .ok()
        .and_then(|url| url.host_str().map(is_loopback_host))
        .unwrap_or(false)
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<IpAddr>()
            .map(|address| address.is_loopback())
            .unwrap_or(false)
}

fn is_private_hostname(host: &str) -> bool {
    let lower = host.to_ascii_lowercase();
    lower.ends_with(".internal")
        || lower.ends_with(".local")
        || lower == "host.docker.internal"
        || lower.ends_with(".svc")
        || lower.ends_with(".cluster.local")
}

fn is_loopback_or_private(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => address.is_loopback() || address.is_private(),
        IpAddr::V6(address) => address.is_loopback() || address.is_unique_local(),
    }
}

fn parse_api_keys(value: String) -> Option<Vec<ApiKeyPrincipal>> {
    if value.trim().is_empty() {
        return None;
    }
    let principals: Vec<ApiKeyPrincipal> = value
        .split(',')
        .filter_map(|entry| {
            let mut parts = entry.splitn(4, ':');
            let principal = parts.next()?.trim();
            let tenant = parts.next()?.trim();
            let scopes = parts.next()?.trim();
            let key = parts.next()?.trim();
            if principal.is_empty() || tenant.is_empty() || key.len() < 16 {
                return None;
            }
            Some(ApiKeyPrincipal {
                key: SecretString::from(key.to_owned()),
                principal: principal.to_owned(),
                tenant: tenant.to_owned(),
                scopes: scopes
                    .split('|')
                    .map(str::trim)
                    .filter(|scope| !scope.is_empty())
                    .map(str::to_owned)
                    .collect(),
            })
        })
        .collect();
    if principals.is_empty() {
        None
    } else {
        Some(principals)
    }
}

fn load_tools() -> Result<ToolsConfig, AppError> {
    let enabled = env_bool("VOICE_DUPLEX_TOOLS_ENABLED", false);
    let file = std::env::var("VOICE_DUPLEX_TOOLS_FILE")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let mut definitions = Vec::new();
    if let Some(path) = file {
        let contents = std::fs::read_to_string(&path).map_err(|error| {
            AppError::BadRequest(format!("cannot read VOICE_DUPLEX_TOOLS_FILE: {error}"))
        })?;
        definitions = serde_json::from_str(&contents).map_err(|error| {
            AppError::BadRequest(format!("invalid VOICE_DUPLEX_TOOLS_FILE: {error}"))
        })?;
    }
    Ok(ToolsConfig {
        enabled,
        definitions,
        approval_timeout: Duration::from_secs(env_u64(
            "VOICE_DUPLEX_TOOL_APPROVAL_TIMEOUT_SECONDS",
            45,
        )),
        allow_private_endpoints: env_bool("VOICE_DUPLEX_TOOL_ALLOW_PRIVATE", true),
        max_calls_per_turn: env_usize("VOICE_DUPLEX_MAX_TOOL_CALLS_PER_TURN", 8),
    })
}

fn env_required_or_dev(
    name: &str,
    dev_mode: bool,
    development_default: &str,
) -> Result<SecretString, AppError> {
    if let Some(value) = read_secret(name) {
        return Ok(SecretString::from(value));
    }
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(SecretString::from(value)),
        _ if dev_mode => Ok(SecretString::from(development_default)),
        _ => Err(AppError::BadRequest(format!(
            "{name} is required unless VOICE_DUPLEX_ENV=development"
        ))),
    }
}

fn read_secret(name: &str) -> Option<String> {
    read_file_secret(&format!("{name}_FILE")).or_else(|| {
        std::env::var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
    })
}

fn read_file_secret(name: &str) -> Option<String> {
    let path = std::env::var(name).ok()?;
    let value = std::fs::read_to_string(path).ok()?;
    let value = value.trim().to_owned();
    if value.is_empty() { None } else { Some(value) }
}

fn env_secret_optional(primary: &str, fallback: &str) -> Option<SecretString> {
    read_secret(primary)
        .or_else(|| read_secret(fallback))
        .map(SecretString::from)
}

fn env_string(name: &str, default: String) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or(default)
}

fn env_list(name: &str, default: Vec<String>) -> Vec<String> {
    std::env::var(name)
        .ok()
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .map(str::to_owned)
                .collect::<Vec<String>>()
        })
        .filter(|items| !items.is_empty())
        .unwrap_or(default)
}

fn env_bool(name: &str, default: bool) -> bool {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_f32(name: &str, default: f32) -> f32 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_f64(name: &str, default: f64) -> f64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_u16(name: &str, default: u16) -> u16 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_u32(name: &str, default: u32) -> u32 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// Deterministic configuration for tests and local examples.
pub fn test_config() -> AppConfig {
    AppConfig {
        environment: Environment::Test,
        server: ServerConfig {
            host: "127.0.0.1".to_owned(),
            port: 8080,
            public_base_url: None,
            trust_proxy_tls: true,
        },
        security: SecurityConfig {
            api_key: SecretString::from("test-api-key-123456"),
            api_keys: vec![ApiKeyPrincipal {
                key: SecretString::from("test-api-key-123456"),
                principal: "tester".to_owned(),
                tenant: "test".to_owned(),
                scopes: vec![
                    "voice:session".to_owned(),
                    "session:renew".to_owned(),
                    "transcript:read".to_owned(),
                    "transcript:delete".to_owned(),
                    "transcript:export".to_owned(),
                ],
            }],
            ticket_secret: SecretString::from("test-ticket-secret-0123456789abcdef"),
            previous_ticket_secrets: Vec::new(),
            ticket_ttl: Duration::from_secs(30),
            ticket_epoch: 1,
            issuer: "voice-duplex".to_owned(),
            audience: "voice-duplex".to_owned(),
            max_ticket_bytes: 8 * 1024,
            replay_backend: ReplayBackend::Memory,
            require_origin: false,
            allow_public_bind: true,
        },
        limits: LimitsConfig::default(),
        rate_limits: RateLimitConfig {
            api_requests_per_second: 1_000.0,
            api_burst: 1_000,
            ticket_requests_per_minute: 6_000.0,
            ticket_burst: 1_000,
            connections_per_minute: 6_000.0,
            connection_burst: 1_000,
        },
        quotas: QuotaConfig {
            enforce: false,
            ..QuotaConfig::default()
        },
        store: StoreConfig::default(),
        transcripts: TranscriptConfig::default(),
        tools: ToolsConfig::default(),
        resilience: ResilienceConfig::default(),
        openai: OpenAiConfig {
            api_key: None,
            base_url: "wss://api.openai.com/v1/realtime".to_owned(),
            default_model: "gpt-realtime".to_owned(),
            allowed_models: vec!["gpt-realtime".to_owned()],
            allowed_voices: vec!["alloy".to_owned(), "marin".to_owned()],
            voice: "alloy".to_owned(),
            input_sample_rate: 24_000,
            output_sample_rate: 24_000,
            send_beta_header: false,
            transcription_model: "gpt-4o-mini-transcribe".to_owned(),
            enable_input_transcription: true,
            noise_reduction: None,
            client_secret_url: "https://api.openai.com/v1/realtime/client_secrets".to_owned(),
        },
        gemini: GeminiConfig {
            api_key: None,
            base_url: "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent".to_owned(),
            allowed_models: vec![
                "gemini-2.5-flash-native-audio-preview-12-2025".to_owned(),
                "gemini-3.1-flash-live-preview".to_owned(),
            ],
            allowed_voices: vec!["Kore".to_owned(), "Puck".to_owned()],
            voice: "Kore".to_owned(),
            system_instruction: "You are a helpful, concise voice assistant.".to_owned(),
            input_sample_rate: 16_000,
            output_sample_rate: 24_000,
            flush_on_input_pause: true,
            activity_handling: "start_of_activity_interrupts".to_owned(),
            auth_token_url:
                "https://generativelanguage.googleapis.com/v1alpha/auth_tokens".to_owned(),
            direct_enabled: false,
        },
        haru: None,
        local_models: LocalModelsConfig {
            stt_provider: "zipformer".to_owned(),
            stt_model_dir: "../voice_agents/models/stt/moonshine-tiny-int8".to_owned(),
            zipformer_model_dir: "../voice_agents/models/stt/zipformer-streaming-en-20m"
                .to_owned(),
            stt_threads: 2,
            vad_silence_ms: 200,
            llm_base_url: "http://127.0.0.1:18088/v1".to_owned(),
            llm_model: "local".to_owned(),
            llm_max_tokens: 160,
            llm_timeout: Duration::from_secs(30),
            tts_provider: "kitten".to_owned(),
            tts_base_url: "http://127.0.0.1:58014".to_owned(),
            tts_voice: "eleanor".to_owned(),
            tts_speed: 1.0,
            tts_timeout: Duration::from_secs(30),
            system_instruction: "You are a helpful, concise voice assistant.".to_owned(),
            max_history_turns: 8,
            input_sample_rate: 16_000,
            output_sample_rate: 24_000,
            normalize_spoken_text: true,
            max_response_bytes: 256 * 1024,
            warmup_on_start: false,
            dedicated_inference_thread: true,
        },
        local: LocalConfig {
            base_url: "ws://127.0.0.1:9001/voice".to_owned(),
            allowed_models: vec!["default".to_owned()],
            input_sample_rate: 24_000,
            output_sample_rate: 24_000,
            bearer_token: None,
            require_tls: false,
        },
        mock: MockConfig {
            enabled: true,
            response_after_frames: 2,
            response_audio_frames: 3,
            frame_duration_ms: 10,
        },
        cors_origins: Vec::new(),
        required_providers: Vec::new(),
    }
}

pub fn provider_from_str(value: &str) -> Option<ProviderKind> {
    match value.trim().to_ascii_lowercase().as_str() {
        "openai_realtime" | "openai" => Some(ProviderKind::OpenAIRealtime),
        "gemini_live" | "gemini" => Some(ProviderKind::GeminiLive),
        "local_models" => Some(ProviderKind::LocalModels),
        "haru" => Some(ProviderKind::Haru),
        "local" => Some(ProviderKind::Local),
        "mock" => Some(ProviderKind::Mock),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(provider: ProviderKind, model: &str) -> SessionSpec {
        SessionSpec {
            provider,
            model: model.to_owned(),
            audio: AudioConfig {
                input_sample_rate: 24_000,
                output_sample_rate: 24_000,
                channels: 1,
            },
            ..SessionSpec::default()
        }
    }

    #[test]
    fn test_configuration_is_valid() {
        test_config().validate().expect("valid test config");
    }

    #[test]
    fn gemini_validation_requires_credentials_and_native_sample_rates() {
        let mut config = test_config();
        let spec = SessionSpec {
            provider: ProviderKind::GeminiLive,
            model: "gemini-2.5-flash-native-audio-preview-12-2025".to_owned(),
            audio: AudioConfig {
                input_sample_rate: 16_000,
                output_sample_rate: 24_000,
                channels: 1,
            },
            ..SessionSpec::default()
        };
        assert!(config.validate_session(&spec).is_err());
        config.gemini.api_key = Some(SecretString::from("test-gemini-key"));
        assert!(config.validate_session(&spec).is_ok());
    }

    #[test]
    fn session_validation_enforces_audio_constraints() {
        let config = test_config();
        let mut spec = spec(ProviderKind::Mock, "development-model");
        assert!(config.validate_session(&spec).is_ok());

        spec.audio.channels = 2;
        assert!(config.validate_session(&spec).is_err());
    }

    #[test]
    fn production_rejects_documented_defaults() {
        let mut config = test_config();
        config.environment = Environment::Production;
        config.security.allow_public_bind = true;
        config.mock.enabled = false;
        assert!(config.validate().is_err());

        config.security.api_key = SecretString::from("a".repeat(40));
        config.security.api_keys = vec![ApiKeyPrincipal {
            key: SecretString::from("b".repeat(40)),
            principal: "service".to_owned(),
            tenant: "default".to_owned(),
            scopes: vec!["voice:session".to_owned()],
        }];
        config.security.ticket_secret = SecretString::from("c".repeat(40));
        assert!(config.validate().is_ok());
    }

    #[test]
    fn sample_rates_are_provider_specific() {
        let mut config = test_config();
        config.openai.api_key = Some(SecretString::from("key"));
        let mut openai = spec(ProviderKind::OpenAIRealtime, "gpt-realtime");
        openai.audio.input_sample_rate = 16_000;
        assert!(config.validate_session(&openai).is_err());
        openai.audio.input_sample_rate = 24_000;
        assert!(config.validate_session(&openai).is_ok());
    }

    #[test]
    fn tool_policies_cannot_escalate_beyond_server_configuration() {
        let mut config = test_config();
        config.tools.enabled = true;
        config.tools.definitions.push(ToolDefinition {
            name: "lookup".to_owned(),
            description: "lookup".to_owned(),
            parameters: serde_json::json!({"type": "object"}),
            endpoint: "http://127.0.0.1:9000/tool".to_owned(),
            method: "POST".to_owned(),
            require_approval: false,
            timeout: Duration::from_secs(5),
            max_response_bytes: 1024,
            headers: BTreeMap::new(),
        });
        let mut session = spec(ProviderKind::Mock, "default");
        session.tools = ToolPolicy {
            enabled: true,
            allowed: vec!["admin".to_owned()],
        };
        assert!(config.validate_session(&session).is_err());
        session.tools.allowed = vec!["lookup".to_owned()];
        assert!(config.validate_session(&session).is_ok());
    }
}
