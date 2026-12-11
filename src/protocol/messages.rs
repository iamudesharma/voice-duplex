use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Protocol version 2 introduces GA provider event mappings, scoped
/// cancellation, tool approval, request IDs and durable transcript controls.
/// Version 1 clients are rejected with an explicit `protocol_version` error.
pub const PROTOCOL_VERSION: u16 = 2;

pub const CAPABILITY_TOOL_CALLING: &str = "tool_calling";
pub const CAPABILITY_TEXT_INPUT: &str = "text_input";
pub const CAPABILITY_TRANSCRIPT_EXPORT: &str = "transcript_export";
pub const CAPABILITY_RESUME: &str = "resume";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    #[serde(rename = "openai_realtime")]
    OpenAIRealtime,
    #[serde(rename = "gemini_live")]
    GeminiLive,
    #[serde(rename = "local_models")]
    LocalModels,
    Haru,
    Local,
    #[default]
    Mock,
}

impl ProviderKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenAIRealtime => "openai_realtime",
            Self::GeminiLive => "gemini_live",
            Self::LocalModels => "local_models",
            Self::Haru => "haru",
            Self::Local => "local",
            Self::Mock => "mock",
        }
    }

    /// Providers that keep server-side conversation state and therefore need
    /// session affinity when a deployment uses more than one replica.
    pub fn requires_affinity(self) -> bool {
        matches!(
            self,
            Self::OpenAIRealtime | Self::GeminiLive | Self::LocalModels | Self::Haru
        )
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnDetection {
    #[default]
    ServerVad,
    ClientVad,
    /// The model owns turn-taking while audio flows continuously both ways.
    Continuous,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AudioConfig {
    pub input_sample_rate: u32,
    pub output_sample_rate: u32,
    pub channels: u16,
}

impl Default for AudioConfig {
    fn default() -> Self {
        Self {
            input_sample_rate: 24_000,
            output_sample_rate: 24_000,
            channels: 1,
        }
    }
}

/// Per-session voice activity detection tuning. Values are validated against
/// provider capabilities before a ticket is issued.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct VadConfig {
    /// 0.0 - 1.0 energy/speech probability threshold.
    pub threshold: f32,
    pub prefix_padding_ms: u32,
    pub silence_duration_ms: u32,
    /// 0.0 - 1.0 interruption sensitivity. Higher means the assistant stops
    /// sooner when the user speaks.
    pub interruption_sensitivity: f32,
}

impl Default for VadConfig {
    fn default() -> Self {
        Self {
            threshold: 0.5,
            prefix_padding_ms: 300,
            silence_duration_ms: 500,
            interruption_sensitivity: 0.5,
        }
    }
}

/// Client-requested tool policy. The actual tool definitions live on the
/// server; clients may only narrow the configured allowlist.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ToolPolicy {
    pub enabled: bool,
    pub allowed: Vec<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportPreference {
    #[default]
    Auto,
    Direct,
    Hairpin,
    Local,
}

/// Request body for `POST /v1/sessions` and the signed session specification.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionSpec {
    pub provider: ProviderKind,
    pub model: String,
    pub audio: AudioConfig,
    pub turn_detection: TurnDetection,
    /// Where media should flow. `auto` prefers a direct path when the provider,
    /// credentials and privacy rules allow it.
    pub transport_preference: TransportPreference,
    /// Replaces the configured default system instruction for this session.
    pub instructions: Option<String>,
    /// Optional assistant opening line. Sent as a response-creation trigger
    /// once the provider is ready.
    pub greeting: Option<String>,
    /// Provider-specific voice name. Validated against the configured voice
    /// allowlist.
    pub voice: Option<String>,
    /// BCP-47 language tag used for instructions and local TTS/STT hints.
    pub language: Option<String>,
    pub vad: VadConfig,
    pub tools: ToolPolicy,
    /// Opaque per-user conversation context key used for durable context.
    pub context_id: Option<String>,
    /// When true the client will not play audio; providers still emit text.
    pub text_only: bool,
    /// Explicit consent for durable transcript storage. Required when the
    /// deployment enables transcript storage with consent enforcement.
    pub recording_consent: bool,
    pub metadata: BTreeMap<String, String>,
}

impl Default for SessionSpec {
    fn default() -> Self {
        Self {
            provider: ProviderKind::Mock,
            model: "default".to_owned(),
            audio: AudioConfig::default(),
            turn_detection: TurnDetection::ServerVad,
            transport_preference: TransportPreference::Auto,
            instructions: None,
            greeting: None,
            voice: None,
            language: None,
            vad: VadConfig::default(),
            tools: ToolPolicy::default(),
            context_id: None,
            text_only: false,
            recording_consent: false,
            metadata: BTreeMap::new(),
        }
    }
}

pub type CreateSessionRequest = SessionSpec;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionCredential {
    /// `openai_client_secret` or `gemini_ephemeral_token`.
    pub kind: String,
    pub token: String,
    /// Provider endpoint the client should connect to.
    pub endpoint: String,
    /// Unix seconds.
    pub expires_at: i64,
    /// Transport the credential is valid for.
    pub transport: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CreateSessionResponse {
    pub session_id: String,
    pub websocket_url: String,
    pub expires_at: i64,
    pub protocol_version: u16,
    pub request_id: String,
    #[serde(default)]
    pub resume_token: Option<String>,
    /// Negotiated capability names for this session.
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// Resolved transport: `direct_webrtc`, `direct_ws`, `hairpin_ws` or
    /// `local_ws`.
    #[serde(default)]
    pub transport: String,
    #[serde(default)]
    pub provider: ProviderKind,
    #[serde(default)]
    pub model: String,
    /// Present only for direct transports.
    #[serde(default)]
    pub credential: Option<SessionCredential>,
    /// Short-lived token for the tool bridge and session-end endpoints.
    #[serde(default)]
    pub access_token: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TicketRenewalResponse {
    pub session_id: String,
    pub websocket_url: String,
    pub expires_at: i64,
    pub protocol_version: u16,
    pub request_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    #[serde(rename = "session.start")]
    SessionStart {
        protocol_version: u16,
        #[serde(default)]
        resume_token: Option<String>,
        #[serde(default)]
        capabilities: Vec<String>,
    },
    #[serde(rename = "playback.ack")]
    PlaybackAck {
        generation: u64,
        response_id: String,
        played_ms: u32,
    },
    #[serde(rename = "vad.speech_started")]
    VadSpeechStarted,
    #[serde(rename = "vad.speech_ended")]
    VadSpeechEnded,
    #[serde(rename = "response.cancel")]
    ResponseCancel {
        #[serde(default)]
        generation: Option<u64>,
        #[serde(default)]
        response_id: Option<String>,
    },
    #[serde(rename = "text.input")]
    TextInput { text: String },
    #[serde(rename = "tool.approval")]
    ToolApproval {
        call_id: String,
        approved: bool,
        #[serde(default)]
        reason: Option<String>,
    },
    #[serde(rename = "session.end")]
    SessionEnd,
}

/// Wire contract used between the Rust service and a local voice-pipeline
/// sidecar. Generation and response IDs are always scoped.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LocalClientMessage {
    #[serde(rename = "session.start")]
    SessionStart {
        protocol_version: u16,
        model: String,
        audio: AudioConfig,
        turn_detection: TurnDetection,
        #[serde(default)]
        instructions: Option<String>,
        #[serde(default)]
        language: Option<String>,
        #[serde(default)]
        tools: Vec<serde_json::Value>,
    },
    #[serde(rename = "vad.speech_started")]
    VadSpeechStarted,
    #[serde(rename = "vad.speech_ended")]
    VadSpeechEnded,
    #[serde(rename = "input.flush")]
    InputFlush,
    #[serde(rename = "response.create")]
    CreateResponse {
        #[serde(default)]
        instructions: Option<String>,
    },
    #[serde(rename = "text.input")]
    TextInput { text: String },
    #[serde(rename = "response.cancel")]
    ResponseCancel {
        generation: u64,
        #[serde(default)]
        response_id: Option<String>,
    },
    #[serde(rename = "tool.result")]
    ToolResult {
        call_id: String,
        output: serde_json::Value,
        is_error: bool,
    },
    #[serde(rename = "session.end")]
    SessionEnd,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptRole {
    User,
    Assistant,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    #[serde(rename = "session.created")]
    SessionCreated {
        protocol_version: u16,
        session_id: String,
        provider: ProviderKind,
        model: String,
        audio: AudioConfig,
        turn_detection: TurnDetection,
        #[serde(default)]
        request_id: Option<String>,
        #[serde(default)]
        capabilities: Vec<String>,
        #[serde(default)]
        transcript_storage: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        playback_cursor: Option<crate::store::PlaybackCursor>,
    },
    #[serde(rename = "session.ready")]
    SessionReady { session_id: String },
    #[serde(rename = "session.closing")]
    SessionClosing {
        reason: String,
        retryable: bool,
        #[serde(default)]
        reconnect_delay_ms: Option<u64>,
    },
    #[serde(rename = "input_audio.started")]
    InputAudioStarted,
    #[serde(rename = "input_audio.stopped")]
    InputAudioStopped,
    #[serde(rename = "transcript.delta")]
    TranscriptDelta {
        generation: u64,
        response_id: Option<String>,
        role: TranscriptRole,
        text: String,
        #[serde(default)]
        final_chunk: bool,
    },
    #[serde(rename = "response.created")]
    ResponseCreated {
        generation: u64,
        response_id: String,
    },
    #[serde(rename = "response.done")]
    ResponseDone {
        generation: u64,
        response_id: String,
        status: String,
    },
    #[serde(rename = "audio.cleared")]
    AudioCleared {
        generation: u64,
        #[serde(default)]
        response_id: Option<String>,
    },
    #[serde(rename = "tool.approval_required")]
    ToolApprovalRequired {
        call_id: String,
        name: String,
        arguments: serde_json::Value,
        expires_in_ms: u64,
    },
    #[serde(rename = "tool.call")]
    ToolCall {
        call_id: String,
        name: String,
        arguments: serde_json::Value,
    },
    #[serde(rename = "tool.result")]
    ToolResult {
        call_id: String,
        name: String,
        status: String,
    },
    #[serde(rename = "text.fallback")]
    TextFallback {
        generation: u64,
        response_id: String,
        text: String,
    },
    #[serde(rename = "error")]
    Error {
        code: String,
        message: String,
        retryable: bool,
        #[serde(default)]
        request_id: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_messages_use_the_expected_tags() {
        let value = serde_json::to_value(ClientMessage::ResponseCancel {
            generation: Some(4),
            response_id: Some("resp_1".to_owned()),
        })
        .expect("serialize");
        assert_eq!(value["type"], "response.cancel");
        assert_eq!(value["generation"], 4);
        assert_eq!(value["response_id"], "resp_1");
    }

    #[test]
    fn provider_names_are_stable() {
        let value = serde_json::to_value(ProviderKind::OpenAIRealtime).expect("serialize");
        assert_eq!(value, "openai_realtime");
    }

    #[test]
    fn session_spec_is_backward_compatible() {
        let spec: SessionSpec = serde_json::from_str(
            r#"{"provider":"mock","model":"default","audio":{"input_sample_rate":24000,"output_sample_rate":24000,"channels":1}}"#,
        )
        .expect("deserialize legacy session");
        assert_eq!(spec.provider, ProviderKind::Mock);
        assert_eq!(spec.vad, VadConfig::default());
        assert!(!spec.tools.enabled);
        assert!(!spec.recording_consent);
    }
}
