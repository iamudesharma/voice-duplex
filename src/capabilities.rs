//! Capability negotiation.
//!
//! A backend declares what it can do once; a session spec declares what it
//! needs. Negotiation happens before a ticket is issued so an unsatisfiable
//! session is rejected with a typed error instead of silently degrading.

use serde::Serialize;

use crate::config::AppConfig;
use crate::error::AppError;
use crate::protocol::{
    CAPABILITY_RESUME, CAPABILITY_TEXT_INPUT, CAPABILITY_TOOL_CALLING,
    CAPABILITY_TRANSCRIPT_EXPORT, ProviderKind, SessionSpec, TransportPreference, TurnDetection,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Maturity {
    Ga,
    Preview,
    Experimental,
}

impl Maturity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ga => "ga",
            Self::Preview => "preview",
            Self::Experimental => "experimental",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolSupport {
    Native,
    ServerOnly,
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptSupport {
    NativeStream,
    Stt,
    None,
}

/// What a backend can actually do in this deployment. Transports reflect the
/// paths this service implements, not every path a provider offers.
#[derive(Clone, Debug, Serialize)]
pub struct CapabilitySet {
    pub provider: ProviderKind,
    pub transports: Vec<&'static str>,
    pub turn_detection: Vec<TurnDetection>,
    pub tools: ToolSupport,
    pub transcripts: TranscriptSupport,
    pub text_input: bool,
    pub text_only: bool,
    pub resume: &'static str,
    pub recording: bool,
    /// `edge` means the client must deliver the sample rates declared in the
    /// session spec; `adapter` means the backend resamples.
    pub resample_owner: &'static str,
    pub maturity: Maturity,
}

impl CapabilitySet {
    pub fn for_provider(provider: ProviderKind) -> Self {
        match provider {
            ProviderKind::OpenAIRealtime => Self {
                provider,
                transports: vec!["direct_webrtc", "hairpin_ws"],
                turn_detection: vec![TurnDetection::ServerVad, TurnDetection::ClientVad],
                tools: ToolSupport::Native,
                transcripts: TranscriptSupport::NativeStream,
                text_input: true,
                text_only: true,
                resume: "context_replay",
                recording: false,
                resample_owner: "edge",
                maturity: Maturity::Ga,
            },
            ProviderKind::GeminiLive => Self {
                provider,
                transports: vec!["direct_ws", "hairpin_ws"],
                turn_detection: vec![TurnDetection::ServerVad, TurnDetection::ClientVad],
                tools: ToolSupport::Native,
                transcripts: TranscriptSupport::NativeStream,
                text_input: true,
                text_only: true,
                resume: "context_replay",
                recording: false,
                resample_owner: "edge",
                maturity: Maturity::Preview,
            },
            ProviderKind::Haru => Self {
                provider,
                transports: vec!["local_ws"],
                turn_detection: vec![TurnDetection::Continuous],
                tools: ToolSupport::None,
                transcripts: TranscriptSupport::NativeStream,
                text_input: false,
                text_only: false,
                resume: "none",
                recording: false,
                resample_owner: "adapter",
                maturity: Maturity::Preview,
            },
            ProviderKind::LocalModels => Self {
                provider,
                transports: vec!["local_ws"],
                turn_detection: vec![TurnDetection::ServerVad, TurnDetection::ClientVad],
                tools: ToolSupport::None,
                transcripts: TranscriptSupport::Stt,
                text_input: false,
                text_only: true,
                resume: "context_replay",
                recording: false,
                resample_owner: "edge",
                maturity: Maturity::Preview,
            },
            ProviderKind::Local => Self {
                provider,
                transports: vec!["local_ws"],
                turn_detection: vec![TurnDetection::ServerVad, TurnDetection::ClientVad],
                tools: ToolSupport::None,
                transcripts: TranscriptSupport::NativeStream,
                text_input: true,
                text_only: true,
                resume: "context_replay",
                recording: false,
                resample_owner: "edge",
                maturity: Maturity::Experimental,
            },
            ProviderKind::Mock => Self {
                provider,
                transports: vec!["local_ws"],
                turn_detection: vec![TurnDetection::ServerVad, TurnDetection::ClientVad],
                tools: ToolSupport::ServerOnly,
                transcripts: TranscriptSupport::NativeStream,
                text_input: true,
                text_only: true,
                resume: "context_replay",
                recording: false,
                resample_owner: "edge",
                maturity: Maturity::Experimental,
            },
        }
    }

    pub fn supports_turn_detection(&self, turn_detection: TurnDetection) -> bool {
        self.turn_detection.contains(&turn_detection)
    }

    /// Stable, client-visible capability names. Provider-native events are not
    /// part of this vocabulary.
    pub fn names(&self) -> Vec<String> {
        let mut names = Vec::new();
        if self.tools != ToolSupport::None {
            names.push(CAPABILITY_TOOL_CALLING.to_owned());
        }
        if self.turn_detection.contains(&TurnDetection::Continuous) {
            names.push("turn_detection:continuous".to_owned());
        }
        if self.text_input {
            names.push(CAPABILITY_TEXT_INPUT.to_owned());
        }
        if self.transcripts != TranscriptSupport::None {
            names.push(CAPABILITY_TRANSCRIPT_EXPORT.to_owned());
        }
        if self.resume != "none" {
            names.push(CAPABILITY_RESUME.to_owned());
        }
        for transport in &self.transports {
            names.push(format!("transport:{transport}"));
        }
        names.push(format!("resample:{}", self.resample_owner));
        names.push(format!("maturity:{}", self.maturity.as_str()));
        names.push(match self.transcripts {
            TranscriptSupport::NativeStream => "transcripts:native_stream".to_owned(),
            TranscriptSupport::Stt => "transcripts:stt".to_owned(),
            TranscriptSupport::None => "transcripts:none".to_owned(),
        });
        names
    }
}

#[derive(Clone, Debug)]
pub struct NegotiatedPlan {
    pub capabilities: CapabilitySet,
    pub names: Vec<String>,
    pub transport: &'static str,
}

/// Pure transport selection. Credential minting happens later; if the caller
/// asked for `auto`, a minting failure may still fall back to hairpin.
pub fn select_transport(config: &AppConfig, spec: &SessionSpec) -> Result<&'static str, AppError> {
    let capabilities = CapabilitySet::for_provider(spec.provider);
    let hairpin = capabilities.transports.contains(&"hairpin_ws");
    let local = capabilities.transports.contains(&"local_ws");
    let direct = direct_transport(config, spec.provider);

    let selected = match spec.transport_preference {
        TransportPreference::Local => {
            if local {
                "local_ws"
            } else {
                return Err(AppError::BadRequest(format!(
                    "capability_unsatisfied: {} has no local transport",
                    spec.provider.as_str()
                )));
            }
        }
        TransportPreference::Hairpin => {
            if hairpin {
                "hairpin_ws"
            } else {
                return Err(AppError::BadRequest(format!(
                    "capability_unsatisfied: {} has no hairpin transport",
                    spec.provider.as_str()
                )));
            }
        }
        TransportPreference::Direct => match direct {
            Some(transport) => transport,
            None => {
                return Err(AppError::BadRequest(format!(
                    "capability_unsatisfied: {} has no enabled direct transport",
                    spec.provider.as_str()
                )));
            }
        },
        TransportPreference::Auto => {
            if requires_hairpin(config, spec) {
                if hairpin {
                    "hairpin_ws"
                } else {
                    return Err(AppError::BadRequest(format!(
                        "capability_unsatisfied: {} cannot store transcripts server-side",
                        spec.provider.as_str()
                    )));
                }
            } else if let Some(transport) = direct {
                transport
            } else if hairpin {
                "hairpin_ws"
            } else if local {
                "local_ws"
            } else {
                return Err(AppError::BadRequest(format!(
                    "capability_unsatisfied: {} has no usable transport",
                    spec.provider.as_str()
                )));
            }
        }
    };
    Ok(selected)
}

fn direct_transport(config: &AppConfig, provider: ProviderKind) -> Option<&'static str> {
    match provider {
        ProviderKind::OpenAIRealtime => Some("direct_webrtc"),
        // Direct Gemini uses preview ephemeral tokens; it stays opt-in.
        ProviderKind::GeminiLive if config.gemini.direct_enabled => Some("direct_ws"),
        _ => None,
    }
}

fn requires_hairpin(config: &AppConfig, spec: &SessionSpec) -> bool {
    // Direct media bypasses the server, so durable transcripts would be
    // unobservable. Local and hairpin-only backends already satisfy this.
    let durable_transcripts = config.transcripts.enabled
        && spec.recording_consent
        && direct_transport(config, spec.provider).is_some();
    let forced = spec
        .metadata
        .get("transport")
        .is_some_and(|value| value == "hairpin");
    durable_transcripts || forced
}

/// Rejects a spec that the selected backend cannot satisfy. This is a hard
/// error: the caller must choose a different provider, not a degraded mode.
pub fn negotiate(config: &AppConfig, spec: &SessionSpec) -> Result<NegotiatedPlan, AppError> {
    let capabilities = CapabilitySet::for_provider(spec.provider);

    if !capabilities.supports_turn_detection(spec.turn_detection) {
        return Err(AppError::BadRequest(format!(
            "capability_unsatisfied: {} does not support the requested turn detection mode",
            spec.provider.as_str()
        )));
    }
    if spec.tools.enabled && capabilities.tools == ToolSupport::None {
        return Err(AppError::BadRequest(format!(
            "capability_unsatisfied: {} cannot execute tools",
            spec.provider.as_str()
        )));
    }
    if spec.tools.enabled && (!spec.tools.allowed.is_empty()) {
        for name in &spec.tools.allowed {
            if config.tool_by_name(name).is_none() {
                return Err(AppError::BadRequest(format!(
                    "capability_unsatisfied: tool {name} is not configured"
                )));
            }
        }
    }
    if spec.text_only && !capabilities.text_only {
        return Err(AppError::BadRequest(format!(
            "capability_unsatisfied: {} cannot run in text-only mode",
            spec.provider.as_str()
        )));
    }
    if config.environment.is_production() && capabilities.maturity == Maturity::Experimental {
        return Err(AppError::BadRequest(format!(
            "capability_unsatisfied: {} is experimental and cannot serve production traffic",
            spec.provider.as_str()
        )));
    }

    let names = capabilities.names();
    Ok(NegotiatedPlan {
        capabilities,
        names,
        transport: select_transport(config, spec)?,
    })
}

/// The media transport this service actually uses for a provider. Direct
/// client-to-provider transports are a later phase; hairpin is the default for
/// cloud providers and local for in-process/loopback pipelines.
pub fn transport_for(provider: ProviderKind) -> &'static str {
    match provider {
        ProviderKind::OpenAIRealtime | ProviderKind::GeminiLive => "hairpin_ws",
        ProviderKind::Haru
        | ProviderKind::LocalModels
        | ProviderKind::Local
        | ProviderKind::Mock => "local_ws",
    }
}

/// Capability names for a session that has already been negotiated. Used by the
/// WebSocket runtime, which must not re-run policy decisions.
pub fn names_for(provider: ProviderKind) -> Vec<String> {
    CapabilitySet::for_provider(provider).names()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::test_config;

    #[test]
    fn haru_requires_continuous_audio_and_does_not_negotiate_resume() {
        let config = test_config();
        let mut spec = SessionSpec {
            provider: ProviderKind::Haru,
            model: "haru-4b-q4_k".to_owned(),
            ..SessionSpec::default()
        };
        assert!(negotiate(&config, &spec).is_err());

        spec.turn_detection = TurnDetection::Continuous;
        let plan = negotiate(&config, &spec).expect("continuous session");
        assert_eq!(plan.transport, "local_ws");
        assert!(plan.names.contains(&"turn_detection:continuous".to_owned()));
        assert!(!plan.names.iter().any(|name| name == CAPABILITY_RESUME));
        assert!(!plan.capabilities.text_input);

        spec.provider = ProviderKind::LocalModels;
        assert!(negotiate(&config, &spec).is_err());
    }

    #[test]
    fn mock_capabilities_are_reported() {
        let mut config = test_config();
        config.mock.enabled = true;
        let spec = SessionSpec {
            provider: ProviderKind::Mock,
            model: "default".to_owned(),
            text_only: true,
            ..SessionSpec::default()
        };
        let plan = negotiate(&config, &spec).expect("mock supports text-only");
        assert!(plan.names.iter().any(|name| name == CAPABILITY_TEXT_INPUT));
        assert!(
            plan.names
                .iter()
                .any(|name| name == "maturity:experimental")
        );
    }

    #[test]
    fn tool_requests_require_a_configured_tool() {
        let config = test_config();
        let spec = SessionSpec {
            provider: ProviderKind::Mock,
            model: "default".to_owned(),
            tools: crate::protocol::ToolPolicy {
                enabled: true,
                allowed: vec!["missing".to_owned()],
            },
            ..SessionSpec::default()
        };
        let error = negotiate(&config, &spec).expect_err("unknown tool");
        assert!(error.to_string().contains("capability_unsatisfied"));
    }

    #[test]
    fn experimental_providers_are_refused_in_production() {
        let mut config = test_config();
        config.environment = crate::config::Environment::Production;
        config.mock.enabled = true;
        let spec = SessionSpec {
            provider: ProviderKind::Mock,
            model: "default".to_owned(),
            ..SessionSpec::default()
        };
        let error = negotiate(&config, &spec).expect_err("experimental in production");
        assert!(error.to_string().contains("experimental"));
    }

    #[test]
    fn transport_selection_prefers_direct_then_honours_privacy() {
        let mut config = test_config();
        config.openai.api_key = Some(secrecy::SecretString::from("sk-server"));
        let direct = SessionSpec {
            provider: ProviderKind::OpenAIRealtime,
            model: "gpt-realtime".to_owned(),
            ..SessionSpec::default()
        };
        assert_eq!(
            negotiate(&config, &direct).unwrap().transport,
            "direct_webrtc"
        );

        // Durable transcripts force the server-observable path.
        config.transcripts.enabled = true;
        let consented = SessionSpec {
            recording_consent: true,
            ..direct.clone()
        };
        assert_eq!(
            negotiate(&config, &consented).unwrap().transport,
            "hairpin_ws"
        );

        // Local backends never have a direct path.
        let local = SessionSpec {
            provider: ProviderKind::Mock,
            model: "default".to_owned(),
            ..SessionSpec::default()
        };
        assert_eq!(negotiate(&config, &local).unwrap().transport, "local_ws");

        // Gemini direct stays off unless explicitly enabled.
        config.gemini.api_key = Some(secrecy::SecretString::from("gemini-key"));
        let gemini = SessionSpec {
            provider: ProviderKind::GeminiLive,
            model: "gemini-2.5-flash-native-audio-preview-12-2025".to_owned(),
            audio: crate::protocol::AudioConfig {
                input_sample_rate: 16_000,
                output_sample_rate: 24_000,
                channels: 1,
            },
            ..SessionSpec::default()
        };
        assert_eq!(negotiate(&config, &gemini).unwrap().transport, "hairpin_ws");
        config.gemini.direct_enabled = true;
        assert_eq!(negotiate(&config, &gemini).unwrap().transport, "direct_ws");
    }

    #[test]
    fn explicit_direct_on_a_local_backend_is_rejected() {
        let mut config = test_config();
        config.mock.enabled = true;
        let spec = SessionSpec {
            provider: ProviderKind::Mock,
            model: "default".to_owned(),
            transport_preference: crate::protocol::TransportPreference::Direct,
            ..SessionSpec::default()
        };
        let error = negotiate(&config, &spec).expect_err("no direct transport");
        assert!(error.to_string().contains("direct transport"));
    }
}
