use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};

/// Latency buckets in microseconds. Covers sub-10 ms transport work through
/// multi-second model cold starts.
const LATENCY_BUCKETS_US: [f64; 16] = [
    1_000.0,
    2_500.0,
    5_000.0,
    10_000.0,
    20_000.0,
    40_000.0,
    80_000.0,
    160_000.0,
    320_000.0,
    640_000.0,
    1_000_000.0,
    2_000_000.0,
    4_000_000.0,
    8_000_000.0,
    16_000_000.0,
    32_000_000.0,
];

#[derive(Debug)]
pub struct Histogram {
    buckets: Vec<AtomicU64>,
    sum: AtomicU64,
    count: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: LATENCY_BUCKETS_US
                .iter()
                .map(|_| AtomicU64::new(0))
                .collect(),
            sum: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }
}

impl Histogram {
    pub fn observe(&self, value_us: u64) {
        self.sum.fetch_add(value_us, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        let value = value_us as f64;
        for (index, boundary) in LATENCY_BUCKETS_US.iter().enumerate() {
            if value <= *boundary {
                self.buckets[index].fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        // +Inf is represented by the total count.
    }

    fn render(&self, output: &mut String, name: &str, help: &str, labels: &str) {
        let _ = writeln!(output, "# HELP {name} {help}");
        let _ = writeln!(output, "# TYPE {name} histogram");
        let mut cumulative = 0u64;
        for (index, boundary) in LATENCY_BUCKETS_US.iter().enumerate() {
            cumulative += self.buckets[index].load(Ordering::Relaxed);
            let seconds = boundary / 1_000_000.0;
            let _ = writeln!(
                output,
                "{name}_bucket{{{labels}le=\"{seconds:.6}\"}} {cumulative}"
            );
        }
        let total = self.count.load(Ordering::Relaxed);
        let _ = writeln!(output, "{name}_bucket{{{labels}le=\"+Inf\"}} {total}");
        let sum = self.sum.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let _ = writeln!(output, "{name}_sum{{{labels}}} {sum:.6}");
        let _ = writeln!(output, "{name}_count{{{labels}}} {total}");
    }
}

#[derive(Debug, Default)]
pub struct Metrics {
    active_sessions: AtomicUsize,
    sessions_total: AtomicU64,
    sessions_completed_total: AtomicU64,
    session_errors_total: AtomicU64,
    auth_failures_total: AtomicU64,
    input_audio_frames_total: AtomicU64,
    input_audio_bytes_total: AtomicU64,
    output_audio_frames_total: AtomicU64,
    output_audio_bytes_total: AtomicU64,
    dropped_input_frames_total: AtomicU64,
    dropped_output_frames_total: AtomicU64,
    coalesced_input_frames_total: AtomicU64,
    interruptions_total: AtomicU64,
    provider_errors_total: AtomicU64,
    tool_calls_total: AtomicU64,
    tool_failures_total: AtomicU64,
    tool_rejections_total: AtomicU64,
    ticket_issued_total: AtomicU64,
    ticket_consumed_total: AtomicU64,
    ticket_replay_rejected_total: AtomicU64,
    ticket_invalid_total: AtomicU64,
    rate_limit_rejections_total: AtomicU64,
    quota_rejections_total: AtomicU64,
    transcript_events_total: AtomicU64,
    transcript_bytes_total: AtomicU64,
    reconnect_requests_total: AtomicU64,
    draining: AtomicI64,
    active_provider_tasks: AtomicI64,
    first_audio_latency_microseconds_total: AtomicU64,
    first_audio_responses_total: AtomicU64,
    sessions_by_provider: Mutex<HashMap<String, u64>>,
    provider_errors_by_provider: Mutex<HashMap<String, u64>>,
    queue_depth: Mutex<HashMap<String, i64>>,
    first_audio_histogram: Histogram,
    response_latency: Histogram,
    provider_connect: Histogram,
    stt_latency: Histogram,
    llm_latency: Histogram,
    tts_latency: Histogram,
    haru_frame_latency: Histogram,
    turn_latency: Histogram,
}

impl Metrics {
    pub fn session_started(&self, provider: &str) {
        self.active_sessions.fetch_add(1, Ordering::Relaxed);
        self.sessions_total.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut providers) = self.sessions_by_provider.lock() {
            *providers.entry(provider.to_owned()).or_insert(0) += 1;
        }
    }

    pub fn session_finished(&self) {
        self.active_sessions.fetch_sub(1, Ordering::Relaxed);
        self.sessions_completed_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn session_error(&self) {
        self.session_errors_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn auth_failure(&self) {
        self.auth_failures_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn input_audio(&self, bytes: usize) {
        self.input_audio_frames_total
            .fetch_add(1, Ordering::Relaxed);
        self.input_audio_bytes_total
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub fn output_audio(&self, bytes: usize) {
        self.output_audio_frames_total
            .fetch_add(1, Ordering::Relaxed);
        self.output_audio_bytes_total
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub fn dropped_input(&self) {
        self.dropped_input_frames_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn coalesced_input(&self) {
        self.coalesced_input_frames_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn dropped_output(&self) {
        self.dropped_output_frames_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn interruption(&self) {
        self.interruptions_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn provider_error(&self, provider: &str, model: &str) {
        self.provider_errors_total.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut providers) = self.provider_errors_by_provider.lock() {
            let key = format!("{provider}/{model}");
            *providers.entry(key).or_insert(0) += 1;
        }
    }

    pub fn provider_task_started(&self) {
        self.active_provider_tasks.fetch_add(1, Ordering::Relaxed);
    }

    pub fn provider_task_finished(&self) {
        self.active_provider_tasks.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn provider_connect(&self, provider: &str, success: bool, microseconds: u64) {
        self.provider_connect.observe(microseconds);
        if !success {
            self.provider_error(provider, "-");
        }
    }

    pub fn first_audio_latency(&self, microseconds: u64) {
        self.first_audio_latency_microseconds_total
            .fetch_add(microseconds, Ordering::Relaxed);
        self.first_audio_responses_total
            .fetch_add(1, Ordering::Relaxed);
        self.first_audio_histogram.observe(microseconds);
    }

    pub fn response_latency(&self, microseconds: u64) {
        self.response_latency.observe(microseconds);
        self.turn_latency.observe(microseconds);
    }

    pub fn stage_latency(&self, stage: &str, microseconds: u64) {
        match stage {
            "stt" => self.stt_latency.observe(microseconds),
            "llm" => self.llm_latency.observe(microseconds),
            "tts" => self.tts_latency.observe(microseconds),
            "haru_frame" => self.haru_frame_latency.observe(microseconds),
            _ => {}
        }
    }

    pub fn tool_call(&self, success: bool) {
        self.tool_calls_total.fetch_add(1, Ordering::Relaxed);
        if !success {
            self.tool_failures_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn tool_rejected(&self) {
        self.tool_rejections_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn ticket_issued(&self) {
        self.ticket_issued_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn ticket_consumed(&self) {
        self.ticket_consumed_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn ticket_replay_rejected(&self) {
        self.ticket_replay_rejected_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn ticket_invalid(&self) {
        self.ticket_invalid_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn rate_limit_rejection(&self, kind: &str) {
        self.rate_limit_rejections_total
            .fetch_add(1, Ordering::Relaxed);
        tracing::warn!(limiter = kind, "rate limit rejection");
    }

    pub fn quota_rejection(&self) {
        self.quota_rejections_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn transcript_event(&self, bytes: usize) {
        self.transcript_events_total.fetch_add(1, Ordering::Relaxed);
        self.transcript_bytes_total
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub fn reconnect_request(&self) {
        self.reconnect_requests_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_draining(&self, draining: bool) {
        self.draining
            .store(if draining { 1 } else { 0 }, Ordering::Relaxed);
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Relaxed) != 0
    }

    pub fn active_sessions(&self) -> usize {
        self.active_sessions.load(Ordering::Relaxed)
    }

    pub fn set_queue_depth(&self, provider: &str, direction: &str, depth: i64) {
        if let Ok(mut queue) = self.queue_depth.lock() {
            queue.insert(format!("{provider}:{direction}"), depth);
        }
    }

    pub fn render_prometheus(&self) -> String {
        let mut output = String::with_capacity(8 * 1024);
        let counters: [(&str, &str, u64); 20] = [
            (
                "voice_duplex_sessions_total",
                "Total accepted voice sessions.",
                self.sessions_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_sessions_completed_total",
                "Total closed voice sessions.",
                self.sessions_completed_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_session_errors_total",
                "Sessions closed because of an error.",
                self.session_errors_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_auth_failures_total",
                "Rejected API authentication attempts.",
                self.auth_failures_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_input_audio_frames_total",
                "Accepted input audio frames.",
                self.input_audio_frames_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_input_audio_bytes_total",
                "Accepted input PCM bytes.",
                self.input_audio_bytes_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_output_audio_frames_total",
                "Sent output audio frames.",
                self.output_audio_frames_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_output_audio_bytes_total",
                "Sent output PCM bytes.",
                self.output_audio_bytes_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_dropped_input_frames_total",
                "Rejected duplicate or stale input frames.",
                self.dropped_input_frames_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_coalesced_input_frames_total",
                "Input frames dropped to relieve provider backpressure.",
                self.coalesced_input_frames_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_dropped_output_frames_total",
                "Output frames dropped because the client stalled.",
                self.dropped_output_frames_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_interruptions_total",
                "Assistant responses interrupted by user speech.",
                self.interruptions_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_provider_errors_total",
                "Voice provider failures.",
                self.provider_errors_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_tool_calls_total",
                "Executed tool calls.",
                self.tool_calls_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_tool_failures_total",
                "Failed tool calls.",
                self.tool_failures_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_tool_rejections_total",
                "Tool calls rejected by policy or approval.",
                self.tool_rejections_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_tickets_issued_total",
                "Issued session tickets.",
                self.ticket_issued_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_tickets_consumed_total",
                "Consumed session tickets.",
                self.ticket_consumed_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_ticket_replay_rejected_total",
                "Ticket replay attempts rejected.",
                self.ticket_replay_rejected_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_ticket_invalid_total",
                "Malformed or invalid tickets rejected.",
                self.ticket_invalid_total.load(Ordering::Relaxed),
            ),
        ];
        for (name, help, value) in counters {
            let _ = writeln!(output, "# HELP {name} {help}");
            let _ = writeln!(output, "# TYPE {name} counter");
            let _ = writeln!(output, "{name} {value}");
        }
        let extra: [(&str, &str, u64); 4] = [
            (
                "voice_duplex_rate_limit_rejections_total",
                "Requests rejected by a limiter.",
                self.rate_limit_rejections_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_quota_rejections_total",
                "Requests rejected by a quota.",
                self.quota_rejections_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_transcript_events_total",
                "Durable transcript events written.",
                self.transcript_events_total.load(Ordering::Relaxed),
            ),
            (
                "voice_duplex_transcript_bytes_total",
                "Durable transcript bytes written.",
                self.transcript_bytes_total.load(Ordering::Relaxed),
            ),
        ];
        for (name, help, value) in extra {
            let _ = writeln!(output, "# HELP {name} {help}");
            let _ = writeln!(output, "# TYPE {name} counter");
            let _ = writeln!(output, "{name} {value}");
        }
        let _ = writeln!(
            output,
            "# HELP voice_duplex_active_sessions Current active voice sessions.\n\
             # TYPE voice_duplex_active_sessions gauge\n\
             voice_duplex_active_sessions {}",
            self.active_sessions.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "# HELP voice_duplex_active_provider_tasks Current provider tasks.\n\
             # TYPE voice_duplex_active_provider_tasks gauge\n\
             voice_duplex_active_provider_tasks {}",
            self.active_provider_tasks.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "# HELP voice_duplex_draining Whether the process is draining.\n\
             # TYPE voice_duplex_draining gauge\n\
             voice_duplex_draining {}",
            self.draining.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "# HELP voice_duplex_first_audio_latency_microseconds_total Sum of response-start to first-audio latency.\n\
             # TYPE voice_duplex_first_audio_latency_microseconds_total counter\n\
             voice_duplex_first_audio_latency_microseconds_total {}\n\
             # HELP voice_duplex_first_audio_responses_total Responses that emitted audio.\n\
             # TYPE voice_duplex_first_audio_responses_total counter\n\
             voice_duplex_first_audio_responses_total {}",
            self.first_audio_latency_microseconds_total
                .load(Ordering::Relaxed),
            self.first_audio_responses_total.load(Ordering::Relaxed),
        );

        if let Ok(providers) = self.sessions_by_provider.lock() {
            let _ = writeln!(
                output,
                "# HELP voice_duplex_sessions_by_provider_total Sessions by provider.\n\
                 # TYPE voice_duplex_sessions_by_provider_total counter"
            );
            for (provider, count) in providers.iter() {
                let _ = writeln!(
                    output,
                    "voice_duplex_sessions_by_provider_total{{provider=\"{}\"}} {count}",
                    escape_label(provider)
                );
            }
        }
        if let Ok(providers) = self.provider_errors_by_provider.lock() {
            let _ = writeln!(
                output,
                "# HELP voice_duplex_provider_errors_by_model_total Provider failures by provider/model.\n\
                 # TYPE voice_duplex_provider_errors_by_model_total counter"
            );
            for (provider, count) in providers.iter() {
                let _ = writeln!(
                    output,
                    "voice_duplex_provider_errors_by_model_total{{provider=\"{}\"}} {count}",
                    escape_label(provider)
                );
            }
        }
        if let Ok(queue) = self.queue_depth.lock() {
            let _ = writeln!(
                output,
                "# HELP voice_duplex_queue_depth Provider queue depth.\n\
                 # TYPE voice_duplex_queue_depth gauge"
            );
            for (key, value) in queue.iter() {
                let (provider, direction) = key.split_once(':').unwrap_or((key, "-"));
                let _ = writeln!(
                    output,
                    "voice_duplex_queue_depth{{provider=\"{}\",direction=\"{}\"}} {value}",
                    escape_label(provider),
                    escape_label(direction)
                );
            }
        }

        self.first_audio_histogram.render(
            &mut output,
            "voice_duplex_first_audio_seconds",
            "Response start to first audio.",
            "",
        );
        self.response_latency.render(
            &mut output,
            "voice_duplex_response_seconds",
            "Response start to completion.",
            "",
        );
        self.provider_connect.render(
            &mut output,
            "voice_duplex_provider_connect_seconds",
            "Provider connection time.",
            "",
        );
        self.stt_latency.render(
            &mut output,
            "voice_duplex_stt_seconds",
            "Speech-to-text latency.",
            "",
        );
        self.llm_latency
            .render(&mut output, "voice_duplex_llm_seconds", "LLM latency.", "");
        self.tts_latency.render(
            &mut output,
            "voice_duplex_tts_seconds",
            "Text-to-speech latency.",
            "",
        );
        self.haru_frame_latency.render(
            &mut output,
            "voice_duplex_haru_frame_seconds",
            "In-process Haru dialogue frame processing time.",
            "",
        );
        self.turn_latency.render(
            &mut output,
            "voice_duplex_turn_seconds",
            "End-to-end turn latency.",
            "",
        );

        if let Some((rss_kb, cpu_seconds, fds)) = process_metrics() {
            let _ = writeln!(
                output,
                "# HELP voice_duplex_process_resident_memory_kb Resident memory.\n\
                 # TYPE voice_duplex_process_resident_memory_kb gauge\n\
                 voice_duplex_process_resident_memory_kb {rss_kb}\n\
                 # HELP voice_duplex_process_cpu_seconds_total Process CPU time.\n\
                 # TYPE voice_duplex_process_cpu_seconds_total counter\n\
                 voice_duplex_process_cpu_seconds_total {cpu_seconds}\n\
                 # HELP voice_duplex_process_open_fds Open file descriptors.\n\
                 # TYPE voice_duplex_process_open_fds gauge\n\
                 voice_duplex_process_open_fds {fds}"
            );
        }
        output
    }
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn process_metrics() -> Option<(u64, f64, u64)> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let rss_kb = status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .and_then(|value| value.split_whitespace().next())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
        let fields: Vec<&str> = stat.split_whitespace().collect();
        let utime = fields
            .get(13)
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        let stime = fields
            .get(14)
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        let ticks = utime.saturating_add(stime);
        let cpu_seconds = ticks as f64 / 100.0;
        let fds = std::fs::read_dir("/proc/self/fd")
            .map(|entries| entries.count() as u64)
            .unwrap_or(0);
        Some((rss_kb, cpu_seconds, fds))
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

pub struct ActiveSessionGuard {
    metrics: std::sync::Arc<Metrics>,
}

impl ActiveSessionGuard {
    pub fn new(metrics: std::sync::Arc<Metrics>, provider: &str) -> Self {
        metrics.session_started(provider);
        Self { metrics }
    }
}

impl Drop for ActiveSessionGuard {
    fn drop(&mut self) {
        self.metrics.session_finished();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_output_contains_core_counters() {
        let metrics = Metrics::default();
        metrics.input_audio(960);
        metrics.interruption();
        metrics.provider_error("mock", "default");
        metrics.first_audio_latency(125_000);
        let output = metrics.render_prometheus();
        assert!(output.contains("voice_duplex_input_audio_bytes_total 960"));
        assert!(output.contains("voice_duplex_interruptions_total 1"));
        assert!(output.contains("voice_duplex_first_audio_seconds_bucket"));
        assert!(output.contains("voice_duplex_provider_errors_by_model_total"));
    }

    #[test]
    fn histogram_buckets_are_cumulative() {
        let histogram = Histogram::default();
        histogram.observe(500);
        histogram.observe(150_000);
        let mut output = String::new();
        histogram.render(&mut output, "h", "help", "");
        assert!(output.contains("h_bucket{le=\"0.001000\"} 1"));
        assert!(output.contains("h_bucket{le=\"0.160000\"} 2"));
        assert!(output.contains("h_count{} 2"));
    }
}
