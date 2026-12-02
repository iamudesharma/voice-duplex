/// Emit a structured security audit event. Callers must never include raw
/// audio, transcripts, tickets, API keys, or full provider URLs in `detail`.
pub fn audit_event(
    action: &str,
    outcome: &str,
    principal: Option<&str>,
    tenant: Option<&str>,
    session_id: Option<&str>,
    detail: &str,
) {
    tracing::info!(
        audit = true,
        action,
        outcome,
        principal = principal.unwrap_or("-"),
        tenant = tenant.unwrap_or("-"),
        session_id = session_id.unwrap_or("-"),
        detail,
        "security audit"
    );
}
