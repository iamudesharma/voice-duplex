use std::sync::Arc;

use voice_duplex::protocol::{ProviderKind, SessionSpec, TranscriptRole};
use voice_duplex::store::{
    MemoryVoiceStore, SessionStatus, SqliteVoiceStore, StoreError, StoredSession, StoredTicket,
    TicketOutcome, TranscriptRow, UsageEvent, VoiceStore,
};

fn session(id: &str) -> StoredSession {
    StoredSession {
        session_id: id.to_owned(),
        principal: "tester".to_owned(),
        tenant: "test".to_owned(),
        provider: ProviderKind::Mock,
        model: "default".to_owned(),
        context_id: Some("conversation-1".to_owned()),
        request_id: "request-1".to_owned(),
        status: SessionStatus::Created,
        transport: None,
        spec: SessionSpec::default(),
        created_at_ms: 1_000,
        started_at_ms: None,
        ended_at_ms: None,
        ended_reason: None,
    }
}

fn usage(session_id: &str, provider: ProviderKind, ms: u64, cents: u64) -> UsageEvent {
    UsageEvent {
        tenant: "test".to_owned(),
        session_id: session_id.to_owned(),
        generation: 0,
        provider,
        model: "default".to_owned(),
        input_tokens: 10,
        output_tokens: 20,
        audio_ms: ms,
        tts_chars: 40,
        tool_calls: 1,
        session_ms: ms,
        cents,
        ts_ms: 2_000,
    }
}

async fn contract(store: Arc<dyn VoiceStore>) {
    store.migrate().await.expect("migrate");

    store
        .create_session(&session("s1"))
        .await
        .expect("create session");
    let stored = store
        .get_session("s1")
        .await
        .expect("get")
        .expect("session exists");
    assert_eq!(stored.status, SessionStatus::Created);
    assert_eq!(stored.spec.provider, ProviderKind::Mock);
    assert_eq!(store.active_sessions("test").await.unwrap(), 1);

    store
        .set_transport("s1", "local_ws", ProviderKind::Mock, "default")
        .await
        .expect("transport");
    store
        .mark_live("s1", ProviderKind::Mock, "default", 1_100)
        .await
        .expect("live");
    let stored = store.get_session("s1").await.unwrap().expect("session");
    assert_eq!(stored.status, SessionStatus::Live);
    assert_eq!(stored.transport.as_deref(), Some("local_ws"));
    assert_eq!(stored.started_at_ms, Some(1_100));

    store
        .append_transcript(&TranscriptRow {
            session_id: "s1".to_owned(),
            generation: 1,
            role: TranscriptRole::Assistant,
            text: "hello".to_owned(),
            final_chunk: true,
            response_id: Some("resp_1".to_owned()),
            ts_ms: 1_200,
        })
        .await
        .expect("transcript");

    store
        .record_usage(&usage("s1", ProviderKind::Mock, 1_000, 6))
        .await
        .expect("usage");
    // Reconnects add their own delta to the same (session, generation,
    // provider, model) row instead of double-billing the whole session.
    store
        .record_usage(&usage("s1", ProviderKind::Mock, 500, 3))
        .await
        .expect("usage again");
    let totals = store.usage_totals("test", "s1").await.expect("totals");
    assert_eq!(totals.events, 1);
    assert_eq!(totals.session_ms, 1_500);
    assert_eq!(totals.cents, 9);
    assert_eq!(totals.tool_calls, 2);

    store
        .put_ticket(&StoredTicket {
            jti: "ticket-1".to_owned(),
            session_id: "s1".to_owned(),
            tenant: "test".to_owned(),
            principal: "tester".to_owned(),
            expires_at_ms: 10_000,
        })
        .await
        .expect("put ticket");
    assert_eq!(
        store.consume_ticket("ticket-1", 2_000).await.unwrap(),
        TicketOutcome::Accepted
    );
    assert_eq!(
        store.consume_ticket("ticket-1", 2_000).await.unwrap(),
        TicketOutcome::Replayed
    );
    assert_eq!(
        store.consume_ticket("missing", 2_000).await.unwrap(),
        TicketOutcome::Unknown
    );
    store
        .put_ticket(&StoredTicket {
            jti: "ticket-2".to_owned(),
            session_id: "s1".to_owned(),
            tenant: "test".to_owned(),
            principal: "tester".to_owned(),
            expires_at_ms: 1_000,
        })
        .await
        .expect("put expired ticket");
    assert_eq!(
        store.consume_ticket("ticket-2", 2_000).await.unwrap(),
        TicketOutcome::Expired
    );

    store
        .finish_session("s1", SessionStatus::Ended, "completed", 3_000)
        .await
        .expect("finish");
    let stored = store.get_session("s1").await.unwrap().expect("session");
    assert_eq!(stored.status, SessionStatus::Ended);
    assert_eq!(stored.ended_at_ms, Some(3_000));
    assert_eq!(stored.ended_reason.as_deref(), Some("completed"));
    assert_eq!(store.active_sessions("test").await.unwrap(), 0);

    // A dropped transport is resumable until the reconnect window closes.
    store.create_session(&session("s2")).await.unwrap();
    store
        .mark_live("s2", ProviderKind::Mock, "default", 4_000)
        .await
        .unwrap();
    store
        .finish_session("s2", SessionStatus::Draining, "awaiting_resume", 5_000)
        .await
        .unwrap();
    assert_eq!(store.active_sessions("test").await.unwrap(), 1);
    assert_eq!(
        store
            .expire_stale(5_000 + 900_000, 3_600_000, 900_000)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .expire_stale(5_001 + 900_000, 3_600_000, 900_000)
            .await
            .unwrap(),
        1
    );
    let stored = store.get_session("s2").await.unwrap().expect("session");
    assert_eq!(stored.status, SessionStatus::Ended);
    assert_eq!(stored.ended_reason.as_deref(), Some("resume_expired"));
    assert_eq!(store.active_sessions("test").await.unwrap(), 0);

    // Resuming a draining session reactivates it and clears the end fields.
    store
        .finish_session("s2", SessionStatus::Draining, "awaiting_resume", 6_000)
        .await
        .unwrap();
    store
        .mark_live("s2", ProviderKind::Mock, "default", 6_100)
        .await
        .unwrap();
    let stored = store.get_session("s2").await.unwrap().expect("session");
    assert_eq!(stored.status, SessionStatus::Live);
    assert_eq!(stored.ended_at_ms, None);
    assert_eq!(stored.ended_reason, None);

    // Live sessions that exceed their maximum duration are swept too.
    assert_eq!(
        store
            .expire_stale(6_101 + 5_000, 5_000, 900_000)
            .await
            .unwrap(),
        1
    );
    let stored = store.get_session("s2").await.unwrap().expect("session");
    assert_eq!(stored.status, SessionStatus::Ended);
    assert_eq!(stored.ended_reason.as_deref(), Some("session_timeout"));
}

#[tokio::test]
async fn memory_store_satisfies_the_contract() {
    contract(Arc::new(MemoryVoiceStore::new())).await;
}

#[tokio::test]
async fn sqlite_store_satisfies_the_contract() {
    let store = SqliteVoiceStore::new("sqlite::memory:", 1).expect("sqlite store");
    contract(Arc::new(store)).await;
}

#[tokio::test]
#[ignore = "requires VOICE_DUPLEX_TEST_POSTGRES_URL"]
async fn postgres_store_satisfies_the_contract() {
    let url = std::env::var("VOICE_DUPLEX_TEST_POSTGRES_URL")
        .expect("set VOICE_DUPLEX_TEST_POSTGRES_URL");
    let store = voice_duplex::store::PostgresVoiceStore::new(&url, 2).expect("postgres store");
    // Use a fresh tenant so repeated runs do not collide.
    let tenant = format!("contract-{}", uuid::Uuid::new_v4());
    contract_with_tenant(Arc::new(store), &tenant).await;
}

async fn contract_with_tenant(store: Arc<dyn VoiceStore>, tenant: &str) {
    store.migrate().await.expect("migrate");
    let mut session = session("postgres-s1");
    session.tenant = tenant.to_owned();
    store.create_session(&session).await.expect("create");
    assert_eq!(store.active_sessions(tenant).await.unwrap(), 1);
    store
        .record_usage(&UsageEvent {
            tenant: tenant.to_owned(),
            ..usage("postgres-s1", ProviderKind::Mock, 1_000, 6)
        })
        .await
        .expect("usage");
    let totals = store.usage_totals(tenant, "postgres-s1").await.unwrap();
    assert_eq!(totals.session_ms, 1_000);
    store
        .finish_session("postgres-s1", SessionStatus::Ended, "completed", 3_000)
        .await
        .expect("finish");
    assert_eq!(store.active_sessions(tenant).await.unwrap(), 0);
}

#[test]
fn unsupported_database_urls_are_rejected() {
    let config = voice_duplex::config::StoreConfig {
        database_url: Some("mysql://localhost/voice".to_owned()),
        max_connections: 1,
    };
    let error = match voice_duplex::store::from_config(&config) {
        Ok(_) => panic!("unsupported scheme must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(error, StoreError::Unavailable(_)));
}

#[cfg(feature = "relaydb")]
#[tokio::test]
#[ignore = "requires an empty, tenant-scoped RelayDB test partition"]
async fn relaydb_store_satisfies_the_contract() {
    let addr = std::env::var("VOICE_DUPLEX_TEST_RELAYDB_ADDR").expect("RelayDB test address");
    let store = voice_duplex::store::RelayDBVoiceStore::from_env(&addr).unwrap();
    contract(Arc::new(store)).await;
}

#[cfg(feature = "relaydb")]
fn relay_store() -> voice_duplex::store::RelayDBVoiceStore {
    voice_duplex::store::RelayDBVoiceStore::from_env(
        &std::env::var("VOICE_DUPLEX_TEST_RELAYDB_ADDR").unwrap(),
    )
    .unwrap()
}

#[cfg(feature = "relaydb")]
#[tokio::test]
#[ignore = "requires a persisted test partition and an isolated RelayDB service"]
async fn relaydb_recovered_contract_state() {
    let store = relay_store();
    assert_eq!(
        store.get_session("s1").await.unwrap().unwrap().status,
        SessionStatus::Ended
    );
    assert_eq!(
        store.consume_ticket("ticket-1", 2000).await.unwrap(),
        TicketOutcome::Replayed
    );
    assert_eq!(
        store.usage_totals("test", "s1").await.unwrap().session_ms,
        1500
    );
    let first = store
        .open_turn_stream("s1", "historical-call", 120)
        .await
        .unwrap()
        .unwrap();
    let replacement = store
        .open_turn_stream("s1", "historical-call", 120)
        .await
        .unwrap()
        .unwrap();
    first
        .send(voice_duplex::store::TurnTransition::Interrupt(1))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(4), first.closed())
        .await
        .expect("replaced writer must lose its fence");
    assert!(!replacement.is_closed());
    replacement
        .send(voice_duplex::store::TurnTransition::Playback(
            voice_duplex::store::PlaybackCursor {
                response_id: "heard-2".into(),
                generation: 2,
                played_ms: 320,
            },
        ))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if let Some(cursor) = store.playback_cursor("s1").await.unwrap() {
                assert_eq!(
                    (cursor.response_id.as_str(), cursor.played_ms),
                    ("heard-2", 320)
                );
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("durable playback cursor");

    let mut foreign = session("foreign");
    foreign.tenant = "different".into();
    assert!(store.create_session(&foreign).await.is_err());
    assert!(store.get_session("foreign").await.unwrap().is_none());
    let claim = voice_duplex::store::StoredToolCall {
        session_id: "s1".into(),
        call_id: "retry".into(),
        name: "lookup".into(),
        status: "running".into(),
        output: None,
        created_at_ms: 0,
    };
    let (a, b) = tokio::join!(store.begin_tool_call(&claim), store.begin_tool_call(&claim));
    assert_ne!(a.unwrap(), b.unwrap());
    store
        .complete_tool_call("s1", "retry", "complete", &serde_json::json!({"ok":true}))
        .await
        .unwrap();
    assert_eq!(
        store
            .get_tool_call("s1", "retry")
            .await
            .unwrap()
            .unwrap()
            .output,
        Some(serde_json::json!({"ok":true}))
    );
}

#[cfg(feature = "relaydb")]
#[tokio::test]
#[ignore = "requires a persisted test partition and an isolated RelayDB service"]
async fn relaydb_rejects_revoked_credential() {
    assert!(relay_store().get_session("s1").await.is_err());
}

#[cfg(feature = "relaydb")]
#[tokio::test]
#[ignore = "uses a second independently authorized partition"]
async fn independent_tenant_cannot_read_primary_session() {
    let store = relay_store();
    assert!(store.get_session("s1").await.unwrap().is_none());
    let mut other = session("s1");
    other.tenant = "other".into();
    other.model = "different".into();
    store.create_session(&other).await.unwrap();
    assert_eq!(
        store.get_session("s1").await.unwrap().unwrap().model,
        "different"
    );
}
