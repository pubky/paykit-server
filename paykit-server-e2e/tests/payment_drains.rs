use std::{sync::Arc, time::Duration};

use paykit_lib::{
    PaykitAppId, PaymentAmount, PaymentDeadline, PaymentEndpointIdentifier, PaymentEndpointPayload,
    PaymentReference, PaymentRequestTerms,
};
use paykit_server::{
    application::semantic_intent::DeliveryIntentV1,
    crypto::{Crypto, EnvelopeContext},
    domain::{
        locks::{PubkyLockResource, parse_addressed_lock_resource, parse_creator, parse_reader},
        payment_request_lifecycle::PaymentRequestLifecycleState,
    },
    persistence::{
        AtomicInvoiceInput, InvoicePayloadFactory, InvoicePayloads, InvoiceStore,
        PaymentDrainStore, PersistenceError, run_migrations,
    },
};
use paykit_server_e2e::postgres::TestDatabase;
use std::collections::HashMap;
use time::OffsetDateTime;
use uuid::Uuid;

const CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
const READER: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
const LOCK_RESOURCE: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy/pub/app.locks/000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RFG.json";

fn lock_resource() -> PubkyLockResource {
    parse_addressed_lock_resource(LOCK_RESOURCE).unwrap()
}

fn proposal_intent(receiver_path: &str) -> DeliveryIntentV1 {
    proposal_intent_for_reference(
        receiver_path,
        &Uuid::new_v4().hyphenated().to_string(),
        "payload",
    )
}

fn proposal_intent_for_reference(
    receiver_path: &str,
    payment_reference: &str,
    endpoint_payload: &str,
) -> DeliveryIntentV1 {
    let _ = receiver_path;
    proposal_intent_for_reader(READER, payment_reference, endpoint_payload)
}

fn proposal_intent_for_reader(
    reader: &str,
    payment_reference: &str,
    endpoint_payload: &str,
) -> DeliveryIntentV1 {
    let app_id = PaykitAppId::new("paykit-server").unwrap();
    DeliveryIntentV1::payment_request(
        reader.into(),
        app_id.clone(),
        &PaymentRequestTerms::builder(
            PaymentAmount::new("0.00001000", "BTC").unwrap(),
            PaymentReference::new(payment_reference.to_owned()).unwrap(),
            vec![PaymentEndpointIdentifier::new("btc-bitcoin-p2wpkh").unwrap()],
        )
        .proposal_expires_at(Some("2100-01-01T00:00:00Z".into()))
        .payment_deadline(Some(PaymentDeadline::At {
            timestamp: "2100-01-02T00:00:00Z".into(),
        }))
        .required_app_id(Some(app_id))
        .payment_endpoints(Some(HashMap::from([(
            PaymentEndpointIdentifier::new("btc-bitcoin-p2wpkh").unwrap(),
            PaymentEndpointPayload::new(endpoint_payload),
        )])))
        .build()
        .unwrap(),
    )
    .unwrap()
}

struct RacePayloads;

impl InvoicePayloadFactory for RacePayloads {
    fn for_child_index(
        &self,
        child_index: i64,
        _: &str,
    ) -> Result<InvoicePayloads, PersistenceError> {
        let address = format!("race-address-{child_index}");
        Ok(InvoicePayloads {
            payment_request_intent: proposal_intent_for_reference(
                "new/wallet",
                "00000000-0000-4000-8000-000000000001",
                &serde_json::json!({ "value": address }).to_string(),
            ),
        })
    }
}

static RACE_PAYLOADS: RacePayloads = RacePayloads;

fn admission_input<'a>(
    creator: &'a paykit_server::domain::locks::CreatorPubky,
    reader: &'a paykit_server::domain::locks::ReaderPubky,
) -> AtomicInvoiceInput<'a> {
    AtomicInvoiceInput {
        creator,
        reader,
        bundle_binding: b"concurrent-admission-bundle",
        lock_resource_binding: LOCK_RESOURCE.as_bytes(),
        payment_request_binding: b"concurrent-admission-request",
        invoice_payloads: &RACE_PAYLOADS,

        proposal_acceptance_seconds: 60 * 60,
        payment_window_seconds: 24 * 60 * 60,
    }
}

async fn wait_for_lock_wait(database: &TestDatabase, query_fragment: &str) {
    let pattern = format!("%{query_fragment}%");
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let blocked: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND wait_event_type = 'Lock'
                   AND query LIKE $1",
            )
            .bind(&pattern)
            .fetch_one(database.pool())
            .await
            .unwrap();
            if blocked > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected query containing {query_fragment:?} to wait on a lock"));
}

/// Without an app a drain waits for every request that has gone out.
async fn insert_app(database: &TestDatabase, creator_id: Uuid) {
    sqlx::query(
        "INSERT INTO seller_apps (id, creator_id, stage, app_envelope)
         VALUES ($1, $2, 'ready', 'encrypted-app')",
    )
    .bind(Uuid::new_v4())
    .bind(creator_id)
    .execute(database.pool())
    .await
    .unwrap();
}

async fn insert_invoice(
    database: &TestDatabase,
    crypto: &Crypto,
    creator_id: Uuid,
    ordinal: u8,
    lock_resource_generation: i64,
    state: PaymentRequestLifecycleState,
) -> (Uuid, String) {
    insert_invoice_with_receiver_path(
        database,
        crypto,
        creator_id,
        ordinal,
        lock_resource_generation,
        state,
        "bitkit/wallet",
    )
    .await
}

async fn insert_invoice_with_receiver_path(
    database: &TestDatabase,
    crypto: &Crypto,
    creator_id: Uuid,
    ordinal: u8,
    lock_resource_generation: i64,
    state: PaymentRequestLifecycleState,
    receiver_path: &str,
) -> (Uuid, String) {
    let invoice_id = Uuid::new_v4();
    let outbox_id = Uuid::new_v4();
    let request_id = Uuid::new_v4().to_string();
    let event_id = Uuid::new_v4().to_string();
    let creator_hash = crypto.lookup_hash(CREATOR.as_bytes());
    let intent = proposal_intent(receiver_path);
    let plaintext = postcard::to_allocvec(&intent).unwrap();
    let envelope = crypto
        .encrypt(
            &EnvelopeContext::outbox_semantic_intent(creator_hash, outbox_id),
            &plaintext,
        )
        .unwrap();
    let hash = |label: &str| {
        crypto
            .lookup_hash(format!("{label}-{ordinal}").as_bytes())
            .as_bytes()
            .to_vec()
    };
    let created_at = OffsetDateTime::from_unix_timestamp(4_102_444_800).unwrap();

    sqlx::query(
        "INSERT INTO invoices (
             id, creator_id, reader_lookup_hash, bundle_lookup_hash,
             lock_resource_lookup_hash, lock_resource_generation,
             payment_request_lookup_hash,
             invoice_envelope, payment_record_envelope, bitcoin_address_lookup_hash,
             derivation_index_lookup_hash, payment_status, confirmation_count,
             amount_matched, invoice_created_at, proposal_expires_at, payment_deadline,
             proposal_acceptance_seconds, payment_window_seconds
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
                   'undetected', 0, FALSE, $12, $12 + INTERVAL '1 hour', $13,
                   3600, 86400)",
    )
    .bind(invoice_id)
    .bind(creator_id)
    .bind(hash("reader"))
    .bind(hash("bundle"))
    .bind(
        crypto
            .lookup_hash(LOCK_RESOURCE.as_bytes())
            .as_bytes()
            .as_slice(),
    )
    .bind(lock_resource_generation)
    .bind(hash("request"))
    .bind(b"encrypted-invoice".as_slice())
    .bind(b"encrypted-payment".as_slice())
    .bind(hash("address"))
    .bind(hash("index"))
    .bind(created_at)
    .bind(created_at + time::Duration::hours(24))
    .execute(database.pool())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO outbox (
             id, creator_id, invoice_id, intent_envelope, intent_kind, status,
             sdk_outbound_message_id, sdk_event_id, sdk_payment_request_id,
             proposal_lookup_hash, message_id, request_hash
         ) VALUES ($1, $2, $3, $4, 'payment_request_proposal', 'delivered', $5, $6, $7, $8,
                   $6, $9)",
    )
    .bind(outbox_id)
    .bind(creator_id)
    .bind(invoice_id)
    .bind(envelope.as_bytes())
    .bind(u64::from(ordinal + 1).to_string())
    .bind(&event_id)
    .bind(&request_id)
    .bind(
        crypto
            .payment_request_proposal_lookup_hash(request_id.as_bytes())
            .as_bytes()
            .as_slice(),
    )
    .bind(hash("request"))
    .execute(database.pool())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO payment_request_lifecycles (
             invoice_id, sdk_payment_request_id, request_state, state_event_id,
             last_stream_item_id, last_outbound_message_id, last_event_at
         ) VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(invoice_id)
    .bind(&request_id)
    .bind(state.as_str())
    .bind(event_id)
    .bind(i64::from(ordinal + 1))
    .bind(i64::from(ordinal + 1))
    .bind(created_at)
    .execute(database.pool())
    .await
    .unwrap();

    (invoice_id, request_id)
}

#[tokio::test]
async fn a_drain_takes_in_an_invoice_that_is_admitted_before_it() {
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[48; 32]).unwrap());
    let creator_id: Uuid = sqlx::query_scalar(
        "INSERT INTO creators (creator_lookup_hash, credential_envelope)
         VALUES ($1, $2) RETURNING id",
    )
    .bind(crypto.lookup_hash(CREATOR.as_bytes()).as_bytes().as_slice())
    .bind(b"encrypted-creator".as_slice())
    .fetch_one(database.pool())
    .await
    .unwrap();
    insert_invoice(
        &database,
        &crypto,
        creator_id,
        0,
        0,
        PaymentRequestLifecycleState::Rejected,
    )
    .await;
    sqlx::query(
        "INSERT INTO lock_payment_generations
             (creator_id, lock_resource_lookup_hash, current_generation)
         VALUES ($1, $2, 0)",
    )
    .bind(creator_id)
    .bind(
        crypto
            .lookup_hash(lock_resource().to_string().as_bytes())
            .as_bytes()
            .as_slice(),
    )
    .execute(database.pool())
    .await
    .unwrap();
    let lock_hash = crypto.lookup_hash(lock_resource().to_string().as_bytes());
    let mut generation_blocker = database.pool().begin().await.unwrap();
    sqlx::query(
        "SELECT current_generation FROM lock_payment_generations
         WHERE creator_id = $1 AND lock_resource_lookup_hash = $2
         FOR UPDATE",
    )
    .bind(creator_id)
    .bind(lock_hash.as_bytes().as_slice())
    .fetch_one(&mut *generation_blocker)
    .await
    .unwrap();

    let invoice_store = InvoiceStore::new(database.pool(), crypto.clone());
    let admission = tokio::spawn(async move {
        let creator = parse_creator(CREATOR).unwrap();
        let reader = parse_reader(READER).unwrap();
        invoice_store
            .create_atomic(admission_input(&creator, &reader))
            .await
    });
    wait_for_lock_wait(&database, "lock_payment_generations").await;

    let drains = PaymentDrainStore::new(database.pool(), crypto.clone());
    let competing_drain = tokio::spawn(async move { drains.create(&lock_resource(), true).await });
    wait_for_lock_wait(&database, "FROM creators").await;

    generation_blocker.commit().await.unwrap();
    let admitted = admission.await.unwrap().unwrap().invoice_id();
    let drain = competing_drain.await.unwrap().unwrap();
    assert!(drain.completed());
    assert_eq!(drain.terminal_count(), 2);
    let classification: String =
        sqlx::query_scalar("SELECT classification FROM payment_drain_items WHERE invoice_id = $1")
            .bind(admitted)
            .fetch_one(database.pool())
            .await
            .unwrap();
    assert_eq!(classification, "canceled");
}

#[tokio::test]
async fn drain_atomically_freezes_classification_for_exact_replay() {
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[51; 32]).unwrap());
    let creator_id: Uuid = sqlx::query_scalar(
        "INSERT INTO creators (creator_lookup_hash, credential_envelope)
         VALUES ($1, $2) RETURNING id",
    )
    .bind(crypto.lookup_hash(CREATOR.as_bytes()).as_bytes().as_slice())
    .bind(b"encrypted-creator".as_slice())
    .fetch_one(database.pool())
    .await
    .unwrap();
    let (accepted_invoice, _) = insert_invoice(
        &database,
        &crypto,
        creator_id,
        0,
        0,
        PaymentRequestLifecycleState::Accepted,
    )
    .await;
    let (rejected_invoice, _) = insert_invoice(
        &database,
        &crypto,
        creator_id,
        1,
        0,
        PaymentRequestLifecycleState::Rejected,
    )
    .await;
    let (proposed_invoice, proposed_request_id) = insert_invoice(
        &database,
        &crypto,
        creator_id,
        2,
        0,
        PaymentRequestLifecycleState::Proposed,
    )
    .await;
    let (canceled_invoice, _) = insert_invoice(
        &database,
        &crypto,
        creator_id,
        3,
        0,
        PaymentRequestLifecycleState::Canceled,
    )
    .await;
    let (expired_invoice, _) = insert_invoice(
        &database,
        &crypto,
        creator_id,
        4,
        0,
        PaymentRequestLifecycleState::ProposalExpired,
    )
    .await;
    // A request ends with its payment deadline.
    sqlx::query(
        "UPDATE invoices SET invoice_created_at = invoice_created_at - INTERVAL '100 years',
             proposal_expires_at = proposal_expires_at - INTERVAL '100 years',
             payment_deadline = payment_deadline - INTERVAL '100 years'
         WHERE id = $1",
    )
    .bind(expired_invoice)
    .execute(database.pool())
    .await
    .unwrap();

    let store = PaymentDrainStore::new(database.pool(), crypto.clone());
    sqlx::query(
        "INSERT INTO lock_payment_generations
             (creator_id, lock_resource_lookup_hash, current_generation)
         VALUES ($1, $2, 0)",
    )
    .bind(creator_id)
    .bind(
        crypto
            .lookup_hash(lock_resource().to_string().as_bytes())
            .as_bytes()
            .as_slice(),
    )
    .execute(database.pool())
    .await
    .unwrap();
    insert_app(&database, creator_id).await;

    let lock = lock_resource();
    let (left, right) = tokio::join!(store.create(&lock, true), store.create(&lock, true));
    let left = left.unwrap();
    let right = right.unwrap();
    assert_eq!(left.drain_id(), right.drain_id());
    assert_ne!(left.replayed(), right.replayed());
    let first = if left.replayed() { right } else { left };
    assert!(!first.replayed());
    assert_eq!(first.accepted_count(), 1);
    assert_eq!(first.terminal_count(), 4);
    assert_eq!(first.cancellation_enqueued_count(), 0);
    assert!(!first.completed());
    let first_token = crypto.payment_drain_cleanup_token(first.drain_id());

    assert_eq!(
        store
            .cleanup_completed(&lock_resource(), first_token.as_bytes())
            .await,
        Err(PersistenceError::Conflict)
    );
    let retained_active_drain: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM payment_drains WHERE id = $1")
            .bind(first.drain_id())
            .fetch_one(database.pool())
            .await
            .unwrap();
    assert_eq!(retained_active_drain, 1);

    let items: Vec<(Uuid, String)> = sqlx::query_as(
        "SELECT invoice_id, classification
         FROM payment_drain_items WHERE drain_id = $1 ORDER BY classification",
    )
    .bind(first.drain_id())
    .fetch_all(database.pool())
    .await
    .unwrap();
    assert!(items.contains(&(accepted_invoice, "accepted".into())));
    assert!(items.contains(&(rejected_invoice, "rejected".into())));
    assert!(items.contains(&(canceled_invoice, "canceled".into())));
    assert!(items.contains(&(expired_invoice, "proposal_expired".into())));
    assert!(items.contains(&(proposed_invoice, "canceled".into())));
    sqlx::query(
        "UPDATE payment_drain_items SET classification = 'canceled'
         WHERE drain_id = $1 AND invoice_id = $2",
    )
    .bind(first.drain_id())
    .bind(rejected_invoice)
    .execute(database.pool())
    .await
    .unwrap();
    assert_eq!(
        store.exact_replay(&lock_resource()).await,
        Err(PersistenceError::CorruptOrMissing)
    );
    sqlx::query(
        "UPDATE payment_drain_items SET classification = 'rejected'
         WHERE drain_id = $1 AND invoice_id = $2",
    )
    .bind(first.drain_id())
    .bind(rejected_invoice)
    .execute(database.pool())
    .await
    .unwrap();
    sqlx::query(
        "UPDATE invoices SET lock_resource_generation = lock_resource_generation + 1
         WHERE id = $1",
    )
    .bind(rejected_invoice)
    .execute(database.pool())
    .await
    .unwrap();
    assert_eq!(
        store.exact_replay(&lock_resource()).await,
        Err(PersistenceError::CorruptOrMissing)
    );
    sqlx::query(
        "UPDATE invoices SET lock_resource_generation = lock_resource_generation - 1
         WHERE id = $1",
    )
    .bind(rejected_invoice)
    .execute(database.pool())
    .await
    .unwrap();
    sqlx::query(
        "UPDATE payment_request_lifecycles
         SET request_state = 'accepted', state_event_id = $1,
             last_stream_item_id = last_stream_item_id + 1,
             last_event_at = last_event_at + INTERVAL '1 second'
         WHERE invoice_id = $2",
    )
    .bind(Uuid::new_v4().to_string())
    .bind(proposed_invoice)
    .execute(database.pool())
    .await
    .unwrap();

    let replay = PaymentDrainStore::new(database.pool(), crypto.clone())
        .create(&lock_resource(), true)
        .await
        .unwrap();
    assert!(replay.replayed());
    assert_eq!(replay.drain_id(), first.drain_id());
    assert_eq!(replay.created_at(), first.created_at());
    assert_eq!(replay.accepted_count(), 1);
    assert_eq!(replay.terminal_count(), 4);
    assert_eq!(replay.cancellation_enqueued_count(), 0);
    let replayed_classifications: Vec<String> = sqlx::query_scalar(
        "SELECT classification FROM payment_drain_items
         WHERE drain_id = $1 ORDER BY classification",
    )
    .bind(first.drain_id())
    .fetch_all(database.pool())
    .await
    .unwrap();
    assert_eq!(
        replayed_classifications,
        vec![
            "accepted",
            "canceled",
            "canceled",
            "proposal_expired",
            "rejected",
        ]
    );
    let outbox_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outbox")
        .fetch_one(database.pool())
        .await
        .unwrap();
    assert_eq!(outbox_count, 5);

    sqlx::query(
        "UPDATE payment_drains
         SET accepted_count = 0, terminal_count = 5, status = 'completed',
             completed_at = clock_timestamp()
         WHERE id = $1",
    )
    .bind(first.drain_id())
    .execute(database.pool())
    .await
    .unwrap();
    let cleanup_token = crypto.payment_drain_cleanup_token(first.drain_id());
    assert_eq!(
        store
            .cleanup_completed(&lock_resource(), cleanup_token.as_bytes())
            .await,
        Err(PersistenceError::CorruptOrMissing)
    );

    let debug = format!("{first:?}");
    for forbidden in [
        accepted_invoice.to_string(),
        rejected_invoice.to_string(),
        proposed_invoice.to_string(),
        canceled_invoice.to_string(),
        expired_invoice.to_string(),
        proposed_request_id,
        first.drain_id().to_string(),
    ] {
        assert!(!debug.contains(&forbidden));
    }

    database.cleanup().await;
}

#[tokio::test]
async fn replay_monotonically_completes_accepted_item_after_timely_amount_match() {
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[55; 32]).unwrap());
    let creator_id: Uuid = sqlx::query_scalar(
        "INSERT INTO creators (creator_lookup_hash, credential_envelope)
         VALUES ($1, $2) RETURNING id",
    )
    .bind(crypto.lookup_hash(CREATOR.as_bytes()).as_bytes().as_slice())
    .bind(b"encrypted-creator".as_slice())
    .fetch_one(database.pool())
    .await
    .unwrap();
    let (accepted_invoice, _) = insert_invoice(
        &database,
        &crypto,
        creator_id,
        0,
        0,
        PaymentRequestLifecycleState::Accepted,
    )
    .await;
    let store = PaymentDrainStore::new(database.pool(), crypto);
    let active = store.create(&lock_resource(), true).await.unwrap();
    assert!(!active.completed());
    assert_eq!(active.accepted_count(), 1);
    assert_eq!(active.terminal_count(), 0);

    sqlx::query(
        "UPDATE invoices
         SET payment_status = 'detected', amount_matched = TRUE,
             first_amount_matched_observed_at = invoice_created_at,
             first_amount_matched_outpoint_lookup_hash = decode(repeat('01', 32), 'hex')
         WHERE id = $1",
    )
    .bind(accepted_invoice)
    .execute(database.pool())
    .await
    .unwrap();

    let completed = store.exact_replay(&lock_resource()).await.unwrap().unwrap();
    assert!(completed.completed());
    assert_eq!(completed.accepted_count(), 0);
    assert_eq!(completed.terminal_count(), 1);
    assert_eq!(completed.cancellation_enqueued_count(), 0);
    assert_eq!(completed.drain_id(), active.drain_id());

    let replay = store.exact_replay(&lock_resource()).await.unwrap().unwrap();
    assert_eq!(replay.accepted_count(), 0);
    assert_eq!(replay.terminal_count(), 1);
    assert!(replay.completed());

    database.cleanup().await;
}

#[tokio::test]
async fn paid_provider_v2_invoice_completes_cleanup_and_allows_next_invoice() {
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[62; 32]).unwrap());
    let creator_id: Uuid = sqlx::query_scalar(
        "INSERT INTO creators (creator_lookup_hash, credential_envelope)
         VALUES ($1, $2) RETURNING id",
    )
    .bind(crypto.lookup_hash(CREATOR.as_bytes()).as_bytes().as_slice())
    .bind(b"encrypted-creator".as_slice())
    .fetch_one(database.pool())
    .await
    .unwrap();
    let (accepted_invoice, _) = insert_invoice(
        &database,
        &crypto,
        creator_id,
        0,
        0,
        PaymentRequestLifecycleState::Accepted,
    )
    .await;
    sqlx::query(
        "INSERT INTO invoice_provider_v2
             (invoice_id, request_hash, deadline, minimum_confirmations, proposal_expires_at)
         SELECT id, decode(repeat('62', 32), 'hex'), payment_deadline, 1,
                proposal_expires_at
         FROM invoices WHERE id = $1",
    )
    .bind(accepted_invoice)
    .execute(database.pool())
    .await
    .unwrap();

    let store = PaymentDrainStore::new(database.pool(), crypto.clone());
    let active = store.create(&lock_resource(), true).await.unwrap();
    assert!(!active.completed());
    assert_eq!(active.accepted_count(), 1);
    assert_eq!(active.terminal_count(), 0);

    let observation_id: Uuid = sqlx::query_scalar(
        "INSERT INTO bitcoin_observations
             (invoice_id, observation_envelope, outpoint_lookup_hash, confirmations,
              first_observed_at)
         SELECT id, $2, decode(repeat('63', 32), 'hex'), 1, invoice_created_at
         FROM invoices WHERE id = $1
         RETURNING id",
    )
    .bind(accepted_invoice)
    .bind(b"encrypted-observation".as_slice())
    .fetch_one(database.pool())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO invoice_provider_v2_first_threshold_evidence
             (invoice_id, observation_id, observed_at, status, confirmations, amount_matched)
         SELECT $1, $2, invoice_created_at, 'confirmed', 1, TRUE
         FROM invoices WHERE id = $1",
    )
    .bind(accepted_invoice)
    .bind(observation_id)
    .execute(database.pool())
    .await
    .unwrap();

    let completed = store.exact_replay(&lock_resource()).await.unwrap().unwrap();
    assert!(completed.completed());
    assert_eq!(completed.accepted_count(), 0);
    assert_eq!(completed.terminal_count(), 1);
    assert_eq!(completed.drain_id(), active.drain_id());
    let legacy_lifecycle: (Option<OffsetDateTime>, Option<OffsetDateTime>) = sqlx::query_as(
        "SELECT first_amount_matched_observed_at, payment_expired_at
         FROM invoices WHERE id = $1",
    )
    .bind(accepted_invoice)
    .fetch_one(database.pool())
    .await
    .unwrap();
    assert_eq!(legacy_lifecycle, (None, None));

    let cleanup_token = crypto.payment_drain_cleanup_token(active.drain_id());
    store
        .cleanup_completed(&lock_resource(), cleanup_token.as_bytes())
        .await
        .unwrap();
    let generation: (i64, Option<Uuid>) =
        sqlx::query_as("SELECT current_generation, active_drain_id FROM lock_payment_generations")
            .fetch_one(database.pool())
            .await
            .unwrap();
    assert_eq!(generation, (1, None));
    let retained_evidence: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM invoice_provider_v2_first_threshold_evidence
         WHERE invoice_id = $1",
    )
    .bind(accepted_invoice)
    .fetch_one(database.pool())
    .await
    .unwrap();
    assert_eq!(retained_evidence, 1);

    let invoices = InvoiceStore::new(database.pool(), crypto);
    let creator = parse_creator(CREATOR).unwrap();
    let reader = parse_reader(READER).unwrap();
    invoices
        .create_atomic(admission_input(&creator, &reader))
        .await
        .unwrap();

    database.cleanup().await;
}

#[tokio::test]
async fn a_drain_of_open_requests_completes_at_once_and_is_removed() {
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[52; 32]).unwrap());
    let creator_id: Uuid = sqlx::query_scalar(
        "INSERT INTO creators (creator_lookup_hash, credential_envelope)
         VALUES ($1, $2) RETURNING id",
    )
    .bind(crypto.lookup_hash(CREATOR.as_bytes()).as_bytes().as_slice())
    .bind(b"encrypted-creator".as_slice())
    .fetch_one(database.pool())
    .await
    .unwrap();
    insert_app(&database, creator_id).await;
    let (historical_proposed, _) = insert_invoice(
        &database,
        &crypto,
        creator_id,
        0,
        0,
        PaymentRequestLifecycleState::Proposed,
    )
    .await;
    let (historical_rejected, _) = insert_invoice(
        &database,
        &crypto,
        creator_id,
        1,
        0,
        PaymentRequestLifecycleState::Rejected,
    )
    .await;
    sqlx::query(
        "UPDATE invoices
         SET payment_status = 'detected', amount_matched = TRUE
         WHERE id = $1",
    )
    .bind(historical_rejected)
    .execute(database.pool())
    .await
    .unwrap();

    let store = PaymentDrainStore::new(database.pool(), crypto.clone());
    let drain = store.create(&lock_resource(), true).await.unwrap();
    assert!(drain.completed());
    assert_eq!(drain.accepted_count(), 0);
    assert_eq!(drain.terminal_count(), 2);
    assert_eq!(drain.cancellation_enqueued_count(), 0);
    let durable: (String, bool) =
        sqlx::query_as("SELECT status, completed_at IS NOT NULL FROM payment_drains WHERE id = $1")
            .bind(drain.drain_id())
            .fetch_one(database.pool())
            .await
            .unwrap();
    assert_eq!(durable, ("completed".into(), true));

    let replay = store.create(&lock_resource(), true).await.unwrap();
    assert!(replay.replayed());
    assert!(replay.completed());
    assert_eq!(replay.drain_id(), drain.drain_id());
    let replay_only = store
        .exact_replay(&lock_resource())
        .await
        .unwrap()
        .expect("durable replay exists");
    assert!(replay_only.replayed());
    assert!(replay_only.completed());
    assert_eq!(replay_only.drain_id(), drain.drain_id());
    let drain_token = crypto.payment_drain_cleanup_token(drain.drain_id());

    store
        .cleanup_completed(&lock_resource(), drain_token.as_bytes())
        .await
        .unwrap();
    let remaining: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT
           (SELECT COUNT(*) FROM payment_drain_items),
           (SELECT COUNT(*) FROM outbox),
           (SELECT COUNT(*) FROM invoices),
           (SELECT COUNT(*) FROM payment_request_lifecycles)",
    )
    .fetch_one(database.pool())
    .await
    .unwrap();
    assert_eq!(remaining, (0, 2, 2, 2));
    let retained_observation: (String, bool) =
        sqlx::query_as("SELECT payment_status, amount_matched FROM invoices WHERE id = $1")
            .bind(historical_rejected)
            .fetch_one(database.pool())
            .await
            .unwrap();
    assert_eq!(retained_observation, ("detected".into(), true));

    let boundary: (i64, Option<Uuid>) = sqlx::query_as(
        "SELECT current_generation, active_drain_id
         FROM lock_payment_generations",
    )
    .fetch_one(database.pool())
    .await
    .unwrap();
    assert_eq!(boundary, (1, None));

    store
        .cleanup_completed(&lock_resource(), drain_token.as_bytes())
        .await
        .unwrap();
    let idempotent_boundary: (i64, Option<Uuid>) = sqlx::query_as(
        "SELECT current_generation, active_drain_id
         FROM lock_payment_generations",
    )
    .fetch_one(database.pool())
    .await
    .unwrap();
    assert_eq!(idempotent_boundary, boundary);

    let (fresh_invoice, _) = insert_invoice(
        &database,
        &crypto,
        creator_id,
        2,
        1,
        PaymentRequestLifecycleState::Proposed,
    )
    .await;
    let fresh_drain = store.create(&lock_resource(), true).await.unwrap();
    assert!(fresh_drain.completed());
    assert_eq!(fresh_drain.accepted_count(), 0);
    assert_eq!(fresh_drain.terminal_count(), 1);
    assert_eq!(fresh_drain.cancellation_enqueued_count(), 0);
    let fresh_items: Vec<Uuid> =
        sqlx::query_scalar("SELECT invoice_id FROM payment_drain_items WHERE drain_id = $1")
            .bind(fresh_drain.drain_id())
            .fetch_all(database.pool())
            .await
            .unwrap();
    assert_eq!(fresh_items, vec![fresh_invoice]);
    assert!(!fresh_items.contains(&historical_proposed));
    assert!(!fresh_items.contains(&historical_rejected));
    let fresh_token = crypto.payment_drain_cleanup_token(fresh_drain.drain_id());

    assert_eq!(
        store
            .cleanup_completed(&lock_resource(), drain_token.as_bytes())
            .await,
        Err(PersistenceError::Conflict)
    );
    let fresh_boundary: (i64, Option<Uuid>) =
        sqlx::query_as("SELECT current_generation, active_drain_id FROM lock_payment_generations")
            .fetch_one(database.pool())
            .await
            .unwrap();
    assert_eq!(fresh_boundary, (1, Some(fresh_drain.drain_id())));

    let original_envelope: Vec<u8> =
        sqlx::query_scalar("SELECT lock_resource_envelope FROM payment_drains WHERE id = $1")
            .bind(fresh_drain.drain_id())
            .fetch_one(database.pool())
            .await
            .unwrap();
    let swapped_plaintext = format!("{}-authenticated-mismatch", lock_resource());
    let swapped_envelope = crypto
        .encrypt(
            &EnvelopeContext::payment_drain(
                crypto.lookup_hash(CREATOR.as_bytes()),
                fresh_drain.drain_id(),
            ),
            swapped_plaintext.as_bytes(),
        )
        .unwrap();
    sqlx::query("UPDATE payment_drains SET lock_resource_envelope = $1 WHERE id = $2")
        .bind(swapped_envelope.as_bytes())
        .bind(fresh_drain.drain_id())
        .execute(database.pool())
        .await
        .unwrap();
    assert_eq!(
        store
            .cleanup_completed(&lock_resource(), fresh_token.as_bytes())
            .await,
        Err(PersistenceError::CorruptOrMissing)
    );
    let after_mismatch: (i64, Option<Uuid>, i64) = sqlx::query_as(
        "SELECT current_generation, active_drain_id,
                (SELECT COUNT(*) FROM payment_drains WHERE id = $1)
         FROM lock_payment_generations",
    )
    .bind(fresh_drain.drain_id())
    .fetch_one(database.pool())
    .await
    .unwrap();
    assert_eq!(after_mismatch, (1, Some(fresh_drain.drain_id()), 1));
    sqlx::query("UPDATE payment_drains SET lock_resource_envelope = $1 WHERE id = $2")
        .bind(original_envelope)
        .bind(fresh_drain.drain_id())
        .execute(database.pool())
        .await
        .unwrap();

    sqlx::query("DELETE FROM lock_payment_generations WHERE creator_id = $1")
        .bind(creator_id)
        .execute(database.pool())
        .await
        .unwrap();
    assert_eq!(
        store
            .cleanup_completed(&lock_resource(), fresh_token.as_bytes())
            .await,
        Err(PersistenceError::CorruptOrMissing)
    );
    let retained_corrupt_drain: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM payment_drains WHERE id = $1")
            .bind(fresh_drain.drain_id())
            .fetch_one(database.pool())
            .await
            .unwrap();
    assert_eq!(retained_corrupt_drain, 1);

    database.cleanup().await;
}

#[tokio::test]
async fn a_conflicting_request_blocks_the_drain() {
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[60; 32]).unwrap());
    let creator_id: Uuid = sqlx::query_scalar(
        "INSERT INTO creators (creator_lookup_hash, credential_envelope)
         VALUES ($1, $2) RETURNING id",
    )
    .bind(crypto.lookup_hash(CREATOR.as_bytes()).as_bytes().as_slice())
    .bind(b"encrypted-creator".as_slice())
    .fetch_one(database.pool())
    .await
    .unwrap();
    let conflict = PaymentRequestLifecycleState::InvalidConflict;
    insert_invoice(&database, &crypto, creator_id, 0, 0, conflict).await;

    let store = PaymentDrainStore::new(database.pool(), crypto);
    let drain = store.create(&lock_resource(), true).await;
    assert_eq!(drain, Err(PersistenceError::Conflict));
    let durable_rows: (i64, i64) = sqlx::query_as(
        "SELECT
           (SELECT COUNT(*) FROM payment_drains),
           (SELECT COUNT(*) FROM payment_drain_items)",
    )
    .fetch_one(database.pool())
    .await
    .unwrap();
    assert_eq!(durable_rows, (0, 0));
    database.cleanup().await;
}
