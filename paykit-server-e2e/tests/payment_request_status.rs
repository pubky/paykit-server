//! What Locks hears about the request and the payment of an invoice, also of one that went out
//! through Paykit v0.1.

use std::sync::Arc;

use paykit_server::{
    application::{
        payment_request_status::{PaymentRequestStatusOperations, PaymentState},
        payment_status::PersistedPaymentStatus,
    },
    crypto::Crypto,
    domain::{
        locks::{parse_bundle_id, parse_creator},
        payment_request_lifecycle::PaymentRequestLifecycleState::{
            Accepted, Canceled, InvalidConflict, ProposalExpired, Proposed, Rejected,
        },
    },
    persistence::{InvoiceStore, run_migrations},
};
use paykit_server_e2e::postgres::TestDatabase;
use time::OffsetDateTime;
use uuid::Uuid;

const CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
const BUNDLE: &str = "000G40R40M30E209185GR38E1W";

#[tokio::test]
async fn locks_hears_what_became_of_a_request() {
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[31; 32]).unwrap());
    let creator = parse_creator(CREATOR).unwrap();
    let bundle = parse_bundle_id(BUNDLE).unwrap();
    let creator_id: Uuid = sqlx::query_scalar(
        "INSERT INTO creators (creator_lookup_hash, credential_envelope)
         VALUES ($1, $2) RETURNING id",
    )
    .bind(crypto.lookup_hash(CREATOR.as_bytes()).as_bytes().as_slice())
    .bind(b"encrypted-creator".as_slice())
    .fetch_one(database.pool())
    .await
    .unwrap();
    let invoice_id = Uuid::new_v4();
    let created_at = OffsetDateTime::from_unix_timestamp(4_102_444_800).unwrap();
    let deadline = created_at + time::Duration::hours(24);
    let hash = |label: &str| crypto.lookup_hash(label.as_bytes()).as_bytes().to_vec();
    sqlx::query(
        "INSERT INTO invoices (
             id, creator_id, reader_lookup_hash, bundle_lookup_hash,
             lock_resource_lookup_hash, lock_resource_generation,
             payment_request_lookup_hash, invoice_envelope, payment_record_envelope,
             bitcoin_address_lookup_hash, derivation_index_lookup_hash,
             payment_status, confirmation_count, amount_matched,
             invoice_created_at, proposal_expires_at, payment_deadline,
             proposal_acceptance_seconds, payment_window_seconds
         ) VALUES ($1, $2, $3, $4, $5, 0, $6, $7, $8, $9, $10,
                   'confirmed', 3, TRUE, $11, $11 + INTERVAL '1 hour', $12,
                   3600, 86400)",
    )
    .bind(invoice_id)
    .bind(creator_id)
    .bind(hash("reader"))
    .bind(crypto.lookup_hash(BUNDLE.as_bytes()).as_bytes().as_slice())
    .bind(hash("lock"))
    .bind(hash("request"))
    .bind(b"encrypted-invoice".as_slice())
    .bind(b"encrypted-payment".as_slice())
    .bind(hash("address"))
    .bind(hash("index"))
    .bind(created_at)
    .bind(deadline)
    .execute(database.pool())
    .await
    .unwrap();

    let store = InvoiceStore::new(database.pool(), crypto.clone());
    assert!(store.invoice_exists(&creator, &bundle).await.unwrap());
    let confirmed = Some(PersistedPaymentStatus::Confirmed {
        confirmations: 3,
        amount_matched: true,
    });
    for (states, expected) in [
        // The request is still on its way.
        (&[][..], Proposed),
        (&["proposed"], Proposed),
        (&["accepted"], Accepted),
        (&["proof_submitted"], Accepted),
        // Several attempts of the server to send it.
        (&["accepted", "canceled", "rejected"], Accepted),
        (&["accepted", "recovery_required"], Accepted),
        (&["accepted", "invalid_conflict"], InvalidConflict),
        (&["canceled", "rejected"], Rejected),
        (&["canceled"], Canceled),
        // Nobody ends a purchase because a creator has to connect again, or before its payment
        // deadline.
        (&["recovery_required"], Proposed),
        (&["proposal_expired"], Proposed),
    ] {
        sqlx::query("DELETE FROM payment_request_lifecycles")
            .execute(database.pool())
            .await
            .unwrap();
        for state in states {
            sqlx::query(
                "INSERT INTO payment_request_lifecycles (
                     invoice_id, sdk_payment_request_id, request_state, state_event_id,
                     last_stream_item_id, last_outbound_message_id, last_event_at
                 ) VALUES ($1, $2, $3, $2, 1, 1, $4)",
            )
            .bind(invoice_id)
            .bind(Uuid::new_v4().to_string())
            .bind(state)
            .bind(created_at)
            .execute(database.pool())
            .await
            .unwrap();
        }
        let status = PaymentRequestStatusOperations::lookup(&store, &creator, &bundle)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.request_state(), expected, "{states:?}");
        assert_eq!(status.payment_state(), PaymentState::Confirmed);
        assert_eq!(status.invoice_created_at(), created_at);
        assert_eq!(status.payment_deadline(), deadline);
        assert_eq!(status.bitcoin().unwrap().confirmations, 3);
        assert!(status.bitcoin().unwrap().amount_matched);
        let payment = store.payment_status(&creator, &bundle).await.unwrap();
        assert_eq!(payment, confirmed);
    }

    // The payment deadline has passed.
    sqlx::query(
        "UPDATE invoices
         SET invoice_created_at = invoice_created_at - INTERVAL '100 years',
             proposal_expires_at = proposal_expires_at - INTERVAL '100 years',
             payment_deadline = payment_deadline - INTERVAL '100 years',
             payment_expired_at = payment_deadline - INTERVAL '100 years'",
    )
    .execute(database.pool())
    .await
    .unwrap();
    let expired = PaymentRequestStatusOperations::lookup(&store, &creator, &bundle)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(expired.request_state(), ProposalExpired);
    assert_eq!(expired.payment_state(), PaymentState::Expired);
    assert_eq!(expired.bitcoin().unwrap().confirmations, 3);

    let other = parse_bundle_id("000G40R40M30E209185GR38E2W").unwrap();
    let absent = PaymentRequestStatusOperations::lookup(&store, &creator, &other).await;
    assert!(absent.unwrap().is_none());
    assert!(!store.invoice_exists(&creator, &other).await.unwrap());
    database.cleanup().await;
}
