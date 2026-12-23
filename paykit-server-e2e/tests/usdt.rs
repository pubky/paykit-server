use std::sync::Arc;

use paykit_lib::{
    PaykitAppId, PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload,
    PaymentReference, PaymentRequestTerms,
};
use paykit_server::{
    application::{
        payment_request_status::{PaymentRequestStatusOperations, PaymentRequestStatusSummary},
        semantic_intent::DeliveryIntentV1,
    },
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext},
    domain::{
        locks::{
            BundleId, parse_addressed_lock_resource, parse_bundle_id, parse_creator, parse_reader,
        },
        receiving::{USDT_ENDPOINT, UsdtAddress},
    },
    persistence::{
        AtomicInvoiceInput, AtomicInvoiceResult, InvoicePayloadFactory, InvoicePayloads,
        InvoiceStore, PaymentDrainStore, PersistenceError, SellerApps, run_migrations,
    },
    usdt::{SignedTransfer, VerificationError},
};
use paykit_server_e2e::postgres::TestDatabase;
use serde_json::{Value, json};
use time::OffsetDateTime;

mod common;

use common::arbitrum::{
    BLOCK, CREATOR, Chain, RECIPIENT, Rpc, SENDER, fixture, identity, request_id, see_transfer,
};

const BUNDLES: [&str; 2] = ["000G40R40M30E209185GR38E1W", "000G40R40M30E209185GR38E2W"];
const LOCK_RESOURCE: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy/pub/app.locks/000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RFG.json";

/// The transfer that proof `index` names.
fn signed(index: usize) -> SignedTransfer {
    let sender = alloy_primitives::hex::decode(SENDER).unwrap();
    serde_json::from_value(json!({"identity": identity(index), "sender": sender})).unwrap()
}

#[tokio::test]
async fn only_the_canonical_transfer_of_the_signer_to_the_seller_counts() {
    let rpc = Rpc::start().await;
    let recipient = UsdtAddress::try_from(RECIPIENT.to_owned()).unwrap();
    let transfer = signed(0);
    let check = async || rpc.verifier.verify_signed(&recipient, &transfer).await;
    assert!(check().await.unwrap().is_some());
    let good = rpc.chain.lock().unwrap().clone();
    for mutation in ["token", "recipient", "sender", "reverted"] {
        let mut chain = good.clone();
        match mutation {
            "token" => chain.receipt["logs"][1]["address"] = json!(RECIPIENT),
            "recipient" => chain.receipt["logs"][1]["topics"][2] = json!(BLOCK),
            "sender" => chain.receipt["logs"][1]["topics"][1] = json!(BLOCK),
            _ => chain.receipt["status"] = json!("0x0"),
        }
        *rpc.chain.lock().unwrap() = chain;
        assert!(
            matches!(check().await, Err(VerificationError::InvalidProof)),
            "{mutation}"
        );
    }
    *rpc.chain.lock().unwrap() = good;
    rpc.chain.lock().unwrap().reorg = true;
    assert!(check().await.unwrap().is_none());
    rpc.chain.lock().unwrap().receipt = Value::Null;
    assert!(check().await.unwrap().is_none());
    rpc.chain.lock().unwrap().unavailable = true;
    assert!(matches!(check().await, Err(VerificationError::Unavailable)));
}

#[tokio::test]
async fn concurrent_receipt_checks_share_only_fresh_network_state() {
    let rpc = Rpc::start().await;
    let recipient = UsdtAddress::try_from(RECIPIENT.to_owned()).unwrap();
    let transfer = signed(0);
    let cloned = rpc.verifier.clone();
    let check = async || cloned.verify_signed(&recipient, &transfer).await;
    let (first, second) = tokio::join!(
        rpc.verifier.verify_signed(&recipient, &transfer),
        cloned.verify_signed(&recipient, &transfer),
    );
    assert!(first.unwrap().is_some());
    assert!(second.unwrap().is_some());
    let count = |method: &str, params: Value| {
        rpc.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, args)| name == method && *args == params)
            .count()
    };
    assert_eq!(count("eth_chainId", json!([])), 1);
    assert_eq!(count("eth_blockNumber", json!([])), 1);
    assert_eq!(
        count("eth_getBlockByNumber", json!(["finalized", false])),
        1
    );
    let transaction = &fixture(0)["proof"]["transaction_hash"];
    assert_eq!(count("eth_getTransactionReceipt", json!([transaction])), 2);
    assert_eq!(count("eth_getBlockByNumber", json!(["0x64", false])), 2);

    // A just-mined receipt refreshes an older cached head immediately.
    {
        let mut chain = rpc.chain.lock().unwrap();
        chain.head = 102;
        chain.receipt["blockNumber"] = json!("0x66");
    }
    assert!(check().await.unwrap().is_some());
    assert_eq!(count("eth_blockNumber", json!([])), 2);
    // Receipt and canonical-block checks are never served from the shared snapshot.
    rpc.chain.lock().unwrap().reorg = true;
    assert!(check().await.unwrap().is_none());
    rpc.chain.lock().unwrap().reorg = false;

    tokio::time::sleep(std::time::Duration::from_millis(5100)).await;
    rpc.chain.lock().unwrap().chain_id = 1;
    assert!(matches!(check().await, Err(VerificationError::Unavailable)));
    rpc.chain.lock().unwrap().chain_id = 42161;
    rpc.chain.lock().unwrap().unavailable = true;
    assert!(matches!(check().await, Err(VerificationError::Unavailable)));
    rpc.chain.lock().unwrap().unavailable = false;
    assert!(check().await.unwrap().is_some());
    assert_eq!(count("eth_blockNumber", json!([])), 3);
}

struct Payload {
    index: usize,
}
impl InvoicePayloadFactory for Payload {
    fn for_child_index(&self, _index: i64, _: &str) -> Result<InvoicePayloads, PersistenceError> {
        invoice_payload(self.index, None)
    }
}

struct QuotedPayload {
    index: usize,
}
impl InvoicePayloadFactory for QuotedPayload {
    fn for_child_index(&self, index: i64, _: &str) -> Result<InvoicePayloads, PersistenceError> {
        invoice_payload(self.index, Some(format!("quoted-btc-{index}")))
    }
}

fn invoice_payload(
    index: usize,
    bitcoin: Option<String>,
) -> Result<InvoicePayloads, PersistenceError> {
    let endpoint = PaymentEndpointIdentifier::new(USDT_ENDPOINT).unwrap();
    let address = UsdtAddress::try_from(RECIPIENT.to_owned()).unwrap();
    let mut identifiers = vec![endpoint.clone()];
    let mut endpoints = std::collections::HashMap::from([(
        endpoint,
        PaymentEndpointPayload::new(address.endpoint().to_string()),
    )]);
    let quoted = bitcoin.is_some();
    if let Some(bitcoin) = bitcoin {
        let id = PaymentEndpointIdentifier::new("btc-bitcoin-p2wpkh").unwrap();
        identifiers.push(id.clone());
        endpoints.insert(
            id,
            PaymentEndpointPayload::new(json!({"value": bitcoin}).to_string()),
        );
    }
    let terms = PaymentRequestTerms::builder(
        PaymentAmount::new(
            if quoted { "0.05" } else { "0.050000" },
            if quoted { "usd" } else { "usdt" },
        )
        .unwrap(),
        PaymentReference::new(
            fixture(index)["binding"]["paymentReference"]
                .as_str()
                .unwrap(),
        )
        .unwrap(),
        identifiers,
    )
    .required_app_id(Some(PaykitAppId::new("paykit-server").unwrap()))
    .conversion(quoted.then(|| paykit_lib::PaymentConversion::Fixed {
        rates: vec![
            paykit_lib::ConversionRate {
                asset: "btc".into(),
                value: "0.00001".into(),
            },
            paykit_lib::ConversionRate {
                asset: "usdt".into(),
                value: "1".into(),
            },
        ],
    }))
    .payment_endpoints(Some(endpoints))
    .build()
    .unwrap();
    Ok(InvoicePayloads {
        payment_request_intent: DeliveryIntentV1::payment_request(
            CREATOR.to_owned(),
            PaykitAppId::new("paykit-server").unwrap(),
            &terms,
        )
        .unwrap(),
    })
}

/// A transfer that the server knows from Paykit v0.1 keeps following the chain, for the one
/// invoice that it was proven for.
#[tokio::test]
async fn a_stored_transfer_follows_the_chain_and_pays_only_its_own_invoice() {
    let bundles = BUNDLES.map(|value| parse_bundle_id(value).unwrap());
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[7; 32]).unwrap());
    let creator = parse_creator(CREATOR).unwrap();
    SellerApps::new(database.pool(), crypto.clone())
        .add_seller(
            &creator,
            None,
            Some(UsdtAddress::try_from(RECIPIENT.to_owned()).unwrap()),
        )
        .await
        .unwrap();
    let store = InvoiceStore::new(database.pool(), crypto.clone());
    let mut ids = Vec::new();
    for (index, binding) in BUNDLES.iter().enumerate() {
        let invoice = store
            .create_atomic(AtomicInvoiceInput {
                creator: &creator,
                reader: &parse_reader(CREATOR).unwrap(),
                bundle_binding: binding.as_bytes(),
                lock_resource_binding: b"lock",
                payment_request_binding: binding.as_bytes(),
                invoice_payloads: &Payload { index },
                proposal_acceptance_seconds: 3600,
                payment_window_seconds: 86400,
            })
            .await
            .unwrap();
        ids.push(invoice.invoice_id());
        sqlx::query("INSERT INTO payment_request_lifecycles (invoice_id,sdk_payment_request_id,request_state,last_event_at,last_stream_item_id,proposal_recorded_at) VALUES ($1,$2,'proof_submitted',NOW(),1,NOW())")
            .bind(invoice.invoice_id()).bind(request_id(index)).execute(database.pool()).await.unwrap();
    }
    let rpc = Rpc::start().await;
    let paid_at = rpc.chain.lock().unwrap().timestamp;
    for (amount, offset, matched) in [
        (49_999, 0, false),
        (50_001, 86_401, false),
        (50_001, 0, true),
    ] {
        {
            let mut chain = rpc.chain.lock().unwrap();
            chain.receipt["logs"][1]["data"] = json!(format!("0x{amount:064x}"));
            chain.timestamp = paid_at + offset;
        }
        see_transfer(database.pool(), &crypto, 0, &rpc).await;
        assert_eq!(
            status(&store, &bundles[0]).await,
            (matched, 2),
            "amount={amount}, offset={offset}"
        );
        let facts = payment_status(&store, &bundles[0]).await;
        assert!(facts.bitcoin().is_none());
        let facts = facts.usdt_arbitrum().unwrap();
        assert_eq!(facts.amount_matched, amount >= 50_000);
        assert_eq!(facts.paid_on_time, offset == 0 && amount >= 50_000);
        assert!(!facts.finalized);
        assert!(matches!(
            store.payment_status(&creator, &bundles[0]).await.unwrap(),
            Some(paykit_server::application::payment_status::PersistedPaymentStatus::Undetected)
        ));
    }

    let good = rpc.chain.lock().unwrap().clone();
    let changed = |change: fn(&mut Chain)| {
        let mut chain = good.clone();
        change(&mut chain);
        chain
    };
    for (label, chain, paid) in [
        (
            "unavailable",
            changed(|chain| chain.unavailable = true),
            true,
        ),
        ("reorg", changed(|chain| chain.reorg = true), false),
        ("back in a block", good.clone(), true),
        (
            "another sender",
            changed(|chain| chain.receipt["logs"][1]["topics"][1] = json!(BLOCK)),
            false,
        ),
        ("the right sender", good.clone(), true),
    ] {
        *rpc.chain.lock().unwrap() = chain;
        see_transfer(database.pool(), &crypto, 0, &rpc).await;
        assert_eq!(status(&store, &bundles[0]).await.0, paid, "{label}");
    }

    // The oldest rows don't name the sender. They count all the same and learn it.
    let (observation, envelope): (uuid::Uuid, Vec<u8>) = sqlx::query_as(
        "SELECT id, observation_envelope FROM usdt_observations WHERE invoice_id = $1",
    )
    .bind(ids[0])
    .fetch_one(database.pool())
    .await
    .unwrap();
    let context = EnvelopeContext::usdt_observation(
        crypto.lookup_hash(creator.to_string().as_bytes()),
        observation,
        ids[0],
    );
    let facts = crypto
        .decrypt(&context, &EncryptedEnvelope::from_bytes(envelope))
        .unwrap();
    let without_sender = crypto
        .encrypt(&context, &facts[..facts.len() - 20])
        .unwrap();
    sqlx::query("UPDATE usdt_observations SET observation_envelope = $1")
        .bind(without_sender.as_bytes())
        .execute(database.pool())
        .await
        .unwrap();
    assert_eq!(status(&store, &bundles[0]).await, (true, 2));
    store.scan_payment_record_integrity().await.unwrap();
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    assert_eq!(status(&store, &bundles[0]).await, (true, 2));
    let envelope: Vec<u8> =
        sqlx::query_scalar("SELECT observation_envelope FROM usdt_observations")
            .fetch_one(database.pool())
            .await
            .unwrap();
    let envelope = EncryptedEnvelope::from_bytes(envelope);
    assert_eq!(crypto.decrypt(&context, &envelope).unwrap(), facts);

    // Once final, nobody asks the chain again.
    rpc.chain.lock().unwrap().finalized = true;
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    rpc.requests.lock().unwrap().clear();
    rpc.chain.lock().unwrap().reorg = true;
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    assert!(rpc.requests.lock().unwrap().is_empty());
    let facts = payment_status(&store, &bundles[0]).await;
    assert!(facts.usdt_arbitrum().unwrap().finalized);
    assert_eq!(status(&store, &bundles[0]).await, (true, 2));
    assert_eq!(status(&store, &bundles[1]).await, (false, 0));
    store.scan_payment_record_integrity().await.unwrap();
    database.cleanup().await;
}

async fn payment_status(store: &InvoiceStore, bundle: &BundleId) -> PaymentRequestStatusSummary {
    PaymentRequestStatusOperations::lookup(store, &parse_creator(CREATOR).unwrap(), bundle)
        .await
        .unwrap()
        .unwrap()
}

async fn status(store: &InvoiceStore, bundle: &BundleId) -> (bool, u32) {
    payment_status(store, bundle)
        .await
        .usdt_arbitrum()
        .map_or((false, 0), |payment| {
            (
                payment.amount_matched && payment.paid_on_time,
                payment.confirmations,
            )
        })
}

#[tokio::test]
async fn usdt_older_than_the_recorded_proposal_less_tolerance_does_not_pay_an_invoice() {
    let bundle = parse_bundle_id(BUNDLES[0]).unwrap();
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[7; 32]).unwrap());
    let creator = parse_creator(CREATOR).unwrap();
    SellerApps::new(database.pool(), crypto.clone())
        .add_seller(
            &creator,
            None,
            Some(UsdtAddress::try_from(RECIPIENT.to_owned()).unwrap()),
        )
        .await
        .unwrap();
    let store = InvoiceStore::new(database.pool(), crypto.clone());
    let invoice = store
        .create_atomic(AtomicInvoiceInput {
            creator: &creator,
            reader: &parse_reader(CREATOR).unwrap(),
            bundle_binding: BUNDLES[0].as_bytes(),
            lock_resource_binding: b"lock",
            payment_request_binding: BUNDLES[0].as_bytes(),
            invoice_payloads: &Payload { index: 0 },
            proposal_acceptance_seconds: 3600,
            payment_window_seconds: 3 * 86400,
        })
        .await
        .unwrap();
    // A lifecycle row from before the server kept the proposal time, as after
    // the upgrade.
    sqlx::query("INSERT INTO payment_request_lifecycles (invoice_id,sdk_payment_request_id,request_state,last_event_at,last_stream_item_id) VALUES ($1,$2,'proof_submitted',NOW(),1)")
        .bind(invoice.invoice_id()).bind(request_id(0))
        .execute(database.pool()).await.unwrap();
    // The proposal reached the SDK two days after the invoice, as after a long
    // handoff delay, so the invoice window no longer bounds the evidence.
    let proposal_recorded_at = invoice.invoice_created_at() + time::Duration::days(2);
    let bound = (proposal_recorded_at - paykit_server::usdt::PROPOSAL_TIME_TOLERANCE)
        .replace_nanosecond(0)
        .unwrap()
        .unix_timestamp();
    let rpc = Rpc::start().await;
    // Until the proposal time is known, even a transfer at the bound pays
    // nothing, and its receipt is kept.
    rpc.chain.lock().unwrap().timestamp = bound;
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    assert_eq!(status(&store, &bundle).await, (false, 2));
    sqlx::query("UPDATE payment_request_lifecycles SET proposal_recorded_at = $1")
        .bind(proposal_recorded_at)
        .execute(database.pool())
        .await
        .unwrap();
    for (timestamp, paid) in [(bound - 1, false), (bound, true)] {
        rpc.chain.lock().unwrap().timestamp = timestamp;
        see_transfer(database.pool(), &crypto, 0, &rpc).await;
        assert_eq!(
            status(&store, &bundle).await.0,
            paid,
            "timestamp={timestamp}"
        );
    }
}

/// An invoice whose reader sent the request twice: attempt A on proof fixture
/// 0 and attempt B on fixture 3, which proves the same transfer under the same
/// payment reference.
async fn two_attempt_invoice() -> (
    TestDatabase,
    Arc<Crypto>,
    InvoiceStore,
    BundleId,
    AtomicInvoiceResult,
) {
    let bundle = parse_bundle_id(BUNDLES[0]).unwrap();
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[7; 32]).unwrap());
    let creator = parse_creator(CREATOR).unwrap();
    SellerApps::new(database.pool(), crypto.clone())
        .add_seller(
            &creator,
            None,
            Some(UsdtAddress::try_from(RECIPIENT.to_owned()).unwrap()),
        )
        .await
        .unwrap();
    let store = InvoiceStore::new(database.pool(), crypto.clone());
    let invoice = store
        .create_atomic(AtomicInvoiceInput {
            creator: &creator,
            reader: &parse_reader(CREATOR).unwrap(),
            bundle_binding: BUNDLES[0].as_bytes(),
            lock_resource_binding: b"lock",
            payment_request_binding: BUNDLES[0].as_bytes(),
            invoice_payloads: &Payload { index: 0 },
            proposal_acceptance_seconds: 3600,
            payment_window_seconds: 3 * 86400,
        })
        .await
        .unwrap();
    for index in [0, 3] {
        sqlx::query("INSERT INTO payment_request_lifecycles (invoice_id,sdk_payment_request_id,request_state,last_event_at,last_stream_item_id) VALUES ($1,$2,'proof_submitted',NOW(),1)")
            .bind(invoice.invoice_id()).bind(request_id(index))
            .execute(database.pool()).await.unwrap();
    }
    (database, crypto, store, bundle, invoice)
}

async fn record_proposal_time(database: &TestDatabase, index: usize, at: Option<OffsetDateTime>) {
    sqlx::query(
        "UPDATE payment_request_lifecycles SET proposal_recorded_at = $2
         WHERE sdk_payment_request_id = $1",
    )
    .bind(request_id(index))
    .bind(at)
    .execute(database.pool())
    .await
    .unwrap();
}

fn attempt_bound(proposal_recorded_at: OffsetDateTime) -> i64 {
    (proposal_recorded_at - paykit_server::usdt::PROPOSAL_TIME_TOLERANCE)
        .replace_nanosecond(0)
        .unwrap()
        .unix_timestamp()
}

#[tokio::test]
async fn usdt_evidence_is_bounded_by_its_own_attempt_not_the_earliest() {
    let (database, crypto, store, bundle, invoice) = two_attempt_invoice().await;
    let created = invoice.invoice_created_at();
    let first = created + time::Duration::days(2);
    let second = created + time::Duration::days(3);
    let rpc = Rpc::start().await;
    let observe = async |timestamp: i64| {
        rpc.chain.lock().unwrap().timestamp = timestamp;
        see_transfer(database.pool(), &crypto, 3, &rpc).await;
    };
    // A's proposal time is known and B's is not: evidence verified for B
    // pays nothing, though A's window would accept it.
    record_proposal_time(&database, 0, Some(first)).await;
    observe(attempt_bound(first)).await;
    assert!(!status(&store, &bundle).await.0);
    // With B's time recorded, a transfer inside A's window but before B's
    // bound still pays nothing,
    record_proposal_time(&database, 3, Some(second)).await;
    observe(attempt_bound(second) - 1).await;
    assert!(!status(&store, &bundle).await.0);
    // and one at B's bound pays.
    observe(attempt_bound(second)).await;
    assert!(status(&store, &bundle).await.0);
}

/// One transfer proven for attempts A (fixture 0) and B (fixture 3), in the
/// given order, at a time only A's earlier window accepts. It pays once A has
/// verified it, whichever attempt came first and whether or not it is final.
async fn assert_any_attested_attempt_pays(order: [usize; 2], finalized: bool) {
    let (database, crypto, store, bundle, invoice) = two_attempt_invoice().await;
    let created = invoice.invoice_created_at();
    let a = created + time::Duration::days(2);
    let b = created + time::Duration::days(3);
    record_proposal_time(&database, 0, Some(a)).await;
    record_proposal_time(&database, 3, Some(b)).await;
    let rpc = Rpc::start().await;
    {
        let mut chain = rpc.chain.lock().unwrap();
        chain.timestamp = attempt_bound(a);
        chain.finalized = finalized;
    }
    for (step, index) in order.into_iter().enumerate() {
        see_transfer(database.pool(), &crypto, index, &rpc).await;
        let a_seen = order[..=step].contains(&0);
        assert_eq!(
            status(&store, &bundle).await.0,
            a_seen,
            "order={order:?} finalized={finalized} step={step}"
        );
    }
    let attestations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usdt_observation_attempts")
        .fetch_one(database.pool())
        .await
        .unwrap();
    assert_eq!(attestations, 2);
    store.scan_payment_record_integrity().await.unwrap();
}

#[tokio::test]
async fn usdt_evidence_verified_for_a_then_b_pays() {
    assert_any_attested_attempt_pays([0, 3], false).await;
}

#[tokio::test]
async fn usdt_evidence_verified_for_b_then_a_pays() {
    assert_any_attested_attempt_pays([3, 0], false).await;
}

#[tokio::test]
async fn finalized_usdt_evidence_verified_for_a_then_b_pays() {
    assert_any_attested_attempt_pays([0, 3], true).await;
}

#[tokio::test]
async fn finalized_usdt_evidence_verified_for_b_then_a_pays() {
    assert_any_attested_attempt_pays([3, 0], true).await;
}

#[tokio::test]
async fn attempt_attestations_cannot_be_changed_or_removed() {
    let (database, crypto, store, bundle, invoice) = two_attempt_invoice().await;
    record_proposal_time(
        &database,
        0,
        Some(invoice.invoice_created_at() + time::Duration::hours(1)),
    )
    .await;
    let rpc = Rpc::start().await;
    rpc.chain.lock().unwrap().timestamp = invoice.invoice_created_at().unix_timestamp() + 60;
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    assert!(status(&store, &bundle).await.0);
    // The service role can neither rewrite nor remove an attestation, directly
    // or through its receipt.
    for statement in [
        "UPDATE usdt_observation_attempts SET attempt_envelope = attempt_envelope",
        "DELETE FROM usdt_observation_attempts",
        "TRUNCATE usdt_observation_attempts",
        "DELETE FROM usdt_observations",
    ] {
        sqlx::query(statement)
            .execute(database.pool())
            .await
            .expect_err(statement);
    }
    let attestations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usdt_observation_attempts")
        .fetch_one(database.pool())
        .await
        .unwrap();
    assert_eq!(attestations, 1);
    assert!(status(&store, &bundle).await.0);
    store.scan_payment_record_integrity().await.unwrap();
}

#[tokio::test]
async fn a_legacy_receipt_pays_only_when_its_owner_has_one_attempt() {
    let (database, crypto, store, bundle, invoice) = two_attempt_invoice().await;
    let proposal = invoice.invoice_created_at() + time::Duration::hours(1);
    record_proposal_time(&database, 0, Some(proposal)).await;
    record_proposal_time(&database, 3, Some(proposal)).await;
    let rpc = Rpc::start().await;
    {
        let mut chain = rpc.chain.lock().unwrap();
        chain.timestamp = invoice.invoice_created_at().unix_timestamp() + 60;
        chain.finalized = true;
    }
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    assert!(status(&store, &bundle).await.0);
    // As stored before attempts were recorded: a final receipt, never
    // re-verified, with no attempt. It pays nothing.
    forget_attestations(database.pool()).await;
    assert!(!status(&store, &bundle).await.0);
    // With two attempts on its invoice it cannot be attributed.
    store.attribute_legacy_usdt_receipts().await.unwrap();
    assert!(!status(&store, &bundle).await.0);
    // With one, that attempt is the one it was verified for.
    sqlx::query("DELETE FROM payment_request_lifecycles WHERE sdk_payment_request_id = $1")
        .bind(request_id(3))
        .execute(database.pool())
        .await
        .unwrap();
    store.attribute_legacy_usdt_receipts().await.unwrap();
    assert!(status(&store, &bundle).await.0);
    store.scan_payment_record_integrity().await.unwrap();
}

/// What migration 0023 does to the payment markers that v22 set.
async fn flag_v22_markers(pool: &sqlx::PgPool) {
    const MIGRATION: &str = include_str!(
        "../../paykit-server/migrations/0023_payment_request_proposal_recorded_at.sql"
    );
    let backfill = &MIGRATION[MIGRATION.find("UPDATE invoices").unwrap()..];
    sqlx::raw_sql(backfill).execute(pool).await.unwrap();
}

#[tokio::test]
async fn a_v22_usdt_payment_marker_is_recomputed_before_a_drain_reads_it() {
    const LOCK: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy/pub/app.locks/000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RFG.json";
    // (proposal recorded after invoice creation, marker kept)
    for (label, proposal_after, late_bitcoin, kept) in [
        // The transfer predates the proposal time less the tolerance.
        ("stale", Some(time::Duration::days(2)), false, false),
        // A late amount-matched Bitcoin output is not settlement evidence.
        (
            "stale with late Bitcoin",
            Some(time::Duration::days(2)),
            true,
            false,
        ),
        // The transfer qualifies under the current rule.
        ("legitimate", Some(time::Duration::hours(1)), false, true),
        // Attribution is undecided: the marker stands.
        ("undecided", None, false, true),
    ] {
        let database = TestDatabase::create().await;
        run_migrations(database.pool()).await.unwrap();
        let crypto = Arc::new(Crypto::from_master_key(&[7; 32]).unwrap());
        let creator = parse_creator(CREATOR).unwrap();
        SellerApps::new(database.pool(), crypto.clone())
            .add_seller(
                &creator,
                None,
                Some(UsdtAddress::try_from(RECIPIENT.to_owned()).unwrap()),
            )
            .await
            .unwrap();
        let store = InvoiceStore::new(database.pool(), crypto.clone());
        let invoice = store
            .create_atomic(AtomicInvoiceInput {
                creator: &creator,
                reader: &parse_reader(CREATOR).unwrap(),
                bundle_binding: BUNDLES[0].as_bytes(),
                lock_resource_binding: LOCK.as_bytes(),
                payment_request_binding: BUNDLES[0].as_bytes(),
                invoice_payloads: &Payload { index: 0 },
                proposal_acceptance_seconds: 3600,
                payment_window_seconds: 3 * 86400,
            })
            .await
            .unwrap();
        let created = invoice.invoice_created_at();
        let paid_at = (created + time::Duration::seconds(10))
            .replace_nanosecond(0)
            .unwrap();
        // v22 state: the accepted lifecycle row, and the payment marker v22
        // code set from a USDT transfer under the invoice-time window.
        sqlx::query("INSERT INTO payment_request_lifecycles (invoice_id,sdk_payment_request_id,request_state,last_event_at,last_stream_item_id) VALUES ($1,$2,'accepted',NOW(),1)")
            .bind(invoice.invoice_id()).bind(request_id(0))
            .execute(database.pool()).await.unwrap();
        sqlx::query("UPDATE invoices SET first_amount_matched_observed_at = $2 WHERE id = $1")
            .bind(invoice.invoice_id())
            .bind(paid_at)
            .execute(database.pool())
            .await
            .unwrap();
        if late_bitcoin {
            // v22 records the outpoint of every amount-matched output, also
            // one seen after the deadline, which is not timely.
            sqlx::query(
                "UPDATE invoices SET first_amount_matched_outpoint_lookup_hash = $2 WHERE id = $1",
            )
            .bind(invoice.invoice_id())
            .bind([4u8; 32].as_slice())
            .execute(database.pool())
            .await
            .unwrap();
        }

        flag_v22_markers(database.pool()).await;
        // The receipt is observed while the proposal time is unknown: nothing
        // is reconciled yet.
        let rpc = Rpc::start().await;
        rpc.chain.lock().unwrap().timestamp = paid_at.unix_timestamp();
        see_transfer(database.pool(), &crypto, 0, &rpc).await;
        // A lifecycle refresh then records the proposal time, and the drain
        // reads markers next, without the observer: the drain store itself
        // reconciles first, whatever the USDT configuration.
        if let Some(after) = proposal_after {
            sqlx::query("UPDATE payment_request_lifecycles SET proposal_recorded_at = $1")
                .bind(created + after)
                .execute(database.pool())
                .await
                .unwrap();
        }
        let drains = PaymentDrainStore::new(database.pool(), crypto.clone());
        let lock = parse_addressed_lock_resource(LOCK).unwrap();
        let drain = drains.create(&lock, true).await.unwrap();
        assert_eq!(drain.accepted_count(), 1, "{label}");
        // Replay reads the payment marker: a paid invoice is terminal and
        // completes the drain, a stale one stays an open accepted request.
        // Only a reconciled marker pays: an undecided one keeps the request
        // open, so the drain cannot complete on evidence that may turn stale.
        let paid = kept && proposal_after.is_some();
        let replay = drains.exact_replay(&lock).await.unwrap().unwrap();
        assert_eq!(replay.terminal_count(), u64::from(paid), "{label}");
        assert_eq!(replay.accepted_count(), u64::from(!paid), "{label}");
        assert_eq!(replay.completed(), paid, "{label}");
        if proposal_after.is_none() {
            // The proposal time recorded after that replay proves the transfer
            // stale: the drain still has not completed, and it stays open.
            sqlx::query("UPDATE payment_request_lifecycles SET proposal_recorded_at = $1")
                .bind(created + time::Duration::days(2))
                .execute(database.pool())
                .await
                .unwrap();
            let replay = drains.exact_replay(&lock).await.unwrap().unwrap();
            assert_eq!(replay.terminal_count(), 0, "{label}: after backfill");
            assert!(!replay.completed(), "{label}: after backfill");
            continue;
        }

        let expired = || async {
            sqlx::query_scalar::<_, Option<OffsetDateTime>>(
                "SELECT payment_expired_at FROM invoices WHERE id = $1",
            )
            .bind(invoice.invoice_id())
            .fetch_one(database.pool())
            .await
            .unwrap()
        };
        assert!(expired().await.is_none(), "{label}");
        store
            .observation_targets_at(created + time::Duration::days(4))
            .await
            .unwrap();
        assert_eq!(
            expired().await.is_some(),
            !kept,
            "{label}: expiry after the deadline"
        );
    }
}

#[tokio::test]
async fn a_retained_pre_upgrade_drain_reopens_and_then_completes() {
    const LOCK: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy/pub/app.locks/000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RFG.json";
    const DRAIN_RECOUNT_MIGRATION: &str =
        include_str!("../../paykit-server/migrations/0026_payment_drain_usdt_credit_recount.sql");
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[7; 32]).unwrap());
    let creator = parse_creator(CREATOR).unwrap();
    SellerApps::new(database.pool(), crypto.clone())
        .add_seller(
            &creator,
            None,
            Some(UsdtAddress::try_from(RECIPIENT.to_owned()).unwrap()),
        )
        .await
        .unwrap();
    let store = InvoiceStore::new(database.pool(), crypto.clone());
    let invoice = store
        .create_atomic(AtomicInvoiceInput {
            creator: &creator,
            reader: &parse_reader(CREATOR).unwrap(),
            bundle_binding: BUNDLES[0].as_bytes(),
            lock_resource_binding: LOCK.as_bytes(),
            payment_request_binding: BUNDLES[0].as_bytes(),
            invoice_payloads: &Payload { index: 0 },
            proposal_acceptance_seconds: 3600,
            payment_window_seconds: 3 * 86400,
        })
        .await
        .unwrap();
    let created = invoice.invoice_created_at();
    let paid_at = (created + time::Duration::seconds(10))
        .replace_nanosecond(0)
        .unwrap();
    // v22 state: an accepted request whose payment marker v22 code set from a
    // USDT transfer, and a drain v22 completed and retained on that marker.
    // Unflagged, the marker counts exactly as v22 counted it.
    sqlx::query("INSERT INTO payment_request_lifecycles (invoice_id,sdk_payment_request_id,request_state,last_event_at,last_stream_item_id) VALUES ($1,$2,'accepted',NOW(),1)")
        .bind(invoice.invoice_id()).bind(request_id(0))
        .execute(database.pool()).await.unwrap();
    sqlx::query("UPDATE invoices SET first_amount_matched_observed_at = $2 WHERE id = $1")
        .bind(invoice.invoice_id())
        .bind(paid_at)
        .execute(database.pool())
        .await
        .unwrap();
    let drains = PaymentDrainStore::new(database.pool(), crypto.clone());
    let lock = parse_addressed_lock_resource(LOCK).unwrap();
    let drain = drains.create(&lock, true).await.unwrap();
    let replay = drains.exact_replay(&lock).await.unwrap().unwrap();
    assert!(replay.completed());
    assert_eq!(replay.terminal_count(), 1);

    // The upgrade: 0023's backfill flags the marker. On its own that leaves
    // the retained summary at odds with the canonical counts.
    flag_v22_markers(database.pool()).await;
    assert!(drains.exact_replay(&lock).await.is_err());
    // 0026 recounts the drain, which reopens with the request open.
    sqlx::raw_sql(DRAIN_RECOUNT_MIGRATION)
        .execute(database.pool())
        .await
        .unwrap();
    let replay = drains.exact_replay(&lock).await.unwrap().unwrap();
    assert_eq!(replay.drain_id(), drain.drain_id());
    assert_eq!(replay.accepted_count(), 1);
    assert_eq!(replay.terminal_count(), 0);
    assert!(!replay.completed());

    // The proposal time then proves the transfer stale: the marker clears and
    // the request stays open until its deadline expires it.
    sqlx::query("UPDATE payment_request_lifecycles SET proposal_recorded_at = $1")
        .bind(created + time::Duration::days(2))
        .execute(database.pool())
        .await
        .unwrap();
    let replay = drains.exact_replay(&lock).await.unwrap().unwrap();
    assert_eq!(replay.accepted_count(), 1);
    assert!(!replay.completed());
    let cleanup_token = crypto.payment_drain_cleanup_token(drain.drain_id());
    assert!(
        drains
            .cleanup_completed(&lock, cleanup_token.as_bytes())
            .await
            .is_err()
    );
    store
        .observation_targets_at(created + time::Duration::days(4))
        .await
        .unwrap();
    let replay = drains.exact_replay(&lock).await.unwrap().unwrap();
    assert_eq!(replay.accepted_count(), 0);
    assert_eq!(replay.terminal_count(), 1);
    assert!(replay.completed());
    drains
        .cleanup_completed(&lock, cleanup_token.as_bytes())
        .await
        .unwrap();
}

#[tokio::test]
async fn either_quoted_payment_can_settle_without_overwriting_the_other() {
    let bundle = parse_bundle_id(BUNDLES[0]).unwrap();
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[7; 32]).unwrap());
    let creator = parse_creator(CREATOR).unwrap();
    SellerApps::new(database.pool(), crypto.clone())
        .add_seller(
            &creator,
            None,
            Some(UsdtAddress::try_from(RECIPIENT.to_owned()).unwrap()),
        )
        .await
        .unwrap();
    let store = InvoiceStore::new(database.pool(), crypto.clone());
    let reader = parse_reader(CREATOR).unwrap();
    let payload = QuotedPayload { index: 0 };
    let input = || AtomicInvoiceInput {
        creator: &creator,
        reader: &reader,
        bundle_binding: BUNDLES[0].as_bytes(),
        lock_resource_binding: b"lock",
        payment_request_binding: b"quoted-request",
        invoice_payloads: &payload,
        proposal_acceptance_seconds: 1800,
        payment_window_seconds: 3600,
    };
    let invoice = store.create_atomic(input()).await.unwrap();
    assert_eq!(
        store.create_atomic(input()).await.unwrap().invoice_id(),
        invoice.invoice_id()
    );
    let id = invoice.invoice_id();
    sqlx::query("INSERT INTO payment_request_lifecycles (invoice_id,sdk_payment_request_id,request_state,last_event_at,last_stream_item_id,proposal_recorded_at) VALUES ($1,$2,'proof_submitted',NOW(),1,NOW())")
        .bind(id).bind(request_id(0)).execute(database.pool()).await.unwrap();
    let rpc = Rpc::start().await;
    let outpoint =
        paykit_server::domain::payment::BitcoinOutpoint::from_bitcoin(bitcoin::OutPoint::new(
            bitcoin::Txid::from_raw_hash(bitcoin::hashes::Hash::all_zeros()),
            0,
        ));
    let now = invoice.invoice_created_at();
    // 0.05 USD at the stored quote requires exactly 50 sats or 50,000 micro-USDT.
    store
        .apply_bitcoin_observation_at("quoted-btc-0", &outpoint, 49, 1, true, now)
        .await
        .unwrap();
    assert!(
        !payment_status(&store, &bundle)
            .await
            .bitcoin()
            .unwrap()
            .amount_matched
    );
    let matched_outpoint =
        paykit_server::domain::payment::BitcoinOutpoint::from_bitcoin(bitcoin::OutPoint::new(
            bitcoin::Txid::from_raw_hash(bitcoin::hashes::Hash::all_zeros()),
            1,
        ));
    store
        .apply_bitcoin_observation_at("quoted-btc-0", &matched_outpoint, 50, 1, true, now)
        .await
        .unwrap();
    assert_eq!(
        payment_status(&store, &bundle)
            .await
            .bitcoin()
            .unwrap()
            .confirmations,
        1
    );
    rpc.chain.lock().unwrap().receipt["logs"][1]["data"] = json!(format!("0x{:064x}", 49_999));
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    assert_eq!(
        payment_status(&store, &bundle)
            .await
            .bitcoin()
            .unwrap()
            .confirmations,
        1
    );
    rpc.chain.lock().unwrap().receipt["logs"][1]["data"] = json!(format!("0x{:064x}", 50_000));
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    let both = payment_status(&store, &bundle).await;
    assert!(both.bitcoin().unwrap().amount_matched);
    assert_eq!(both.bitcoin().unwrap().confirmations, 1);
    assert!(both.usdt_arbitrum().unwrap().amount_matched);
    assert_eq!(both.usdt_arbitrum().unwrap().confirmations, 2);
    assert!(!both.usdt_arbitrum().unwrap().finalized);
    // Restart and independently reorg either chain; only losing both payments removes satisfaction.
    let restarted = InvoiceStore::new(database.pool(), crypto.clone());
    restarted
        .apply_bitcoin_observation_at("quoted-btc-0", &matched_outpoint, 50, 0, false, now)
        .await
        .unwrap();
    assert_eq!(status(&restarted, &bundle).await, (true, 2));
    rpc.chain.lock().unwrap().reorg = true;
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    assert_eq!(status(&restarted, &bundle).await, (false, 0));
    restarted
        .apply_bitcoin_observation_at("quoted-btc-0", &matched_outpoint, 50, 6, true, now)
        .await
        .unwrap();
    assert_eq!(
        payment_status(&restarted, &bundle)
            .await
            .bitcoin()
            .unwrap()
            .confirmations,
        6
    );
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    assert_eq!(
        payment_status(&restarted, &bundle)
            .await
            .bitcoin()
            .unwrap()
            .confirmations,
        6
    );
    assert!(restarted.observation_targets().await.unwrap().is_empty());
    restarted.scan_payment_record_integrity().await.unwrap();
    database.cleanup().await;
}

#[tokio::test]
async fn timely_usdt_payment_remains_verifiable_after_drain_cleanup() {
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[7; 32]).unwrap());
    let creator = parse_creator(CREATOR).unwrap();
    let bundle = parse_bundle_id(BUNDLES[0]).unwrap();
    let lock = parse_addressed_lock_resource(LOCK_RESOURCE).unwrap();
    SellerApps::new(database.pool(), crypto.clone())
        .add_seller(
            &creator,
            None,
            Some(UsdtAddress::try_from(RECIPIENT.to_owned()).unwrap()),
        )
        .await
        .unwrap();
    let store = InvoiceStore::new(database.pool(), crypto.clone());
    let invoice = store
        .create_atomic(AtomicInvoiceInput {
            creator: &creator,
            reader: &parse_reader(CREATOR).unwrap(),
            bundle_binding: BUNDLES[0].as_bytes(),
            lock_resource_binding: LOCK_RESOURCE.as_bytes(),
            payment_request_binding: b"quoted-request",
            invoice_payloads: &QuotedPayload { index: 0 },
            proposal_acceptance_seconds: 1800,
            payment_window_seconds: 3600,
        })
        .await
        .unwrap();
    sqlx::query("INSERT INTO payment_request_lifecycles (invoice_id,sdk_payment_request_id,request_state,last_event_at,last_stream_item_id,proposal_recorded_at) VALUES ($1,$2,'proof_submitted',NOW(),1,NOW())")
        .bind(invoice.invoice_id()).bind(request_id(0)).execute(database.pool()).await.unwrap();
    let drains = PaymentDrainStore::new(database.pool(), crypto.clone());
    let active = drains.create(&lock, true).await.unwrap();
    assert_eq!(active.accepted_count(), 1);
    assert!(!active.completed());

    // A Bitcoin payment observed too late cannot replace earlier on-time USDT evidence.
    let outpoint =
        paykit_server::domain::payment::BitcoinOutpoint::from_bitcoin(bitcoin::OutPoint::new(
            bitcoin::Txid::from_raw_hash(bitcoin::hashes::Hash::all_zeros()),
            0,
        ));
    store
        .apply_bitcoin_observation_at(
            "quoted-btc-0",
            &outpoint,
            50,
            6,
            true,
            invoice.payment_deadline() + time::Duration::seconds(1),
        )
        .await
        .unwrap();
    let late = payment_status(&store, &bundle).await;
    assert!(!late.bitcoin().unwrap().paid_on_time);
    let rpc = Rpc::start().await;
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    let facts = payment_status(&store, &bundle).await;
    assert!(facts.usdt_arbitrum().unwrap().paid_on_time);
    assert!(!facts.usdt_arbitrum().unwrap().finalized);
    assert_ne!(
        facts.payment_state(),
        paykit_server::application::payment_request_status::PaymentState::Expired
    );
    let completed = drains.exact_replay(&lock).await.unwrap().unwrap();
    assert!(completed.completed());
    assert_eq!(completed.terminal_count(), 1);
    let token = crypto.payment_drain_cleanup_token(completed.drain_id());
    drains
        .cleanup_completed(&lock, token.as_bytes())
        .await
        .unwrap();

    // Drain completion closes request creation; it does not decide access or remove evidence.
    let restarted = InvoiceStore::new(database.pool(), crypto.clone());
    assert_eq!(payment_status(&restarted, &bundle).await, facts);
    rpc.chain.lock().unwrap().reorg = true;
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    let reorged = payment_status(&restarted, &bundle).await;
    assert!(reorged.usdt_arbitrum().is_none());
    assert!(!reorged.bitcoin().unwrap().paid_on_time);
    rpc.chain.lock().unwrap().reorg = false;
    rpc.chain.lock().unwrap().finalized = true;
    see_transfer(database.pool(), &crypto, 0, &rpc).await;
    assert!(
        payment_status(&restarted, &bundle)
            .await
            .usdt_arbitrum()
            .unwrap()
            .finalized
    );
    database.cleanup().await;
}

/// Removes every attempt attestation, as a receipt stored before attestations
/// existed has none. Only a fixture can: the table rejects deletes, so this
/// runs with triggers off in its own transaction.
async fn forget_attestations(pool: &sqlx::PgPool) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL session_replication_role = replica")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM usdt_observation_attempts")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}
