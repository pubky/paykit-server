//! The Locks server's way through the whole server on Paykit v0.2: signed requests over HTTP, the
//! creators' and readers' wallets, and the server's own workers.

use std::{collections::BTreeMap, time::Duration};

use axum::http::StatusCode;
use locks_core::lock_policy::{
    AccessPolicy, CONTENT_LOCK_VERSION, ContentLock, Criterion, LockLogic, LockServerConfig,
    VerifierType,
};
use orders::{market, now, pay_request, references};
use paykit_sdk_v02::RequestStatus;
use paykit_server::{
    domain::locks::{ReaderPubky, parse_reader},
    persistence::identity_key,
};
use pubky_dispatch_core::records::IDENTITY_PATH;
use running::Running as Locks;
use sellers::{Buyer, SellerWallet, World, run};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/running.rs"]
mod running;
#[path = "fixtures/sellers.rs"]
mod sellers;

const INVOICES: &str = "/invoices";
const INVOICES_V2: &str = "/v2/invoices";
const CONNECTION: &str = "/connections/status";
const PAYMENT_STATUS: &str = "/transactions/status";
const PAYMENT_STATUS_V2: &str = "/v2/invoices/status";
const REQUEST: &str = "/payment-requests/status";
const DRAIN: &str = "/payment-request-drains";
const DRAINED: &str = "/payment-request-drain-lookups";
const CLEANUP: &str = "/payment-request-drain-cleanups";
const BUNDLE: &str = "000G40R40M30E209185GR38E1W";
const PRICE: u64 = 50_000;
/// Long enough for a few rounds of the server's workers.
const SOON: Duration = Duration::from_secs(45);

/// The creator publishes a lock that opens for [`PRICE`] sats. Returns its address.
fn publish_lock(world: &World, creator: &SellerWallet) -> String {
    let pubky = creator.creator.to_string();
    let lock = ContentLock {
        version: CONTENT_LOCK_VERSION,
        creator: pubky.parse().unwrap(),
        primary_resource: None,
        secondary_resources: BTreeMap::new(),
        criteria: vec![Criterion {
            criterion_id: "payment".into(),
            verifier_type: VerifierType::PaykitPayment,
            params: json!({
                "recipient_pubky": pubky,
                "amount": PRICE.to_string(),
                "asset": "BTC",
                "payment_in": 24,
            }),
        }],
        lock_logic: LockLogic::All {
            criteria: vec!["payment".into()],
        },
        access_policy: AccessPolicy {
            requested_credential_ttl_seconds: 900,
        },
        lock_server: LockServerConfig { override_: None },
        created_at: OffsetDateTime::UNIX_EPOCH,
    };
    let path = lock.content_lock_path().unwrap().to_string();
    let file = lock.canonical_json_bytes().unwrap();
    world
        .dispatch
        .files()
        .put(creator.identity.public(), &path, file);
    format!("{pubky}{path}")
}

fn invoice(lock: &str, reader: &ReaderPubky) -> Value {
    json!({"bundle_id": BUNDLE, "lock_resource": lock, "reader": reader.to_string()})
}

/// An invoice whose deadline Locks sets.
fn invoice_v2(creator: &SellerWallet, lock: &str, reader: &ReaderPubky) -> Value {
    let deadline = now() + Duration::from_secs(24 * 60 * 60);
    let deadline = deadline.replace_nanosecond(0).unwrap();
    let mut invoice = invoice(lock, reader);
    invoice["deadline"] = deadline.format(&Rfc3339).unwrap().into();
    invoice["payment"] = json!({
        "recipient_pubky": creator.creator.to_string(),
        "amount": PRICE.to_string(),
        "asset": "BTC",
        "minimum_confirmations": 1,
    });
    invoice
}

impl Locks {
    /// Asks about the invoice until the answer has these values.
    async fn wait_for(&self, path: &str, creator: &SellerWallet, expected: Value) -> Value {
        let creator = creator.creator.to_string();
        let body = json!({"creator": creator, "bundle_id": BUNDLE});
        self.wait_for_answer(path, body, expected).await
    }

    async fn wait_for_answer(&self, path: &str, body: Value, expected: Value) -> Value {
        let expected = expected.as_object().unwrap();
        let mut last = Value::Null;
        let there = async {
            loop {
                let (status, answer) = self.ask(path, body.clone()).await;
                last = json!([status.as_u16(), answer]);
                let as_expected = |(field, value): (&String, &Value)| answer[field] == *value;
                if status == StatusCode::OK && expected.iter().all(as_expected) {
                    return answer;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        match tokio::time::timeout(SOON, there).await {
            Ok(answer) => answer,
            Err(_) => panic!("{last}, not {expected:?}"),
        }
    }
}

/// Waits for the request of an invoice in the reader's Bitkit.
async fn requested(reader: &mut Buyer) {
    let request = async {
        while reader.requests().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    tokio::time::timeout(SOON, request)
        .await
        .expect("a request");
}

#[test]
fn a_reader_pays_for_a_lock() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let asked = invoice(&lock, &reader.reader);
        let created = locks.ask(INVOICES, asked.clone()).await;
        assert_eq!(created.0, StatusCode::OK, "{}", created.1);
        assert_eq!(locks.ask(INVOICES, asked).await, created);

        requested(&mut reader).await;
        let requests = reader.requests().await;
        let reference = world
            .crypto
            .locks_payment_reference(&creator.creator, BUNDLE);
        assert_eq!(references(&requests), [reference]);

        let address = pay_request(&world, &mut reader).await;
        locks.chain.pay(&address, PRICE);
        let paid = json!({"status": "confirmed", "amount_matched": true});
        locks.wait_for(PAYMENT_STATUS, &creator, paid).await;
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_reader_pays_an_invoice_whose_deadline_locks_sets() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let asked = invoice_v2(&creator, &lock, &reader.reader);
        let (status, created) = locks.ask(INVOICES_V2, asked.clone()).await;
        assert_eq!(status, StatusCode::OK, "{created}");
        assert_eq!(created["deadline"], asked["deadline"]);
        assert_eq!(locks.ask(INVOICES_V2, asked).await, (status, created));

        requested(&mut reader).await;
        let address = pay_request(&world, &mut reader).await;
        locks.chain.pay(&address, PRICE);
        let paid = json!({"payment_state": "confirmed"});
        locks.wait_for(PAYMENT_STATUS_V2, &creator, paid).await;
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_reader_needs_a_wallet_that_pays() {
    run(async |world| {
        let (creator, reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let [(app, _)] = world.apps().await.try_into().unwrap();
        let locks = Locks::start(&world).await;
        // The creator's only app is the server's, which asks for payments and makes none.
        world.publish_record(app).await;
        let seller = creator.creator.to_string();
        let seller = parse_reader(&seller).unwrap();
        let newcomer = world.dispatch.identity("newcomer").unwrap();
        let newcomer = format!("pubky{}", newcomer.key().id());
        let newcomer = parse_reader(&newcomer).unwrap();
        for (reader, status, code) in [
            (
                &newcomer,
                StatusCode::SERVICE_UNAVAILABLE,
                "reader_setup_pending",
            ),
            (&seller, StatusCode::CONFLICT, "reader_not_payable"),
        ] {
            for (path, asked) in [
                (INVOICES, invoice(&lock, reader)),
                (INVOICES_V2, invoice_v2(&creator, &lock, reader)),
            ] {
                let (answered, answer) = locks.ask(path, asked).await;
                assert_eq!(answered, status, "{answer}");
                assert_eq!(answer["error"]["code"], code);
            }
        }

        // Somebody else's file in the place of the reader's identity.
        let files = world.dispatch.files();
        let of = |pubky: &ReaderPubky| identity_key(pubky).unwrap();
        let other = files.file(of(&seller), IDENTITY_PATH).unwrap();
        files.put(of(&reader.reader), IDENTITY_PATH, other);
        let (status, answer) = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{answer}");
        assert_eq!(answer["error"]["code"], "reader_registry_malformed");
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_creator_who_removed_the_app_gets_no_invoices() {
    run(async |world| {
        let (mut creator, reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        creator.remove(creator.app()).await;
        let (status, answer) = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(answer["error"]["code"], "creator_session_invalid");
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn locks_hears_how_far_the_request_has_come() {
    run(async |world| {
        let mut creator = world.seller("creator", 0).await;
        world.connect(&mut creator).await;
        let mut reader = world.buyer("reader").await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let (status, answer) = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        // The reader hasn't allowed the creator yet.
        let state = |state| json!({"state": state});
        locks
            .wait_for(CONNECTION, &creator, state("handshake"))
            .await;
        reader.allow(&creator).await;
        locks
            .wait_for(CONNECTION, &creator, state("connected"))
            .await;
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn locks_hears_that_the_creator_has_to_connect_again() {
    run(async |world| {
        let mut creator = world.seller("creator", 0).await;
        world.connect(&mut creator).await;
        let reader = world.buyer("reader").await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let (status, answer) = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        creator.remove(creator.app()).await;
        let state = json!({"state": "recovery_required"});
        locks.wait_for(CONNECTION, &creator, state).await;
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_invoice_needs_the_lock_that_the_creator_published() {
    run(async |world| {
        let (creator, reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let path = lock.strip_prefix(&creator.creator.to_string()).unwrap();
        let files = world.dispatch.files();
        let published = files.file(creator.identity.public(), path).unwrap();
        let mut changed = serde_json::from_slice::<Value>(&published).unwrap();
        changed["criteria"][0]["params"]["amount"] = "1".into();
        let changed = serde_json::to_vec(&changed).unwrap();
        let too_large = [published.as_slice(), &[b' '; 256 * 1024]].concat();
        for file in [changed, too_large] {
            files.put(creator.identity.public(), path, file);
            let (status, answer) = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
        }
        files.remove(creator.identity.public(), path);
        let (status, answer) = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");
        assert_eq!(answer["error"]["code"], "lock_not_found");
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_lock_is_drained_once_its_payments_have_ended() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let created = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(created.0, StatusCode::OK, "{}", created.1);
        requested(&mut reader).await;
        let address = pay_request(&world, &mut reader).await;
        let accepted = json!({"request_state": "accepted"});
        locks.wait_for(REQUEST, &creator, accepted).await;

        let asked = json!({"lock_resource": lock});
        let (status, answer) = locks.ask(DRAINED, asked.clone()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");
        let (status, drain) = locks.ask(DRAIN, asked.clone()).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "active");
        assert_eq!(drain["accepted_count"], 1);
        assert_eq!(locks.ask(DRAINED, asked.clone()).await, (status, drain));
        locks.chain.pay(&address, PRICE);
        let completed = json!({
            "status": "completed",
            "accepted_count": 0,
            "terminal_count": 1,
            "cancellation_enqueued_count": 0,
        });
        let drain = locks.wait_for_answer(DRAINED, asked, completed).await;
        let cleanup = json!({"lock_resource": lock, "cleanup_token": drain["cleanup_token"]});
        let removed = (StatusCode::OK, json!({"status": "removed"}));
        assert_eq!(locks.ask(CLEANUP, cleanup).await, removed);
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_reader_hears_that_a_lock_was_drained() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let created = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(created.0, StatusCode::OK, "{}", created.1);
        requested(&mut reader).await;
        // The server has looked for something to do and found nothing.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (status, drain) = locks.ask(DRAIN, json!({"lock_resource": lock})).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "completed");
        assert_eq!(drain["terminal_count"], 1);
        let withdrawn = async {
            while reader.requests().await[0].status != RequestStatus::Cancelled {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), withdrawn)
            .await
            .expect("the reader still can't see it");
        let canceled = json!({"request_state": "canceled"});
        locks.wait_for(REQUEST, &creator, canceled).await;
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_creator_who_removed_the_app_can_still_give_up_a_lock() {
    run(async |world| {
        let (mut creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let created = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(created.0, StatusCode::OK, "{}", created.1);
        requested(&mut reader).await;
        creator.remove(creator.app()).await;
        let (status, drain) = locks.ask(DRAIN, json!({"lock_resource": lock})).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "completed");
        locks.stop().await;
        world.database.cleanup().await;
    });
}
