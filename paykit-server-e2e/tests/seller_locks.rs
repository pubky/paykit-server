//! The Locks server's way through the whole server on Paykit v0.2: signed requests over HTTP, the
//! creators' and readers' wallets, and the server's own workers.
#![recursion_limit = "256"]

use std::{sync::Arc, time::Duration};

use alloy_primitives::Address;
use axum::http::StatusCode;
use bitcoin::{Txid, hashes::Hash};
use homeservers::Homeservers;
use locks::{BUNDLE, PRICE, invoice, publish_lock, publish_lock_for, requested};
use orders::{market, now, pay_request, pay_with, prove_payment_of, references, waiting};
use paykit_sdk_v02::RequestStatus;
use paykit_server::{
    application::create_invoice::{ReaderWalletError, ReaderWallets},
    config::{Config, UsdtConfig},
    domain::{
        locks::{ReaderPubky, parse_reader},
        receiving::USDT_ENDPOINT,
    },
    persistence::identity_key,
    seller_setup::SellerSetupError,
};
use pubky_dispatch_client::{
    app::HomeserverReader,
    transport::{BoxFuture, TransportError},
};
use pubky_dispatch_core::records::IDENTITY_PATH;
use running::{Chain, Running as Locks};
use sellers::{Buyer, SellerWallet, WAIT, World, run};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use usdt::{Account, Arbitrum, account_of, report_transfer, request_of};

mod common;
#[path = "fixtures/homeservers.rs"]
mod homeservers;
#[path = "fixtures/locks.rs"]
mod locks;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/running.rs"]
mod running;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/usdt.rs"]
mod usdt;

const INVOICES: &str = "/invoices";
const INVOICES_V2: &str = "/v2/invoices";
const CONNECTION: &str = "/connections/status";
const PAYMENT_STATUS: &str = "/transactions/status";
const PAYMENT_STATUS_V2: &str = "/v2/invoices/status";
const REQUEST: &str = "/payment-requests/status";
const DRAIN: &str = "/payment-request-drains";
const DRAINED: &str = "/payment-request-drain-lookups";
const CLEANUP: &str = "/payment-request-drain-cleanups";
const SETUP_STATUS: &str = "/setup/status";
const OTHER_BUNDLE: &str = "000G40R40M30E209185GR38E2W";
const THIRD_BUNDLE: &str = "000G40R40M30E209185GR38E3W";
const FOURTH_BUNDLE: &str = "000G40R40M30E209185GR38E4W";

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
        let time =
            |of: &str| OffsetDateTime::parse(created[of].as_str().unwrap(), &Rfc3339).unwrap();
        let deadline = time("deadline");
        // Locks waits until the deadline, and the reader has to start a minute before.
        assert!(time("proposal_expires_at") > deadline - Duration::from_secs(1));
        assert_eq!(locks.ask(INVOICES_V2, asked).await, (status, created));

        requested(&mut reader).await;
        let start_by = reader.open_request().await.proposal_expires_at_ms.unwrap();
        let start_by = Duration::from_millis(start_by);
        assert_eq!(
            OffsetDateTime::UNIX_EPOCH + start_by,
            deadline - Duration::from_secs(60)
        );
        let address = pay_request(&world, &mut reader).await;
        locks.chain.pay(&address, PRICE);
        let paid = json!({"payment_state": "confirmed"});
        locks.wait_for(PAYMENT_STATUS_V2, &creator, paid).await;
        locks.stop().await;
        world.database.cleanup().await;
    });
}

/// A creator who sells for USDT, and a reader who has allowed them.
async fn usdt_market(world: &mut World) -> (SellerWallet, Buyer) {
    pay_with(world, USDT_ENDPOINT);
    world.setups.usdt = true;
    let mut creator = world.seller("creator", 0).await;
    let bitkit = world.sellers_bitkit(&mut creator).await;
    let mut setup = world.begin(None).await;
    world
        .answer_in(&bitkit, &mut creator, setup.url(), Some(&[0x22; 20]))
        .await;
    world.setups.complete(&mut setup, WAIT).await.unwrap();
    let mut reader = world.buyer("reader").await;
    reader.allow(&creator).await;
    (creator, reader)
}

/// The creator's invoices can be paid in USDT.
fn usdt_config(world: &World, arbitrum: &Arbitrum) -> Config {
    let mut config = world.config();
    config.usdt = Some(UsdtConfig {
        rpc_url: arbitrum.url.clone(),
        new_invoices: true,
    });
    config
}

/// The reader pays the invoice of [`BUNDLE`] with 5 USDT, and their app reports it.
async fn pay_in_usdt(
    world: &World,
    arbitrum: &Arbitrum,
    reader: &mut Buyer,
    creator: &SellerWallet,
) {
    let reference = world
        .crypto
        .locks_payment_reference(&creator.creator, BUNDLE);
    let address = account_of(&request_of(reader, &reference).await);
    let account = Account::new(1);
    let transfer = arbitrum.transfer(&account, address, 5_000_000, now());
    report_transfer(world, reader, creator, &reference, &account, transfer).await;
}

#[test]
fn a_reader_pays_for_locks_in_usdt() {
    run(async |mut world| {
        let (creator, mut reader) = usdt_market(&mut world).await;
        let arbitrum = Arbitrum::start().await;
        let config = |new_invoices| {
            let mut config = world.config();
            config.usdt = Some(UsdtConfig {
                rpc_url: arbitrum.url.clone(),
                new_invoices,
            });
            config
        };
        let locks: Locks = Locks::start_with(&world, Arc::default(), config(true)).await;
        let pubky = creator.creator.to_string();
        for asks in ["asset", "accepted_asset"] {
            let ready = locks.ask(SETUP_STATUS, json!({"creator": pubky, asks: "USDT"}));
            let ready = ready.await;
            assert_eq!(ready, (StatusCode::OK, json!({"status": "ready"})));
        }

        let price = 5_000_000;
        let in_usdt = publish_lock_for(&world, &creator, "USDT", price);
        let mut set_by_locks = invoice(&in_usdt, &reader.reader);
        set_by_locks["bundle_id"] = OTHER_BUNDLE.into();
        let deadline = (now() + Duration::from_secs(60 * 60)).replace_nanosecond(0);
        set_by_locks["deadline"] = deadline.unwrap().format(&Rfc3339).unwrap().into();
        set_by_locks["payment"] = json!({
            "recipient_pubky": pubky,
            "amount": price.to_string(),
            "asset": "USDT",
            "minimum_confirmations": 1,
        });
        let mut in_bitcoin = invoice(&publish_lock(&world, &creator), &reader.reader);
        in_bitcoin["bundle_id"] = THIRD_BUNDLE.into();
        for (path, asked, units) in [
            (INVOICES, invoice(&in_usdt, &reader.reader), price),
            (INVOICES_V2, set_by_locks.clone(), price),
            // 50,000 sats at 81,000 dollars for a bitcoin.
            (INVOICES, in_bitcoin, 40_500_000),
        ] {
            let bundle = asked["bundle_id"].as_str().unwrap().to_owned();
            let (status, created) = locks.ask(path, asked.clone()).await;
            assert_eq!(status, StatusCode::OK, "{created}");
            assert_eq!(locks.ask(path, asked).await, (status, created));
            let about = json!({"creator": pubky, "bundle_id": bundle});
            let sent = json!({"state": "connected"});
            locks.wait_for_answer(CONNECTION, about.clone(), sent).await;
            let reference = world
                .crypto
                .locks_payment_reference(&creator.creator, &bundle);
            let request = request_of(&mut reader, &reference).await;
            let (account, address) = (Account::new(1), account_of(&request));
            assert_eq!(address, Address::repeat_byte(0x22));
            let transfer = arbitrum.transfer(&account, address, units, now());
            report_transfer(
                &world,
                &mut reader,
                &creator,
                &reference,
                &account,
                transfer,
            )
            .await;
            let paid = json!({"request_state": "accepted", "payment_state": "confirmed"});
            let status = if path == INVOICES {
                REQUEST
            } else {
                PAYMENT_STATUS_V2
            };
            let answer = locks.wait_for_answer(status, about, paid).await;
            assert_eq!(answer["bitcoin"], Value::Null);
            let usdt = json!({
                "confirmations": 1, "amount_matched": true, "paid_on_time": true, "finalized": false,
            });
            assert_eq!(answer["usdt_arbitrum"], usdt);
        }

        // The operator lets USDT invoices run out: only new ones are refused.
        let chain = locks.stop().await;
        let locks = Locks::start_with(&world, chain, config(false)).await;
        for (path, known) in [
            (INVOICES, invoice(&in_usdt, &reader.reader)),
            (INVOICES_V2, set_by_locks),
        ] {
            let mut new = known.clone();
            assert_eq!(locks.ask(path, known).await.0, StatusCode::OK);
            new["bundle_id"] = FOURTH_BUNDLE.into();
            let (status, answer) = locks.ask(path, new).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
            assert_eq!(answer["error"]["code"], "invalid_request");
        }
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_reader_needs_a_wallet_that_pays() {
    run(async |world| {
        let (creator, reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        // The creator's only app is the server's, which asks for payments and makes none.
        let seller = creator.creator.to_string();
        let seller = parse_reader(&seller).unwrap();
        let newcomer = world.dispatch.identity("newcomer").unwrap();
        let newcomer = format!("pubky{}", newcomer.key().id());
        let newcomer = parse_reader(&newcomer).unwrap();
        let requester = world.requester("requester").await;
        for (reader, status, code) in [
            (
                &newcomer,
                StatusCode::SERVICE_UNAVAILABLE,
                "reader_setup_pending",
            ),
            (&seller, StatusCode::CONFLICT, "reader_not_payable"),
            (&requester, StatusCode::CONFLICT, "reader_not_payable"),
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

/// Homeservers that fail for every file but the identities.
struct NoRecords(Arc<dyn HomeserverReader>);

impl HomeserverReader for NoRecords {
    fn get(
        &self,
        identity: [u8; 32],
        path: String,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        if path == IDENTITY_PATH {
            return self.0.get(identity, path);
        }
        Box::pin(async { Err(TransportError::Timeout) })
    }
}

#[test]
fn nobody_knows_a_readers_wallet_while_their_homeserver_fails() {
    run(async |world| {
        let requester = world.requester("requester").await;
        let reader = world.buyer("reader").await.reader;
        let files = Arc::clone(world.dispatch.files());
        let host = world.host_reading(Arc::new(NoRecords(files)));
        for reader in [requester, reader] {
            let wallet = host.wallet(&reader).await;
            assert_eq!(wallet, Err(ReaderWalletError::Unavailable));
        }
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

/// Locks ends a purchase for good when it hears of a conflict, so it has to ask again instead.
#[test]
fn an_invoice_never_names_an_account_that_the_creator_is_leaving() {
    run(async |world| {
        let (creator, reader, _) = market(&world).await;
        let asked = invoice(&publish_lock(&world, &creator), &reader.reader);
        let locks = Locks::start(&world).await;
        let mut change = world.database.pool().begin().await.unwrap();
        sqlx::query(
            "UPDATE creators SET bitcoin_account_generation = bitcoin_account_generation + 1",
        )
        .execute(&mut *change)
        .await
        .unwrap();
        let ((status, answer), ()) = tokio::join!(locks.ask(INVOICES, asked.clone()), async {
            waiting(&world, 1).await;
            change.commit().await.unwrap();
        });
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(answer["error"]["code"], "dependency_unavailable");
        let (status, answer) = locks.ask(INVOICES, asked).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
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

/// The reader has paid from another wallet, so nothing in the creator's feed tells of it.
#[test]
fn a_lock_waits_for_a_payment_that_the_server_has_not_seen_yet() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let mut config = world.config();
        config.electrum.poll_interval = Duration::from_secs(60 * 60);
        let locks = Locks::start_with(&world, Arc::<Chain>::default(), config).await;
        let created = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(created.0, StatusCode::OK, "{}", created.1);
        requested(&mut reader).await;
        let address = prove_payment_of(&world, &reader.open_request().await);
        let transaction = Txid::from_byte_array([1; 32]);
        locks.chain.show(&address, transaction, PRICE);

        let asked = json!({"lock_resource": lock});
        let (status, drain) = locks.ask(DRAIN, asked.clone()).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "active");
        assert_eq!(drain["accepted_count"], 1);
        let chain = locks.stop().await;
        chain.mine(&address);
        let locks = Locks::start_on(&world, chain).await;
        let completed = json!({"status": "completed"});
        locks.wait_for_answer(DRAINED, asked, completed).await;
        let accepted = json!({"request_state": "accepted"});
        locks.wait_for(REQUEST, &creator, accepted).await;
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
fn a_creator_whose_app_is_gone_or_cannot_sell_can_still_give_up_a_lock() {
    for removed in [true, false] {
        run(async move |world| {
            let (mut creator, mut reader, _) = market(&world).await;
            let lock = publish_lock(&world, &creator);
            let locks = Locks::start(&world).await;
            let created = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
            assert_eq!(created.0, StatusCode::OK, "{}", created.1);
            requested(&mut reader).await;
            if removed {
                creator.remove(creator.app()).await;
            } else {
                creator.take_right_to_sell().await;
            }
            let asked = json!({"lock_resource": lock});
            let (status, drain) = locks.ask(DRAIN, asked.clone()).await;
            assert_eq!(status, StatusCode::OK, "{drain}");
            // The reader has the request, and nobody can tell them any more that it is over.
            assert_eq!(drain["status"], "active");
            let address = prove_payment_of(&world, &reader.open_request().await);
            locks.chain.pay(&address, PRICE);
            let completed = json!({"status": "completed"});
            locks.wait_for_answer(DRAINED, asked, completed).await;
            let accepted = json!({"request_state": "accepted"});
            locks.wait_for(REQUEST, &creator, accepted).await;
            locks.stop().await;
            world.database.cleanup().await;
        });
    }
}

/// The app still counts as working, but this server can neither read the reader's answer with it nor
/// withdraw the request.
#[test]
fn a_lock_with_an_unreadable_app_waits_for_what_its_reader_does() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let created = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(created.0, StatusCode::OK, "{}", created.1);
        requested(&mut reader).await;
        let chain = locks.stop().await;
        let (app, _) = world.apps().await[0].clone();
        world.write_other_version(app).await;

        let locks = Locks::start_on(&world, chain).await;
        let asked = json!({"lock_resource": lock});
        let (status, drain) = locks.ask(DRAIN, asked.clone()).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(world.apps().await, [(app, "ready".to_owned())]);
        assert_eq!(drain["status"], "active");
        let address = prove_payment_of(&world, &reader.open_request().await);
        locks.chain.pay(&address, PRICE);
        let completed = json!({"status": "completed"});
        locks.wait_for_answer(DRAINED, asked, completed).await;
        let accepted = json!({"request_state": "accepted"});
        locks.wait_for(REQUEST, &creator, accepted).await;
        locks.stop().await;
        world.database.cleanup().await;
    });
}

/// A reader's answer can be in what the creator's app hasn't read.
#[test]
fn a_lock_is_given_up_once_the_creators_feed_is_read_to_its_end() {
    run(async |world| {
        let (creator, _, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let asked = json!({"lock_resource": lock});
        world.lose_account(&creator, true).await;
        let (status, answer) = locks.ask(DRAIN, asked.clone()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        world.lose_account(&creator, false).await;
        let (status, drain) = locks.ask(DRAIN, asked).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "completed");
        locks.stop().await;
        world.database.cleanup().await;
    });
}

/// The app has read the reader's proof, and takes it in once it has looked them up. A try that failed
/// is no answer yet, but a Homeserver that can't be reached doesn't hold up the lock for good.
#[test]
fn a_lock_is_given_up_once_the_readers_who_wrote_are_looked_up() {
    for reached in [true, false] {
        run(async move |mut world| {
            let (creator, mut reader) = usdt_market(&mut world).await;
            let lock = publish_lock_for(&world, &creator, "USDT", 5_000_000);
            let homeservers = Homeservers::new(&world);
            let sellers = world.host_reading(Arc::clone(&homeservers) as _);
            let arbitrum = Arbitrum::start().await;
            let config = usdt_config(&world, &arbitrum);
            let locks: Locks = Locks::start_for(&world, Arc::default(), config, sellers).await;
            let created = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
            assert_eq!(created.0, StatusCode::OK, "{}", created.1);
            requested(&mut reader).await;
            // The app knows them for ten minutes without another look-up.
            world.dispatch.advance_ms(11 * 60 * 1_000);
            homeservers.silence(&reader);
            pay_in_usdt(&world, &arbitrum, &mut reader, &creator).await;
            homeservers.until(true).await;

            let asked = json!({"lock_resource": lock});
            for _ in 0..10 {
                let (status, answer) = locks.ask(DRAIN, asked.clone()).await;
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
                homeservers.give_up();
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            if reached {
                homeservers.restore(&reader);
            } else {
                // Nobody has asked for an hour, so the reader can have written that just now.
                world.dispatch.advance_ms(60 * 60 * 1_000);
                let (status, answer) = locks.ask(DRAIN, asked.clone()).await;
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
                world.dispatch.advance_ms(90 * 1_000);
            }
            homeservers.give_up();
            let expected = if reached {
                json!({"status": "active", "accepted_count": 1})
            } else {
                json!({"status": "completed", "terminal_count": 1})
            };
            locks.wait_for_answer(DRAIN, asked, expected).await;
            locks.stop().await;
            world.database.cleanup().await;
        });
    }
}

/// The reader has declined another request before they pay. The drain has waited long enough for the
/// first message by then, but the app hasn't asked yet who wrote the second one.
#[test]
fn a_lock_waits_for_a_payment_that_follows_another_message() {
    run(async |mut world| {
        let (creator, mut reader) = usdt_market(&mut world).await;
        let lock = publish_lock_for(&world, &creator, "USDT", 5_000_000);
        let homeservers = Homeservers::new(&world);
        let sellers = world.host_reading(Arc::clone(&homeservers) as _);
        let arbitrum = Arbitrum::start().await;
        let config = usdt_config(&world, &arbitrum);
        let locks: Locks = Locks::start_for(&world, Arc::default(), config, sellers).await;
        let mut other = invoice(&publish_lock(&world, &creator), &reader.reader);
        other["bundle_id"] = OTHER_BUNDLE.into();
        for (bundle, asked) in [
            (BUNDLE, invoice(&lock, &reader.reader)),
            (OTHER_BUNDLE, other),
        ] {
            let (status, answer) = locks.ask(INVOICES, asked).await;
            assert_eq!(status, StatusCode::OK, "{answer}");
            let about = json!({"creator": creator.creator.to_string(), "bundle_id": bundle});
            let sent = json!({"state": "connected"});
            locks.wait_for_answer(CONNECTION, about, sent).await;
        }

        // The app knows the reader for ten minutes without another look-up.
        world.dispatch.advance_ms(11 * 60 * 1_000);
        homeservers.silence(&reader);
        let reference = world
            .crypto
            .locks_payment_reference(&creator.creator, OTHER_BUNDLE);
        let request = request_of(&mut reader, &reference).await.request;
        reader.app.reject_request(&request, None).await.unwrap();
        homeservers.until(true).await;
        world.dispatch.advance_ms(2 * 60 * 1_000);
        let asked = json!({"lock_resource": lock});
        let (status, answer) = locks.ask(DRAIN, asked.clone()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        homeservers.restore(&reader);
        homeservers.give_up();
        let about = json!({"creator": creator.creator.to_string(), "bundle_id": OTHER_BUNDLE});
        let declined = json!({"request_state": "rejected"});
        locks.wait_for_answer(REQUEST, about, declined).await;

        world.dispatch.advance_ms(9 * 60 * 1_000);
        homeservers.silence(&reader);
        pay_in_usdt(&world, &arbitrum, &mut reader, &creator).await;
        homeservers.until(true).await;
        let (status, answer) = locks.ask(DRAIN, asked.clone()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        homeservers.restore(&reader);
        homeservers.give_up();
        let accepted = json!({"status": "active", "accepted_count": 1});
        locks.wait_for_answer(DRAIN, asked, accepted).await;
        locks.stop().await;
        world.database.cleanup().await;
    });
}

/// Nobody knows any more whose answer that would be.
#[test]
fn an_unreadable_request_does_not_hold_up_its_lock() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let created = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(created.0, StatusCode::OK, "{}", created.1);
        requested(&mut reader).await;
        sqlx::query(
            "UPDATE outbox SET intent_envelope = OVERLAY(intent_envelope PLACING $1 FROM 40)",
        )
        .bind([0_u8; 8].as_slice())
        .execute(world.database.pool())
        .await
        .unwrap();
        let (status, drain) = locks.ask(DRAIN, json!({"lock_resource": lock})).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["terminal_count"], 1);
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_lock_does_not_wait_for_what_the_readers_of_another_one_wrote() {
    run(async |world| {
        let (creator, reader, _) = market(&world).await;
        let mut other = world.buyer("other").await;
        other.allow(&creator).await;
        let lock = publish_lock(&world, &creator);
        let other_lock = publish_lock_for(&world, &creator, "BTC", 2 * PRICE);
        let homeservers = Homeservers::new(&world);
        let sellers = world.host_reading(Arc::clone(&homeservers) as _);
        let locks: Locks = Locks::start_for(&world, Arc::default(), world.config(), sellers).await;
        for (lock, reader, bundle) in [
            (&lock, &reader, BUNDLE),
            (&other_lock, &other, OTHER_BUNDLE),
        ] {
            let mut asked = invoice(lock, &reader.reader);
            asked["bundle_id"] = bundle.into();
            let (status, answer) = locks.ask(INVOICES, asked).await;
            assert_eq!(status, StatusCode::OK, "{answer}");
        }
        requested(&mut other).await;
        // The app knows them for ten minutes without another look-up.
        world.dispatch.advance_ms(11 * 60 * 1_000);
        homeservers.silence(&other);
        pay_request(&world, &mut other).await;
        homeservers.until(true).await;

        let (status, drain) = locks.ask(DRAIN, json!({"lock_resource": lock})).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["terminal_count"], 1);
        homeservers.give_up();
        locks.stop().await;
        world.database.cleanup().await;
    });
}

/// The creator removes the app and approves another one, which can't reach the Dispatch to join, or
/// doesn't hear that it `joined`.
async fn approve_app_that_waits(world: &World, creator: &mut SellerWallet, joined: bool) {
    creator.remove(creator.app()).await;
    let mut setup = world.begin(Some(&creator.creator)).await;
    world.answer(creator, &setup).await;
    if joined {
        world.dispatch.lose_answer("POST", "/ops");
    } else {
        world.dispatch.unreachable("POST", "/ops");
    }
    assert_eq!(
        world.setups.complete(&mut setup, WAIT).await,
        Err(SellerSetupError::Unavailable)
    );
    assert_eq!(world.dispatch.faults_left(), 0);
    assert_eq!(world.apps().await[0].1, "approved");
}

/// It reads the readers' answers that the removed app hasn't read.
#[test]
fn a_lock_is_given_up_once_the_creators_new_app_has_joined() {
    run(async |world| {
        let (mut creator, _, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        approve_app_that_waits(&world, &mut creator, false).await;
        let asked = json!({"lock_resource": lock});
        world.dispatch.unreachable("POST", "/ops");
        let (status, answer) = locks.ask(DRAIN, asked.clone()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(world.dispatch.faults_left(), 0);
        let (status, drain) = locks.ask(DRAIN, asked).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "completed");
        assert_eq!(world.apps().await[0].1, "ready");
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_creator_can_give_up_a_lock_with_an_app_that_never_joins() {
    run(async |world| {
        let (mut creator, _, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        approve_app_that_waits(&world, &mut creator, false).await;
        creator.remove(creator.app()).await;
        let (status, drain) = locks.ask(DRAIN, json!({"lock_resource": lock})).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "completed");
        assert_eq!(world.apps().await[0].1, "ended");
        locks.stop().await;
        world.database.cleanup().await;
    });
}

/// The creator takes the right to sell from the app before the server has gone on with it.
#[test]
fn a_creator_can_give_up_a_lock_with_a_new_app_that_cannot_sell() {
    run(async |world| {
        let (mut creator, _, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        approve_app_that_waits(&world, &mut creator, true).await;
        creator.take_right_to_sell().await;
        let (status, drain) = locks.ask(DRAIN, json!({"lock_resource": lock})).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "completed");
        assert_eq!(world.apps().await[0].1, "approved");
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_purchase_and_a_drain_survive_a_restart() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let mut asked = invoice(&lock, &reader.reader);
        let created = locks.ask(INVOICES, asked.clone()).await;
        assert_eq!(created.0, StatusCode::OK, "{}", created.1);

        let locks = Locks::start_on(&world, locks.stop().await).await;
        requested(&mut reader).await;
        let address = pay_request(&world, &mut reader).await;
        let accepted = json!({"request_state": "accepted"});
        locks.wait_for(REQUEST, &creator, accepted).await;
        let drained = json!({"lock_resource": lock});
        let drain = locks.ask(DRAIN, drained.clone()).await;
        assert_eq!(drain.1["accepted_count"], 1, "{}", drain.1);

        let locks = Locks::start_on(&world, locks.stop().await).await;
        assert_eq!(locks.ask(DRAIN, drained.clone()).await, drain);
        assert_eq!(locks.ask(INVOICES, asked.clone()).await, created);
        // Nobody else can buy.
        asked["bundle_id"] = OTHER_BUNDLE.into();
        let (status, answer) = locks.ask(INVOICES, asked).await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        locks.chain.pay(&address, PRICE);
        let completed = json!({"status": "completed", "terminal_count": 1});
        locks.wait_for_answer(DRAINED, drained, completed).await;
        assert_eq!(reader.requests().await.len(), 1);
        locks.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn the_database_shows_nothing_of_a_purchase() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let (status, answer) = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        requested(&mut reader).await;
        let address = pay_request(&world, &mut reader).await;
        locks.chain.pay(&address, PRICE);
        let paid = json!({"status": "confirmed", "amount_matched": true});
        locks.wait_for(PAYMENT_STATUS, &creator, paid).await;
        locks.stop().await;

        let pool = world.database.pool();
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT table_name::text FROM information_schema.tables
             WHERE table_schema = 'public' AND table_name NOT LIKE '\\_sqlx%'",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        let hex = |bytes: &[u8]| -> String {
            let digits = bytes.iter().map(|byte| format!("{byte:02x}"));
            digits.collect()
        };
        let mut hidden = vec![
            hex(&identity_key(&creator.creator).unwrap()),
            hex(&identity_key(&reader.reader).unwrap()),
            // The transaction that paid.
            "01".repeat(32),
        ];
        let reference = world
            .crypto
            .locks_payment_reference(&creator.creator, BUNDLE);
        let creator = creator.creator.to_string();
        for text in [
            creator.trim_start_matches("pubky"),
            reader.reader.to_string().trim_start_matches("pubky"),
            lock.rsplit('/').next().unwrap(),
            BUNDLE,
            &reference,
            &address,
        ] {
            hidden.extend([text.to_owned(), hex(text.as_bytes())]);
        }
        let mut stored = 0;
        for table in tables {
            let rows: Vec<(String, bool)> = sqlx::query_as(&format!(
                "SELECT to_jsonb(entry)::text,
                        jsonb_path_exists(to_jsonb(entry), '$.** ? (@ == {PRICE})')
                 FROM {table} entry"
            ))
            .fetch_all(pool)
            .await
            .unwrap();
            stored += rows.len();
            for (row, shows_price) in rows {
                assert!(!shows_price, "{table} shows the price");
                let shown = hidden.iter().find(|text| row.contains(text.as_str()));
                assert_eq!(shown, None, "{table}");
            }
        }
        assert!(stored > 0);
        world.database.cleanup().await;
    });
}
