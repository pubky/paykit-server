//! The Locks server's way through the whole server on Paykit v0.2: signed requests over HTTP, the
//! creators' and readers' wallets, and the server's own workers.
#![recursion_limit = "256"]

use std::{sync::Arc, time::Duration};

use alloy_primitives::Address;
use async_trait::async_trait;
use axum::http::StatusCode;
use homeservers::Homeservers;
use locks::{BUNDLE, PRICE, invoice, publish_lock, publish_lock_for, requested};
use orders::{
    BITCOIN, end_payment_at, invoices, market, now, pay_request, pay_with, prove_payment_of,
    receipted, references, waiting,
};
use paykit_lib_v02::bodies::PaymentDeadline;
use paykit_sdk_v02::{RequestDestination, RequestStatus};
use paykit_server::{
    application::create_invoice::{ReaderWalletError, ReaderWallets},
    bitcoin::{ObservationTarget, ObservedOutput},
    config::{Config, UsdtConfig},
    domain::{
        locks::{ReaderPubky, parse_reader},
        receiving::USDT_ENDPOINT,
    },
    persistence::identity_key,
    seller_setup::SellerSetupError,
    workers::observer::{ElectrumPort, ObserverError},
};
use pubky_dispatch_client::{
    app::HomeserverReader,
    transport::{BoxFuture, TransportError},
};
use pubky_dispatch_core::records::IDENTITY_PATH;
use running::{Running as Locks, SOON};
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
        // The reader can start to pay until the deadline, and a block can come a day later.
        let start_by = requests[0].proposal_expires_at_ms.unwrap();
        let mined_by = PaymentDeadline::At(start_by + 24 * 60 * 60 * 1_000);
        assert_eq!(requests[0].payment_deadline, Some(mined_by));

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
        // The reader can start to pay until the deadline. Locks wants the time before it.
        assert_eq!(
            time("proposal_expires_at"),
            deadline - Duration::from_micros(1)
        );
        assert_eq!(locks.ask(INVOICES_V2, asked).await, (status, created));

        requested(&mut reader).await;
        let start_by = reader.open_request().await.proposal_expires_at_ms.unwrap();
        let start_by = OffsetDateTime::UNIX_EPOCH + Duration::from_millis(start_by);
        assert_eq!(start_by, deadline - Duration::from_millis(1));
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
            let RequestDestination::Endpoints(endpoints) = &request.destination else {
                panic!("a request without endpoints");
            };
            let offered: Vec<_> = endpoints.keys().map(|endpoint| endpoint.as_str()).collect();
            // With a deadline that Locks sets, only the asset of the price is offered.
            let expected: &[_] = if path == INVOICES_V2 {
                &[USDT_ENDPOINT]
            } else {
                &[BITCOIN, USDT_ENDPOINT]
            };
            assert_eq!(offered, expected);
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
            assert_eq!(answer.get("bitcoin"), Some(&Value::Null));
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
        limit_ms: Option<u64>,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        if path == IDENTITY_PATH {
            return self.0.get(identity, path, limit_ms);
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

/// An Electrum server that nobody can reach.
struct NoElectrum;

#[async_trait]
impl ElectrumPort for NoElectrum {
    async fn observations(
        &self,
        _: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError> {
        Err(ObserverError::Unavailable)
    }
}

/// Waits until the reader sees that their only request is withdrawn.
async fn withdrawn(reader: &mut Buyer) {
    let withdrawn = async {
        while reader.requests().await[0].status != RequestStatus::Cancelled {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    let withdrawn = tokio::time::timeout(SOON, withdrawn).await;
    withdrawn.expect("the reader still can't see it");
}

/// The payment window of every invoice so far ended three minutes ago, after which the server says
/// that it is over.
async fn end_payment(world: &World) {
    end_payment_at(world, now() - Duration::from_secs(3 * 60)).await;
    invoices(world).observation_targets().await.unwrap();
}

/// The server needs only its database for that, and does the rest later.
#[test]
fn a_lock_is_given_up_at_once_while_nobody_else_can_be_reached() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let homeservers = Homeservers::new(&world);
        let sellers = world.host_reading(Arc::clone(&homeservers) as _);
        let config = world.config();
        let locks = Locks::start_for(&world, Arc::new(NoElectrum), config, sellers).await;
        let mut asked = invoice(&lock, &reader.reader);
        let created = locks.ask(INVOICES, asked.clone()).await;
        assert_eq!(created.0, StatusCode::OK, "{}", created.1);
        requested(&mut reader).await;

        // The app knows the reader for ten minutes without another look-up.
        world.dispatch.advance_ms(11 * 60 * 1_000);
        homeservers.silence(&reader);
        world.dispatch.hold_back("GET", "/feed");
        let drained = json!({"lock_resource": lock});
        let drain = locks.ask(DRAIN, drained.clone());
        let drain = tokio::time::timeout(Duration::from_secs(10), drain).await;
        let (status, drain) = drain.expect("an answer at once");
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "active");
        assert_eq!(drain["accepted_count"], 1);
        assert_eq!(drain["cancellation_enqueued_count"], 0);
        world.dispatch.let_go();
        homeservers.restore(&reader);
        homeservers.give_up();

        // Nobody else can buy.
        asked["bundle_id"] = OTHER_BUNDLE.into();
        let (status, answer) = locks.ask(INVOICES, asked).await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        withdrawn(&mut reader).await;
        // The reader can have paid before they heard that.
        let open = json!({"request_state": "proposed"});
        locks.wait_for(REQUEST, &creator, open).await;
        end_payment(&world).await;
        let completed = json!({"status": "completed", "terminal_count": 1});
        let ended = locks.wait_for_answer(DRAINED, drained, completed).await;
        assert_eq!(ended["cleanup_token"], drain["cleanup_token"]);
        let expired = json!({"request_state": "proposal_expired"});
        locks.wait_for(REQUEST, &creator, expired).await;
        locks.stop().await;
        world.database.cleanup().await;
    });
}

/// They paid from another wallet, and the server sees that only after it has withdrawn the request.
#[test]
fn a_reader_who_paid_in_bitcoin_before_the_drain_gets_access() {
    run(async |world| {
        let (creator, mut reader, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        let created = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
        assert_eq!(created.0, StatusCode::OK, "{}", created.1);
        requested(&mut reader).await;
        let address = prove_payment_of(&world, &reader.open_request().await);

        let asked = json!({"lock_resource": lock});
        let (status, drain) = locks.ask(DRAIN, asked.clone()).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "active");
        withdrawn(&mut reader).await;
        locks.chain.pay(&address, PRICE);
        let completed = json!({"status": "completed", "terminal_count": 1});
        locks.wait_for_answer(DRAINED, asked, completed).await;
        let paid = json!({"request_state": "accepted", "payment_state": "confirmed"});
        locks.wait_for(REQUEST, &creator, paid).await;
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
        tokio::time::timeout(Duration::from_secs(5), withdrawn(&mut reader))
            .await
            .expect("the reader still can't see it");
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

/// The app has read the reader's proof, and takes it in once it has looked them up.
#[test]
fn a_reader_who_paid_before_the_drain_gets_access_once_the_app_has_looked_them_up() {
    for restarted in [false, true] {
        run(async move |mut world| {
            let (creator, mut reader) = usdt_market(&mut world).await;
            let lock = publish_lock_for(&world, &creator, "USDT", 5_000_000);
            let homeservers = Homeservers::new(&world);
            let arbitrum = Arbitrum::start().await;
            let start = async |chain| -> Locks {
                let sellers = world.host_reading(Arc::clone(&homeservers) as _);
                Locks::start_for(&world, chain, usdt_config(&world, &arbitrum), sellers).await
            };
            let mut locks = start(Arc::default()).await;
            let created = locks.ask(INVOICES, invoice(&lock, &reader.reader)).await;
            assert_eq!(created.0, StatusCode::OK, "{}", created.1);
            requested(&mut reader).await;
            // The app knows them for ten minutes without another look-up.
            world.dispatch.advance_ms(11 * 60 * 1_000);
            homeservers.silence(&reader);
            pay_in_usdt(&world, &arbitrum, &mut reader, &creator).await;
            homeservers.until(true).await;

            let asked = json!({"lock_resource": lock});
            let (status, drain) = locks.ask(DRAIN, asked.clone()).await;
            assert_eq!(status, StatusCode::OK, "{drain}");
            assert_eq!(drain["status"], "active");
            assert_eq!(drain["accepted_count"], 1);
            let open = json!({"request_state": "proposed", "payment_state": "undetected"});
            locks.wait_for(REQUEST, &creator, open).await;
            if restarted {
                homeservers.give_up();
                locks = start(locks.stop().await).await;
                // The app tries again after a minute.
                world.dispatch.advance_ms(2 * 60 * 1_000);
                homeservers.until(true).await;
            }
            homeservers.restore(&reader);
            homeservers.give_up();

            let paid = json!({"request_state": "accepted", "payment_state": "confirmed"});
            let answer = locks.wait_for(REQUEST, &creator, paid).await;
            assert_eq!(answer["usdt_arbitrum"]["paid_on_time"], true);
            let completed = json!({"status": "completed", "terminal_count": 1});
            let ended = locks.wait_for_answer(DRAINED, asked, completed).await;
            assert_eq!(ended["cleanup_token"], drain["cleanup_token"]);
            let receipt = async {
                while receipted(&mut reader).await.is_empty() {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            };
            let receipt = tokio::time::timeout(SOON, receipt).await;
            receipt.expect("a receipt");
            let reference = world
                .crypto
                .locks_payment_reference(&creator.creator, BUNDLE);
            assert_eq!(receipted(&mut reader).await, [reference]);
            locks.stop().await;
            world.database.cleanup().await;
        });
    }
}

/// Nobody has a request for it.
#[test]
fn a_creator_can_give_up_a_lock_before_their_new_app_has_joined() {
    run(async |world| {
        let (mut creator, _, _) = market(&world).await;
        let lock = publish_lock(&world, &creator);
        let locks = Locks::start(&world).await;
        creator.remove(creator.app()).await;
        let mut setup = world.begin(Some(&creator.creator)).await;
        world.answer(&mut creator, &setup).await;
        world.dispatch.unreachable("POST", "/ops");
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::Unavailable)
        );
        assert_eq!(world.dispatch.faults_left(), 0);
        let (status, drain) = locks.ask(DRAIN, json!({"lock_resource": lock})).await;
        assert_eq!(status, StatusCode::OK, "{drain}");
        assert_eq!(drain["status"], "completed");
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
