//! Orders in USDT: the buyer's proof names a transfer, the chain shows it, and Paykit's credit
//! makes the order paid.
#![recursion_limit = "256"]

use std::{
    cell::Cell,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use axum::http::StatusCode;
use orders::{
    AMOUNT, HOUR, Orders, Payment, ask, damage_record, lock, locks_usdt_order_v2, make_it, market,
    now, owed, pass_pause, pay_with, receipted, receipts, repair_record, report_changed,
    resolve_with, restarted, shop, shop_order, usdt_order, wait_for, waiting,
};
use paykit_lib_v02::bodies::PaymentProof;
use paykit_sdk_v02::{
    Asset, Decimal, ListVersion, PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload,
    PaymentReference, RequestDestination, RequestDraft, rail::RailError,
};
use paykit_server::{
    domain::{
        locks::CreatorPubky,
        receiving::{USDT_ENDPOINT, UsdtAddress},
    },
    persistence::{
        MarketplaceResolutionOutcome, OwedRequest, PaymentDrainStore, SellerRequests, identity_key,
    },
    usdt::{Fit, OrderTerms, ProvenTransfer, VerificationError},
    usdt_proof::{UsdtProofs, settlement_id, signed_by},
};
use pubky_dispatch_client::app::OpBatch;
use sellers::{Buyer, SellerWallet, World, as_time_passes, run, until_held_back};
use serde_json::Value;
use sqlx::{Executor as _, Postgres, Transaction};
use time::OffsetDateTime;
use tokio::task::JoinSet;
use tracing::{Event, Subscriber};
use tracing_subscriber::{Layer, layer::Context, prelude::*};
use usdt::{
    Account, Arbitrum, BitkitRail, PRICE, Seen, SeenTransfer, Transfer, account_of, credit_in,
    look, payable_account, record_of, report, report_transfer, request_of, seen,
};
use uuid::Uuid;

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/usdt.rs"]
mod usdt;

const MINUTE: Duration = Duration::from_secs(60);

/// As [`market`], with an empty chain and buyers who pay in USDT.
async fn usdt_market(world: &World) -> (SellerWallet, Buyer, Orders, Arbitrum) {
    let (seller, buyer, orders) = market(world).await;
    pay_with(world, USDT_ENDPOINT);
    (seller, buyer, orders, Arbitrum::start().await)
}

/// Sends the buyer the request of a new order over 5 USDT.
async fn offer(
    world: &World,
    orders: &Orders,
    seller: &SellerWallet,
    buyer: &Buyer,
    reference: &str,
) -> Uuid {
    let id = usdt_order(world, &seller.creator, buyer, reference).await;
    orders.send(&seller.creator).await.unwrap();
    id
}

/// A transfer to the address that the request of this order names.
async fn transfer(
    arbitrum: &Arbitrum,
    buyer: &mut Buyer,
    reference: &str,
    account: &Account,
    units: u64,
    time: OffsetDateTime,
) -> Transfer {
    let seller = account_of(&request_of(buyer, reference).await);
    arbitrum.transfer(account, seller, units, time)
}

/// The buyer pays the order with this reference now, and their app reports it.
async fn pay(
    world: &World,
    arbitrum: &Arbitrum,
    buyer: &mut Buyer,
    seller: &SellerWallet,
    reference: &str,
) {
    let account = Account::new(1);
    let paid = transfer(arbitrum, buyer, reference, &account, PRICE, now()).await;
    report_transfer(world, buyer, seller, reference, &account, paid).await;
}

/// Sends the buyer a request that no order here has, as after a restore of the database.
async fn request_without_order(
    orders: &Orders,
    seller: &SellerWallet,
    buyer: &Buyer,
    reference: &str,
) {
    let amount = PaymentAmount {
        asset: Asset::new("usdt").unwrap(),
        value: Decimal::new("5").unwrap(),
    };
    let endpoint = PaymentEndpointIdentifier::new(USDT_ENDPOINT).unwrap();
    let address = common::marketplace_rig::USDT_ADDRESS;
    let address = PaymentEndpointPayload::new(address).unwrap();
    let draft = RequestDraft::new(
        amount,
        PaymentReference::new(reference).unwrap(),
        RequestDestination::Endpoints([(endpoint, address)].into()),
    );
    let buyer = identity_key(&buyer.reader).unwrap();
    let sent = orders.feeds().with(&seller.creator, move |paykit| {
        Box::pin(async move { Ok(Box::pin(paykit.send_request(buyer, draft)).await?) })
    });
    sent.await.unwrap();
    orders.feeds().wait_until_sent().await;
}

/// The payment window of every order so far ends now.
async fn end_payment(world: &World) {
    sqlx::query("UPDATE marketplace_payment_preparations SET payment_deadline = clock_timestamp()")
        .execute(world.database.pool())
        .await
        .unwrap();
}

/// The payment window of this order ends now.
async fn end_payment_of(world: &World, id: Uuid) {
    sqlx::query(
        "UPDATE marketplace_payment_preparations
         SET payment_deadline = GREATEST(
             clock_timestamp(),
             activated_at + INTERVAL '1 microsecond'
         )
         WHERE id = $1",
    )
    .bind(id)
    .execute(world.database.pool())
    .await
    .unwrap();
}

/// The server reads the buyers' proofs, asks the chain about them, and gives the receipts.
async fn settle(world: &World, orders: &Orders, arbitrum: &Arbitrum, creator: &CreatorPubky) {
    world.setups.feeds.read(creator).await.unwrap();
    look(world, arbitrum).await;
    orders.give(creator).await.unwrap();
}

fn view(state: &str, paid: bool, usdt: Option<SeenTransfer>) -> Seen {
    Seen {
        payment_state: state.to_owned(),
        paid,
        usdt,
    }
}

fn nothing() -> Seen {
    view("undetected", false, None)
}

/// The transfer pays the order, and Paykit hasn't credited it yet.
fn detected() -> Seen {
    let transfer = SeenTransfer {
        units: PRICE.to_string(),
        confirmed: false,
        amount_matched: true,
        paid_on_time: true,
        finalized: false,
        not_credited: None,
    };
    view("detected", false, Some(transfer))
}

fn paid(units: u64, finalized: bool) -> Seen {
    let transfer = SeenTransfer {
        units: units.to_string(),
        confirmed: true,
        amount_matched: true,
        paid_on_time: true,
        finalized,
        not_credited: None,
    };
    view("confirmed", true, Some(transfer))
}

/// The money has come, and it doesn't pay the order. The seller decides what becomes of it.
fn for_the_seller(state: &str, units: u64, not_credited: Option<&str>) -> Seen {
    let transfer = SeenTransfer {
        units: units.to_string(),
        confirmed: true,
        amount_matched: false,
        paid_on_time: false,
        finalized: false,
        not_credited: not_credited.map(str::to_owned),
    };
    view(state, false, Some(transfer))
}

/// Nobody can say whether the transfer has paid for something else.
fn unclear() -> Seen {
    for_the_seller("confirmed", PRICE, Some("seller_disconnected"))
}

fn canceled() -> Seen {
    for_the_seller("confirmed", PRICE, Some("request_ended"))
}

/// The transfer has paid for something else, so the order is like one without a payment.
fn expired() -> Seen {
    view("expired", false, None)
}

/// The account that the status of an order names for a refund.
async fn paid_from(world: &World, creator: &CreatorPubky, id: Uuid) -> Option<Value> {
    let usdt = ask(world, creator, id, "status").await.1["usdt_arbitrum"].take();
    usdt.get("payment_address").cloned()
}

/// How the status names this account.
fn named(account: &Account) -> Option<Value> {
    Some(Value::from(format!("{:#x}", account.address())))
}

/// The transfer was seen for this order on Paykit v0.1.
async fn used_on_v01(world: &World, transfer: Transfer, id: Uuid) {
    let transfer = transfer.identity();
    let transfer = world.crypto.usdt_transfer_lookup_hash(transfer.as_bytes());
    sqlx::query(
        "INSERT INTO usdt_observations (id, marketplace_preparation_id, transfer_lookup_hash,
             observation_envelope, confirmations, present, finalized)
         VALUES (GEN_RANDOM_UUID(), $1, $2, '', 1, TRUE, TRUE)",
    )
    .bind(id)
    .bind(transfer.as_bytes().as_slice())
    .execute(world.database.pool())
    .await
    .unwrap();
}

async fn cancel(world: &World, creator: &CreatorPubky, id: Uuid) -> StatusCode {
    ask(world, creator, id, "cancel").await.0
}

/// When the seller's Dispatch stops answering: after the server has read the feed, or before that,
/// or with a proxy in between that still answers.
const OUTAGES: [&str; 3] = ["after the feed", "before the feed", "behind a proxy"];

/// It is the next request for the feed or for a record that gets no answer, whatever else the app asks
/// first. From time to time it asks for the seller's lists, and goes on without them.
fn begin_outage(world: &World, outage: &str) {
    match outage {
        "before the feed" => world.dispatch.unreachable("GET", "/feed"),
        "after the feed" => world.dispatch.unreachable("GET", "/records/"),
        _ => world.dispatch.refuse("GET", "/records/", 404, "not_found"),
    }
}

/// The seller's Dispatch answers again, which the server finds out as it reads the feed.
async fn end_outage(world: &World, orders: &Orders, creator: &CreatorPubky) {
    as_time_passes(world, orders.read(creator)).await;
}

/// The seller's app can no longer read its record of the order with this reference.
async fn damage(world: &World, creator: &CreatorPubky, reference: &str) {
    let reference = reference.to_owned();
    let damaged = world.setups.feeds.with(creator, move |paykit| {
        Box::pin(async move {
            let record = record_of(paykit, &reference).await;
            let app = paykit.app_mut();
            let unknown = Some(br#"{"v":99}"#.as_slice());
            let write = app.held_record_op(&record, unknown, Vec::new()).await?;
            app.submit_batch(OpBatch::for_protocol("paykit").entry(write))
                .await?;
            Ok(())
        })
    });
    damaged.await.unwrap();
}

/// As if the seller had sold this with their Bitkit alone: the server doesn't know what was paid.
async fn forget_payment(world: &World, id: Uuid) {
    let forgotten = sqlx::query(
        "DELETE FROM usdt_proofs USING outbox
         WHERE outbox.id = outbox_id AND marketplace_preparation_id = $1",
    )
    .bind(id)
    .execute(world.database.pool())
    .await
    .unwrap();
    assert_eq!(forgotten.rows_affected(), 1);
}

/// The server asks the chain about the proof of this order alone.
async fn look_at(world: &World, arbitrum: &Arbitrum, id: Uuid) {
    sqlx::query(
        "UPDATE usdt_proofs SET next_check_at = NOW() - INTERVAL '1 hour' FROM outbox
         WHERE outbox.id = outbox_id AND marketplace_preparation_id = $1",
    )
    .bind(id)
    .execute(world.database.pool())
    .await
    .unwrap();
    let node = arbitrum.verifier();
    shop(world).check_usdt_proofs(&node, 1).await.unwrap();
}

/// The server is about to ask Paykit for the credit of this order. Returns what its buyer is owed.
async fn start_credit(world: &World, creator: &CreatorPubky, id: Uuid) -> OwedRequest {
    let requests = SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));
    let request: Uuid =
        sqlx::query_scalar("SELECT id FROM outbox WHERE marketplace_preparation_id = $1")
            .bind(id)
            .fetch_one(world.database.pool())
            .await
            .unwrap();
    let owed = requests.owed(creator).await.unwrap();
    let owed = owed.into_iter().find(|owed| owed.id == request).unwrap();
    assert!(requests.start_credit(&owed).await.unwrap());
    owed
}

/// The server hears that Paykit has credited this transfer from the account to the buyer's request.
async fn credited_with(
    requests: &SellerRequests,
    seller: &SellerWallet,
    buyer: &Buyer,
    request: &OwedRequest,
    (account, sent): (&Account, Transfer),
) {
    let (payer, payee) = (buyer.app.identity(), seller.identity.public());
    let proof = account.proof(&payer, &payee, sent);
    let endpoint = PaymentEndpointIdentifier::new(USDT_ENDPOINT).unwrap();
    let transfer = ProvenTransfer {
        signed: signed_by(&endpoint, &proof, &payer, &payee).unwrap(),
        requested_at: now() - HOUR,
        credited: true,
    };
    let credits = [(request.request_hash, transfer)];
    requests.credited(&seller.creator, &credits).await.unwrap();
}

/// Paykit credits the payment of the order with this reference, without a look at what became of it
/// here.
async fn confirm(world: &World, creator: &CreatorPubky, reference: &str) -> Option<String> {
    let reference = reference.to_owned();
    let confirmed = world.setups.feeds.with(creator, move |paykit| {
        Box::pin(async move {
            let sale = record_of(paykit, &reference).await;
            Ok(paykit.confirm_payment(&sale).await)
        })
    });
    confirmed.await.unwrap().ok().flatten()
}

/// The chain has no transaction any more until it shows the returned one again.
async fn take_back(world: &World, arbitrum: &Arbitrum) -> Value {
    let chain = arbitrum.show(without_transactions(arbitrum));
    look(world, arbitrum).await;
    chain
}

/// Gives what is owed, and does `meanwhile` while the answer to the first credit is on its way.
async fn during_a_credit(
    world: &World,
    orders: &Orders,
    creator: &CreatorPubky,
    meanwhile: impl Future<Output = ()>,
) {
    world.dispatch.hold_back_next("POST", "/ops");
    let meanwhile = async {
        while world.dispatch.held_back_now() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        meanwhile.await;
        world.dispatch.let_go();
    };
    let (given, ()) = tokio::join!(orders.give(creator), meanwhile);
    given.unwrap();
}

/// A cancellation that has begun, with the locks that it takes.
async fn canceling(world: &World, id: Uuid) -> Transaction<'static, Postgres> {
    let mut cancellation = world.database.pool().begin().await.unwrap();
    for lock in [
        "SELECT 1 FROM marketplace_settlements WHERE preparation_id = $1 FOR UPDATE",
        "SELECT 1 FROM outbox WHERE marketplace_preparation_id = $1 FOR UPDATE",
    ] {
        let lock = sqlx::query(lock).bind(id);
        lock.execute(&mut *cancellation).await.unwrap();
    }
    cancellation
}

/// From now on a change of a proof waits for the end of [`hold_up_changes`].
async fn let_changes_wait(world: &World) {
    sqlx::raw_sql(
        "CREATE FUNCTION wait() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock_shared(1, 1);
             RETURN NEW;
         END $$;
         CREATE TRIGGER wait BEFORE UPDATE ON usdt_proofs
             FOR EACH ROW EXECUTE FUNCTION wait()",
    )
    .execute(world.database.pool())
    .await
    .unwrap();
}

async fn hold_up_changes(world: &World) -> Transaction<'static, Postgres> {
    let mut held = world.database.pool().begin().await.unwrap();
    let hold = "SELECT pg_advisory_xact_lock(1, 1)";
    sqlx::query(hold).execute(&mut *held).await.unwrap();
    held
}

/// As if Paykit had been asked to credit the transfer to this order, right after the seller's Bitkit
/// had credited it to another one.
async fn credited_to_another(world: &World, id: Uuid) {
    let elsewhere = sqlx::query(
        "UPDATE usdt_proofs SET credited_elsewhere = TRUE FROM outbox
         WHERE outbox.id = outbox_id AND marketplace_preparation_id = $1",
    );
    let elsewhere = elsewhere.bind(id).execute(world.database.pool()).await;
    assert_eq!(elsewhere.unwrap().rows_affected(), 1);
}

/// How many transfers have paid a seller, but no order here.
async fn taken(world: &World) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM usdt_transfers_taken")
        .fetch_one(world.database.pool())
        .await
        .unwrap()
}

/// Whether the transfer that the buyer's proof names can pay the order, and whether it does.
async fn proof_of(world: &World, id: Uuid) -> (bool, bool) {
    sqlx::query_as(
        "SELECT pays, credited FROM usdt_proofs JOIN outbox ON outbox.id = outbox_id
         WHERE marketplace_preparation_id = $1",
    )
    .bind(id)
    .fetch_one(world.database.pool())
    .await
    .unwrap()
}

/// A chain that doesn't have the transactions that this one has now.
fn without_transactions(arbitrum: &Arbitrum) -> Value {
    let chain = arbitrum.show(Value::Null);
    arbitrum.show(chain.clone());
    let mut empty = chain;
    empty["receipts"] = serde_json::json!({});
    empty
}

#[test]
fn an_order_is_paid_once_paykit_has_credited_the_transfer() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        orders.give(creator).await.unwrap();
        assert_eq!(seen(&world, creator, id).await, nothing());

        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, id).await, detected());
        let (status, answer) = ask(&world, creator, id, "cancel").await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(answer["error"]["code"], "payment_detected");
        assert!(receipted(&mut buyer).await.is_empty());

        orders.give(creator).await.unwrap();
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_transfer_is_looked_at_until_its_block_is_final() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        let empty = arbitrum.show(Value::Null);
        arbitrum.show(empty.clone());
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));

        // The chain takes the block back, and has the transaction again later.
        let chain = arbitrum.show(empty.clone());
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, id).await, nothing());
        arbitrum.show(chain);
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));

        arbitrum.finalize();
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, true));
        arbitrum.show(empty);
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, true));
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

/// The time of the block counts, not the time at which the server learns of it or gives the
/// receipt.
#[test]
fn a_payment_in_time_counts_also_when_the_server_is_late() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let mut ids = Vec::new();
        for reference in ["no receipt yet", "no answer from the chain"] {
            ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
        }
        let mut report = async |reference: &str| {
            let paid = transfer(&arbitrum, &mut buyer, reference, &account, PRICE, now()).await;
            report_transfer(&world, &mut buyer, &seller, reference, &account, paid).await;
            world.setups.feeds.read(creator).await.unwrap();
        };
        report("no receipt yet").await;
        look(&world, &arbitrum).await;
        report("no answer from the chain").await;
        let chain = arbitrum.show(Value::Null);
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, ids[1]).await, nothing());
        assert_eq!(owed(&world, ids[1]).await.as_deref(), Some("receipt"));

        end_payment(&world).await;
        assert_eq!(seen(&world, creator, ids[0]).await, detected());
        arbitrum.show(chain);
        look(&world, &arbitrum).await;
        for id in &ids {
            assert_eq!(seen(&world, creator, *id).await, detected());
        }
        orders.give(creator).await.unwrap();
        for id in ids {
            assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        }
        assert_eq!(receipted(&mut buyer).await.len(), 2);
        world.database.cleanup().await;
    });
}

#[test]
fn a_transfer_that_does_not_fit_the_order_is_for_the_seller_to_decide() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let late = offer(&world, &orders, &seller, &buyer, "late").await;
        end_payment(&world).await;
        let mut ids = Vec::new();
        for (reference, units, after) in [
            ("late", PRICE, MINUTE),
            ("too little", PRICE - 1, Duration::ZERO),
            ("nothing", 0, Duration::ZERO),
            ("more", PRICE + 1, Duration::ZERO),
        ] {
            if reference != "late" {
                ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
            }
            let time = now() + after;
            let sent = transfer(&arbitrum, &mut buyer, reference, &account, units, time).await;
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
        }
        settle(&world, &orders, &arbitrum, creator).await;
        let expected = [
            (late, for_the_seller("expired", PRICE, Some("late"))),
            (ids[0], for_the_seller("confirmed", PRICE - 1, None)),
            (ids[1], nothing()),
            (ids[2], paid(PRICE + 1, false)),
        ];
        for (id, expected) in expected {
            assert_eq!(seen(&world, creator, id).await, expected);
        }
        assert_eq!(receipted(&mut buyer).await, ["more"]);
        world.database.cleanup().await;
    });
}

/// The Shop offers that address for a refund, so it needs the one of the money that has come for this
/// order, and none otherwise.
#[test]
fn the_status_names_the_account_that_paid_the_order() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let sender = named(&account);
        let paid_from = async |id: Uuid| paid_from(&world, creator, id).await;

        let paid = offer(&world, &orders, &seller, &buyer, "paid").await;
        let same = offer(&world, &orders, &seller, &buyer, "same transfer").await;
        let sent = transfer(&arbitrum, &mut buyer, "paid", &account, PRICE, now()).await;
        report_transfer(&world, &mut buyer, &seller, "paid", &account, sent).await;
        assert_eq!(paid_from(paid).await, None);
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, paid).await, detected());
        assert_eq!(paid_from(paid).await, None);
        orders.give(creator).await.unwrap();
        assert_eq!(paid_from(paid).await, sender);

        report_transfer(&world, &mut buyer, &seller, "same transfer", &account, sent).await;
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, same).await, nothing());
        assert_eq!(paid_from(paid).await, sender);

        for (reference, units, after) in [
            ("too little", PRICE - 1, Duration::ZERO),
            ("late", PRICE, MINUTE),
        ] {
            let id = offer(&world, &orders, &seller, &buyer, reference).await;
            if reference == "late" {
                end_payment(&world).await;
            }
            let time = now() + after;
            let sent = transfer(&arbitrum, &mut buyer, reference, &account, units, time).await;
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
            settle(&world, &orders, &arbitrum, creator).await;
            assert_eq!(paid_from(id).await, sender, "{reference}");
        }

        // Paykit can't rule out that this one has paid for something else.
        offer(&world, &orders, &seller, &buyer, "damaged").await;
        damage(&world, creator, "damaged").await;
        let order = offer(&world, &orders, &seller, &buyer, "unclear").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "unclear").await;
        settle(&world, &orders, &arbitrum, creator).await;
        sqlx::query("UPDATE usdt_proofs SET refusals = 8 WHERE refusals > 0")
            .execute(world.database.pool())
            .await
            .unwrap();
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        // That stays so when the seller cancels the order.
        for expected in [unclear(), canceled()] {
            assert_eq!(seen(&world, creator, order).await, expected);
            assert_eq!(paid_from(order).await, None);
            assert_eq!(cancel(&world, creator, order).await, StatusCode::OK);
        }
        world.database.cleanup().await;
    });
}

/// The seller decides about each order that shows a transfer, and a buyer can report one transfer for
/// several. It belongs to the order that it was found for first, whichever is older.
#[test]
fn only_one_order_shows_a_transfer_that_pays_none() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        stranger.allow(&seller).await;
        let account = Account::new(1);
        let sender = named(&account);
        let from = async |id: Uuid| paid_from(&world, creator, id).await;
        for (name, first, units, after, unpaid) in [
            ("too little", 0, PRICE - 1, Duration::ZERO, nothing()),
            ("late", 1, PRICE, MINUTE, expired()),
        ] {
            let references = [1, 2].map(|number| format!("{name} {number}"));
            let mut ids = Vec::new();
            for reference in &references {
                ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
            }
            let copied = offer(&world, &orders, &seller, &stranger, name).await;
            if name == "late" {
                end_payment(&world).await;
            }
            let time = now() + after;
            let one = &references[0];
            let sent = transfer(&arbitrum, &mut buyer, one, &account, units, time).await;
            // Anybody can name a transfer. That takes nothing from those who made it.
            let other = Account::new(2);
            report_transfer(&world, &mut stranger, &seller, name, &other, sent).await;
            settle(&world, &orders, &arbitrum, creator).await;
            assert_eq!(from(copied).await, None, "{name}");

            let second = 1 - first;
            let reported = async |buyer: &mut Buyer, order: usize| {
                let reference = &references[order];
                report_transfer(&world, buyer, &seller, reference, &account, sent).await;
                world.setups.feeds.read(creator).await.unwrap();
            };
            reported(&mut buyer, first).await;
            look(&world, &arbitrum).await;
            assert_eq!(from(ids[first]).await, sender, "{name}");
            // The transfer could pay the other order, until the server has looked and its block is
            // final.
            reported(&mut buyer, second).await;
            assert_eq!(from(ids[first]).await, None, "{name}");
            look(&world, &arbitrum).await;
            assert_eq!(seen(&world, creator, ids[second]).await, unpaid, "{name}");
            assert!(seen(&world, creator, ids[first]).await.usdt.is_some());
            assert_eq!(from(ids[first]).await, None, "{name}");

            // Also if the other order is the first to see it again after a reorg.
            let chain = take_back(&world, &arbitrum).await;
            assert_eq!(from(ids[first]).await, None, "{name}");
            arbitrum.show(chain);
            sqlx::query(
                "UPDATE usdt_proofs SET next_check_at = NOW() FROM outbox
                 WHERE outbox.id = outbox_id AND marketplace_preparation_id = $1",
            )
            .bind(ids[second])
            .execute(world.database.pool())
            .await
            .unwrap();
            let node = arbitrum.verifier();
            shop(&world).check_usdt_proofs(&node, 1).await.unwrap();
            assert_eq!(seen(&world, creator, ids[second]).await, unpaid, "{name}");
            arbitrum.finalize();
            look(&world, &arbitrum).await;
            assert_eq!(from(ids[first]).await, sender, "{name}");
            assert_eq!(seen(&world, creator, ids[second]).await, unpaid, "{name}");

            if name == "late" {
                // It is in time for a later order. Once it pays that one, no other shows it.
                let pays = offer(&world, &orders, &seller, &buyer, "in time").await;
                report_transfer(&world, &mut buyer, &seller, "in time", &account, sent).await;
                world.setups.feeds.read(creator).await.unwrap();
                look(&world, &arbitrum).await;
                assert_eq!(seen(&world, creator, pays).await, detected());
                for id in [pays, ids[0], ids[1]] {
                    assert_eq!(from(id).await, None);
                }
                orders.give(creator).await.unwrap();
                assert_eq!(seen(&world, creator, pays).await, paid(PRICE, true));
                assert_eq!(from(pays).await, sender);
                for id in ids {
                    assert_eq!(seen(&world, creator, id).await, unpaid);
                }
            }
        }
        world.database.cleanup().await;
    });
}

/// A new app of the seller would go on where the removed one stopped.
#[test]
fn an_order_names_no_account_as_long_as_it_can_get_its_credit_after_a_reconnect() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = seller.creator.clone();
        let creator = &creator;
        let account = Account::new(1);
        let references = ["not tried", "same transfer", "tried"];
        let mut ids = Vec::new();
        for reference in references {
            ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
        }
        let sent = transfer(&arbitrum, &mut buyer, "tried", &account, PRICE, now()).await;
        report_transfer(&world, &mut buyer, &seller, "tried", &account, sent).await;
        let sent = transfer(&arbitrum, &mut buyer, "not tried", &account, PRICE, now()).await;
        for reference in &references[..2] {
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
            world.setups.feeds.read(creator).await.unwrap();
            look(&world, &arbitrum).await;
        }
        arbitrum.finalize();
        look(&world, &arbitrum).await;
        // As if the answer to its credit had never come.
        sqlx::query(
            "UPDATE usdt_proofs SET crediting = TRUE FROM outbox
             WHERE outbox.id = outbox_id AND marketplace_preparation_id = $1",
        )
        .bind(ids[2])
        .execute(world.database.pool())
        .await
        .unwrap();
        let app = seller.app();
        seller.remove(app).await;
        world.setups.feeds.follow(creator).await;
        let ended = |reason: &str| {
            let mut seen = for_the_seller("confirmed", PRICE, Some(reason));
            seen.usdt.as_mut().unwrap().finalized = true;
            seen
        };
        let disconnected = ended("seller_disconnected");
        for (id, expected) in ids.iter().zip([&disconnected, &nothing(), &disconnected]) {
            assert_eq!(seen(&world, creator, *id).await, *expected);
            assert_eq!(paid_from(&world, creator, *id).await, None);
        }

        // A cancellation ends that. What became of the transfer that was tried stays unknown.
        for (id, expected) in [
            (ids[2], ended("request_ended")),
            (ids[1], nothing()),
            (ids[0], ended("request_ended")),
        ] {
            assert_eq!(paid_from(&world, creator, id).await, None);
            assert_eq!(cancel(&world, creator, id).await, StatusCode::OK);
            assert_eq!(seen(&world, creator, id).await, expected);
        }
        for (id, account) in ids.iter().zip([named(&account), None, None]) {
            assert_eq!(paid_from(&world, creator, *id).await, account);
        }

        used_on_v01(&world, sent, ids[1]).await;
        assert_eq!(seen(&world, creator, ids[0]).await, nothing());
        world.database.cleanup().await;
    });
}

/// The clocks of the chain, of the seller's app and of the server can differ. Paykit allows for two
/// hours, and so does the seller's Bitkit.
#[test]
fn a_transfer_from_up_to_two_hours_before_the_order_pays_it() {
    run(async |world| {
        make_it(&world, now()).await;
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        for (reference, minutes, expected) in [
            ("shortly before", 110, paid(PRICE, false)),
            ("long before", 130, nothing()),
            // Paykit counts from the request, which can go out later than its order.
            ("request sent late", 110, nothing()),
        ] {
            let id = usdt_order(&world, creator, &buyer, reference).await;
            if reference == "request sent late" {
                world.dispatch.advance_ms(30 * 60 * 1000);
            }
            orders.send(creator).await.unwrap();
            let time = now() - minutes * MINUTE;
            let sent = transfer(&arbitrum, &mut buyer, reference, &account, PRICE, time).await;
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
            settle(&world, &orders, &arbitrum, creator).await;
            assert_eq!(seen(&world, creator, id).await, expected, "{reference}");
        }
        assert_eq!(receipted(&mut buyer).await, ["shortly before"]);
        world.database.cleanup().await;
    });
}

/// The buyer's app can have been offline, or have waited for the block to be final.
#[test]
fn a_proof_that_comes_after_the_deadline_is_read_at_once() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        let paid_at = now();
        let sent = transfer(&arbitrum, &mut buyer, "order", &account, PRICE, paid_at).await;
        end_payment(&world).await;
        let mut served = JoinSet::new();
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = async {
                report_transfer(&world, &mut buyer, &seller, "order", &account, sent).await;
                wait_for(&world, id, "delivered", Some("proof_submitted")).await;
            } => {}
        }
        served.shutdown().await;
        look(&world, &arbitrum).await;
        orders.give(creator).await.unwrap();
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));

        // Without a proof, this ends after a day.
        let requests = world.setups.feeds.host().requests();
        assert!(!requests.has_work(creator).await.unwrap());
        let unpaid = offer(&world, &orders, &seller, &buyer, "unpaid").await;
        end_payment(&world).await;
        assert!(requests.has_work(creator).await.unwrap());
        assert_eq!(requests.apps_with_work().await.unwrap().len(), 1);
        assert!(requests.undelivered(creator).await.unwrap().is_empty());
        sqlx::query(
            "UPDATE outbox SET usdt_proof_until = usdt_proof_until - INTERVAL '1 day 1 hour'
             WHERE marketplace_preparation_id = $1",
        )
        .bind(unpaid)
        .execute(world.database.pool())
        .await
        .unwrap();
        assert!(!requests.has_work(creator).await.unwrap());
        assert!(requests.apps_with_work().await.unwrap().is_empty());
        world.database.cleanup().await;
    });
}

/// The server sees a transfer only by the buyer's proof. So the request has arrived, whatever the
/// server knew of its message, and isn't sent again while the transfer still has to count.
#[test]
fn an_order_with_a_proof_is_not_asked_for_again() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        for before in ["sent", "waiting_for_buyer"] {
            let id = offer(&world, &orders, &seller, &buyer, before).await;
            sqlx::query("UPDATE outbox SET status = $2 WHERE marketplace_preparation_id = $1")
                .bind(id)
                .bind(before)
                .execute(world.database.pool())
                .await
                .unwrap();
            let requests = world.setups.feeds.host().requests();
            assert_eq!(requests.undelivered(creator).await.unwrap().len(), 1);
            pay(&world, &arbitrum, &mut buyer, &seller, before).await;
            world.setups.feeds.read(creator).await.unwrap();
            wait_for(&world, id, "delivered", Some("proof_submitted")).await;
            assert!(!seen(&world, creator, id).await.paid);
            assert!(requests.unsent(creator).await.unwrap().is_empty());
            assert!(requests.undelivered(creator).await.unwrap().is_empty());
            assert!(
                requests
                    .ended_undelivered(
                        world.apps().await[0].0,
                        &identity_key(&buyer.reader).unwrap()
                    )
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        world.database.cleanup().await;
    });
}

/// The server stopped before it saved that the request went out, and learns that only after it has
/// read the proof.
#[test]
fn a_proof_from_before_the_server_knew_its_request_is_kept() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        for statement in [
            "DELETE FROM payment_request_lifecycles",
            "UPDATE outbox SET status = 'queued', message_id = NULL, request_hash = NULL",
        ] {
            let pool = world.database.pool();
            sqlx::query(statement).execute(pool).await.unwrap();
        }
        world.setups.feeds.read(creator).await.unwrap();
        sqlx::query("UPDATE outbox SET status = 'sending'")
            .execute(world.database.pool())
            .await
            .unwrap();
        assert_eq!(seen(&world, creator, id).await, nothing());
        let (_, status) = ask(&world, creator, id, "status").await;
        assert!(
            status["request_state"].is_null(),
            "the buyer can have declined it"
        );
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

/// An order whose buyer has sent a proof gets no other one. So the server saves that together with
/// the transfer, or neither.
#[test]
fn a_transfer_that_cannot_be_saved_is_not_forgotten() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        let run = async |statement: &str| {
            let pool = world.database.pool();
            sqlx::query(statement).execute(pool).await.unwrap();
        };
        // The server stopped before it saved that the request went out.
        run("DELETE FROM payment_request_lifecycles").await;
        run("UPDATE outbox SET status = 'sending', message_id = NULL, request_hash = NULL").await;
        run("ALTER TABLE usdt_proofs ADD CONSTRAINT nothing CHECK (FALSE)").await;
        let _ = world.setups.feeds.read(creator).await;
        end_payment(&world).await;
        let requests = world.setups.feeds.host().requests();
        assert!(requests.has_work(creator).await.unwrap());
        assert_eq!(owed(&world, id).await, None);

        run("ALTER TABLE usdt_proofs DROP CONSTRAINT nothing").await;
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

/// Paykit asks about a request, and the server finds the transfer by its name alone.
#[test]
fn a_transfer_proves_no_larger_payment_and_none_to_another_address() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let account = Account::new(1);
        offer(&world, &orders, &seller, &buyer, "order").await;
        let sent = transfer(&arbitrum, &mut buyer, "order", &account, PRICE, now()).await;
        report_transfer(&world, &mut buyer, &seller, "order", &account, sent).await;
        world.setups.feeds.read(&seller.creator).await.unwrap();
        look(&world, &arbitrum).await;

        let (payer, payee) = (buyer.app.identity(), seller.identity.public());
        let proof = account.proof(&payer, &payee, sent);
        let proofs = UsdtProofs::new(world.database.pool(), Arc::clone(&world.crypto));
        // Paykit is asked to credit it now.
        sqlx::query("UPDATE usdt_proofs SET crediting = TRUE")
            .execute(world.database.pool())
            .await
            .unwrap();
        let endpoint = PaymentEndpointIdentifier::new(USDT_ENDPOINT).unwrap();
        let address = common::marketplace_rig::USDT_ADDRESS;
        let another = "0x9999999999999999999999999999999999999999";
        for (address, value, holds) in [
            (address, "5", true),
            (address, "4.999999", true),
            (address, "5.000001", false),
            (another, "5", false),
        ] {
            let payload = PaymentEndpointPayload::new(address).unwrap();
            let amount = PaymentAmount {
                asset: Asset::new("usdt").unwrap(),
                value: Decimal::new(value).unwrap(),
            };
            let paid = proofs.verify(&endpoint, Some(&payload), &amount, &proof, &payer, &payee);
            let paid = paid.await;
            assert_eq!(matches!(paid, Ok(Some(_))), holds, "{address} {value}");
            assert_eq!(matches!(paid, Err(RailError::Unavailable(_))), !holds);
        }

        // The buyer has named the account that signed the order's proof, and no other.
        let payload = PaymentEndpointPayload::new(address).unwrap();
        let amount = PaymentAmount {
            asset: Asset::new("usdt").unwrap(),
            value: Decimal::new("5").unwrap(),
        };
        let proof = Account::new(2).proof(&payer, &payee, sent);
        let paid = proofs.verify(&endpoint, Some(&payload), &amount, &proof, &payer, &payee);
        assert!(matches!(paid.await, Err(RailError::Unavailable(_))));
        world.database.cleanup().await;
    });
}

/// Which orders a transfer was named for is looked up by its hash.
#[test]
fn a_proof_with_the_hash_of_another_transfer_is_not_read() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(ask(&world, creator, id, "status").await.0, StatusCode::OK);
        sqlx::query("UPDATE usdt_proofs SET transfer_lookup_hash = $1")
            .bind([7_u8; 32].as_slice())
            .execute(world.database.pool())
            .await
            .unwrap();
        let (status, _) = ask(&world, creator, id, "status").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        world.database.cleanup().await;
    });
}

/// The buyer has the seller's word, whatever becomes of the block.
#[test]
fn a_receipt_goes_out_also_when_the_chain_has_taken_the_payment_back() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));

        arbitrum.show(without_transactions(&arbitrum));
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, id).await, nothing());
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(cancel(&world, creator, id).await, StatusCode::CONFLICT);
        world.database.cleanup().await;
    });
}

#[test]
fn one_transfer_pays_one_order() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let mut ids = Vec::new();
        for reference in ["one", "two"] {
            ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
        }
        let sent = transfer(&arbitrum, &mut buyer, "one", &account, PRICE, now()).await;
        for reference in ["one", "two"] {
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
        }
        for _ in 0..2 {
            settle(&world, &orders, &arbitrum, creator).await;
            let mut states = Vec::new();
            for id in &ids {
                states.push(seen(&world, creator, *id).await);
                assert_eq!(owed(&world, *id).await, None);
            }
            states.sort_by_key(|state| state.paid);
            assert_eq!(states, [nothing(), paid(PRICE, false)]);
        }
        assert_eq!(receipted(&mut buyer).await.len(), 1);
        for id in ids {
            // The order that the transfer didn't pay can be canceled.
            let is_paid = seen(&world, creator, id).await.paid;
            let expected = [StatusCode::OK, StatusCode::CONFLICT][usize::from(is_paid)];
            assert_eq!(cancel(&world, creator, id).await, expected);
        }
        world.database.cleanup().await;
    });
}

/// Nobody is asked about an order whose buyer names a transfer that has paid for something else.
#[test]
fn an_order_with_the_transfer_of_another_expires_unpaid() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let mut ids = Vec::new();
        for reference in ["paid", "same transfer"] {
            ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
        }
        let sent = transfer(&arbitrum, &mut buyer, "paid", &account, PRICE, now()).await;
        for reference in ["paid", "same transfer"] {
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
            settle(&world, &orders, &arbitrum, creator).await;
        }
        for unpaid in [nothing(), expired()] {
            assert_eq!(seen(&world, creator, ids[0]).await, paid(PRICE, false));
            assert_eq!(seen(&world, creator, ids[1]).await, unpaid);
            end_payment(&world).await;
        }
        assert_eq!(receipted(&mut buyer).await, ["paid"]);
        world.database.cleanup().await;
    });
}

/// Paykit v0.2 doesn't know what was paid on v0.1.
#[test]
fn a_transfer_that_was_seen_on_paykit_v01_pays_no_order() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let before = offer(&world, &orders, &seller, &buyer, "before").await;
        let order = offer(&world, &orders, &seller, &buyer, "order").await;
        let account = Account::new(1);
        let sent = transfer(&arbitrum, &mut buyer, "order", &account, PRICE, now()).await;
        report_transfer(&world, &mut buyer, &seller, "order", &account, sent).await;
        world.setups.feeds.read(creator).await.unwrap();
        used_on_v01(&world, sent, before).await;
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, order).await, nothing());
        assert_eq!(proof_of(&world, order).await, (false, false));
        assert!(receipted(&mut buyer).await.is_empty());
        assert_eq!(cancel(&world, creator, order).await, StatusCode::OK);
        world.database.cleanup().await;
    });
}

/// Paykit can't tell whether the transfer has paid for something else. The seller decides that once.
#[test]
fn an_unclear_transfer_of_two_orders_is_for_the_seller_to_decide_at_the_first() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        offer(&world, &orders, &seller, &buyer, "damaged").await;
        damage(&world, creator, "damaged").await;
        let account = Account::new(1);
        let mut ids = Vec::new();
        for reference in ["one", "two"] {
            ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
        }
        let sent = transfer(&arbitrum, &mut buyer, "one", &account, PRICE, now()).await;
        for reference in ["two", "one"] {
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
            settle(&world, &orders, &arbitrum, creator).await;
        }
        for id in &ids {
            assert_eq!(seen(&world, creator, *id).await, detected());
        }
        let tries = sqlx::query("UPDATE usdt_proofs SET refusals = 8 WHERE refusals > 0")
            .execute(world.database.pool())
            .await
            .unwrap();
        assert_eq!(tries.rows_affected(), 2);
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(seen(&world, creator, ids[1]).await, unclear());
        assert_eq!(seen(&world, creator, ids[0]).await, nothing());
        world.database.cleanup().await;
    });
}

/// Paykit credits no payment to another app of the seller, or by a list of endpoints. The server
/// sends no such list.
#[test]
fn a_proof_that_paykit_never_credits_does_not_hold_up_its_order() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let list = ListVersion::new(1, 1).unwrap();
        for (reference, app, list) in [
            ("to another app", [9; 16], None),
            ("by a list", seller.app(), Some(list)),
        ] {
            let id = offer(&world, &orders, &seller, &buyer, reference).await;
            let sent = transfer(&arbitrum, &mut buyer, reference, &account, PRICE, now()).await;
            let (payer, payee) = (buyer.app.identity(), seller.identity.public());
            let paid = (USDT_ENDPOINT, account.proof(&payer, &payee, sent));
            let change = |proof: &mut PaymentProof| {
                (proof.payment_app_id, proof.list_version) = (app, list);
            };
            report_changed(&seller, &mut buyer, reference, paid, change).await;
            settle(&world, &orders, &arbitrum, creator).await;
            wait_for(&world, id, "delivered", Some("proof_submitted")).await;
            assert_eq!(seen(&world, creator, id).await, nothing(), "{reference}");
            assert_eq!(cancel(&world, creator, id).await, StatusCode::OK);
        }
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

/// The seller cancels an order while the server reads its proof and looks the transfer up.
#[test]
fn an_order_that_is_being_canceled_takes_no_transfer() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        for (reference, proof_is_read) in [("known proof", true), ("new proof", false)] {
            let id = offer(&world, &orders, &seller, &buyer, reference).await;
            pay(&world, &arbitrum, &mut buyer, &seller, reference).await;
            if proof_is_read {
                world.setups.feeds.read(creator).await.unwrap();
            }
            let mut cancellation = canceling(&world, id).await;
            let commit = async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                sqlx::query(
                    "UPDATE outbox SET canceled_at = NOW(), owed = 'cancellation'
                     WHERE marketplace_preparation_id = $1",
                )
                .bind(id)
                .execute(&mut *cancellation)
                .await
                .unwrap();
                cancellation.commit().await.unwrap();
            };
            tokio::join!(settle(&world, &orders, &arbitrum, creator), commit);
            let expected = for_the_seller("confirmed", PRICE, Some("request_ended"));
            assert_eq!(seen(&world, creator, id).await, expected, "{reference}");
            assert_eq!(proof_of(&world, id).await, (false, false), "{reference}");
        }
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

/// A server that has lost its place to another one can still wait for an answer of the chain.
#[test]
fn an_answer_that_comes_after_a_newer_one_does_not_count() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        world.setups.feeds.read(&seller.creator).await.unwrap();
        let order = canceling(&world, id).await;
        let newer = async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            // It was the last one, and the transfer didn't pay the order.
            sqlx::query("UPDATE usdt_proofs SET next_check_at = NULL")
                .execute(world.database.pool())
                .await
                .unwrap();
            order.rollback().await.unwrap();
        };
        tokio::join!(look(&world, &arbitrum), newer);
        let checked_again: bool =
            sqlx::query_scalar("SELECT next_check_at IS NOT NULL FROM usdt_proofs")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert!(!checked_again);
        assert_eq!(proof_of(&world, id).await, (false, false));
        world.database.cleanup().await;
    });
}

/// While the seller's app can't read one of its records, it can't rule out that the transfer has
/// paid for something already. That can pass, or last until the seller decides.
#[test]
fn a_transfer_that_paykit_leaves_to_the_seller_does_not_wait_for_ever() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        offer(&world, &orders, &seller, &buyer, "damaged").await;
        damage(&world, creator, "damaged").await;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, id).await, detected());
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
        assert_eq!(cancel(&world, creator, id).await, StatusCode::CONFLICT);

        // Tries that ended otherwise don't count, however many they were.
        sqlx::query("UPDATE outbox SET failure_count = 20 WHERE owed IS NOT NULL")
            .execute(world.database.pool())
            .await
            .unwrap();
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(seen(&world, creator, id).await, detected());

        // The ninth try, which only counts once the Dispatch answers.
        sqlx::query("UPDATE usdt_proofs SET refusals = 8")
            .execute(world.database.pool())
            .await
            .unwrap();
        for outage in OUTAGES {
            begin_outage(&world, outage);
            pass_pause(&world).await;
            let _ = as_time_passes(&world, orders.give(creator)).await;
            assert_eq!(world.dispatch.faults_left(), 0, "{outage}");
            assert_eq!(seen(&world, creator, id).await, detected(), "{outage}");
            assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
            end_outage(&world, &orders, creator).await;
        }
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(seen(&world, creator, id).await, unclear());
        assert_eq!(owed(&world, id).await, None);
        assert!(receipted(&mut buyer).await.is_empty());
        assert_eq!(cancel(&world, creator, id).await, StatusCode::OK);
        assert_eq!(proof_of(&world, id).await, (false, false));

        // Only the credit is given up. The buyer still has to learn of the cancellation.
        damage(&world, creator, "order").await;
        sqlx::query("UPDATE outbox SET failure_count = 8 WHERE owed IS NOT NULL")
            .execute(world.database.pool())
            .await
            .unwrap();
        orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await.as_deref(), Some("cancellation"));
        world.database.cleanup().await;
    });
}

/// Without its Dispatch, Paykit can't rule out either that the transfer has paid for something.
#[test]
fn an_order_is_paid_however_long_the_dispatch_was_away() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        for outage in OUTAGES {
            let id = offer(&world, &orders, &seller, &buyer, outage).await;
            pay(&world, &arbitrum, &mut buyer, &seller, outage).await;
            world.setups.feeds.read(creator).await.unwrap();
            look(&world, &arbitrum).await;
            for _ in 0..10 {
                begin_outage(&world, outage);
                let _ = as_time_passes(&world, orders.give(creator)).await;
                assert_eq!(world.dispatch.faults_left(), 0, "{outage}");
                assert_eq!(seen(&world, creator, id).await, detected(), "{outage}");
                assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
                end_outage(&world, &orders, creator).await;
                pass_pause(&world).await;
            }
            assert_eq!(cancel(&world, creator, id).await, StatusCode::CONFLICT);
            let given = as_time_passes(&world, orders.give(creator)).await;
            given.unwrap();
            assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        }
        assert_eq!(receipted(&mut buyer).await, OUTAGES);
        world.database.cleanup().await;
    });
}

/// The server reads the feed before it asks Paykit for a credit. What becomes due after that, while
/// the app is busy, waits for the next time.
#[test]
fn a_credit_that_becomes_due_while_the_app_is_busy_waits() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        let canceled = offer(&world, &orders, &seller, &buyer, "canceled").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        sqlx::query("UPDATE outbox SET next_attempt_at = NOW() + INTERVAL '30 minutes'")
            .execute(world.database.pool())
            .await
            .unwrap();
        assert_eq!(cancel(&world, creator, canceled).await, StatusCode::OK);

        let busy = world.setups.feeds.with(creator, |_| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(3)).await;
                Ok(())
            })
        });
        let give = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            orders.give(creator).await.unwrap();
        };
        let due = async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            pass_pause(&world).await;
        };
        let (busy, (), ()) = tokio::join!(busy, give, due);
        busy.unwrap();
        assert_eq!(owed(&world, canceled).await, None);
        assert_eq!(seen(&world, creator, id).await, detected());

        orders.give(creator).await.unwrap();
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        world.database.cleanup().await;
    });
}

/// The hash of a transaction is public.
#[test]
fn a_transfer_of_somebody_else_pays_nothing_and_still_pays_their_own_order() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        stranger.allow(&seller).await;
        let account = Account::new(1);
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        let signed = offer(&world, &orders, &seller, &stranger, "own signature").await;
        let copied = offer(&world, &orders, &seller, &stranger, "copied proof").await;

        let sent = transfer(&arbitrum, &mut buyer, "order", &account, PRICE, now()).await;
        let other = Account::new(2);
        report_transfer(
            &world,
            &mut stranger,
            &seller,
            "own signature",
            &other,
            sent,
        )
        .await;
        let payer = buyer.app.identity();
        let proof = account.proof(&payer, &seller.identity.public(), sent);
        report(&world, &mut stranger, "copied proof", proof.clone()).await;
        settle(&world, &orders, &arbitrum, creator).await;
        report(&world, &mut buyer, "order", proof).await;
        settle(&world, &orders, &arbitrum, creator).await;

        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        for id in [signed, copied] {
            assert_eq!(seen(&world, creator, id).await, nothing());
        }
        assert!(receipted(&mut stranger).await.is_empty());
        world.database.cleanup().await;
    });
}

#[test]
fn a_proof_for_the_wrong_order_does_not_use_up_the_transfer() {
    run(async |world| {
        // The request of the wrong order goes out much later.
        let before = now() - 3 * HOUR;
        make_it(&world, before).await;
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let right = offer(&world, &orders, &seller, &buyer, "right").await;
        let sent = transfer(&arbitrum, &mut buyer, "right", &account, PRICE, before).await;
        make_it(&world, now()).await;
        let wrong = offer(&world, &orders, &seller, &buyer, "wrong").await;
        for (reference, expected) in [("wrong", nothing()), ("right", paid(PRICE, false))] {
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
            settle(&world, &orders, &arbitrum, creator).await;
            assert_eq!(seen(&world, creator, right).await, expected);
            // The transfer is older than this request, so it paid something else.
            assert_eq!(seen(&world, creator, wrong).await, nothing());
        }
        assert_eq!(receipted(&mut buyer).await, ["right"]);
        world.database.cleanup().await;
    });
}

/// The seller's Bitkit takes payments to the same address and gets the same proofs.
#[test]
fn a_transfer_that_another_app_of_the_seller_has_credited_pays_no_other_order() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let mut ids = Vec::new();
        for reference in ["credited there", "other"] {
            ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
        }
        let sent = transfer(&arbitrum, &mut buyer, "other", &account, PRICE, now()).await;
        for reference in ["credited there", "other"] {
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
        }
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;

        let receipt = credit_in(&mut bitkit, "credited there").await;
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, ids[0]).await, paid(PRICE, false));
        assert_eq!(seen(&world, creator, ids[1]).await, nothing());
        assert_eq!(owed(&world, ids[1]).await, None);
        let expected = [("credited there".to_owned(), receipt)];
        assert_eq!(receipts(&mut buyer).await, expected);

        // The server knows nothing of what the seller sells with their Bitkit alone. It remembers what
        // Paykit has said, also after the seller has canceled the order.
        forget_payment(&world, ids[0]).await;
        for _ in 0..2 {
            assert_eq!(seen(&world, creator, ids[1]).await, nothing());
            assert_eq!(cancel(&world, creator, ids[1]).await, StatusCode::OK);
        }
        world.database.cleanup().await;
    });
}

/// Only the order that it was tried for hears that from Paykit, but nobody has to decide about the
/// other one either.
#[test]
fn a_late_order_does_not_show_a_transfer_that_has_paid_for_something_else() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let late = offer(&world, &orders, &seller, &buyer, "late").await;
        end_payment(&world).await;
        let time = now() + MINUTE;
        let sent = transfer(&arbitrum, &mut buyer, "late", &account, PRICE, time).await;
        report_transfer(&world, &mut buyer, &seller, "late", &account, sent).await;
        settle(&world, &orders, &arbitrum, creator).await;
        let for_the_seller = for_the_seller("expired", PRICE, Some("late"));
        assert_eq!(seen(&world, creator, late).await, for_the_seller);

        let sale = offer(&world, &orders, &seller, &buyer, "sale").await;
        let order = offer(&world, &orders, &seller, &buyer, "order").await;
        for reference in ["sale", "order"] {
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
        }
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, order).await, detected());
        assert_eq!(seen(&world, creator, late).await, for_the_seller);

        credit_in(&mut bitkit, "sale").await;
        settle(&world, &orders, &arbitrum, creator).await;
        forget_payment(&world, sale).await;
        assert_eq!(seen(&world, creator, order).await, nothing());
        assert_eq!(seen(&world, creator, late).await, expired());
        world.database.cleanup().await;
    });
}

/// The buyer has a receipt for the canceled order, and nobody else tells the seller that.
#[test]
fn a_canceled_order_that_the_sellers_bitkit_has_credited_is_for_the_seller_to_decide() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let mut ids = Vec::new();
        for reference in ["canceled", "other"] {
            ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
        }
        let sent = transfer(&arbitrum, &mut buyer, "canceled", &account, PRICE, now()).await;
        report_transfer(&world, &mut buyer, &seller, "canceled", &account, sent).await;
        credit_in(&mut bitkit, "canceled").await;
        assert_eq!(cancel(&world, creator, ids[0]).await, StatusCode::OK);
        settle(&world, &orders, &arbitrum, creator).await;
        report_transfer(&world, &mut buyer, &seller, "other", &account, sent).await;
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, ids[1]).await, nothing());
        assert_eq!(seen(&world, creator, ids[0]).await, canceled());
        assert_eq!(receipted(&mut buyer).await, ["canceled"]);
        world.database.cleanup().await;
    });
}

/// The buyer has a receipt for the canceled order, although the transfer was found for another one
/// first. So one of the orders has to show it.
#[test]
fn a_canceled_order_that_has_the_credit_shows_a_transfer_that_was_found_for_another() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let late = offer(&world, &orders, &seller, &buyer, "late").await;
        end_payment(&world).await;
        let time = now() + MINUTE;
        let sent = transfer(&arbitrum, &mut buyer, "late", &account, PRICE, time).await;
        report_transfer(&world, &mut buyer, &seller, "late", &account, sent).await;
        settle(&world, &orders, &arbitrum, creator).await;

        let canceled_id = offer(&world, &orders, &seller, &buyer, "canceled").await;
        let other = offer(&world, &orders, &seller, &buyer, "other").await;
        report_transfer(&world, &mut buyer, &seller, "canceled", &account, sent).await;
        credit_in(&mut bitkit, "canceled").await;
        assert_eq!(cancel(&world, creator, canceled_id).await, StatusCode::OK);
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, late).await, expired());
        assert_eq!(seen(&world, creator, canceled_id).await, canceled());

        report_transfer(&world, &mut buyer, &seller, "other", &account, sent).await;
        settle(&world, &orders, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, other).await, nothing());
        assert_eq!(seen(&world, creator, late).await, expired());
        assert_eq!(seen(&world, creator, canceled_id).await, canceled());
        assert_eq!(paid_from(&world, creator, canceled_id).await, None);
        assert_eq!(receipted(&mut buyer).await, ["canceled"]);
        world.database.cleanup().await;
    });
}

/// Otherwise the order would be without a payment, and couldn't be canceled.
#[test]
fn that_a_transfer_has_paid_for_something_else_is_recorded_as_a_whole() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let sale = offer(&world, &orders, &seller, &buyer, "sale").await;
        let order = offer(&world, &orders, &seller, &buyer, "order").await;
        let sent = transfer(&arbitrum, &mut buyer, "sale", &account, PRICE, now()).await;
        for reference in ["sale", "order"] {
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
        }
        credit_in(&mut bitkit, "sale").await;
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        forget_payment(&world, sale).await;

        // The database takes everything but the end of what the buyer is owed.
        let mut database = world.database.pool().acquire().await.unwrap();
        let fault = format!(
            "CREATE FUNCTION fail() RETURNS TRIGGER AS $$
             BEGIN RAISE EXCEPTION 'unavailable'; END $$ LANGUAGE plpgsql;
             CREATE TRIGGER fail BEFORE UPDATE ON outbox FOR EACH ROW
             WHEN (OLD.marketplace_preparation_id = '{order}' AND NEW.owed IS NULL)
             EXECUTE FUNCTION fail()"
        );
        sqlx::raw_sql(&fault).execute(&mut *database).await.unwrap();
        orders.give(creator).await.unwrap();
        assert_eq!(seen(&world, creator, order).await, detected());
        assert_eq!(cancel(&world, creator, order).await, StatusCode::CONFLICT);

        let repaired = "DROP TRIGGER fail ON outbox";
        sqlx::raw_sql(repaired)
            .execute(&mut *database)
            .await
            .unwrap();
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(seen(&world, creator, order).await, nothing());
        assert_eq!(owed(&world, order).await, None);
        assert_eq!(cancel(&world, creator, order).await, StatusCode::OK);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_is_paid_once_when_the_server_stops_right_after_the_credit() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;

        // Paykit has the credit, and the order doesn't show it yet.
        sqlx::query("UPDATE usdt_proofs SET crediting = TRUE")
            .execute(world.database.pool())
            .await
            .unwrap();
        let receipt = confirm(&world, creator, "order").await.expect("a receipt");
        assert_eq!(seen(&world, creator, id).await, detected());

        let restarted = restarted(&world);
        settle(&world, &restarted, &arbitrum, creator).await;
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        assert_eq!(receipts(&mut buyer).await, [("order".to_owned(), receipt)]);
        world.database.cleanup().await;
    });
}

/// The chain takes the block back, and the seller cancels, while Paykit has the credit already.
#[test]
fn an_order_is_not_canceled_while_its_credit_is_under_way() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        let chain = Cell::new(Value::Null);
        let reorg = async {
            chain.set(take_back(&world, &arbitrum).await);
            assert_eq!(seen(&world, creator, id).await, nothing());
            assert_eq!(cancel(&world, creator, id).await, StatusCode::CONFLICT);
        };
        during_a_credit(&world, &orders, creator, reorg).await;
        assert_eq!(proof_of(&world, id).await, (false, true));
        assert_eq!(cancel(&world, creator, id).await, StatusCode::CONFLICT);

        arbitrum.show(chain.take());
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

/// What the app couldn't send, or got no answer to, may still be a credit. Its next read shows.
#[test]
fn an_order_is_not_canceled_until_an_unclear_credit_is_known() {
    for answer_lost in [true, false] {
        run(async move |world| {
            let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
            let creator = &seller.creator;
            let id = offer(&world, &orders, &seller, &buyer, "order").await;
            pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
            world.setups.feeds.read(creator).await.unwrap();
            look(&world, &arbitrum).await;
            if answer_lost {
                world.dispatch.lose_answer("POST", "/ops");
            } else {
                world.dispatch.unreachable("POST", "/ops");
            }
            orders.give(creator).await.unwrap();
            assert_eq!(world.dispatch.faults_left(), 0);
            assert_eq!(seen(&world, creator, id).await, detected());
            let chain = take_back(&world, &arbitrum).await;
            assert_eq!(seen(&world, creator, id).await, nothing());
            assert_eq!(cancel(&world, creator, id).await, StatusCode::CONFLICT);

            // Also when the server has stopped in between.
            let restarted = restarted(&world);
            pass_pause(&world).await;
            restarted.give(creator).await.unwrap();
            assert_eq!(proof_of(&world, id).await, (false, true));
            assert_eq!(cancel(&world, creator, id).await, StatusCode::CONFLICT);
            arbitrum.show(chain);
            look(&world, &arbitrum).await;
            assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
            assert_eq!(receipted(&mut buyer).await, ["order"]);
            world.database.cleanup().await;
        });
    }
}

/// The seller's app is opened again before it is asked for another credit.
#[test]
fn no_other_credit_is_tried_with_a_store_that_has_failed() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let mut ids = Vec::new();
        for reference in ["one", "two"] {
            ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
            pay(&world, &arbitrum, &mut buyer, &seller, reference).await;
        }
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        let run = async |sql| world.database.pool().execute(sql).await.unwrap();

        world.dispatch.hold_back_next("POST", "/ops");
        let fail = async {
            while world.dispatch.held_back_now() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            run(
                "CREATE FUNCTION fail() RETURNS TRIGGER LANGUAGE plpgsql AS $$
                 BEGIN RAISE EXCEPTION 'the store fails'; END $$;
                 CREATE TRIGGER fail BEFORE INSERT ON seller_app_state
                 FOR EACH ROW EXECUTE FUNCTION fail()",
            )
            .await;
            world.dispatch.let_go();
        };
        let (given, ()) = tokio::join!(orders.give(creator), fail);
        given.unwrap_err();
        let tried: i64 = sqlx::query_scalar("SELECT count(*) FROM usdt_proofs WHERE crediting")
            .fetch_one(world.database.pool())
            .await
            .unwrap();
        assert_eq!(tried, 1);

        run("DROP TRIGGER fail ON seller_app_state").await;
        orders.give(creator).await.unwrap();
        for id in ids {
            assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
        }
        // The receipt that was cut off goes out with the next try.
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await.len(), 2);
        world.database.cleanup().await;
    });
}

/// The buyer named one transfer for two orders, and the server doesn't know yet whether the first
/// one has it.
#[test]
fn a_transfer_with_an_unclear_credit_waits_with_the_other_order() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let mut ids = Vec::new();
        for reference in ["one", "two"] {
            ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
        }
        let sent = transfer(&arbitrum, &mut buyer, "one", &account, PRICE, now()).await;
        for reference in ["one", "two"] {
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
        }
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        world.dispatch.unreachable("POST", "/ops");
        orders.give(creator).await.unwrap();
        for id in &ids {
            assert_eq!(seen(&world, creator, *id).await, detected());
        }

        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        let mut states = Vec::new();
        for id in &ids {
            states.push(seen(&world, creator, *id).await);
        }
        states.sort_by_key(|state| state.paid);
        assert_eq!(states, [nothing(), paid(PRICE, false)]);
        assert_eq!(receipted(&mut buyer).await.len(), 1);
        world.database.cleanup().await;
    });
}

/// Once Paykit has refused a credit for certain, an order without a payment can be canceled.
#[test]
fn an_order_can_be_canceled_after_a_refused_credit() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        offer(&world, &orders, &seller, &buyer, "damaged").await;
        damage(&world, creator, "damaged").await;
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        settle(&world, &orders, &arbitrum, creator).await;
        take_back(&world, &arbitrum).await;
        world.setups.feeds.read(creator).await.unwrap();
        assert_eq!(seen(&world, creator, id).await, nothing());
        assert_eq!(cancel(&world, creator, id).await, StatusCode::OK);
        world.database.cleanup().await;
    });
}

/// The buyer named one transfer for two orders. The one that was canceled in the meantime doesn't
/// use it up.
#[test]
fn a_canceled_order_gets_no_credit_for_the_payment_of_another() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        let mut ids = Vec::new();
        for reference in ["first", "canceled", "other"] {
            ids.push(offer(&world, &orders, &seller, &buyer, reference).await);
        }
        pay(&world, &arbitrum, &mut buyer, &seller, "first").await;
        let sent = transfer(&arbitrum, &mut buyer, "other", &account, PRICE, now()).await;
        for reference in ["canceled", "other"] {
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
        }
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        for (id, minutes) in ids.iter().zip([30, 20, 10]) {
            sqlx::query(
                "UPDATE outbox SET next_attempt_at = NOW() - $2 * INTERVAL '1 minute'
                 WHERE marketplace_preparation_id = $1",
            )
            .bind(id)
            .bind(minutes)
            .execute(world.database.pool())
            .await
            .unwrap();
        }
        let canceled = async {
            // The chain took the block back for a moment, and only this order was looked at.
            sqlx::query(
                "UPDATE usdt_proofs SET pays = FALSE FROM outbox
                 WHERE outbox.id = outbox_id AND marketplace_preparation_id = $1",
            )
            .bind(ids[1])
            .execute(world.database.pool())
            .await
            .unwrap();
            assert_eq!(cancel(&world, creator, ids[1]).await, StatusCode::OK);
        };
        during_a_credit(&world, &orders, creator, canceled).await;
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(proof_of(&world, ids[1]).await, (false, false));
        assert_eq!(seen(&world, creator, ids[2]).await, paid(PRICE, false));
        assert_eq!(receipted(&mut buyer).await, ["first", "other"]);
        world.database.cleanup().await;
    });
}

/// The buyer has a receipt of the seller, whether the server took part in it or not.
#[test]
fn an_order_that_the_sellers_bitkit_has_credited_is_paid() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
        let creator = &seller.creator;
        let account = Account::new(1);
        const CASES: [&str; 3] = ["before the look", "after the last try", "late here"];
        for reference in CASES {
            let id = offer(&world, &orders, &seller, &buyer, reference).await;
            let time = if reference == "late here" {
                end_payment(&world).await;
                now() + MINUTE
            } else {
                now()
            };
            let sent = transfer(&arbitrum, &mut buyer, reference, &account, PRICE, time).await;
            report_transfer(&world, &mut buyer, &seller, reference, &account, sent).await;
            if reference != "before the look" {
                world.setups.feeds.read(creator).await.unwrap();
                look(&world, &arbitrum).await;
            }
            if reference == "after the last try" {
                sqlx::query("UPDATE outbox SET owed = NULL WHERE marketplace_preparation_id = $1")
                    .bind(id)
                    .execute(world.database.pool())
                    .await
                    .unwrap();
                assert_eq!(seen(&world, creator, id).await, unclear());
            }
            credit_in(&mut bitkit, reference).await;
            world.setups.feeds.read(creator).await.unwrap();
            let canceled = cancel(&world, creator, id).await;
            assert_eq!(canceled, StatusCode::CONFLICT, "{reference}");
            look(&world, &arbitrum).await;
            orders.give(creator).await.unwrap();
            assert_eq!(seen(&world, creator, id).await, paid(PRICE, false));
            assert_eq!(owed(&world, id).await, None);
        }
        assert_eq!(receipted(&mut buyer).await.len(), CASES.len());
        world.database.cleanup().await;
    });
}

/// Two sellers can have one address, and a buyer can sign one transfer for both.
#[test]
fn a_transfer_pays_only_one_of_two_sellers_with_the_same_address() {
    run(async |world| {
        let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let account = Account::new(1);
        let mut sales = Vec::new();
        for (seller, reference) in [(&first, "first"), (&second, "second")] {
            let id = offer(&world, &orders, seller, &buyer, reference).await;
            sales.push((seller, reference, id));
        }
        // It fits both orders.
        let sent = transfer(&arbitrum, &mut buyer, "first", &account, PRICE, now()).await;
        for (seller, reference, _) in &sales {
            report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
            world.setups.feeds.read(&seller.creator).await.unwrap();
        }
        for _ in 0..30 {
            sqlx::query("UPDATE usdt_proofs SET pays = FALSE, next_check_at = NOW()")
                .execute(world.database.pool())
                .await
                .unwrap();
            let (store, node) = (shop(&world), arbitrum.verifier());
            let check = || store.check_usdt_proofs(&node, 1);
            let (one, other) = tokio::join!(check(), check());
            one.and(other).unwrap();
            let pays: Vec<bool> = sqlx::query_scalar("SELECT pays FROM usdt_proofs ORDER BY pays")
                .fetch_all(world.database.pool())
                .await
                .unwrap();
            assert_eq!(pays, [false, true]);
        }
        // As long as one may still get its credit, the other gets none, also after a reorg.
        let mut changes = world.database.pool().acquire().await.unwrap();
        for change in [
            "UPDATE usdt_proofs SET crediting = pays, pays = FALSE, next_check_at = NULL",
            "UPDATE usdt_proofs SET next_check_at = NOW() WHERE NOT crediting",
        ] {
            sqlx::query(change).execute(&mut *changes).await.unwrap();
        }
        look(&world, &arbitrum).await;
        let pays = "SELECT COUNT(*) FROM usdt_proofs WHERE pays";
        let pays: i64 = sqlx::query_scalar(pays)
            .fetch_one(&mut *changes)
            .await
            .unwrap();
        assert_eq!(pays, 0);
        let settled = "UPDATE usdt_proofs SET pays = crediting, crediting = FALSE";
        sqlx::query(settled).execute(&mut *changes).await.unwrap();

        let mut states = Vec::new();
        for (seller, _, id) in sales {
            orders.give(&seller.creator).await.unwrap();
            states.push(seen(&world, &seller.creator, id).await);
        }
        states.sort_by_key(|state| state.paid);
        assert_eq!(states, [nothing(), paid(PRICE, false)]);
        assert_eq!(receipted(&mut buyer).await.len(), 1);
        world.database.cleanup().await;
    });
}

/// Paykit has said that the transfer paid the first seller for something else. That stays so, whatever
/// becomes of the order that it was tried for.
#[test]
fn a_transfer_that_paid_a_seller_for_something_else_pays_no_other_seller() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut first, rail).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let account = Account::new(1);
        let mut states = Vec::new();
        for after in ["cancellation", "reorg"] {
            let references = ["sale", "order", "other"].map(|name| format!("{name}, {after}"));
            let [sale, order, other] = &references;
            let sale_id = offer(&world, &orders, &first, &buyer, sale).await;
            let order_id = offer(&world, &orders, &first, &buyer, order).await;
            let other_id = offer(&world, &orders, &second, &buyer, other).await;
            let sent = transfer(&arbitrum, &mut buyer, sale, &account, PRICE, now()).await;
            for reference in [sale, order] {
                report_transfer(&world, &mut buyer, &first, reference, &account, sent).await;
            }
            credit_in(&mut bitkit, sale).await;
            settle(&world, &orders, &arbitrum, &first.creator).await;
            forget_payment(&world, sale_id).await;
            assert_eq!(seen(&world, &first.creator, order_id).await, nothing());

            if after == "reorg" {
                let chain = take_back(&world, &arbitrum).await;
                arbitrum.show(chain);
            } else {
                let canceled = cancel(&world, &first.creator, order_id).await;
                assert_eq!(canceled, StatusCode::OK);
            }
            assert_eq!(proof_of(&world, order_id).await, (false, false), "{after}");
            report_transfer(&world, &mut buyer, &second, other, &account, sent).await;
            world.setups.feeds.read(&second.creator).await.unwrap();
            look_at(&world, &arbitrum, other_id).await;
            orders.give(&second.creator).await.unwrap();
            states.push((after, seen(&world, &second.creator, other_id).await));
        }
        assert_eq!(states, [("cancellation", nothing()), ("reorg", nothing())]);
        world.database.cleanup().await;
    });
}

/// It was credited for something else than the order whose buyer named it. That order is paid with
/// another one then.
#[test]
fn a_replaced_transfer_that_was_credited_elsewhere_pays_no_other_seller() {
    run(async |world| {
        let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let requests = SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));
        let accounts = [1, 2].map(Account::new);
        let mut states = Vec::new();
        for elsewhere in [true, false] {
            let references = ["order", "other"].map(|name| format!("{name}, {elsewhere}"));
            let [order, other] = &references;
            let order_id = offer(&world, &orders, &first, &buyer, order).await;
            let other_id = offer(&world, &orders, &second, &buyer, other).await;
            let [named, credited] = &accounts;
            let sent = transfer(&arbitrum, &mut buyer, order, named, PRICE, now()).await;
            report_transfer(&world, &mut buyer, &first, order, named, sent).await;
            world.setups.feeds.read(&first.creator).await.unwrap();
            look(&world, &arbitrum).await;
            let owed = start_credit(&world, &first.creator, order_id).await;
            if elsewhere {
                requests.given(&owed, true).await.unwrap();
            }

            let paid = transfer(&arbitrum, &mut buyer, order, credited, PRICE, now()).await;
            credited_with(&requests, &first, &buyer, &owed, (credited, paid)).await;
            assert_eq!(proof_of(&world, order_id).await, (false, true));

            report_transfer(&world, &mut buyer, &second, other, named, sent).await;
            settle(&world, &orders, &arbitrum, &second.creator).await;
            states.push((elsewhere, seen(&world, &second.creator, other_id).await));
        }
        assert_eq!(states, [(true, nothing()), (false, paid(PRICE, false))]);
        world.database.cleanup().await;
    });
}

/// The buyer named the same transfer for both orders. Paykit has said that it doesn't belong to the
/// first one, but the server doesn't know yet that it has paid the other.
#[test]
fn an_order_keeps_its_transfer_when_another_order_is_paid_with_a_different_one() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut first, rail).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let requests = SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));
        let [named, credited] = [1, 2].map(Account::new);
        let replaced = offer(&world, &orders, &first, &buyer, "replaced").await;
        let keeps = offer(&world, &orders, &first, &buyer, "keeps").await;
        let other = offer(&world, &orders, &second, &buyer, "other").await;
        let sent = transfer(&arbitrum, &mut buyer, "keeps", &named, PRICE, now()).await;
        for reference in ["replaced", "keeps"] {
            report_transfer(&world, &mut buyer, &first, reference, &named, sent).await;
        }
        world.setups.feeds.read(&first.creator).await.unwrap();
        look(&world, &arbitrum).await;
        let owed = start_credit(&world, &first.creator, replaced).await;
        credit_in(&mut bitkit, "keeps").await;
        requests.given(&owed, true).await.unwrap();
        let paid_with = transfer(&arbitrum, &mut buyer, "replaced", &credited, PRICE, now()).await;
        credited_with(&requests, &first, &buyer, &owed, (&credited, paid_with)).await;
        assert_eq!(proof_of(&world, replaced).await, (false, true));

        report_transfer(&world, &mut buyer, &second, "other", &named, sent).await;
        world.setups.feeds.read(&second.creator).await.unwrap();
        for _ in 0..2 {
            assert_eq!(seen(&world, &first.creator, keeps).await, detected());
            let canceled = cancel(&world, &first.creator, keeps).await;
            assert_eq!(canceled, StatusCode::CONFLICT);
            // The chain is asked about both.
            look(&world, &arbitrum).await;
            assert_eq!(seen(&world, &second.creator, other).await, nothing());
        }
        settle(&world, &orders, &arbitrum, &first.creator).await;
        assert_eq!(
            seen(&world, &first.creator, keeps).await,
            paid(PRICE, false)
        );
        orders.give(&second.creator).await.unwrap();
        assert_eq!(seen(&world, &second.creator, other).await, nothing());
        world.database.cleanup().await;
    });
}

/// The other order was the first to be found, and still waits for its own credit.
#[test]
fn a_transfer_that_the_bitkit_of_one_seller_has_credited_pays_no_other_seller() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut first, rail).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let account = Account::new(1);
        let credited = offer(&world, &orders, &first, &buyer, "credited").await;
        let waits = offer(&world, &orders, &second, &buyer, "waits").await;
        let sent = transfer(&arbitrum, &mut buyer, "waits", &account, PRICE, now()).await;
        arbitrum.finalize();
        for (seller, reference) in [(&second, "waits"), (&first, "credited")] {
            report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
            world.setups.feeds.read(&seller.creator).await.unwrap();
            look(&world, &arbitrum).await;
        }
        assert_eq!(proof_of(&world, waits).await, (true, false));
        assert_eq!(proof_of(&world, credited).await, (false, false));

        credit_in(&mut bitkit, "credited").await;
        settle(&world, &orders, &arbitrum, &first.creator).await;
        let paid = paid(PRICE, true);
        assert_eq!(seen(&world, &first.creator, credited).await, paid);
        orders.give(&second.creator).await.unwrap();
        assert_eq!(seen(&world, &second.creator, waits).await, nothing());
        // It isn't tried again.
        assert_eq!(proof_of(&world, waits).await, (false, false));
        assert_eq!(receipted(&mut buyer).await, ["credited"]);
        let canceled = cancel(&world, &second.creator, waits).await;
        assert_eq!(canceled, StatusCode::OK);
        world.database.cleanup().await;
    });
}

/// The buyer signed the transfer for both. The Bitkit of the second seller doesn't know what it has
/// paid already, and credits it too.
#[test]
fn a_transfer_of_one_seller_pays_no_order_that_the_bitkit_of_another_credits() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let [mut theirs, mut bitkit] = {
            let first = world.sellers_bitkit_on(&mut first, BitkitRail::new(&world, &arbitrum));
            let first = first.await;
            let second = world.sellers_bitkit_on(&mut second, BitkitRail::new(&world, &arbitrum));
            [first, second.await]
        };
        let account = Account::new(1);
        let mut states = Vec::new();
        const CASES: [&str; 3] = ["paid", "canceled", "sold elsewhere"];
        for case in CASES {
            let references = ["order", "sale", "other"].map(|name| format!("{name}, {case}"));
            let [order, sale, other] = &references;
            let order_id = offer(&world, &orders, &first, &buyer, order).await;
            let sale_id = offer(&world, &orders, &first, &buyer, sale).await;
            let other_id = offer(&world, &orders, &second, &buyer, other).await;
            let sent = transfer(&arbitrum, &mut buyer, order, &account, PRICE, now()).await;
            report_transfer(&world, &mut buyer, &first, order, &account, sent).await;
            if case == "canceled" {
                credit_in(&mut theirs, order).await;
                let canceled = cancel(&world, &first.creator, order_id).await;
                assert_eq!(canceled, StatusCode::OK);
            }
            if case == "sold elsewhere" {
                report_transfer(&world, &mut buyer, &first, sale, &account, sent).await;
                credit_in(&mut theirs, sale).await;
            }
            settle(&world, &orders, &arbitrum, &first.creator).await;
            if case == "sold elsewhere" {
                forget_payment(&world, sale_id).await;
            }
            let before = seen(&world, &first.creator, order_id).await;
            assert_eq!(before.paid, case == "paid");

            report_transfer(&world, &mut buyer, &second, other, &account, sent).await;
            credit_in(&mut bitkit, other).await;
            // Each read tells of the credit again, also after the order has ended.
            for ends in [false, true] {
                if ends {
                    let canceled = cancel(&world, &second.creator, other_id).await;
                    assert_eq!(canceled, StatusCode::OK);
                }
                settle(&world, &orders, &arbitrum, &second.creator).await;
                states.push((case, seen(&world, &second.creator, other_id).await));
                assert_eq!(seen(&world, &first.creator, order_id).await, before);
            }
            assert_eq!(owed(&world, other_id).await, None);
        }
        for (case, state) in states {
            assert_eq!(state, nothing(), "{case}");
        }
        world.database.cleanup().await;
    });
}

/// The first seller has no order for it here, as after a restore of the database. The second one has
/// nothing to refund either.
#[test]
fn a_transfer_that_paid_a_request_without_an_order_belongs_to_no_order_of_another_seller() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let rails = [(); 2].map(|()| BitkitRail::new(&world, &arbitrum));
        let [ours, others] = rails;
        let mut theirs = world.sellers_bitkit_on(&mut first, ours).await;
        let mut bitkit = world.sellers_bitkit_on(&mut second, others).await;
        let account = Account::new(1);
        let mut states = Vec::new();
        for case in ["open", "canceled"] {
            let [sale, order] = ["sale", "order"].map(|name| format!("{name}, {case}"));
            request_without_order(&orders, &first, &buyer, &sale).await;
            let id = offer(&world, &orders, &second, &buyer, &order).await;
            let sent = transfer(&arbitrum, &mut buyer, &sale, &account, PRICE, now()).await;
            report_transfer(&world, &mut buyer, &first, &sale, &account, sent).await;
            credit_in(&mut theirs, &sale).await;
            settle(&world, &orders, &arbitrum, &first.creator).await;

            report_transfer(&world, &mut buyer, &second, &order, &account, sent).await;
            credit_in(&mut bitkit, &order).await;
            if case == "canceled" {
                let canceled = cancel(&world, &second.creator, id).await;
                assert_eq!(canceled, StatusCode::OK);
            }
            for _ in 0..2 {
                settle(&world, &orders, &arbitrum, &second.creator).await;
                states.push((case, seen(&world, &second.creator, id).await));
            }
        }
        let shown: Vec<_> = states
            .iter()
            .filter(|(_, state)| *state != nothing())
            .collect();
        assert!(shown.is_empty(), "{shown:?}");
        world.database.cleanup().await;
    });
}

/// The Bitkits of both sellers have credited it, that of the second one to a request without an order
/// here.
#[test]
fn a_transfer_that_two_sellers_have_credited_belongs_to_the_one_who_is_read_first() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let rails = [(); 2].map(|()| BitkitRail::new(&world, &arbitrum));
        let [ours, others] = rails;
        let mut theirs = world.sellers_bitkit_on(&mut first, ours).await;
        let mut bitkit = world.sellers_bitkit_on(&mut second, others).await;
        let account = Account::new(1);
        let mut states = Vec::new();
        for known in ["the order", "only the transfer", "nothing"] {
            let references = ["tried", "order", "sale"].map(|name| format!("{name}, {known}"));
            let [tried, order, sale] = &references;
            let tried_id = offer(&world, &orders, &first, &buyer, tried).await;
            let order_id = offer(&world, &orders, &first, &buyer, order).await;
            request_without_order(&orders, &second, &buyer, sale).await;
            let sent = transfer(&arbitrum, &mut buyer, order, &account, PRICE, now()).await;
            for (seller, reference) in [(&first, tried), (&first, order), (&second, sale)] {
                report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
            }
            world.setups.feeds.read(&first.creator).await.unwrap();
            look(&world, &arbitrum).await;
            credit_in(&mut theirs, order).await;
            credit_in(&mut bitkit, sale).await;
            match known {
                "the order" => drop(world.setups.feeds.read(&first.creator).await.unwrap()),
                "only the transfer" => credited_to_another(&world, tried_id).await,
                _ => {}
            }

            let before = taken(&world).await;
            world.setups.feeds.read(&second.creator).await.unwrap();
            settle(&world, &orders, &arbitrum, &first.creator).await;
            let paid = seen(&world, &first.creator, order_id).await.paid;
            states.push((known, paid, taken(&world).await - before));
        }
        let expected = [
            ("the order", true, 0),
            ("only the transfer", true, 0),
            ("nothing", false, 1),
        ];
        assert_eq!(states, expected);
        world.database.cleanup().await;
    });
}

/// As before, but the server reads the apps of both at the same time.
#[test]
fn a_transfer_that_two_sellers_have_credited_never_belongs_to_both() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let rails = [(); 2].map(|()| BitkitRail::new(&world, &arbitrum));
        let [ours, others] = rails;
        let mut theirs = world.sellers_bitkit_on(&mut first, ours).await;
        let mut bitkit = world.sellers_bitkit_on(&mut second, others).await;
        let_changes_wait(&world).await;
        let account = Account::new(1);
        let mut states = Vec::new();
        for begins in ["first", "second"] {
            let [order, sale] = ["order", "sale"].map(|name| format!("{name}, {begins}"));
            let id = offer(&world, &orders, &first, &buyer, &order).await;
            request_without_order(&orders, &second, &buyer, &sale).await;
            let sent = transfer(&arbitrum, &mut buyer, &order, &account, PRICE, now()).await;
            for (seller, reference) in [(&first, &order), (&second, &sale)] {
                report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
            }
            world.setups.feeds.read(&first.creator).await.unwrap();
            look(&world, &arbitrum).await;
            assert_eq!(proof_of(&world, id).await, (true, false));
            credit_in(&mut theirs, &order).await;
            credit_in(&mut bitkit, &sale).await;

            let before = taken(&world).await;
            let held = hold_up_changes(&world).await;
            let mut sellers = [&first.creator, &second.creator];
            if begins == "second" {
                sellers.reverse();
            }
            let [one, other] = sellers;
            let other = async {
                waiting(&world, 1).await;
                world.setups.feeds.read(other).await
            };
            let meanwhile = async {
                waiting(&world, 2).await;
                // Paykit can ask at any time whether it pays the order.
                let pays = proof_of(&world, id).await.0;
                let for_both = pays && taken(&world).await > before;
                held.commit().await.unwrap();
                for_both
            };
            let one = world.setups.feeds.read(one);
            let (one, other, for_both) = tokio::join!(one, other, meanwhile);
            one.and(other).unwrap();
            let paid = seen(&world, &first.creator, id).await.paid;
            states.push((begins, for_both, paid, taken(&world).await - before));
        }
        let expected = [("first", false, true, 0), ("second", false, false, 1)];
        assert_eq!(states, expected);
        world.database.cleanup().await;
    });
}

/// The server knows that the transfer has paid the first seller, and not yet for which order.
#[test]
fn a_canceled_order_takes_no_transfer_that_paid_an_order_of_another_seller() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let rails = [(); 2].map(|()| BitkitRail::new(&world, &arbitrum));
        let [ours, others] = rails;
        let mut theirs = world.sellers_bitkit_on(&mut first, ours).await;
        let mut bitkit = world.sellers_bitkit_on(&mut second, others).await;
        let tried = offer(&world, &orders, &first, &buyer, "tried").await;
        let credited = offer(&world, &orders, &first, &buyer, "credited").await;
        let canceled = offer(&world, &orders, &second, &buyer, "canceled").await;
        let account = Account::new(1);
        let sent = transfer(&arbitrum, &mut buyer, "tried", &account, PRICE, now()).await;
        for (seller, reference) in [
            (&first, "tried"),
            (&first, "credited"),
            (&second, "canceled"),
        ] {
            report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
            world.setups.feeds.read(&seller.creator).await.unwrap();
        }
        look(&world, &arbitrum).await;
        credit_in(&mut theirs, "credited").await;
        credited_to_another(&world, tried).await;

        credit_in(&mut bitkit, "canceled").await;
        let answer = cancel(&world, &second.creator, canceled).await;
        assert_eq!(answer, StatusCode::OK);
        settle(&world, &orders, &arbitrum, &second.creator).await;
        assert_eq!(seen(&world, &second.creator, canceled).await, nothing());
        settle(&world, &orders, &arbitrum, &first.creator).await;
        assert!(seen(&world, &first.creator, credited).await.paid);
        assert_eq!(seen(&world, &first.creator, tried).await, nothing());
        world.database.cleanup().await;
    });
}

/// The seller has removed the app that sent the request, and the new one can't find it, so it can never
/// credit the transfer. The seller decides about it at once.
#[test]
fn a_transfer_whose_request_is_gone_with_a_removed_app_is_for_the_seller() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = seller.creator.clone();
        let id = offer(&world, &orders, &seller, &buyer, "order").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "order").await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, &creator, id).await, detected());

        let record = world.setups.feeds.with(&creator, |paykit| {
            Box::pin(async move { Ok(record_of(paykit, "order").await) })
        });
        let record = record.await.unwrap();
        seller.remove(seller.app()).await;
        let lost = world
            .dispatch
            .drop_record(&seller.origin, &seller.identity, &record);
        lost.await.unwrap();
        world.connect_again(&mut seller).await;
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
        orders.give(&creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(seen(&world, &creator, id).await, unclear());
        world.database.cleanup().await;
    });
}

/// Paykit says for an order of the first seller that it has credited the transfer to another one of
/// theirs. At the same time the server reads that the Bitkit of the second seller has credited it to a
/// canceled order.
#[test]
fn a_transfer_that_two_sellers_have_credited_belongs_to_one_of_them() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let rails = [(); 2].map(|()| BitkitRail::new(&world, &arbitrum));
        let [ours, others] = rails;
        let mut theirs = world.sellers_bitkit_on(&mut first, ours).await;
        let mut bitkit = world.sellers_bitkit_on(&mut second, others).await;
        let requests = SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));
        let_changes_wait(&world).await;
        let account = Account::new(1);
        let mut states = Vec::new();
        for begins in ["first", "second"] {
            let references =
                ["tried", "credited", "canceled"].map(|name| format!("{name}, {begins}"));
            let [tried, credited, canceled] = &references;
            let tried_id = offer(&world, &orders, &first, &buyer, tried).await;
            let credited_id = offer(&world, &orders, &first, &buyer, credited).await;
            let canceled_id = offer(&world, &orders, &second, &buyer, canceled).await;
            let sent = transfer(&arbitrum, &mut buyer, tried, &account, PRICE, now()).await;
            for (seller, reference) in [(&first, tried), (&first, credited), (&second, canceled)] {
                report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
                world.setups.feeds.read(&seller.creator).await.unwrap();
                look(&world, &arbitrum).await;
            }
            let owed = start_credit(&world, &first.creator, tried_id).await;
            credit_in(&mut theirs, credited).await;
            credit_in(&mut bitkit, canceled).await;
            let answer = cancel(&world, &second.creator, canceled_id).await;
            assert_eq!(answer, StatusCode::OK);

            let held = hold_up_changes(&world).await;
            let given = async {
                if begins == "second" {
                    waiting(&world, 1).await;
                }
                requests.given(&owed, true).await.unwrap();
            };
            let read = async {
                if begins == "first" {
                    waiting(&world, 1).await;
                }
                world.setups.feeds.read(&second.creator).await.unwrap();
            };
            let meanwhile = async {
                waiting(&world, 2).await;
                held.commit().await.unwrap();
            };
            tokio::join!(given, read, meanwhile);
            settle(&world, &orders, &arbitrum, &first.creator).await;
            let paid = seen(&world, &first.creator, credited_id).await.paid;
            let shown = seen(&world, &second.creator, canceled_id).await;
            states.push((begins, paid, shown));
        }
        let expected = [("first", true, nothing()), ("second", false, canceled())];
        assert_eq!(states, expected);
        world.database.cleanup().await;
    });
}

/// The server stopped after Paykit had given the first seller the credit, and then heard first that the
/// Bitkit of the second one has credited the transfer too. The first order isn't paid, and nothing waits
/// for it any more.
#[test]
fn an_order_that_loses_its_transfer_during_the_credit_can_be_canceled() {
    run(async |world| {
        let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut second, rail).await;
        let account = Account::new(1);
        let mut states = Vec::new();
        for others in ["open", "canceled"] {
            let [order, other] = ["order", "other"].map(|name| format!("{name}, {others}"));
            let order_id = offer(&world, &orders, &first, &buyer, &order).await;
            let other_id = offer(&world, &orders, &second, &buyer, &other).await;
            let sent = transfer(&arbitrum, &mut buyer, &order, &account, PRICE, now()).await;
            arbitrum.finalize();
            for (seller, reference) in [(&first, &order), (&second, &other)] {
                report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
                world.setups.feeds.read(&seller.creator).await.unwrap();
                look(&world, &arbitrum).await;
            }
            start_credit(&world, &first.creator, order_id).await;
            let receipt = confirm(&world, &first.creator, &order).await;
            receipt.expect("a receipt");
            credit_in(&mut bitkit, &other).await;
            if others == "canceled" {
                let answer = cancel(&world, &second.creator, other_id).await;
                assert_eq!(answer, StatusCode::OK);
            }

            for seller in [&second, &first] {
                world.setups.feeds.read(&seller.creator).await.unwrap();
            }
            assert_eq!(seen(&world, &first.creator, order_id).await, nothing());
            let refund = paid_from(&world, &second.creator, other_id).await;
            let canceled = cancel(&world, &first.creator, order_id).await;
            states.push((others, refund, canceled));
        }
        let expected = ["open", "canceled"].map(|others| (others, named(&account), StatusCode::OK));
        assert_eq!(states, expected);
        world.database.cleanup().await;
    });
}

/// The seller's app tells of its credits at each read.
#[test]
fn an_order_that_has_lost_its_transfer_is_left_alone() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let rails = [(); 2].map(|()| BitkitRail::new(&world, &arbitrum));
        let [ours, others] = rails;
        let mut theirs = world.sellers_bitkit_on(&mut first, ours).await;
        let mut bitkit = world.sellers_bitkit_on(&mut second, others).await;
        let account = Account::new(1);
        let mut left_alone = Vec::new();
        for lost in ["open", "canceled"] {
            let [order, other] = ["order", "other"].map(|name| format!("{name}, {lost}"));
            let order_id = offer(&world, &orders, &first, &buyer, &order).await;
            let other_id = offer(&world, &orders, &second, &buyer, &other).await;
            let sent = transfer(&arbitrum, &mut buyer, &order, &account, PRICE, now()).await;
            // The transfer pays the order that the server looks at first.
            for (seller, reference) in [(&second, &other), (&first, &order)] {
                report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
                world.setups.feeds.read(&seller.creator).await.unwrap();
                look(&world, &arbitrum).await;
            }
            credit_in(&mut theirs, &order).await;
            credit_in(&mut bitkit, &other).await;
            if lost == "canceled" {
                let answer = cancel(&world, &first.creator, order_id).await;
                assert_eq!(answer, StatusCode::OK);
            }
            for seller in [&second, &first] {
                world.setups.feeds.read(&seller.creator).await.unwrap();
            }
            assert!(seen(&world, &second.creator, other_id).await.paid);

            // Whatever the server does with a transfer waits for this.
            let mut held = world.database.pool().begin().await.unwrap();
            sqlx::query("SELECT 1 FROM usdt_proofs FOR UPDATE")
                .execute(&mut *held)
                .await
                .unwrap();
            let read = world.setups.feeds.read(&first.creator);
            let read = tokio::time::timeout(Duration::from_secs(20), read).await;
            held.commit().await.unwrap();
            left_alone.push((lost, matches!(read, Ok(Ok(_)))));
        }
        assert_eq!(left_alone, [("open", true), ("canceled", true)]);
        world.database.cleanup().await;
    });
}

/// The seller's Bitkit credited it, the order was withdrawn, and only then did the server hear of the
/// credit. A canceled order doesn't become paid by it, but the invoice of a drained lock does.
#[test]
fn a_transfer_that_a_withdrawn_order_has_pays_no_other_seller() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut first, rail).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let drains = PaymentDrainStore::new(world.database.pool(), Arc::clone(&world.crypto));
        let account = Account::new(1);
        let (mut states, mut expected, mut credited) = (Vec::new(), Vec::new(), Vec::new());
        for (ended, reported) in [
            ("canceled", "before the credit"),
            ("canceled", "after it"),
            ("drained", "before the credit"),
            ("drained", "after it"),
        ] {
            let [order, other] =
                ["order", "other"].map(|name| format!("{name}, {ended}, {reported}"));
            let last = if reported == "after it" { 'G' } else { '0' };
            let lock = lock(&first.creator, last);
            let order_id = if ended == "drained" {
                let id = locks_usdt_order_v2(&world, &first.creator, &buyer, &lock, &order).await;
                orders.send(&first.creator).await.unwrap();
                id
            } else {
                offer(&world, &orders, &first, &buyer, &order).await
            };
            let other_id = offer(&world, &orders, &second, &buyer, &other).await;
            let sent = transfer(&arbitrum, &mut buyer, &order, &account, PRICE, now()).await;
            if reported == "before the credit" {
                report_transfer(&world, &mut buyer, &second, &other, &account, sent).await;
                world.setups.feeds.read(&second.creator).await.unwrap();
                look(&world, &arbitrum).await;
                assert_eq!(proof_of(&world, other_id).await, (true, false));
            }
            report_transfer(&world, &mut buyer, &first, &order, &account, sent).await;
            credit_in(&mut bitkit, &order).await;
            if ended == "drained" {
                assert!(!drains.create(&lock).await.unwrap().completed());
            } else {
                let canceled = cancel(&world, &first.creator, order_id).await;
                assert_eq!(canceled, StatusCode::OK);
            }
            // Each read tells of the credit again.
            for _ in 0..2 {
                settle(&world, &orders, &arbitrum, &first.creator).await;
            }
            if ended == "drained" {
                assert!(drains.create(&lock).await.unwrap().completed());
            }
            if reported == "after it" {
                report_transfer(&world, &mut buyer, &second, &other, &account, sent).await;
            }
            settle(&world, &orders, &arbitrum, &second.creator).await;
            let case = (ended, reported);
            states.push((case, seen(&world, &second.creator, other_id).await));
            expected.push((case, nothing()));
            if ended == "canceled" {
                states.push((case, seen(&world, &first.creator, order_id).await));
                expected.push((case, canceled()));
            }
            credited.push(order);
        }
        assert_eq!(states, expected);
        let mut receipts = receipted(&mut buyer).await;
        receipts.sort();
        credited.sort();
        assert_eq!(receipts, credited);
        world.database.cleanup().await;
    });
}

/// The transfers that the server knew of before it kept whose they are.
#[test]
fn a_transfer_that_a_canceled_order_has_keeps_its_seller() {
    const MIGRATION: &str =
        include_str!("../../paykit-server/migrations/0046_usdt_transfers_taken_by.sql");
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
        let id = offer(&world, &orders, &seller, &buyer, "canceled").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "canceled").await;
        credit_in(&mut bitkit, "canceled").await;
        let answer = cancel(&world, &seller.creator, id).await;
        assert_eq!(answer, StatusCode::OK);
        settle(&world, &orders, &arbitrum, &seller.creator).await;
        assert_eq!(seen(&world, &seller.creator, id).await, canceled());

        for change in [
            "ALTER TABLE usdt_transfers_taken DROP COLUMN creator_id",
            // One without an order here.
            "INSERT INTO usdt_transfers_taken (transfer_lookup_hash)
             VALUES (DECODE(REPEAT('00', 32), 'hex'))",
            MIGRATION,
        ] {
            let changed = sqlx::raw_sql(change).execute(world.database.pool()).await;
            changed.unwrap();
        }
        let theirs: Vec<Option<Uuid>> = sqlx::query_scalar(
            "SELECT marketplace_preparation_id FROM usdt_transfers_taken taken
             JOIN outbox ON outbox.id = outbox_id AND outbox.creator_id = taken.creator_id",
        )
        .fetch_all(world.database.pool())
        .await
        .unwrap();
        assert_eq!(theirs, [Some(id)]);
        assert_eq!(taken(&world).await, 1);
        assert_eq!(seen(&world, &seller.creator, id).await, canceled());
        world.database.cleanup().await;
    });
}

/// Only a seller's app says what it has credited. Without the signature of the account that sent the
/// transfer, that says nothing about the orders of others.
#[test]
fn a_credit_for_a_proof_of_another_account_takes_a_transfer_from_no_other_seller() {
    run(async |world| {
        let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        let rail = BitkitRail::unchecked(&world);
        let mut bitkit = world.sellers_bitkit_on(&mut second, rail).await;
        let mut stranger = world.buyer("stranger").await;
        stranger.allow(&second).await;
        let (sender, another) = (Account::new(1), Account::new(2));
        let mut states = Vec::new();
        for credited in ["order", "canceled", "no order"] {
            for steps in [["credit", "proof"], ["proof", "credit"]] {
                let case = format!("{credited}, {} first", steps[0]);
                let other = format!("credited for {case}");
                let id = offer(&world, &orders, &first, &buyer, &case).await;
                let sent = transfer(&arbitrum, &mut buyer, &case, &sender, PRICE, now()).await;
                for step in steps {
                    if step == "proof" {
                        report_transfer(&world, &mut buyer, &first, &case, &sender, sent).await;
                        world.setups.feeds.read(&first.creator).await.unwrap();
                        look(&world, &arbitrum).await;
                        continue;
                    }
                    let mut order = None;
                    if credited == "no order" {
                        request_without_order(&orders, &second, &stranger, &other).await;
                    } else {
                        order = Some(offer(&world, &orders, &second, &stranger, &other).await);
                    }
                    report_transfer(&world, &mut stranger, &second, &other, &another, sent).await;
                    credit_in(&mut bitkit, &other).await;
                    if let Some(order) = order.filter(|_| credited == "canceled") {
                        let canceled = cancel(&world, &second.creator, order).await;
                        assert_eq!(canceled, StatusCode::OK);
                    }
                    world.setups.feeds.read(&second.creator).await.unwrap();
                }
                orders.give(&first.creator).await.unwrap();
                states.push((case, seen(&world, &first.creator, id).await));
            }
        }
        let unpaid: Vec<_> = states
            .iter()
            .filter(|(_, state)| *state != paid(PRICE, false))
            .collect();
        assert!(unpaid.is_empty(), "{unpaid:?}");
        assert_eq!(receipted(&mut buyer).await.len(), states.len());
        world.database.cleanup().await;
    });
}

/// The seller of the canceled order has nothing to decide as long as the other one can be paid with
/// it.
#[test]
fn a_canceled_order_shows_no_transfer_that_another_seller_has() {
    run(async |world| {
        let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let account = Account::new(1);
        let lock = lock(&first.creator, 'G');
        let invoice = locks_usdt_order_v2(&world, &first.creator, &buyer, &lock, "invoice").await;
        orders.send(&first.creator).await.unwrap();
        let order = offer(&world, &orders, &second, &buyer, "order").await;
        let sent = transfer(&arbitrum, &mut buyer, "invoice", &account, PRICE, now()).await;
        for (seller, reference) in [(&first, "invoice"), (&second, "order")] {
            report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
            world.setups.feeds.read(&seller.creator).await.unwrap();
            look(&world, &arbitrum).await;
        }
        let creator = &second.creator;
        assert_eq!(seen(&world, creator, order).await, nothing());
        assert_eq!(cancel(&world, creator, order).await, StatusCode::OK);
        assert_eq!(seen(&world, creator, order).await, nothing());

        // As after the last try for the invoice, which leaves open what the transfer has paid for.
        let mut tries = Vec::new();
        for owed in [None, Some("receipt")] {
            sqlx::query("UPDATE outbox SET owed = $2 WHERE invoice_id = $1")
                .bind(invoice)
                .bind(owed)
                .execute(world.database.pool())
                .await
                .unwrap();
            tries.push(seen(&world, creator, order).await);
        }
        assert_eq!(tries, [canceled(), nothing()]);

        orders.give(&first.creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["invoice"]);
        assert_eq!(seen(&world, creator, order).await, nothing());
        world.database.cleanup().await;
    });
}

/// The app was removed while Paykit was asked for the credit, and nobody tells the server any more
/// whether it was made.
#[test]
fn a_transfer_that_a_removed_app_may_have_credited_pays_no_other_seller() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = first.creator.clone();
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let account = Account::new(1);
        let order = offer(&world, &orders, &first, &buyer, "order").await;
        let other = offer(&world, &orders, &second, &buyer, "other").await;
        let sent = transfer(&arbitrum, &mut buyer, "order", &account, PRICE, now()).await;
        report_transfer(&world, &mut buyer, &first, "order", &account, sent).await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;
        sqlx::query("UPDATE usdt_proofs SET crediting = TRUE")
            .execute(world.database.pool())
            .await
            .unwrap();
        let app = first.app();
        first.remove(app).await;
        world.setups.feeds.follow(&creator).await;
        assert_eq!(cancel(&world, &creator, order).await, StatusCode::OK);

        report_transfer(&world, &mut buyer, &second, "other", &account, sent).await;
        settle(&world, &orders, &arbitrum, &second.creator).await;
        assert!(receipted(&mut buyer).await.is_empty());
        assert_eq!(seen(&world, &second.creator, other).await, nothing());
        // The money isn't lost: the seller decides about it here.
        assert_eq!(seen(&world, &creator, order).await, canceled());
        world.database.cleanup().await;
    });
}

/// Paykit couldn't rule out that the first seller was paid for something else with the transfer.
#[test]
fn a_transfer_with_an_unclear_refusal_pays_no_other_seller() {
    run(async |world| {
        let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        offer(&world, &orders, &first, &buyer, "damaged").await;
        damage(&world, &first.creator, "damaged").await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let account = Account::new(1);
        let mut states = Vec::new();
        for after in ["cancellation", "reorg"] {
            let [order, other] = ["order", "other"].map(|name| format!("{name}, {after}"));
            let order_id = offer(&world, &orders, &first, &buyer, &order).await;
            let other_id = offer(&world, &orders, &second, &buyer, &other).await;
            let sent = transfer(&arbitrum, &mut buyer, &order, &account, PRICE, now()).await;
            report_transfer(&world, &mut buyer, &first, &order, &account, sent).await;
            settle(&world, &orders, &arbitrum, &first.creator).await;
            let chain = take_back(&world, &arbitrum).await;
            if after == "cancellation" {
                world.setups.feeds.read(&first.creator).await.unwrap();
                let canceled = cancel(&world, &first.creator, order_id).await;
                assert_eq!(canceled, StatusCode::OK);
            }
            arbitrum.show(chain);
            assert_eq!(proof_of(&world, order_id).await, (false, false), "{after}");

            report_transfer(&world, &mut buyer, &second, &other, &account, sent).await;
            world.setups.feeds.read(&second.creator).await.unwrap();
            look_at(&world, &arbitrum, other_id).await;
            orders.give(&second.creator).await.unwrap();
            states.push(seen(&world, &second.creator, other_id).await);
            // The money isn't lost: the first order can still get it, or its seller decides.
            look(&world, &arbitrum).await;
            states.push(seen(&world, &first.creator, order_id).await);
        }
        assert_eq!(states, [nothing(), canceled(), nothing(), detected()]);
        world.database.cleanup().await;
    });
}

/// Paykit couldn't rule out that the first seller was paid for something else with the transfer, and
/// then the Bitkit of the second one has credited it. Only that credit is known.
#[test]
fn a_credit_in_bitkit_counts_after_a_refused_one_of_another_seller() {
    run(async |world| {
        let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        offer(&world, &orders, &first, &buyer, "damaged").await;
        damage(&world, &first.creator, "damaged").await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut second, rail).await;
        let account = Account::new(1);
        let mut receipts = Vec::new();
        for (case, before) in [("asked again", detected()), ("given up", unclear())] {
            let [refused, credited] = ["refused", "credited"].map(|name| format!("{name}, {case}"));
            let refused_id = offer(&world, &orders, &first, &buyer, &refused).await;
            let credited_id = offer(&world, &orders, &second, &buyer, &credited).await;
            let sent = transfer(&arbitrum, &mut buyer, &refused, &account, PRICE, now()).await;
            report_transfer(&world, &mut buyer, &first, &refused, &account, sent).await;
            settle(&world, &orders, &arbitrum, &first.creator).await;
            if case == "given up" {
                let tried = "UPDATE usdt_proofs SET refusals = 8 WHERE pays";
                let tried = sqlx::query(tried).execute(world.database.pool()).await;
                assert_eq!(tried.unwrap().rows_affected(), 1);
                pass_pause(&world).await;
                orders.give(&first.creator).await.unwrap();
            }
            let state = seen(&world, &first.creator, refused_id).await;
            assert_eq!(state, before, "{case}");

            report_transfer(&world, &mut buyer, &second, &credited, &account, sent).await;
            credit_in(&mut bitkit, &credited).await;
            settle(&world, &orders, &arbitrum, &second.creator).await;
            let state = seen(&world, &second.creator, credited_id).await;
            assert_eq!(state, paid(PRICE, false), "{case}");
            // The first order doesn't get it as well.
            pass_pause(&world).await;
            settle(&world, &orders, &arbitrum, &first.creator).await;
            let state = seen(&world, &first.creator, refused_id).await;
            assert_eq!(state, nothing(), "{case}");
            receipts.push(credited);
        }
        assert_eq!(receipted(&mut buyer).await, receipts);
        world.database.cleanup().await;
    });
}

/// Only the order shows the transfer to a seller: an invoice of Locks doesn't.
#[test]
fn a_transfer_that_an_invoice_of_another_seller_may_have_is_for_the_seller_to_decide() {
    run(async |world| {
        let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let account = Account::new(1);
        let lock = lock(&first.creator, 'G');
        locks_usdt_order_v2(&world, &first.creator, &buyer, &lock, "invoice").await;
        orders.send(&first.creator).await.unwrap();
        let order = offer(&world, &orders, &second, &buyer, "order").await;
        let sent = transfer(&arbitrum, &mut buyer, "invoice", &account, PRICE, now()).await;
        for (seller, reference) in [(&first, "invoice"), (&second, "order")] {
            report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
            world.setups.feeds.read(&seller.creator).await.unwrap();
            look(&world, &arbitrum).await;
        }
        assert_eq!(seen(&world, &second.creator, order).await, nothing());
        // As after the last try for the invoice.
        for last in [
            "UPDATE outbox SET owed = NULL WHERE invoice_id IS NOT NULL",
            "UPDATE usdt_proofs SET refusals = 9 WHERE pays",
        ] {
            let last = sqlx::query(last).execute(world.database.pool()).await;
            assert_eq!(last.unwrap().rows_affected(), 1);
        }
        orders.give(&second.creator).await.unwrap();
        assert_eq!(seen(&world, &second.creator, order).await, unclear());
        assert_eq!(paid_from(&world, &second.creator, order).await, None);
        let status = cancel(&world, &second.creator, order).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(seen(&world, &second.creator, order).await, canceled());
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

/// The server reads that the first seller's Bitkit has the credit at the moment at which it starts
/// one for the second seller, each on a connection of its own.
#[test]
fn a_credit_that_starts_while_another_seller_gets_theirs_does_not_count() {
    run(async |world| {
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut first, rail).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let account = Account::new(1);
        let credited = offer(&world, &orders, &first, &buyer, "credited").await;
        let waits = offer(&world, &orders, &second, &buyer, "waits").await;
        let sent = transfer(&arbitrum, &mut buyer, "waits", &account, PRICE, now()).await;
        for (seller, reference) in [(&second, "waits"), (&first, "credited")] {
            report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
            world.setups.feeds.read(&seller.creator).await.unwrap();
            look(&world, &arbitrum).await;
        }
        credit_in(&mut bitkit, "credited").await;

        let requests = SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));
        let owed = requests.owed(&second.creator).await.unwrap().remove(0);
        let request: Vec<u8> = sqlx::query_scalar(
            "SELECT request_hash FROM outbox WHERE marketplace_preparation_id = $1",
        )
        .bind(credited)
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        let credits = [(request.try_into().unwrap(), true)];
        // This holds up the start of the credit where it changes its proof.
        let mut held = world.database.pool().begin().await.unwrap();
        sqlx::query("SELECT 1 FROM usdt_proofs WHERE outbox_id = $1 FOR UPDATE")
            .bind(owed.id)
            .execute(&mut *held)
            .await
            .unwrap();
        let starts = {
            let requests = requests.clone();
            tokio::spawn(async move { requests.start_credit(&owed).await })
        };
        waiting(&world, 1).await;
        let creator = first.creator.clone();
        let settles =
            tokio::spawn(async move { requests.settle_credits(&creator, &credits).await });
        let settled = async {
            while !settles.is_finished() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        // It may have to wait too.
        let _ = tokio::time::timeout(Duration::from_secs(2), settled).await;
        held.commit().await.unwrap();
        starts.await.unwrap().unwrap();
        settles.await.unwrap().unwrap();

        // What the server does next, if it has started.
        confirm(&world, &second.creator, "waits").await;
        assert_eq!(receipted(&mut buyer).await, ["credited"]);
        orders.give(&second.creator).await.unwrap();
        let state = seen(&world, &first.creator, credited).await;
        assert_eq!(state, paid(PRICE, false));
        assert_eq!(seen(&world, &second.creator, waits).await, nothing());
        world.database.cleanup().await;
    });
}

/// Something was recorded for the order of another seller after the check of the chain.
#[test]
fn a_credit_does_not_start_if_another_seller_may_have_the_transfer() {
    run(async |world| {
        let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let account = Account::new(1);
        offer(&world, &orders, &first, &buyer, "order").await;
        offer(&world, &orders, &second, &buyer, "other").await;
        let sent = transfer(&arbitrum, &mut buyer, "order", &account, PRICE, now()).await;
        for (seller, reference) in [(&first, "order"), (&second, "other")] {
            report_transfer(&world, &mut buyer, seller, reference, &account, sent).await;
            world.setups.feeds.read(&seller.creator).await.unwrap();
            look(&world, &arbitrum).await;
        }
        let requests = SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));
        let owed = requests.owed(&first.creator).await.unwrap().remove(0);
        let mut starts = Vec::new();
        for others in [
            "credited = TRUE",
            "credited = FALSE, credited_elsewhere = TRUE",
            "credited_elsewhere = FALSE, refusals = 1",
            "refusals = 0",
        ] {
            let change = format!("UPDATE usdt_proofs SET {others} WHERE NOT pays");
            let changed = sqlx::query(&change).execute(world.database.pool()).await;
            assert_eq!(changed.unwrap().rows_affected(), 1);
            starts.push(requests.start_credit(&owed).await.unwrap());
            let ended = "UPDATE usdt_proofs SET crediting = FALSE";
            sqlx::query(ended)
                .execute(world.database.pool())
                .await
                .unwrap();
        }
        assert_eq!(starts, [false, false, false, true]);
        world.database.cleanup().await;
    });
}

/// It can pay an order of another seller with the same address then.
#[test]
fn an_ended_order_no_longer_takes_its_transfer() {
    run(async |world| {
        let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        for (ended, name) in ["canceled", "declined"]
            .into_iter()
            .zip(["second", "third"])
        {
            let mut other = world.seller(name, 1).await;
            world.connect(&mut other).await;
            buyer.allow(&other).await;
            let account = Account::new(1);
            let id = offer(&world, &orders, &first, &buyer, ended).await;
            let theirs = offer(&world, &orders, &other, &buyer, name).await;
            let sent = transfer(&arbitrum, &mut buyer, ended, &account, PRICE, now()).await;
            report_transfer(&world, &mut buyer, &first, ended, &account, sent).await;
            world.setups.feeds.read(&first.creator).await.unwrap();
            arbitrum.finalize();
            if ended == "declined" {
                sqlx::query(
                    "UPDATE payment_request_lifecycles SET request_state = 'rejected'
                     WHERE marketplace_preparation_id = $1",
                )
                .bind(id)
                .execute(world.database.pool())
                .await
                .unwrap();
            }
            look(&world, &arbitrum).await;
            // As after the last try.
            sqlx::query("UPDATE outbox SET owed = NULL WHERE marketplace_preparation_id = $1")
                .bind(id)
                .execute(world.database.pool())
                .await
                .unwrap();
            if ended == "canceled" {
                assert_eq!(cancel(&world, &first.creator, id).await, StatusCode::OK);
            }
            assert_eq!(proof_of(&world, id).await, (false, false), "{ended}");

            report_transfer(&world, &mut buyer, &other, name, &account, sent).await;
            settle(&world, &orders, &arbitrum, &other.creator).await;
            assert_eq!(
                seen(&world, &other.creator, theirs).await,
                paid(PRICE, true)
            );
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_that_nobody_can_credit_any_more_is_for_the_seller_to_decide() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = seller.creator.clone();
        let creator = &creator;
        // The buyer has paid when the order is canceled, and the server doesn't know that yet.
        let canceled = offer(&world, &orders, &seller, &buyer, "canceled").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "canceled").await;
        let (status, answer) = ask(&world, creator, canceled, "cancel").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        settle(&world, &orders, &arbitrum, creator).await;
        let other = for_the_seller("confirmed", PRICE, Some("request_ended"));
        assert_eq!(seen(&world, creator, canceled).await, other);

        // The seller removes the server's app before the credit.
        let order = offer(&world, &orders, &seller, &buyer, "removed").await;
        pay(&world, &arbitrum, &mut buyer, &seller, "removed").await;
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, creator, order).await, detected());
        let app = seller.app();
        seller.remove(app).await;
        world.setups.feeds.follow(creator).await;
        let other = for_the_seller("confirmed", PRICE, Some("seller_disconnected"));
        assert_eq!(seen(&world, creator, order).await, other);
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_names_the_address_alone() {
    run(async |world| {
        let (seller, mut buyer, orders, _) = usdt_market(&world).await;
        offer(&world, &orders, &seller, &buyer, "order").await;
        let request = buyer.open_request().await;
        let RequestDestination::Endpoints(endpoints) = &request.destination else {
            panic!("a request without endpoints");
        };
        let endpoint = PaymentEndpointIdentifier::new(USDT_ENDPOINT).unwrap();
        let address = common::marketplace_rig::USDT_ADDRESS;
        assert_eq!(endpoints[&endpoint].as_str(), address);
        world.database.cleanup().await;
    });
}

#[test]
fn resolved_uncredited_usdt_transfer_cannot_be_replayed_on_orders_or_other_sellers() {
    for outcome in ["paid_manually", "refunded"] {
        run(async move |world| {
            let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
            let mut second = world.seller("second", 1).await;
            world.connect(&mut second).await;
            buyer.allow(&second).await;
            let account = Account::new(1);

            let first_id = offer(&world, &orders, &first, &buyer, "late-order").await;
            end_payment_of(&world, first_id).await;
            let sent = transfer(
                &arbitrum,
                &mut buyer,
                "late-order",
                &account,
                PRICE,
                now() + MINUTE,
            )
            .await;
            report_transfer(&world, &mut buyer, &first, "late-order", &account, sent).await;
            settle(&world, &orders, &arbitrum, &first.creator).await;
            assert_eq!(
                seen(&world, &first.creator, first_id).await,
                for_the_seller("expired", PRICE, Some("late")),
                "{outcome}"
            );

            let (status, answer) = resolve_with(&world, &first.creator, first_id, outcome).await;
            assert_eq!(status, StatusCode::OK, "{outcome}: {answer}");
            assert_eq!(
                seen(&world, &first.creator, first_id).await,
                for_the_seller("expired", PRICE, Some("late")),
                "{outcome}"
            );

            let second_id = offer(&world, &orders, &first, &buyer, "replay-same").await;
            report_transfer(&world, &mut buyer, &first, "replay-same", &account, sent).await;
            settle(&world, &orders, &arbitrum, &first.creator).await;
            assert_eq!(
                seen(&world, &first.creator, second_id).await,
                nothing(),
                "{outcome}"
            );

            let other_id = offer(&world, &orders, &second, &buyer, "replay-other").await;
            report_transfer(&world, &mut buyer, &second, "replay-other", &account, sent).await;
            settle(&world, &orders, &arbitrum, &second.creator).await;
            assert_eq!(
                seen(&world, &second.creator, other_id).await,
                nothing(),
                "{outcome}"
            );
            assert!(receipted(&mut buyer).await.is_empty(), "{outcome}");
            world.database.cleanup().await;
        });
    }
}

#[test]
fn abandoned_or_btc_only_resolution_does_not_take_usdt_transfer_and_preserves_existing() {
    run(async |world| {
        let _event_guard = lock_event_capture().await;
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = &seller.creator;
        let account = Account::new(1);

        // Resolving a BTC-only order does not touch `usdt_transfers_taken`.
        let btc_id = shop_order(&world, creator, &buyer, "btc-only", HOUR).await;
        orders.send(creator).await.unwrap();
        let (status, answer) = resolve_with(&world, creator, btc_id, "paid_manually").await;
        assert_eq!(status, StatusCode::OK, "{answer}");

        // Resolving a USDT order with an unverified proof (`proof.transfer == None`) does not take it.
        let unverified_id = offer(&world, &orders, &seller, &buyer, "unverified").await;
        let missing = transfer(&arbitrum, &mut buyer, "unverified", &account, PRICE, now()).await;
        arbitrum.show(without_transactions(&arbitrum));
        report_transfer(&world, &mut buyer, &seller, "unverified", &account, missing).await;
        world.setups.feeds.read(creator).await.unwrap();
        look(&world, &arbitrum).await;
        let (status, answer) = resolve_with(&world, creator, unverified_id, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");

        // Resolving a verified uncredited USDT order as `abandoned` does not consume its transfer.
        let abandoned_id = offer(&world, &orders, &seller, &buyer, "abandoned-order").await;
        end_payment_of(&world, abandoned_id).await;
        let sent = transfer(
            &arbitrum,
            &mut buyer,
            "abandoned-order",
            &account,
            PRICE,
            now() + MINUTE,
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "abandoned-order",
            &account,
            sent,
        )
        .await;
        settle(&world, &orders, &arbitrum, creator).await;
        let (status, answer) = resolve_with(&world, creator, abandoned_id, "abandoned").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(taken(&world).await, 0);

        // Resolving an order when `usdt_transfers_taken` already holds a `NULL` `outbox_id`
        // (from another app) must not overwrite that row.
        let existing_id = offer(&world, &orders, &seller, &buyer, "existing-taken").await;
        end_payment_of(&world, existing_id).await;
        let pre_taken = transfer(
            &arbitrum,
            &mut buyer,
            "existing-taken",
            &account,
            PRICE,
            now() + MINUTE,
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "existing-taken",
            &account,
            pre_taken,
        )
        .await;
        settle(&world, &orders, &arbitrum, creator).await;
        sqlx::query(
            "INSERT INTO usdt_transfers_taken (transfer_lookup_hash, creator_id, outbox_id)
             SELECT proof.transfer_lookup_hash, outbox.creator_id, NULL
             FROM usdt_proofs proof JOIN outbox ON outbox.id = proof.outbox_id
             WHERE outbox.marketplace_preparation_id = $1",
        )
        .bind(existing_id)
        .execute(world.database.pool())
        .await
        .unwrap();
        let (status, answer) = resolve_with(&world, creator, existing_id, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        let preserved_outbox: Option<Uuid> = sqlx::query_scalar(
            "SELECT taken.outbox_id
             FROM usdt_transfers_taken taken
             JOIN usdt_proofs proof ON proof.transfer_lookup_hash = taken.transfer_lookup_hash
             JOIN outbox ON outbox.id = proof.outbox_id
             WHERE outbox.marketplace_preparation_id = $1",
        )
        .bind(existing_id)
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert!(preserved_outbox.is_none());
        world.database.cleanup().await;
    });
}

#[test]
fn resolving_order_does_not_take_transfer_while_competing_seller_credits_or_refused() {
    for case in ["crediting", "refusals"] {
        run(async move |world| {
            let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
            let mut second = world.seller("second", 1).await;
            world.connect(&mut second).await;
            buyer.allow(&second).await;
            let account = Account::new(1);

            let first_id = offer(&world, &orders, &first, &buyer, "late-a").await;
            end_payment_of(&world, first_id).await;
            let sent = transfer(
                &arbitrum,
                &mut buyer,
                "late-a",
                &account,
                PRICE,
                now() + MINUTE,
            )
            .await;
            report_transfer(&world, &mut buyer, &first, "late-a", &account, sent).await;
            settle(&world, &orders, &arbitrum, &first.creator).await;

            // Competing seller B receives the same transfer and either enters credit or records a refusal.
            let second_id = offer(&world, &orders, &second, &buyer, "order-b").await;
            report_transfer(&world, &mut buyer, &second, "order-b", &account, sent).await;
            world.setups.feeds.read(&second.creator).await.unwrap();
            look(&world, &arbitrum).await;
            assert_eq!(proof_of(&world, second_id).await, (true, false), "{case}");

            if case == "crediting" {
                let first_creator = first.creator.clone();
                let resolve_in_flight = async {
                    let (status, answer) =
                        resolve_with(&world, &first_creator, first_id, "refunded").await;
                    assert_eq!(status, StatusCode::OK, "{case}: {answer}");
                    assert_eq!(taken(&world).await, 0, "{case}");
                };
                during_a_credit(&world, &orders, &second.creator, resolve_in_flight).await;
                assert_eq!(
                    seen(&world, &second.creator, second_id).await,
                    paid(PRICE, false)
                );
                assert_eq!(receipted(&mut buyer).await, ["order-b"]);
            } else {
                sqlx::query(
                    "UPDATE usdt_proofs SET refusals = 1
                     FROM outbox WHERE outbox.id = usdt_proofs.outbox_id
                       AND outbox.marketplace_preparation_id = $1",
                )
                .bind(second_id)
                .execute(world.database.pool())
                .await
                .unwrap();
                let (status, answer) =
                    resolve_with(&world, &first.creator, first_id, "paid_manually").await;
                assert_eq!(status, StatusCode::OK, "{case}: {answer}");
                assert_eq!(taken(&world).await, 0, "{case}");
            }
            world.database.cleanup().await;
        });
    }
}

#[test]
fn disconnected_seller_reconnect_delivers_receipt_after_paid_manually_but_not_refunded() {
    for outcome in ["paid_manually", "refunded"] {
        run(async move |world| {
            let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
            let mut other = world.seller("other", 1).await;
            world.connect(&mut other).await;
            buyer.allow(&other).await;
            let creator = seller.creator.clone();
            let account = Account::new(1);

            // Buyer pays on time, then seller disconnects before Paykit credits the transfer.
            let order_id = offer(&world, &orders, &seller, &buyer, "disconnected-order").await;
            let sent = transfer(
                &arbitrum,
                &mut buyer,
                "disconnected-order",
                &account,
                PRICE,
                now(),
            )
            .await;
            report_transfer(
                &world,
                &mut buyer,
                &seller,
                "disconnected-order",
                &account,
                sent,
            )
            .await;
            world.setups.feeds.read(&creator).await.unwrap();
            look(&world, &arbitrum).await;
            assert_eq!(proof_of(&world, order_id).await, (true, false), "{outcome}");
            let app = seller.app();
            seller.remove(app).await;
            world.setups.feeds.follow(&creator).await;
            assert_eq!(
                seen(&world, &creator, order_id).await,
                for_the_seller("confirmed", PRICE, Some("seller_disconnected")),
                "{outcome}"
            );

            // Seller resolves while disconnected.
            let (status, answer) = resolve_with(&world, &creator, order_id, outcome).await;
            assert_eq!(status, StatusCode::OK, "{outcome}: {answer}");

            // A subsequent chain check must keep the order's own `pays` flag for `paid_manually`
            // and keep it cleared for `refunded`.
            look(&world, &arbitrum).await;
            assert_eq!(
                proof_of(&world, order_id).await,
                (outcome == "paid_manually", false),
                "{outcome}"
            );

            // Competing seller sharing the address cannot claim the resolved transfer.
            let other_id = offer(&world, &orders, &other, &buyer, "other-seller").await;
            report_transfer(&world, &mut buyer, &other, "other-seller", &account, sent).await;
            settle(&world, &orders, &arbitrum, &other.creator).await;
            assert_eq!(
                seen(&world, &other.creator, other_id).await,
                nothing(),
                "{outcome}"
            );

            // Seller reconnects: `paid_manually` credits the original order and delivers the
            // buyer's receipt, whereas `refunded` neither credits nor delivers a receipt.
            world.connect_again(&mut seller).await;
            settle(&world, &orders, &arbitrum, &creator).await;
            if outcome == "paid_manually" {
                assert_eq!(
                    seen(&world, &creator, order_id).await,
                    paid(PRICE, false),
                    "{outcome}"
                );
                assert_eq!(receipted(&mut buyer).await, ["disconnected-order"]);
            } else {
                assert_eq!(
                    proof_of(&world, order_id).await,
                    (false, false),
                    "{outcome}"
                );
                assert_eq!(
                    seen(&world, &creator, order_id).await,
                    for_the_seller("confirmed", PRICE, Some("seller_disconnected")),
                    "{outcome}"
                );
                assert!(receipted(&mut buyer).await.is_empty(), "{outcome}");
            }

            // Replaying the transfer on a second order of the same seller remains blocked.
            let second_id = offer(&world, &orders, &seller, &buyer, "second-same").await;
            report_transfer(&world, &mut buyer, &seller, "second-same", &account, sent).await;
            settle(&world, &orders, &arbitrum, &creator).await;
            assert_eq!(
                seen(&world, &creator, second_id).await,
                nothing(),
                "{outcome}"
            );
            if outcome == "paid_manually" {
                assert_eq!(receipted(&mut buyer).await, ["disconnected-order"]);
            } else {
                assert!(receipted(&mut buyer).await.is_empty(), "{outcome}");
            }
            world.database.cleanup().await;
        });
    }
}

#[test]
fn bitkit_credit_of_resolved_transfer_on_another_order_goes_to_seller_for_decision() {
    for outcome in ["paid_manually", "refunded"] {
        run(async move |world| {
            let _event_guard = lock_event_capture().await;
            let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
            let rail = BitkitRail::new(&world, &arbitrum);
            let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
            let creator = seller.creator.clone();
            let account = Account::new(1);

            let order_a = offer(&world, &orders, &seller, &buyer, "resolved-a").await;
            end_payment_of(&world, order_a).await;
            let sent = transfer(
                &arbitrum,
                &mut buyer,
                "resolved-a",
                &account,
                PRICE,
                now() + MINUTE,
            )
            .await;
            report_transfer(&world, &mut buyer, &seller, "resolved-a", &account, sent).await;
            settle(&world, &orders, &arbitrum, &creator).await;
            assert_eq!(
                seen(&world, &creator, order_a).await,
                for_the_seller("expired", PRICE, Some("late")),
                "{outcome}"
            );

            let (status, answer) = resolve_with(&world, &creator, order_a, outcome).await;
            assert_eq!(status, StatusCode::OK, "{outcome}: {answer}");

            // Buyer submits the resolved transfer for Order B and the seller's own Bitkit credits B.
            let order_b = offer(&world, &orders, &seller, &buyer, "other-b").await;
            report_transfer(&world, &mut buyer, &seller, "other-b", &account, sent).await;
            credit_in(&mut bitkit, "other-b").await;
            for _ in 0..2 {
                settle(&world, &orders, &arbitrum, &creator).await;
                assert_eq!(
                    seen(&world, &creator, order_b).await,
                    unclear(),
                    "{outcome}"
                );
                assert_eq!(
                    paid_from(&world, &creator, order_b).await,
                    None,
                    "{outcome}"
                );
                assert_eq!(
                    cancel(&world, &creator, order_b).await,
                    StatusCode::CONFLICT,
                    "{outcome}"
                );
                assert_eq!(owed(&world, order_b).await, None, "{outcome}");
                assert_eq!(proof_of(&world, order_b).await, (false, false), "{outcome}");
                assert_eq!(
                    seen(&world, &creator, order_a).await,
                    for_the_seller("expired", PRICE, Some("late")),
                    "{outcome}"
                );
            }

            // Crediting the resolved order itself in Bitkit still marks that order paid.
            if outcome == "paid_manually" {
                let own_id = offer(&world, &orders, &seller, &buyer, "own-a").await;
                end_payment_of(&world, own_id).await;
                let own_tx = transfer(
                    &arbitrum,
                    &mut buyer,
                    "own-a",
                    &account,
                    PRICE,
                    now() + MINUTE,
                )
                .await;
                report_transfer(&world, &mut buyer, &seller, "own-a", &account, own_tx).await;
                settle(&world, &orders, &arbitrum, &creator).await;
                let (status, answer) =
                    resolve_with(&world, &creator, own_id, "paid_manually").await;
                assert_eq!(status, StatusCode::OK, "{answer}");
                credit_in(&mut bitkit, "own-a").await;
                settle(&world, &orders, &arbitrum, &creator).await;
                assert_eq!(seen(&world, &creator, own_id).await, paid(PRICE, false));
            }
            world.database.cleanup().await;
        });
    }
}

#[test]
fn resolving_waiting_order_consumes_transfer_found_first_on_late_order() {
    for outcome in ["paid_manually", "refunded"] {
        run(async move |world| {
            let (first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
            let mut second = world.seller("second", 1).await;
            world.connect(&mut second).await;
            buyer.allow(&second).await;
            let account = Account::new(1);

            // Transfer is found first on a late order (`found_first = true, pays = false`).
            let late_id = offer(&world, &orders, &first, &buyer, "late-first").await;
            end_payment_of(&world, late_id).await;
            let sent = transfer(
                &arbitrum,
                &mut buyer,
                "late-first",
                &account,
                PRICE,
                now() + MINUTE,
            )
            .await;
            report_transfer(&world, &mut buyer, &first, "late-first", &account, sent).await;
            settle(&world, &orders, &arbitrum, &first.creator).await;
            assert_eq!(proof_of(&world, late_id).await, (false, false), "{outcome}");

            // Same transfer is reported on an active on-time order A (`found_first = false, waits = true`).
            let waiting_id = offer(&world, &orders, &first, &buyer, "waiting-a").await;
            report_transfer(&world, &mut buyer, &first, "waiting-a", &account, sent).await;
            world.setups.feeds.read(&first.creator).await.unwrap();
            look(&world, &arbitrum).await;
            assert_eq!(
                proof_of(&world, waiting_id).await,
                (true, false),
                "{outcome}"
            );
            assert_eq!(
                seen(&world, &first.creator, waiting_id).await,
                detected(),
                "{outcome}"
            );

            // Resolving waiting order A records the transfer for A and blocks replay on other orders.
            let (status, answer) = resolve_with(&world, &first.creator, waiting_id, outcome).await;
            assert_eq!(status, StatusCode::OK, "{outcome}: {answer}");
            let taken_owner: Option<Uuid> = sqlx::query_scalar(
                "SELECT outbox.marketplace_preparation_id
                 FROM usdt_transfers_taken taken
                 JOIN outbox ON outbox.id = taken.outbox_id",
            )
            .fetch_one(world.database.pool())
            .await
            .unwrap();
            assert_eq!(taken_owner, Some(waiting_id), "{outcome}");

            let other_id = offer(&world, &orders, &second, &buyer, "replay-b").await;
            report_transfer(&world, &mut buyer, &second, "replay-b", &account, sent).await;
            settle(&world, &orders, &arbitrum, &second.creator).await;
            assert_eq!(
                seen(&world, &second.creator, other_id).await,
                nothing(),
                "{outcome}"
            );

            settle(&world, &orders, &arbitrum, &first.creator).await;
            if outcome == "paid_manually" {
                assert_eq!(
                    seen(&world, &first.creator, waiting_id).await,
                    paid(PRICE, false),
                    "{outcome}"
                );
                assert_eq!(receipted(&mut buyer).await, ["waiting-a"]);
            } else {
                assert_eq!(
                    proof_of(&world, waiting_id).await,
                    (false, false),
                    "{outcome}"
                );
                assert!(receipted(&mut buyer).await.is_empty(), "{outcome}");
            }
            world.database.cleanup().await;
        });
    }
}

#[test]
fn resolving_same_seller_order_steps_back_during_credit_and_runs_alongside_prepare() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = seller.creator.clone();
        let account = Account::new(1);

        // Order A receives a late transfer (`found_first = true, pays = false`), then Order B of
        // the same seller starts crediting the same transfer while Order A is resolved.
        let order_a = offer(&world, &orders, &seller, &buyer, "late-same-a").await;
        end_payment_of(&world, order_a).await;
        let sent = transfer(
            &arbitrum,
            &mut buyer,
            "late-same-a",
            &account,
            PRICE,
            now() + MINUTE,
        )
        .await;
        report_transfer(&world, &mut buyer, &seller, "late-same-a", &account, sent).await;
        settle(&world, &orders, &arbitrum, &creator).await;

        let order_b = offer(&world, &orders, &seller, &buyer, "active-same-b").await;
        report_transfer(&world, &mut buyer, &seller, "active-same-b", &account, sent).await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;
        assert_eq!(proof_of(&world, order_b).await, (true, false));

        let resolve_in_flight = async {
            let (status, answer) = resolve_with(&world, &creator, order_a, "refunded").await;
            assert_eq!(status, StatusCode::OK, "{answer}");
            assert_eq!(taken(&world).await, 0);
        };
        during_a_credit(&world, &orders, &creator, resolve_in_flight).await;
        assert_eq!(seen(&world, &creator, order_b).await, paid(PRICE, false));
        assert_eq!(receipted(&mut buyer).await, ["active-same-b"]);

        // Concurrent resolve (inserting into `usdt_transfers_taken`) and prepare/activate for the
        // same seller follow a single lock order with no deadlock.
        for (idx, outcome) in ["paid_manually", "refunded"].into_iter().enumerate() {
            let late_ref = format!("concurrent-late-{idx}");
            let prep_ref = format!("concurrent-prep-{idx}");
            let late_id = offer(&world, &orders, &seller, &buyer, &late_ref).await;
            end_payment_of(&world, late_id).await;
            let late_tx = transfer(
                &arbitrum,
                &mut buyer,
                &late_ref,
                &account,
                PRICE,
                now() + MINUTE,
            )
            .await;
            report_transfer(&world, &mut buyer, &seller, &late_ref, &account, late_tx).await;
            settle(&world, &orders, &arbitrum, &creator).await;

            let ((status, answer), prepared_id) = tokio::join!(
                resolve_with(&world, &creator, late_id, outcome),
                usdt_order(&world, &creator, &buyer, &prep_ref),
            );
            assert_eq!(status, StatusCode::OK, "{outcome}: {answer}");
            assert_ne!(prepared_id, late_id);
        }
        assert_eq!(taken(&world).await, 2);
        world.database.cleanup().await;
    });
}

#[test]
fn repeated_resolve_is_idempotent_rejects_conflict_and_preserves_statuses() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = seller.creator.clone();
        let account = Account::new(1);

        let order_a = offer(&world, &orders, &seller, &buyer, "repeat-a").await;
        end_payment_of(&world, order_a).await;
        let sent = transfer(
            &arbitrum,
            &mut buyer,
            "repeat-a",
            &account,
            PRICE,
            now() + MINUTE,
        )
        .await;
        report_transfer(&world, &mut buyer, &seller, "repeat-a", &account, sent).await;
        settle(&world, &orders, &arbitrum, &creator).await;

        let (first_status, first_body) = resolve_with(&world, &creator, order_a, "refunded").await;
        assert_eq!(first_status, StatusCode::OK, "{first_body}");
        assert_eq!(taken(&world).await, 1);

        let (second_status, second_body) =
            resolve_with(&world, &creator, order_a, "refunded").await;
        assert_eq!(second_status, StatusCode::OK, "{second_body}");
        assert_eq!(second_body, first_body);
        let replayed = shop(&world)
            .resolve(&creator, order_a, MarketplaceResolutionOutcome::Refunded)
            .await
            .unwrap()
            .unwrap();
        assert!(replayed.replayed());

        let (conflict_status, _) = resolve_with(&world, &creator, order_a, "paid_manually").await;
        assert_eq!(conflict_status, StatusCode::CONFLICT);
        assert_eq!(taken(&world).await, 1);

        let order_b = offer(&world, &orders, &seller, &buyer, "repeat-b").await;
        report_transfer(&world, &mut buyer, &seller, "repeat-b", &account, sent).await;
        for _ in 0..2 {
            look(&world, &arbitrum).await;
            settle(&world, &orders, &arbitrum, &creator).await;
            assert_eq!(
                seen(&world, &creator, order_a).await,
                for_the_seller("expired", PRICE, Some("late"))
            );
            assert_eq!(seen(&world, &creator, order_b).await, nothing());
        }
        assert_eq!(taken(&world).await, 1);
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

#[test]
fn refunded_order_stays_unpayable_even_when_transfer_is_not_taken() {
    run(async |world| {
        let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let creator = seller.creator.clone();
        let account = Account::new(1);

        // Case 1: Order A has an on-time verified transfer (`pays = true`), and another order of
        // the same seller on the same transfer already has `credited_elsewhere = true`, so
        // `resolve(refunded)` steps back without writing `usdt_transfers_taken`. Order A clears
        // `pays` and stays unpayable across subsequent chain rechecks and settlement passes.
        let order_a = offer(&world, &orders, &seller, &buyer, "refund-refused-a").await;
        let sent = transfer(
            &arbitrum,
            &mut buyer,
            "refund-refused-a",
            &account,
            PRICE,
            now(),
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "refund-refused-a",
            &account,
            sent,
        )
        .await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;
        assert_eq!(proof_of(&world, order_a).await, (true, false));

        let order_b = offer(&world, &orders, &seller, &buyer, "refund-refused-b").await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "refund-refused-b",
            &account,
            sent,
        )
        .await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;
        sqlx::query(
            "UPDATE usdt_proofs
             SET pays = FALSE, credited_elsewhere = TRUE, next_check_at = NULL
             FROM outbox
             WHERE outbox.id = usdt_proofs.outbox_id
               AND outbox.marketplace_preparation_id = $1",
        )
        .bind(order_b)
        .execute(world.database.pool())
        .await
        .unwrap();

        let (status, answer) = resolve_with(&world, &creator, order_a, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(taken(&world).await, 0);
        assert_eq!(proof_of(&world, order_a).await, (false, false));

        // Rechecking the transfer on chain keeps `pays = false` and issues no receipt.
        look(&world, &arbitrum).await;
        assert_eq!(proof_of(&world, order_a).await, (false, false));
        settle(&world, &orders, &arbitrum, &creator).await;
        assert_eq!(proof_of(&world, order_a).await, (false, false));
        assert!(!seen(&world, &creator, order_a).await.paid);
        assert!(receipted(&mut buyer).await.is_empty());

        // Case 2: Order resolved `refunded` before the first chain check completes (while
        // `proof.transfer` is still `None`) stays unpayable once the chain confirms the transfer.
        let early_id = offer(&world, &orders, &seller, &buyer, "refund-early").await;
        let early_tx = transfer(
            &arbitrum,
            &mut buyer,
            "refund-early",
            &account,
            PRICE,
            now(),
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "refund-early",
            &account,
            early_tx,
        )
        .await;
        world.setups.feeds.read(&creator).await.unwrap();
        let (status, answer) = resolve_with(&world, &creator, early_id, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(taken(&world).await, 0);

        look(&world, &arbitrum).await;
        assert_eq!(proof_of(&world, early_id).await, (false, false));
        settle(&world, &orders, &arbitrum, &creator).await;
        assert_eq!(proof_of(&world, early_id).await, (false, false));
        assert!(!seen(&world, &creator, early_id).await.paid);
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

#[test]
fn bitcoin_paid_dual_asset_order_hides_taken_usdt_transfer() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
        let creator = seller.creator.clone();
        let account = Account::new(1);

        // Transfer 1: recorded for another resolved order of the same seller.
        let resolved_a = offer(&world, &orders, &seller, &buyer, "btc-hide-resolved-a").await;
        end_payment_of(&world, resolved_a).await;
        let resolved_tx = transfer(
            &arbitrum,
            &mut buyer,
            "btc-hide-resolved-a",
            &account,
            PRICE,
            now() + MINUTE,
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "btc-hide-resolved-a",
            &account,
            resolved_tx,
        )
        .await;
        settle(&world, &orders, &arbitrum, &creator).await;
        let (status, answer) = resolve_with(&world, &creator, resolved_a, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");

        // Transfer 2: recorded for another app of the same seller (`taken.outbox_id IS NULL`).
        request_without_order(&orders, &seller, &buyer, "btc-hide-other-app").await;
        let other_app_tx = transfer(
            &arbitrum,
            &mut buyer,
            "btc-hide-other-app",
            &account,
            PRICE,
            now(),
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "btc-hide-other-app",
            &account,
            other_app_tx,
        )
        .await;
        credit_in(&mut bitkit, "btc-hide-other-app").await;
        world.setups.feeds.read(&creator).await.unwrap();

        for (tx_index, (reference, taken_tx)) in [
            ("btc-dual-resolved", resolved_tx),
            ("btc-dual-other-app", other_app_tx),
        ]
        .into_iter()
        .enumerate()
        {
            let order_id = offer(&world, &orders, &seller, &buyer, reference).await;
            report_transfer(&world, &mut buyer, &seller, reference, &account, taken_tx).await;
            world.setups.feeds.read(&creator).await.unwrap();
            look(&world, &arbitrum).await;

            // The dual-rail order is paid in Bitcoin and has a receipt recorded.
            Payment(u8::try_from(tx_index + 1).unwrap(), &[(reference, AMOUNT)])
                .seen(&world, Some(1), now())
                .await;
            sqlx::query(
                "UPDATE outbox SET receipted_at = NOW()
                 WHERE marketplace_preparation_id = $1",
            )
            .bind(order_id)
            .execute(world.database.pool())
            .await
            .unwrap();

            let (status, answer) = ask(&world, &creator, order_id, "status").await;
            assert_eq!(status, StatusCode::OK, "{reference}: {answer}");
            assert_eq!(answer["paid_asset"], "BTC", "{reference}: {answer}");
            assert!(
                answer["usdt_arbitrum"].is_null(),
                "{reference}: expected hidden usdt_arbitrum, got {answer}"
            );
        }

        // Without a timely Bitcoin outpoint, a transfer taken by another app (`outbox_id IS NULL`)
        // still stays hidden even if `receipted_at` is set.
        let other_app_order = offer(&world, &orders, &seller, &buyer, "receipt-other-app").await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "receipt-other-app",
            &account,
            other_app_tx,
        )
        .await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;
        sqlx::query(
            "UPDATE outbox SET receipted_at = NOW()
             WHERE marketplace_preparation_id = $1",
        )
        .bind(other_app_order)
        .execute(world.database.pool())
        .await
        .unwrap();
        assert_eq!(seen(&world, &creator, other_app_order).await, nothing());
        world.database.cleanup().await;
    });
}

type CapturedEvents = Vec<Vec<(String, String)>>;

#[derive(Clone, Default)]
struct EventCapture(Arc<Mutex<CapturedEvents>>);

impl<S> Layer<S> for EventCapture
where
    S: Subscriber,
{
    fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
        if *event.metadata().level() > tracing::Level::WARN {
            return;
        }
        let mut fields = Vec::new();
        event.record(&mut FieldVisitor(&mut fields));
        if fields.iter().any(|(key, _)| key == "event") {
            self.0.lock().unwrap().push(fields);
        }
    }
}

struct FieldVisitor<'a>(&'a mut Vec<(String, String)>);

impl tracing::field::Visit for FieldVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push((field.name().to_owned(), format!("{value:?}")));
    }
}

impl EventCapture {
    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }

    fn events_named(&self, name: &str) -> Vec<Vec<(String, String)>> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|fields| {
                fields
                    .iter()
                    .any(|(key, value)| key == "event" && value.trim_matches('"') == name)
            })
            .cloned()
            .collect()
    }
}

fn event_capture() -> &'static EventCapture {
    static CAPTURE: OnceLock<EventCapture> = OnceLock::new();
    CAPTURE.get_or_init(|| {
        let capture = EventCapture::default();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        let _ = tracing::subscriber::set_global_default(subscriber);
        capture
    })
}

async fn lock_event_capture() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

fn assert_safe_event_fields(event: &[(String, String)]) {
    let mut names: Vec<&str> = event.iter().map(|(key, _)| key.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["event", "message"], "{event:?}");
}

#[test]
fn refunded_order_never_starts_or_records_credit_while_paid_manually_still_does() {
    run(async |world| {
        let _event_guard = lock_event_capture().await;
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let server_app = seller.app();
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
        let creator = seller.creator.clone();
        let account = Account::new(1);
        let requests = SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));

        // 1. A refunded order that still has `pays = TRUE` with a final transfer (no chain recheck
        // left to run) never starts a credit and clears `pays`.
        let legacy_id = offer(&world, &orders, &seller, &buyer, "legacy-refunded").await;
        let legacy_tx = transfer(
            &arbitrum,
            &mut buyer,
            "legacy-refunded",
            &account,
            PRICE,
            now(),
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "legacy-refunded",
            &account,
            legacy_tx,
        )
        .await;
        world.setups.feeds.read(&creator).await.unwrap();
        arbitrum.finalize();
        look(&world, &arbitrum).await;
        assert_eq!(proof_of(&world, legacy_id).await, (true, false));

        let (status, answer) = resolve_with(&world, &creator, legacy_id, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        sqlx::query(
            "UPDATE usdt_proofs SET pays = TRUE
             FROM outbox
             WHERE outbox.id = usdt_proofs.outbox_id
               AND outbox.marketplace_preparation_id = $1",
        )
        .bind(legacy_id)
        .execute(world.database.pool())
        .await
        .unwrap();
        let legacy_outbox: Uuid =
            sqlx::query_scalar("SELECT id FROM outbox WHERE marketplace_preparation_id = $1")
                .bind(legacy_id)
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        let owed_legacy = requests
            .owed(&creator)
            .await
            .unwrap()
            .into_iter()
            .find(|req| req.id == legacy_outbox)
            .expect("owed request before start_credit");
        assert!(!requests.start_credit(&owed_legacy).await.unwrap());
        assert_eq!(proof_of(&world, legacy_id).await, (false, false));
        assert!(
            requests
                .owed(&creator)
                .await
                .unwrap()
                .into_iter()
                .all(|req| req.id != legacy_outbox)
        );

        // 2. An in-flight credit (`crediting = TRUE`) whose order is resolved as `refunded` stays
        // unpaid when Bitkit finishes the credit, records `receipted_at`, clears `crediting` and
        // `owed`, and warns once without repeat-poll log spam.
        let inflight_id = offer(&world, &orders, &seller, &buyer, "inflight-refunded").await;
        let inflight_tx = transfer(
            &arbitrum,
            &mut buyer,
            "inflight-refunded",
            &account,
            PRICE,
            now(),
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "inflight-refunded",
            &account,
            inflight_tx,
        )
        .await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;
        let inflight_owed = start_credit(&world, &creator, inflight_id).await;
        let (status, answer) = resolve_with(&world, &creator, inflight_id, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        credit_in(&mut bitkit, "inflight-refunded").await;

        let capture = event_capture();
        capture.clear();
        for _ in 0..2 {
            settle(&world, &orders, &arbitrum, &creator).await;
            requests
                .settle_credits(&creator, &[(inflight_owed.request_hash, true)])
                .await
                .unwrap();
        }

        assert!(!seen(&world, &creator, inflight_id).await.paid);
        assert_eq!(proof_of(&world, inflight_id).await, (false, false));
        let (crediting, receipted_at): (bool, Option<OffsetDateTime>) = sqlx::query_as(
            "SELECT proof.crediting, outbox.receipted_at
             FROM usdt_proofs proof
             JOIN outbox ON outbox.id = proof.outbox_id
             WHERE outbox.marketplace_preparation_id = $1",
        )
        .bind(inflight_id)
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert!(!crediting);
        assert!(receipted_at.is_some());
        assert_eq!(owed(&world, inflight_id).await, None);
        let events = capture.events_named("usdt_credit_refused_refunded_order");
        assert_eq!(events.len(), 1, "{events:?}");
        assert_safe_event_fields(&events[0]);

        // 3. Crediting an already-refunded late order directly in Bitkit keeps it unpaid, records
        // `receipted_at`, and does not spin or re-warn across repeated `settle_credits` calls.
        let direct_id = offer(&world, &orders, &seller, &buyer, "direct-refunded").await;
        end_payment_of(&world, direct_id).await;
        let direct_tx = transfer(
            &arbitrum,
            &mut buyer,
            "direct-refunded",
            &account,
            PRICE,
            now() + MINUTE,
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "direct-refunded",
            &account,
            direct_tx,
        )
        .await;
        settle(&world, &orders, &arbitrum, &creator).await;
        let (status, answer) = resolve_with(&world, &creator, direct_id, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        credit_in(&mut bitkit, "direct-refunded").await;
        let direct_hash: Vec<u8> = sqlx::query_scalar(
            "SELECT request_hash FROM outbox WHERE marketplace_preparation_id = $1",
        )
        .bind(direct_id)
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        let direct_hash: [u8; 32] = direct_hash.try_into().unwrap();

        capture.clear();
        for _ in 0..2 {
            settle(&world, &orders, &arbitrum, &creator).await;
            requests
                .settle_credits(&creator, &[(direct_hash, true)])
                .await
                .unwrap();
        }

        assert!(!seen(&world, &creator, direct_id).await.paid);
        assert_eq!(proof_of(&world, direct_id).await, (false, false));
        let direct_receipted: Option<OffsetDateTime> = sqlx::query_scalar(
            "SELECT receipted_at FROM outbox WHERE marketplace_preparation_id = $1",
        )
        .bind(direct_id)
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert!(direct_receipted.is_some());
        assert_eq!(owed(&world, direct_id).await, None);
        let events = capture.events_named("usdt_credit_refused_refunded_order");
        assert_eq!(events.len(), 1, "{events:?}");
        assert_safe_event_fields(&events[0]);

        // 4. Resolving a canceled order that already owns its `usdt_transfers_taken` row does not
        // emit `resolved_usdt_transfer_already_taken`, whereas resolving an order whose transfer
        // belongs to another entry (`outbox_id IS NULL`) emits it once.
        let canceled_own = offer(&world, &orders, &seller, &buyer, "canceled-own").await;
        let own_tx = transfer(
            &arbitrum,
            &mut buyer,
            "canceled-own",
            &account,
            PRICE,
            now(),
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "canceled-own",
            &account,
            own_tx,
        )
        .await;
        credit_in(&mut bitkit, "canceled-own").await;
        assert_eq!(cancel(&world, &creator, canceled_own).await, StatusCode::OK);
        settle(&world, &orders, &arbitrum, &creator).await;

        capture.clear();
        let (status, answer) = resolve_with(&world, &creator, canceled_own, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert!(
            capture
                .events_named("resolved_usdt_transfer_already_taken")
                .is_empty()
        );

        request_without_order(&orders, &seller, &buyer, "elsewhere-other").await;
        let other_tx = transfer(
            &arbitrum,
            &mut buyer,
            "elsewhere-other",
            &account,
            PRICE,
            now(),
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "elsewhere-other",
            &account,
            other_tx,
        )
        .await;
        credit_in(&mut bitkit, "elsewhere-other").await;
        world.setups.feeds.read(&creator).await.unwrap();

        let other_taken = offer(&world, &orders, &seller, &buyer, "other-taken").await;
        end_payment_of(&world, other_taken).await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "other-taken",
            &account,
            other_tx,
        )
        .await;
        settle(&world, &orders, &arbitrum, &creator).await;

        capture.clear();
        let (status, answer) = resolve_with(&world, &creator, other_taken, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        let taken_events = capture.events_named("resolved_usdt_transfer_already_taken");
        assert_eq!(taken_events.len(), 1, "{taken_events:?}");
        assert_safe_event_fields(&taken_events[0]);

        // 5. Contrast: a disconnected order resolved as `paid_manually` still receives its own
        // receipt when the seller reconnects.
        let manual_id = offer(&world, &orders, &seller, &buyer, "manual-reconnect").await;
        let manual_tx = transfer(
            &arbitrum,
            &mut buyer,
            "manual-reconnect",
            &account,
            PRICE,
            now(),
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "manual-reconnect",
            &account,
            manual_tx,
        )
        .await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;
        seller.remove(server_app).await;
        world.setups.feeds.follow(&creator).await;
        let (status, answer) = resolve_with(&world, &creator, manual_id, "paid_manually").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        world.connect_again(&mut seller).await;
        settle(&world, &orders, &arbitrum, &creator).await;
        assert_eq!(seen(&world, &creator, manual_id).await, paid(PRICE, false));
        assert!(
            receipted(&mut buyer)
                .await
                .iter()
                .any(|reference| reference == "manual-reconnect")
        );
        world.database.cleanup().await;
    });
}

#[test]
fn replaced_bitcoin_payment_surfaces_receipted_taken_usdt_transfer() {
    run(async |world| {
        let _event_guard = lock_event_capture().await;
        let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let rail = BitkitRail::new(&world, &arbitrum);
        let mut bitkit = world.sellers_bitkit_on(&mut seller, rail).await;
        let creator = seller.creator.clone();
        let account = Account::new(1);

        let order_a = offer(&world, &orders, &seller, &buyer, "btc-repl-a").await;
        end_payment_of(&world, order_a).await;
        let sent = transfer(
            &arbitrum,
            &mut buyer,
            "btc-repl-a",
            &account,
            PRICE,
            now() + MINUTE,
        )
        .await;
        report_transfer(&world, &mut buyer, &seller, "btc-repl-a", &account, sent).await;
        settle(&world, &orders, &arbitrum, &creator).await;
        let (status, answer) = resolve_with(&world, &creator, order_a, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");

        // Order B is a dual-rail order whose USDT proof names Order A's resolved transfer and
        // whose seller Bitkit issues a receipt for it.
        let order_b = offer(&world, &orders, &seller, &buyer, "btc-repl-b").await;
        report_transfer(&world, &mut buyer, &seller, "btc-repl-b", &account, sent).await;
        credit_in(&mut bitkit, "btc-repl-b").await;

        let capture = event_capture();
        capture.clear();
        for _ in 0..2 {
            settle(&world, &orders, &arbitrum, &creator).await;
        }
        let events = capture.events_named("usdt_credit_refused_resolved_transfer");
        assert_eq!(events.len(), 1, "{events:?}");
        assert_safe_event_fields(&events[0]);
        assert_eq!(seen(&world, &creator, order_b).await, unclear());
        assert_eq!(paid_from(&world, &creator, order_b).await, None);
        assert_eq!(
            cancel(&world, &creator, order_b).await,
            StatusCode::CONFLICT
        );

        // While an active timely Bitcoin payment covers Order B, the taken USDT transfer stays
        // hidden.
        let payment = Payment(1, &[("btc-repl-b", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        let (status, answer) = ask(&world, &creator, order_b, "status").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["paid_asset"], "BTC", "{answer}");
        assert!(answer["usdt_arbitrum"].is_null(), "{answer}");

        // Once the Bitcoin payment is replaced (`present = FALSE`), the receipted order surfaces
        // the taken USDT transfer without `payment_address` and still rejects cancellation.
        payment.seen(&world, None, now()).await;
        let (status, answer) = ask(&world, &creator, order_b, "status").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert!(answer["paid_asset"].is_null(), "{answer}");
        assert_eq!(seen(&world, &creator, order_b).await, unclear());
        assert_eq!(paid_from(&world, &creator, order_b).await, None);
        assert_eq!(
            cancel(&world, &creator, order_b).await,
            StatusCode::CONFLICT
        );
        world.database.cleanup().await;
    });
}

#[test]
fn early_refund_credited_later_blocks_other_seller_sharing_address() {
    run(async |world| {
        let _event_guard = lock_event_capture().await;
        let (mut first, mut buyer, orders, arbitrum) = usdt_market(&world).await;
        let first_server_app = first.app();
        let mut first_bitkit = world
            .sellers_bitkit_on(&mut first, BitkitRail::new(&world, &arbitrum))
            .await;
        let mut second = world.seller("second", 1).await;
        world.connect(&mut second).await;
        buyer.allow(&second).await;
        let mut second_bitkit = world
            .sellers_bitkit_on(&mut second, BitkitRail::new(&world, &arbitrum))
            .await;
        let account = Account::new(1);

        // Seller 1's order A receives a buyer proof and is resolved `refunded` before chain
        // verification runs, so `usdt_transfers_taken` has no row yet.
        let order_a = offer(&world, &orders, &first, &buyer, "early-refund-a").await;
        let sent = transfer(
            &arbitrum,
            &mut buyer,
            "early-refund-a",
            &account,
            PRICE,
            now(),
        )
        .await;
        report_transfer(&world, &mut buyer, &first, "early-refund-a", &account, sent).await;
        world.setups.feeds.read(&first.creator).await.unwrap();
        let (status, answer) = resolve_with(&world, &first.creator, order_a, "refunded").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(taken(&world).await, 0);

        // Later the transfer is verified on chain and Seller 1's app credits order A. Order A
        // stays unpaid, records `receipted_at`, and records `(transfer, Seller 1, A)` in
        // `usdt_transfers_taken`.
        look(&world, &arbitrum).await;
        credit_in(&mut first_bitkit, "early-refund-a").await;
        settle(&world, &orders, &arbitrum, &first.creator).await;
        assert!(!seen(&world, &first.creator, order_a).await.paid);
        assert_eq!(proof_of(&world, order_a).await, (false, false));
        let receipted_a: Option<OffsetDateTime> = sqlx::query_scalar(
            "SELECT receipted_at FROM outbox WHERE marketplace_preparation_id = $1",
        )
        .bind(order_a)
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert!(receipted_a.is_some());

        // Seller 2 sharing the same address receives a proof for the same transfer and credits B2
        // in their app: B2 must remain unpaid and show no USDT transfer.
        let order_b2 = offer(&world, &orders, &second, &buyer, "other-seller-b2").await;
        report_transfer(
            &world,
            &mut buyer,
            &second,
            "other-seller-b2",
            &account,
            sent,
        )
        .await;
        credit_in(&mut second_bitkit, "other-seller-b2").await;
        settle(&world, &orders, &arbitrum, &second.creator).await;
        assert_eq!(seen(&world, &second.creator, order_b2).await, nothing());
        assert_eq!(proof_of(&world, order_b2).await, (false, false));

        let taken_owner: Option<Uuid> = sqlx::query_scalar(
            "SELECT outbox.marketplace_preparation_id
             FROM usdt_transfers_taken taken
             JOIN outbox ON outbox.id = taken.outbox_id",
        )
        .fetch_optional(world.database.pool())
        .await
        .unwrap()
        .flatten();
        assert_eq!(taken_owner, Some(order_a));

        // A `paid_manually` order's receipt after a reconnect is unchanged.
        let manual_id = offer(&world, &orders, &first, &buyer, "manual-after-refund").await;
        let manual_tx = transfer(
            &arbitrum,
            &mut buyer,
            "manual-after-refund",
            &account,
            PRICE,
            now(),
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &first,
            "manual-after-refund",
            &account,
            manual_tx,
        )
        .await;
        world.setups.feeds.read(&first.creator).await.unwrap();
        look(&world, &arbitrum).await;
        first.remove(first_server_app).await;
        world.setups.feeds.follow(&first.creator).await;
        let (status, answer) =
            resolve_with(&world, &first.creator, manual_id, "paid_manually").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        world.connect_again(&mut first).await;
        settle(&world, &orders, &arbitrum, &first.creator).await;
        assert_eq!(
            seen(&world, &first.creator, manual_id).await,
            paid(PRICE, false)
        );
        assert_eq!(proof_of(&world, manual_id).await, (true, true));
        assert!(
            receipted(&mut buyer)
                .await
                .iter()
                .any(|reference| reference == "manual-after-refund")
        );

        // Canceled + refunded orders settle at most once and stop being selected on subsequent
        // `settle_credits` reads, both when `usdt_transfers_taken` starts empty and when it
        // already has a `NULL outbox_id` row (whose `NULL` owner stays intact).
        let requests = SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));
        for (reference, preload_null_owner) in [
            ("canceled-refund-no-row", false),
            ("canceled-refund-null-row", true),
        ] {
            let order_id = offer(&world, &orders, &first, &buyer, reference).await;
            let tx = transfer(&arbitrum, &mut buyer, reference, &account, PRICE, now()).await;
            report_transfer(&world, &mut buyer, &first, reference, &account, tx).await;
            world.setups.feeds.read(&first.creator).await.unwrap();
            if preload_null_owner {
                sqlx::query(
                    "INSERT INTO usdt_transfers_taken (transfer_lookup_hash, creator_id, outbox_id)
                     SELECT proof.transfer_lookup_hash, outbox.creator_id, NULL
                     FROM usdt_proofs proof
                     JOIN outbox ON outbox.id = proof.outbox_id
                     WHERE outbox.marketplace_preparation_id = $1",
                )
                .bind(order_id)
                .execute(world.database.pool())
                .await
                .unwrap();
            }
            assert_eq!(
                cancel(&world, &first.creator, order_id).await,
                StatusCode::OK,
                "{reference}"
            );
            let (status, answer) = resolve_with(&world, &first.creator, order_id, "refunded").await;
            assert_eq!(status, StatusCode::OK, "{reference}: {answer}");

            let (outbox_id, req_hash, transfer_hash): (Uuid, Vec<u8>, Vec<u8>) = sqlx::query_as(
                "SELECT outbox.id, outbox.request_hash, proof.transfer_lookup_hash
                 FROM outbox
                 JOIN usdt_proofs proof ON proof.outbox_id = outbox.id
                 WHERE outbox.marketplace_preparation_id = $1",
            )
            .bind(order_id)
            .fetch_one(world.database.pool())
            .await
            .unwrap();
            let req_hash: [u8; 32] = req_hash.try_into().unwrap();

            requests
                .settle_credits(&first.creator, &[(req_hash, true)])
                .await
                .unwrap();

            let receipted_at: Option<OffsetDateTime> =
                sqlx::query_scalar("SELECT receipted_at FROM outbox WHERE id = $1")
                    .bind(outbox_id)
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
            assert!(receipted_at.is_some(), "{reference}");
            assert_eq!(
                proof_of(&world, order_id).await,
                (false, false),
                "{reference}"
            );

            let stored_owner: Option<Uuid> = sqlx::query_scalar(
                "SELECT outbox_id FROM usdt_transfers_taken WHERE transfer_lookup_hash = $1",
            )
            .bind(&transfer_hash)
            .fetch_one(world.database.pool())
            .await
            .unwrap();
            if preload_null_owner {
                assert_eq!(stored_owner, None, "{reference}");
            } else {
                assert_eq!(stored_owner, Some(outbox_id), "{reference}");
            }

            // Hold the settlement row lock so a repeat `settle_credits` call blocks if it selects
            // this order again.
            let mut held = world.database.pool().begin().await.unwrap();
            sqlx::query(
                "SELECT 1 FROM marketplace_settlements WHERE preparation_id = $1 FOR UPDATE",
            )
            .bind(order_id)
            .execute(&mut *held)
            .await
            .unwrap();
            tokio::time::timeout(
                Duration::from_secs(2),
                requests.settle_credits(&first.creator, &[(req_hash, true)]),
            )
            .await
            .expect("repeat settle_credits must skip canceled refunded order")
            .unwrap();
            held.rollback().await.unwrap();
        }
        world.database.cleanup().await;
    });
}

#[test]
fn resolving_order_takes_transfer_even_after_same_seller_passing_refusal() {
    for outcome in ["refunded", "paid_manually"] {
        run(async move |world| {
            let (seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
            let creator = seller.creator.clone();
            let account = Account::new(1);

            // An unreadable record causes a passing refusal when Paykit tries to credit order B.
            offer(&world, &orders, &seller, &buyer, "damaged").await;
            let damaged = damage_record(&world, &creator).await;

            let order_b = offer(&world, &orders, &seller, &buyer, "refused-b").await;
            let order_a = offer(&world, &orders, &seller, &buyer, "resolved-a").await;
            let sent = transfer(&arbitrum, &mut buyer, "resolved-a", &account, PRICE, now()).await;

            // Order B tries to credit the transfer and receives one real passing refusal.
            report_transfer(&world, &mut buyer, &seller, "refused-b", &account, sent).await;
            settle(&world, &orders, &arbitrum, &creator).await;
            let (refusals, pays, crediting, credited): (i32, bool, bool, bool) = sqlx::query_as(
                "SELECT proof.refusals, proof.pays, proof.crediting, proof.credited
                 FROM usdt_proofs proof
                 JOIN outbox ON outbox.id = proof.outbox_id
                 WHERE outbox.marketplace_preparation_id = $1",
            )
            .bind(order_b)
            .fetch_one(world.database.pool())
            .await
            .unwrap();
            assert_eq!(
                (refusals, pays, crediting, credited),
                (1, true, false, false),
                "{outcome}"
            );

            // Waiting order A of the same seller has the same verified transfer and is resolved.
            report_transfer(&world, &mut buyer, &seller, "resolved-a", &account, sent).await;
            world.setups.feeds.read(&creator).await.unwrap();
            look(&world, &arbitrum).await;
            assert_eq!(proof_of(&world, order_a).await, (true, false), "{outcome}");

            let (status, answer) = resolve_with(&world, &creator, order_a, outcome).await;
            assert_eq!(status, StatusCode::OK, "{outcome}: {answer}");

            // Once the passing refusal clears, retrying order B must not credit the resolved transfer.
            repair_record(&world, &creator, damaged.clone()).await;
            pass_pause(&world).await;
            settle(&world, &orders, &arbitrum, &creator).await;

            assert_eq!(
                seen(&world, &creator, order_b).await,
                nothing(),
                "{outcome}"
            );
            assert_eq!(proof_of(&world, order_b).await, (false, false), "{outcome}");
            assert_eq!(taken(&world).await, 1, "{outcome}");
            if outcome == "refunded" {
                assert!(!seen(&world, &creator, order_a).await.paid);
                assert!(receipted(&mut buyer).await.is_empty());

                // A fresh order of the same seller also cannot reuse the refunded transfer.
                let order_c = offer(&world, &orders, &seller, &buyer, "replay-c").await;
                report_transfer(&world, &mut buyer, &seller, "replay-c", &account, sent).await;
                settle(&world, &orders, &arbitrum, &creator).await;
                assert_eq!(seen(&world, &creator, order_c).await, nothing());
                assert!(receipted(&mut buyer).await.is_empty());

                // Also when both same-seller orders exhaust credit refusals so the first shows
                // `unclear()`, resolving the first still takes the transfer and blocks replay.
                damage(&world, &creator, "damaged").await;
                let unclear_a = offer(&world, &orders, &seller, &buyer, "unclear-a").await;
                let unclear_b = offer(&world, &orders, &seller, &buyer, "unclear-b").await;
                let unclear_tx =
                    transfer(&arbitrum, &mut buyer, "unclear-a", &account, PRICE, now()).await;
                for reference in ["unclear-a", "unclear-b"] {
                    report_transfer(&world, &mut buyer, &seller, reference, &account, unclear_tx)
                        .await;
                    settle(&world, &orders, &arbitrum, &creator).await;
                }
                let updated = sqlx::query(
                    "UPDATE usdt_proofs SET refusals = 8
                     FROM outbox
                     WHERE outbox.id = usdt_proofs.outbox_id
                       AND outbox.marketplace_preparation_id = ANY($1)",
                )
                .bind(&[unclear_a, unclear_b][..])
                .execute(world.database.pool())
                .await
                .unwrap();
                assert_eq!(updated.rows_affected(), 2);
                pass_pause(&world).await;
                orders.give(&creator).await.unwrap();
                assert_eq!(seen(&world, &creator, unclear_a).await, unclear());
                assert_eq!(seen(&world, &creator, unclear_b).await, nothing());

                let (status, answer) = resolve_with(&world, &creator, unclear_a, "refunded").await;
                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(taken(&world).await, 2);

                repair_record(&world, &creator, damaged).await;
                let unclear_c = offer(&world, &orders, &seller, &buyer, "unclear-c").await;
                report_transfer(
                    &world,
                    &mut buyer,
                    &seller,
                    "unclear-c",
                    &account,
                    unclear_tx,
                )
                .await;
                settle(&world, &orders, &arbitrum, &creator).await;
                assert_eq!(seen(&world, &creator, unclear_c).await, nothing());
                assert!(receipted(&mut buyer).await.is_empty());
            } else {
                assert_eq!(seen(&world, &creator, order_a).await, paid(PRICE, false));
                assert_eq!(receipted(&mut buyer).await, ["resolved-a"]);
            }
            world.database.cleanup().await;
        });
    }
}

#[test]
fn resolving_order_during_failed_same_seller_credit_blocks_retry() {
    for (failure, outcome) in [
        ("refusal", "refunded"),
        ("outage", "refunded"),
        ("lost_answer", "refunded"),
        ("cancel_crediting", "refunded"),
        ("app_removed_before_resolve", "refunded"),
        ("replaced_crediting", "refunded"),
        ("replaced_resolved_proof", "refunded"),
        ("permanent_non_credit", "refunded"),
        ("refusal", "paid_manually"),
        ("outage", "paid_manually"),
        ("lost_answer", "paid_manually"),
        ("cancel_crediting", "paid_manually"),
        ("app_removed_before_resolve", "paid_manually"),
        ("replaced_crediting", "paid_manually"),
        ("replaced_resolved_proof", "paid_manually"),
    ] {
        run(async move |world| {
            let (mut seller, mut buyer, orders, arbitrum) = usdt_market(&world).await;
            let creator = seller.creator.clone();
            let account = Account::new(1);

            let damaged = if failure == "refusal" {
                offer(&world, &orders, &seller, &buyer, "damaged").await;
                Some(damage_record(&world, &creator).await)
            } else {
                None
            };

            // Report the same transfer for order B first (`found_first = true`) and waiting
            // order A second (`found_first = false, waits = true`), then defer A so B starts
            // crediting first while A waits.
            let order_b = offer(&world, &orders, &seller, &buyer, "concurrent-b").await;
            let order_a = offer(&world, &orders, &seller, &buyer, "concurrent-a").await;
            let sent = transfer(
                &arbitrum,
                &mut buyer,
                "concurrent-b",
                &account,
                PRICE,
                now(),
            )
            .await;
            report_transfer(&world, &mut buyer, &seller, "concurrent-b", &account, sent).await;
            world.setups.feeds.read(&creator).await.unwrap();
            look(&world, &arbitrum).await;
            report_transfer(&world, &mut buyer, &seller, "concurrent-a", &account, sent).await;
            world.setups.feeds.read(&creator).await.unwrap();
            look(&world, &arbitrum).await;
            assert_eq!(
                proof_of(&world, order_a).await,
                (true, false),
                "{failure}/{outcome}"
            );
            assert_eq!(
                proof_of(&world, order_b).await,
                (true, false),
                "{failure}/{outcome}"
            );

            sqlx::query(
                "UPDATE outbox SET next_attempt_at = NOW() + INTERVAL '1 hour'
                 WHERE marketplace_preparation_id = $1",
            )
            .bind(order_a)
            .execute(world.database.pool())
            .await
            .unwrap();

            let check_deferred_claim = async |order_a: Uuid| {
                let has_deferred_claim: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                         SELECT 1 FROM usdt_resolved_claims claim
                         JOIN outbox ON outbox.id = claim.outbox_id
                         WHERE outbox.marketplace_preparation_id = $1
                     )",
                )
                .bind(order_a)
                .fetch_one(world.database.pool())
                .await
                .unwrap();
                assert!(has_deferred_claim, "{failure}/{outcome}");
                if outcome == "refunded" {
                    // Historical `found_first` stays `false` on the later order while B is still
                    // crediting, so A is not presented as owning the transfer yet.
                    assert_eq!(
                        seen(&world, &creator, order_a).await,
                        nothing(),
                        "{failure}/{outcome}"
                    );
                }
            };

            if failure == "refusal" {
                world.dispatch.hold_back_next("GET", "/records/");
                let resolve_mid_credit = async {
                    until_held_back(&world).await;
                    let crediting: bool = sqlx::query_scalar(
                        "SELECT proof.crediting
                         FROM usdt_proofs proof
                         JOIN outbox ON outbox.id = proof.outbox_id
                         WHERE outbox.marketplace_preparation_id = $1",
                    )
                    .bind(order_b)
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
                    assert!(crediting, "{failure}/{outcome}");

                    let (status, answer) = resolve_with(&world, &creator, order_a, outcome).await;
                    assert_eq!(status, StatusCode::OK, "{failure}/{outcome}: {answer}");
                    assert_eq!(taken(&world).await, 0, "{failure}/{outcome}");
                    check_deferred_claim(order_a).await;
                    world.dispatch.let_go();
                };
                let (given, ()) = tokio::join!(orders.give(&creator), resolve_mid_credit);
                given.unwrap();

                repair_record(&world, &creator, damaged.unwrap()).await;
                pass_pause(&world).await;
                settle(&world, &orders, &arbitrum, &creator).await;
            } else {
                if failure == "lost_answer" {
                    world.dispatch.lose_answer("POST", "/ops");
                    orders.give(&creator).await.unwrap();
                } else {
                    begin_outage(&world, "after the feed");
                    let _ = as_time_passes(&world, orders.give(&creator)).await;
                }
                assert_eq!(world.dispatch.faults_left(), 0, "{failure}/{outcome}");
                let (crediting, pays, credited): (bool, bool, bool) = sqlx::query_as(
                    "SELECT proof.crediting, proof.pays, proof.credited
                     FROM usdt_proofs proof
                     JOIN outbox ON outbox.id = proof.outbox_id
                     WHERE outbox.marketplace_preparation_id = $1",
                )
                .bind(order_b)
                .fetch_one(world.database.pool())
                .await
                .unwrap();
                assert_eq!(
                    (crediting, pays, credited),
                    (true, true, false),
                    "{failure}/{outcome}"
                );

                if failure == "app_removed_before_resolve" {
                    let app = seller.app();
                    seller.remove(app).await;
                    world.setups.feeds.follow(&creator).await;
                }

                let (status, answer) = resolve_with(&world, &creator, order_a, outcome).await;
                assert_eq!(status, StatusCode::OK, "{failure}/{outcome}: {answer}");
                assert_eq!(taken(&world).await, 0, "{failure}/{outcome}");
                check_deferred_claim(order_a).await;

                if matches!(failure, "cancel_crediting" | "app_removed_before_resolve") {
                    if failure == "cancel_crediting" {
                        let app = seller.app();
                        seller.remove(app).await;
                        world.setups.feeds.follow(&creator).await;
                    }
                    assert_eq!(
                        cancel(&world, &creator, order_b).await,
                        StatusCode::OK,
                        "{failure}/{outcome}"
                    );
                    // Ownership transfers immediately on cancellation even though the seller app
                    // is ended (`waits = false`) and before any reconnect.
                    assert_eq!(taken(&world).await, 1, "{failure}/{outcome}");
                    let owner: Option<Uuid> = sqlx::query_scalar(
                        "SELECT outbox.marketplace_preparation_id
                         FROM usdt_transfers_taken taken
                         JOIN outbox ON outbox.id = taken.outbox_id",
                    )
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
                    assert_eq!(owner, Some(order_a), "{failure}/{outcome}");
                    assert_eq!(
                        seen(&world, &creator, order_b).await,
                        nothing(),
                        "{failure}/{outcome}"
                    );
                    assert_eq!(
                        proof_of(&world, order_b).await,
                        (false, false),
                        "{failure}/{outcome}"
                    );
                    world.connect_again(&mut seller).await;
                } else if failure == "replaced_crediting" {
                    // Order B is credited with a different transfer while `crediting = TRUE` on
                    // `sent`; replacing B's proof still claims `sent` for resolved order A.
                    let other_tx = transfer(
                        &arbitrum,
                        &mut buyer,
                        "concurrent-b",
                        &account,
                        PRICE,
                        now(),
                    )
                    .await;
                    let outbox_b: Uuid = sqlx::query_scalar(
                        "SELECT id FROM outbox WHERE marketplace_preparation_id = $1",
                    )
                    .bind(order_b)
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
                    pass_pause(&world).await;
                    let requests =
                        SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));
                    let owed_b = requests
                        .owed(&creator)
                        .await
                        .unwrap()
                        .into_iter()
                        .find(|owed| owed.id == outbox_b)
                        .unwrap();
                    credited_with(&requests, &seller, &buyer, &owed_b, (&account, other_tx)).await;
                    end_outage(&world, &orders, &creator).await;
                    pass_pause(&world).await;
                } else if failure == "replaced_resolved_proof" {
                    // Another app reports a different credited transfer for resolved order A while
                    // B is still crediting `sent`. For `refunded`, A keeps its deferred claim on
                    // `sent` so B's subsequent outage settlement still claims it; for
                    // `paid_manually`, crediting A with the other transfer clears A's deferred
                    // claim on `sent` so B can still be credited.
                    let other_tx = transfer(
                        &arbitrum,
                        &mut buyer,
                        "concurrent-a",
                        &account,
                        PRICE,
                        now(),
                    )
                    .await;
                    let request_hash_a: Vec<u8> = sqlx::query_scalar(
                        "SELECT request_hash FROM outbox WHERE marketplace_preparation_id = $1",
                    )
                    .bind(order_a)
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
                    let request_hash_a: [u8; 32] = request_hash_a.try_into().unwrap();
                    let requests =
                        SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));
                    let (payer, payee) = (buyer.app.identity(), seller.identity.public());
                    let other_proof = account.proof(&payer, &payee, other_tx);
                    let endpoint = PaymentEndpointIdentifier::new(USDT_ENDPOINT).unwrap();
                    let credited_transfer = ProvenTransfer {
                        signed: signed_by(&endpoint, &other_proof, &payer, &payee).unwrap(),
                        requested_at: now() - HOUR,
                        credited: true,
                    };
                    {
                        let _event_guard = lock_event_capture().await;
                        requests
                            .credited(&seller.creator, &[(request_hash_a, credited_transfer)])
                            .await
                            .unwrap();
                    }
                    let claim_preserved: bool = sqlx::query_scalar(
                        "SELECT EXISTS (
                             SELECT 1 FROM usdt_resolved_claims claim
                             JOIN outbox ON outbox.id = claim.outbox_id
                             WHERE outbox.marketplace_preparation_id = $1
                         )",
                    )
                    .bind(order_a)
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
                    if outcome == "refunded" {
                        assert!(claim_preserved, "{failure}/{outcome}");
                        assert_eq!(taken(&world).await, 1, "{failure}/{outcome}");
                    } else {
                        // Once a `paid_manually` order is credited with a different transfer, its
                        // deferred claim on `sent` is cleared so order B can still be credited.
                        assert!(!claim_preserved, "{failure}/{outcome}");
                        assert_eq!(taken(&world).await, 0, "{failure}/{outcome}");
                    }
                    end_outage(&world, &orders, &creator).await;
                    pass_pause(&world).await;
                    settle(&world, &orders, &arbitrum, &creator).await;
                    if outcome == "refunded" {
                        // Neither the replacement transfer nor the original transfer can be reused.
                        let order_d = offer(&world, &orders, &seller, &buyer, "concurrent-d").await;
                        report_transfer(
                            &world,
                            &mut buyer,
                            &seller,
                            "concurrent-d",
                            &account,
                            other_tx,
                        )
                        .await;
                        pass_pause(&world).await;
                        settle(&world, &orders, &arbitrum, &creator).await;
                        assert_eq!(
                            seen(&world, &creator, order_d).await,
                            nothing(),
                            "{failure}/{outcome}"
                        );
                        assert_eq!(
                            proof_of(&world, order_d).await,
                            (false, false),
                            "{failure}/{outcome}"
                        );
                    }
                } else if failure == "permanent_non_credit" {
                    let outbox_b: Uuid = sqlx::query_scalar(
                        "SELECT id FROM outbox WHERE marketplace_preparation_id = $1",
                    )
                    .bind(order_b)
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
                    pass_pause(&world).await;
                    let requests =
                        SellerRequests::new(world.database.pool(), Arc::clone(&world.crypto));
                    let owed_b = requests
                        .owed(&creator)
                        .await
                        .unwrap()
                        .into_iter()
                        .find(|owed| owed.id == outbox_b)
                        .unwrap();
                    requests.given(&owed_b, false).await.unwrap();
                    assert_eq!(taken(&world).await, 1, "{failure}/{outcome}");
                    end_outage(&world, &orders, &creator).await;
                    pass_pause(&world).await;
                    settle(&world, &orders, &arbitrum, &creator).await;
                } else {
                    if failure == "outage" {
                        // A chain recheck while B is still crediting leaves A's deferred claim
                        // intact until B's outage settles.
                        look(&world, &arbitrum).await;
                        end_outage(&world, &orders, &creator).await;
                    }
                    pass_pause(&world).await;
                    settle(&world, &orders, &arbitrum, &creator).await;
                }
            }

            let pending_claims: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM usdt_resolved_claims")
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
            assert_eq!(pending_claims, 0, "{failure}/{outcome}");

            if failure == "lost_answer"
                || (failure == "replaced_resolved_proof" && outcome == "paid_manually")
            {
                assert_eq!(
                    seen(&world, &creator, order_b).await,
                    paid(PRICE, false),
                    "{failure}/{outcome}"
                );
                if failure == "lost_answer" {
                    assert_eq!(
                        seen(&world, &creator, order_a).await,
                        nothing(),
                        "{failure}/{outcome}"
                    );
                } else {
                    assert_eq!(
                        seen(&world, &creator, order_a).await,
                        paid(PRICE, false),
                        "{failure}/{outcome}"
                    );
                    let order_c = offer(&world, &orders, &seller, &buyer, "concurrent-c").await;
                    report_transfer(&world, &mut buyer, &seller, "concurrent-c", &account, sent)
                        .await;
                    pass_pause(&world).await;
                    settle(&world, &orders, &arbitrum, &creator).await;
                    assert_eq!(
                        seen(&world, &creator, order_c).await,
                        nothing(),
                        "{failure}/{outcome}"
                    );
                    let order_c_state: (bool, bool) = sqlx::query_as(
                        "SELECT proof.credited, proof.credited_elsewhere
                         FROM usdt_proofs proof
                         JOIN outbox ON outbox.id = proof.outbox_id
                         WHERE outbox.marketplace_preparation_id = $1",
                    )
                    .bind(order_c)
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
                    assert_eq!(order_c_state, (false, true), "{failure}/{outcome}");
                }
                assert_eq!(taken(&world).await, 0, "{failure}/{outcome}");
                assert_eq!(receipted(&mut buyer).await, ["concurrent-b"]);
                world.database.cleanup().await;
                return;
            }

            let expected_taken = if failure == "replaced_resolved_proof" && outcome == "refunded" {
                2
            } else {
                1
            };
            assert_eq!(taken(&world).await, expected_taken, "{failure}/{outcome}");
            let taken_owners: Vec<Option<Uuid>> = sqlx::query_scalar(
                "SELECT outbox.marketplace_preparation_id
                 FROM usdt_transfers_taken taken
                 JOIN outbox ON outbox.id = taken.outbox_id",
            )
            .fetch_all(world.database.pool())
            .await
            .unwrap();
            assert_eq!(
                taken_owners,
                vec![Some(order_a); usize::try_from(expected_taken).unwrap()],
                "{failure}/{outcome}"
            );

            // A third order of the same seller cannot replay the claimed transfer, and for
            // `paid_manually` only the original resolved order A receives its receipt.
            let order_c = offer(&world, &orders, &seller, &buyer, "concurrent-c").await;
            report_transfer(&world, &mut buyer, &seller, "concurrent-c", &account, sent).await;
            pass_pause(&world).await;
            settle(&world, &orders, &arbitrum, &creator).await;
            assert_eq!(
                seen(&world, &creator, order_c).await,
                nothing(),
                "{failure}/{outcome}"
            );
            assert_eq!(
                proof_of(&world, order_c).await,
                (false, false),
                "{failure}/{outcome}"
            );

            if failure != "replaced_crediting" {
                assert_eq!(
                    seen(&world, &creator, order_b).await,
                    nothing(),
                    "{failure}/{outcome}"
                );
                assert_eq!(
                    proof_of(&world, order_b).await,
                    (false, false),
                    "{failure}/{outcome}"
                );
            }
            if outcome == "refunded" {
                assert!(!seen(&world, &creator, order_a).await.paid, "{failure}");
                assert!(receipted(&mut buyer).await.is_empty(), "{failure}");
            } else {
                assert_eq!(
                    seen(&world, &creator, order_a).await,
                    paid(PRICE, false),
                    "{failure}"
                );
                assert_eq!(receipted(&mut buyer).await, ["concurrent-a"], "{failure}");
            }
            world.database.cleanup().await;
        });
    }
}

/// Paykit's own examples, see the file.
fn published() -> Value {
    let vectors = include_str!("../../paykit-server/tests/fixtures/usdt-payment-proofs.json");
    serde_json::from_str(vectors).unwrap()
}

/// The buyers in these tests read a request as strictly as every app has to.
#[test]
fn every_published_payload_is_read_or_refused() {
    let vectors = published();
    let payloads = vectors["payloads"].as_array().unwrap();
    let (mut read, mut refused) = (0, 0);
    for case in payloads {
        let account = payable_account(USDT_ENDPOINT, case["payload"].as_str().unwrap());
        let account = account.map(|account| account.to_string().to_lowercase());
        assert_eq!(account.as_deref(), case["address"].as_str(), "{case}");
        *(if account.is_some() {
            &mut read
        } else {
            &mut refused
        }) += 1;
    }
    assert!(read > 0 && refused > 0);
}

/// What the server never offers is left out: a payment without a request, a Billing Period, a
/// request without an address or in another asset, and waiting until a block is final.
fn is_offered(case: &Value) -> bool {
    const LEFT_OUT: [&str; 4] = [
        "no_payload",
        "without_request",
        "billing_period",
        "not_final",
    ];
    let name = case["name"].as_str().unwrap();
    let in_usdt = case["expected_amount"]["asset"] == "usdt";
    in_usdt && !LEFT_OUT.iter().any(|left_out| name.contains(left_out))
}

fn units(amount: &Value) -> u64 {
    let (whole, part) = amount.as_str().unwrap().split_once('.').unwrap_or_default();
    format!("{whole}{part:0<6}").parse().unwrap()
}

#[tokio::test]
async fn every_published_proof_gets_its_answer() {
    let vectors = published();
    let arbitrum = Arbitrum::start().await;
    let key = |id: &Value| {
        let key = pubky::pkarr::PublicKey::try_from(id.as_str().unwrap());
        key.unwrap().to_bytes()
    };
    let time = |ms: u64| OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000);
    let mut answers = [0_u32; 3];
    for case in vectors["cases"].as_array().unwrap() {
        if !is_offered(case) {
            continue;
        }
        let endpoint = case["payment_endpoint_identifier"].as_str().unwrap();
        let endpoint = PaymentEndpointIdentifier::new(endpoint).unwrap();
        let proof = case["proof"].as_object().unwrap();
        let named = settlement_id(&endpoint, proof);
        let expected = case["settlement_id"].as_str().map(str::as_bytes);
        assert_eq!(named.as_deref(), expected, "{case}");

        let chain = vectors["chains"][case["chain"].as_str().unwrap()].clone();
        arbitrum.show(chain);
        let address = case["payee_address"].as_str().unwrap().to_owned();
        let address = UsdtAddress::try_from(address).unwrap();
        let terms = OrderTerms {
            amount: units(&case["expected_amount"]["value"]),
            requested_at: OffsetDateTime::UNIX_EPOCH,
            deadline: now() + 24 * 365 * HOUR,
        };
        let (payer, payee) = (key(&case["payer"]), key(&case["payee"]));
        let answer = match signed_by(&endpoint, proof, &payer, &payee) {
            None => Ok(None),
            Some(signed) => match arbitrum.verifier().verify_signed(&address, &signed).await {
                Ok(Some(sent)) if sent.fit(&terms) == Fit::Pays => Ok(Some(sent.timestamp)),
                Ok(Some(_)) | Err(VerificationError::InvalidProof) => Ok(None),
                Ok(None) | Err(VerificationError::Unavailable) => Err("not now"),
            },
        };
        let (index, expected) = match case["result"].as_str().unwrap() {
            "confirmed" => (0, Ok(time(case["paid_at_ms"].as_u64().unwrap()).ok())),
            "refused" => (1, Ok(None)),
            "not_now" => (2, Err("not now")),
            result => panic!("{result}"),
        };
        assert_eq!(answer, expected, "{case}");
        answers[index] += 1;
    }
    assert!(answers.iter().all(|count| *count > 0), "{answers:?}");
}
