//! Sellers who connect again with another account or USDT address, or with a new app.
#![recursion_limit = "256"]

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use alloy_primitives::Address;
use async_trait::async_trait;
use axum::{
    Extension,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ed25519_dalek::{Signer, SigningKey};
use orders::{
    AMOUNT, HOUR, Orders, Payment, ask, assert_order, damage_record, lock, locks_order,
    locks_order_v2, locks_usdt_order, locks_usdt_order_v2, market, now, order, owed, pay_with,
    prepared_order, receipted, references, restarted, shop_order, shop_status, usdt_only_order,
    usdt_order, waiting,
};
use paykit_sdk_v02::{Paykit, RequestStatus};
use paykit_server::{
    application::{
        create_invoice::{
            CreatorReceivingProvider, ReceivingDetails, SessionValidationError, SessionValidator,
        },
        payment_request_status::PaymentRequestStatusOperations,
        provider_v2::ProviderV2Service,
    },
    config::BitcoinNetwork,
    domain::{
        locks::{CreatorPubky, parse_bundle_id},
        receiving::{USDT_ENDPOINT, UsdtAddress},
    },
    http::{
        auth::{SignedServiceAuth, signature_preimage},
        provider_v2::provider_v2_router,
    },
    persistence::{
        BitcoinOrder, BitcoinOrders, InvoiceStore, PaymentDrainStore, PersistenceError, SellerApps,
        identity_key,
    },
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_setup::SellerSetupError,
};
use paykit_server_e2e::bitkit::{post_message, signed_account};
use pubky_dispatch_client::{
    app::HomeserverReader,
    transport::{BoxFuture, TransportError},
};
use sellers::{Buyer, SHOP_KEY, SellerWallet, WAIT, World, account, read_all, run, stored_account};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::Notify;
use tower::ServiceExt;
use usdt::{
    Account, Arbitrum, PRICE, Seen, SeenTransfer, account_of, look, report_transfer, request_of,
    seen,
};
use uuid::Uuid;

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/usdt.rs"]
mod usdt;

/// For a read that finds nothing.
const SHORT: Duration = Duration::from_millis(300);

const UNSENT: &str = "000G40R40M30E209185GR38E1W";
const PROPOSED: &str = "000G40R40M30E209185GR38E20";
const ACCEPTED: &str = "000G40R40M30E209185GR38E24";
const DATED: &str = "000G40R40M30E209185GR38E28";

/// The buyer pays the order with this reference in Bitcoin, and their app proves it.
async fn pay(world: &World, buyer: &mut Buyer, reference: &str) {
    let request = request_of(buyer, reference).await;
    orders::prove_payment_of(world, &request);
    buyer.try_pay(&request).await.unwrap();
}

/// The buyer begins to pay, so the seller learns that they accepted. The proof waits in the buyer's
/// app.
async fn accept(world: &World, buyer: &mut Buyer, reference: &str) {
    let request = request_of(buyer, reference).await;
    orders::prove_payment_of(world, &request);
    world.dispatch.unreachable_after("POST", "/inbox", 1);
    buyer.try_pay(&request).await.unwrap();
    assert_eq!(world.dispatch.faults_left(), 0);
}

async fn decline(buyer: &mut Buyer, reference: &str) {
    let request = request_of(buyer, reference).await.request;
    buyer.app.reject_request(&request, None).await.unwrap();
}

async fn shown(buyer: &mut Buyer, reference: &str) -> RequestStatus {
    request_of(buyer, reference).await.status
}

/// Activates Shop orders and sends their requests.
async fn offer<const N: usize>(
    world: &World,
    orders: &Orders,
    creator: &CreatorPubky,
    buyer: &Buyer,
    references: [&str; N],
) -> [Uuid; N] {
    let mut ids = [Uuid::nil(); N];
    for (id, reference) in ids.iter_mut().zip(references) {
        *id = shop_order(world, creator, buyer, reference, HOUR).await;
    }
    orders.send(creator).await.unwrap();
    for id in ids {
        assert_order(world, id, "delivered", Some("proposed")).await;
    }
    ids
}

/// What the Shop sees of the request of each order.
async fn assert_states(world: &World, creator: &CreatorPubky, expected: &[(Uuid, &str)]) {
    for (place, (id, state)) in expected.iter().enumerate() {
        let status = shop_status(world, creator, *id).await;
        assert_eq!(status[0], *state, "order {place}");
    }
}

/// The server gives the buyers what they are owed, also after a restart, and then nobody is owed
/// anything.
async fn give(world: &World, orders: &Orders, creator: &CreatorPubky) {
    orders.give(creator).await.unwrap();
    restarted(world).give(creator).await.unwrap();
    let owed = orders.feeds().host().requests().owed(creator).await;
    assert!(owed.unwrap().is_empty());
}

async fn is_canceled(world: &World, id: Uuid) -> bool {
    sqlx::query_scalar(
        "SELECT canceled_at IS NOT NULL FROM outbox
         WHERE COALESCE(marketplace_preparation_id, invoice_id) = $1",
    )
    .bind(id)
    .fetch_one(world.database.pool())
    .await
    .unwrap()
}

/// The server stops before it saves that the requests of these orders went out.
async fn forget_sending(world: &World, ids: &[Uuid]) {
    for statement in [
        "DELETE FROM payment_request_lifecycles WHERE marketplace_preparation_id = ANY($1)",
        "UPDATE outbox SET status = 'sending', message_id = NULL, request_hash = NULL
         WHERE marketplace_preparation_id = ANY($1)",
    ] {
        let statement = sqlx::query(statement).bind(ids);
        statement.execute(world.database.pool()).await.unwrap();
    }
}

#[test]
fn another_account_takes_the_new_orders_and_ends_the_open_ones() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let sent = [
            "open", "declined", "canceled", "seen", "paid", "proven", "accepted",
        ];
        let [open, declined, canceled, seen, paid, proven, accepted] =
            offer(&world, &orders, &creator, &buyer, sent).await;
        decline(&mut buyer, "declined").await;
        ask(&world, &creator, canceled, "cancel").await;
        for reference in ["paid", "proven"] {
            pay(&world, &mut buyer, reference).await;
        }
        let payment = Payment(1, &[("paid", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        let unconfirmed = Payment(2, &[("seen", AMOUNT)]);
        unconfirmed.seen(&world, Some(0), now()).await;
        world.setups.feeds.read(&creator).await.unwrap();
        orders.give(&creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["paid"]);
        // The server reads this answer only when the seller connects again.
        accept(&world, &mut buyer, "accepted").await;
        let unsent = shop_order(&world, &creator, &buyer, "unsent", HOUR).await;
        let prepared = prepared_order(&world, &creator, &buyer, "prepared").await;

        seller.account = account(1);
        world.connect_again(&mut seller).await;
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(1))));
        let states = [
            (open, "canceled"),
            (unsent, "canceled"),
            (declined, "rejected"),
            (canceled, "canceled"),
            (seen, "proposed"),
            (paid, "proof_submitted"),
            (proven, "proof_submitted"),
            (accepted, "accepted"),
        ];
        assert_states(&world, &creator, &states).await;
        let (_, status) = ask(&world, &creator, prepared, "status").await;
        assert_eq!(status["state"], "voided");

        orders.send(&creator).await.unwrap();
        assert_order(&world, unsent, "permanently_failed", None).await;
        assert_eq!(owed(&world, open).await.as_deref(), Some("cancellation"));
        give(&world, &orders, &creator).await;
        let requests = buyer.requests().await;
        assert_eq!(references(&requests).len(), sent.len());
        assert_eq!(shown(&mut buyer, "open").await, RequestStatus::Cancelled);
        assert_eq!(shown(&mut buyer, "seen").await, RequestStatus::Open);

        // What was accepted or paid before is watched at its old address to the end.
        buyer.app.flush().await.unwrap();
        world.setups.feeds.read(&creator).await.unwrap();
        let payment = Payment(3, &[("proven", AMOUNT), ("accepted", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        unconfirmed.seen(&world, Some(1), now()).await;
        world.setups.feeds.read(&creator).await.unwrap();
        give(&world, &orders, &creator).await;
        let receipts = receipted(&mut buyer).await;
        assert_eq!(receipts, ["accepted", "paid", "proven"]);
        for (id, state) in [
            (seen, "accepted"),
            (proven, "proof_submitted"),
            (accepted, "proof_submitted"),
        ] {
            let status = shop_status(&world, &creator, id).await;
            assert_eq!(status, [state, "confirmed"]);
        }
        offer(&world, &orders, &creator, &buyer, ["new"]).await;
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

#[test]
fn the_same_account_changes_nothing() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [open] = offer(&world, &orders, &creator, &buyer, ["open"]).await;
        let unsent = shop_order(&world, &creator, &buyer, "unsent", HOUR).await;
        let prepared = prepared_order(&world, &creator, &buyer, "prepared").await;
        let before = world.stored(&creator).await;

        world.connect_again(&mut seller).await;
        assert_eq!(world.stored(&creator).await, before);
        assert_eq!(world.next_address().await, 3);
        let (_, status) = ask(&world, &creator, prepared, "status").await;
        assert_eq!(status["state"], "prepared");
        give(&world, &orders, &creator).await;
        orders.send(&creator).await.unwrap();
        for id in [open, unsent] {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        for reference in ["open", "unsent"] {
            assert_eq!(shown(&mut buyer, reference).await, RequestStatus::Open);
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_switch_happens_as_a_whole_or_not_at_all() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [open] = offer(&world, &orders, &creator, &buyer, ["open"]).await;
        let unsent = shop_order(&world, &creator, &buyer, "unsent", HOUR).await;
        let before = world.stored(&creator).await;

        // The server stops when it has the approval and hasn't read the feed yet.
        seller.account = account(1);
        let mut setup = world.begin(Some(&creator)).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("GET", "/feed");
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Err(SellerSetupError::Unavailable));
        assert_eq!(world.dispatch.faults_left(), 0);
        let orders = restarted(&world);
        assert_eq!(orders.feeds().resume().await.unwrap(), 0);
        orders.feeds().read(&creator).await.unwrap();
        orders.send(&creator).await.unwrap();
        for id in [open, unsent] {
            assert_order(&world, id, "delivered", Some("proposed")).await;
            assert!(!is_canceled(&world, id).await);
        }
        assert_eq!(world.stored(&creator).await, before);
        assert_eq!(world.next_address().await, 2);

        // An approval that didn't get to its end doesn't count with a later one.
        seller.account = account(0);
        world.connect_again(&mut seller).await;
        assert_eq!(world.stored(&creator).await, before);
        assert!(!is_canceled(&world, open).await);

        // It stops right after the switch.
        seller.account = account(1);
        world.connect_again(&mut seller).await;
        let orders = restarted(&world);
        orders.feeds().read(&creator).await.unwrap();
        for id in [open, unsent] {
            assert_eq!(owed(&world, id).await.as_deref(), Some("cancellation"));
        }
        give(&world, &orders, &creator).await;
        for reference in ["open", "unsent"] {
            assert_eq!(shown(&mut buyer, reference).await, RequestStatus::Cancelled);
        }
        world.database.cleanup().await;
    });
}

/// The approval of a new app is stored before the app can read the feed.
#[test]
fn a_new_app_switches_the_account_once_it_goes_on() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [open] = offer(&world, &orders, &creator, &buyer, ["open"]).await;
        assert_eq!(shown(&mut buyer, "open").await, RequestStatus::Open);
        let unsent = shop_order(&world, &creator, &buyer, "unsent", HOUR).await;
        seller.remove(seller.app()).await;

        seller.account = account(1);
        let mut setup = world.begin(Some(&creator)).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("GET", "/feed");
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Err(SellerSetupError::Unavailable));
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(0))));
        assert!(!is_canceled(&world, open).await);

        let orders = restarted(&world);
        assert_eq!(orders.feeds().resume().await.unwrap(), 0);
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(1))));
        assert_states(
            &world,
            &creator,
            &[(open, "canceled"), (unsent, "canceled")],
        )
        .await;
        give(&world, &orders, &creator).await;
        assert_eq!(shown(&mut buyer, "open").await, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

/// The app can read its feed to the end before the approved certificate is in it.
#[test]
fn nothing_switches_before_the_app_has_its_certificate() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [open] = offer(&world, &orders, &creator, &buyer, ["open"]).await;
        let prepared = prepared_order(&world, &creator, &buyer, "prepared").await;
        let app = world.assert_one_working_app().await;
        let before = world.stored(&creator).await;
        seller.account = account(1);
        let mut setup = world.begin(Some(&creator)).await;
        world.answer_unpublished(&seller, &setup, app).await;
        for _ in 0..2 {
            let connected = world.setups.complete(&mut setup, WAIT).await;
            assert_eq!(connected, Err(SellerSetupError::Unavailable));
            assert_eq!(world.stored(&creator).await, before);
            assert_states(&world, &creator, &[(open, "proposed")]).await;
        }
        let (_, status) = ask(&world, &creator, prepared, "status").await;
        assert_eq!(status["state"], "prepared");

        // One that the seller approved later does as well.
        world.answer(&mut seller, &setup).await;
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(creator.clone())));
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(1))));
        give(&world, &orders, &creator).await;
        assert_eq!(shown(&mut buyer, "open").await, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

/// The seller approved two links, and the server hears of the first one last.
#[test]
fn an_older_approval_does_not_take_the_place_of_a_newer_one() {
    run(async |world| {
        let (mut seller, _, _) = market(&world).await;
        let creator = seller.creator.clone();
        let [mut older, mut newer] = [
            world.begin(Some(&creator)).await,
            world.begin(Some(&creator)).await,
        ];
        for (index, setup) in [(1, &older), (2, &newer)] {
            seller.account = account(index);
            world.answer(&mut seller, setup).await;
        }
        let connected = world.setups.complete(&mut newer, WAIT).await;
        assert_eq!(connected, Ok(Some(creator.clone())));
        let late = world.setups.complete(&mut older, WAIT).await;
        assert_eq!(late, Err(SellerSetupError::AlreadyUsed));
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(2))));
        world.database.cleanup().await;
    });
}

/// The seller approves another one while the server can't go on with the first.
#[test]
fn a_link_ends_once_a_newer_approval_takes_its_place() {
    run(async |world| {
        let (mut seller, _, _) = market(&world).await;
        let creator = seller.creator.clone();
        let [mut older, mut newer] = [
            world.begin(Some(&creator)).await,
            world.begin(Some(&creator)).await,
        ];
        seller.account = account(1);
        world.answer(&mut seller, &older).await;
        world.dispatch.unreachable("GET", "/feed");
        let connected = world.setups.complete(&mut older, WAIT).await;
        assert_eq!(connected, Err(SellerSetupError::Unavailable));

        world.dispatch.advance_ms(1_000);
        seller.account = account(2);
        world.answer(&mut seller, &newer).await;
        let connected = world.setups.complete(&mut newer, WAIT).await;
        assert_eq!(connected, Ok(Some(creator.clone())));
        let late = world.setups.complete(&mut older, WAIT).await;
        assert_eq!(late, Err(SellerSetupError::AlreadyUsed));
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(2))));
        world.database.cleanup().await;
    });
}

/// The new app is approved, and its seller hasn't shared the account yet.
#[test]
fn an_order_that_did_not_go_out_waits_for_the_account_of_a_new_app() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let unsent = shop_order(&world, &creator, &buyer, "unsent", HOUR).await;
        seller.remove(seller.app()).await;
        let mut setup = world.begin(Some(&creator)).await;
        world.approve_only(&mut seller, &setup).await;
        world.dispatch.advance_ms(1_000);
        let connected = world.setups.complete(&mut setup, SHORT).await;
        assert_eq!(connected, Ok(None));
        let requests = world.setups.feeds.host().requests();
        requests.expire().await.unwrap();
        assert_order(&world, unsent, "queued", None).await;

        world.connect_again(&mut seller).await;
        orders.send(&creator).await.unwrap();
        assert_order(&world, unsent, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["unsent"]);
        world.database.cleanup().await;
    });
}

/// The seller has approved the new app, but shares an account only with the next link: the one
/// they had, or another.
#[test]
fn a_new_app_without_an_account_cancels_nothing_until_it_has_one() {
    for next in [0, 1] {
        end_with_a_new_app(next);
    }
}

async fn app_created_at(world: &World) -> OffsetDateTime {
    sqlx::query_scalar("SELECT created_at FROM seller_apps")
        .fetch_one(world.database.pool())
        .await
        .unwrap()
}

fn end_with_a_new_app(next: u32) {
    run(async move |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [open] = offer(&world, &orders, &creator, &buyer, ["open"]).await;
        assert_eq!(shown(&mut buyer, "open").await, RequestStatus::Open);
        seller.remove(seller.app()).await;
        let before = world.stored(&creator).await;
        let mut setup = world.begin(Some(&creator)).await;
        world.approve_only(&mut seller, &setup).await;
        world.dispatch.advance_ms(1_000);
        let connected = world.setups.complete(&mut setup, SHORT).await;
        assert_eq!(connected, Ok(None));
        let created_at = app_created_at(&world).await;

        // With the next link it joins, and still isn't in use.
        let tried = seller.app();
        world.begin(Some(&creator)).await;
        assert_eq!(app_created_at(&world).await, created_at);
        let [(app, stage)] = &world.apps().await[..] else {
            panic!("one app");
        };
        assert_eq!(world.app_id(*app).await, tried);
        assert_eq!(stage, "ended");
        assert_eq!(restarted(&world).feeds().resume().await.unwrap(), 0);
        assert_eq!(world.apps().await[0].1, "ended");
        assert_eq!(world.stored(&creator).await, before);
        assert!(!is_canceled(&world, open).await);

        seller.account = account(next);
        world.connect_again(&mut seller).await;
        assert_eq!(seller.app(), tried);
        world.assert_one_working_app().await;
        assert_states(&world, &creator, &[(open, "canceled")]).await;
        give(&world, &orders, &creator).await;
        assert_eq!(shown(&mut buyer, "open").await, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_that_may_have_gone_out_is_found_before_the_switch() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [open, accepted] = offer(&world, &orders, &creator, &buyer, ["open", "accepted"]).await;
        accept(&world, &mut buyer, "accepted").await;
        forget_sending(&world, &[open, accepted]).await;
        let started = shop_order(&world, &creator, &buyer, "started", HOUR).await;
        let requests = world.setups.feeds.host().requests();
        let unsent = requests.unsent(&creator).await.unwrap()[0];
        assert!(requests.start(&creator, unsent).await.unwrap().is_some());

        seller.account = account(1);
        world.connect_again(&mut seller).await;
        assert_order(&world, open, "delivered", Some("proposed")).await;
        assert_order(&world, accepted, "delivered", Some("accepted")).await;
        assert_order(&world, started, "permanently_failed", None).await;
        let states = [
            (open, "canceled"),
            (accepted, "accepted"),
            (started, "canceled"),
        ];
        assert_states(&world, &creator, &states).await;
        orders.send(&creator).await.unwrap();
        give(&world, &orders, &creator).await;
        let requests = buyer.requests().await;
        assert_eq!(references(&requests), ["accepted", "open"]);
        assert_eq!(shown(&mut buyer, "open").await, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

/// The app can't cancel such a request, and the buyer can still pay it.
#[test]
fn a_request_whose_record_the_app_cannot_open_stays_open() {
    run(async |world| {
        let (mut seller, buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [order] = offer(&world, &orders, &creator, &buyer, ["order"]).await;
        damage_record(&world, &creator).await;
        seller.account = account(1);
        world.connect_again(&mut seller).await;
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(1))));
        assert_states(&world, &creator, &[(order, "proposed")]).await;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        let status = shop_status(&world, &creator, order).await;
        assert_eq!(status, ["accepted", "confirmed"]);
        world.database.cleanup().await;
    });
}

/// Its buyer may have it and can't be told, so the Shop doesn't hear that it is over.
#[test]
fn a_request_that_may_have_gone_out_stays_open_if_the_app_cannot_find_it() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [order] = offer(&world, &orders, &creator, &buyer, ["order"]).await;
        forget_sending(&world, &[order]).await;
        damage_record(&world, &creator).await;
        seller.account = account(1);
        world.connect_again(&mut seller).await;
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(1))));
        assert_order(&world, order, "sending", None).await;
        assert!(!is_canceled(&world, order).await);
        assert_eq!(shown(&mut buyer, "order").await, RequestStatus::Open);

        // It holds up no other order, and a payment at its address counts.
        offer(&world, &orders, &creator, &buyer, ["new"]).await;
        let requests = world.setups.feeds.host().requests();
        let ended = requests
            .ended_undelivered(
                world.apps().await[0].0,
                &identity_key(&buyer.reader).unwrap(),
            )
            .await;
        assert!(ended.unwrap().is_empty());
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        let status = shop_status(&world, &creator, order).await;
        assert_eq!(status[1], "confirmed");
        world.database.cleanup().await;
    });
}

/// Whether its buyer has it was unknown at the switch. The address on it is no longer the seller's.
#[test]
fn an_unclear_request_that_never_went_out_ends_after_the_switch() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        offer(&world, &orders, &creator, &buyer, ["sent"]).await;
        let order = shop_order(&world, &creator, &buyer, "order", HOUR).await;
        damage_record(&world, &creator).await;
        let requests = world.setups.feeds.host().requests();
        for index in [0, 1] {
            let [unsent] = requests.unsent(&creator).await.unwrap()[..] else {
                panic!("one unsent order");
            };
            requests.start(&creator, unsent).await.unwrap().unwrap();
            seller.account = account(index);
            world.connect_again(&mut seller).await;
            assert_order(&world, order, "sending", None).await;
            assert!(!is_canceled(&world, order).await);

            // As a later read finds out.
            let unclear = requests.unclear(&creator).await.unwrap();
            assert_eq!(unclear.len(), 1);
            requests.not_sent(unclear[0].attempt, true).await.unwrap();
            assert_order(&world, order, "queued", None).await;
        }
        orders.send(&creator).await.unwrap();
        assert_order(&world, order, "permanently_failed", None).await;
        assert_states(&world, &creator, &[(order, "canceled")]).await;
        assert_eq!(references(&buyer.requests().await), ["sent"]);
        world.database.cleanup().await;
    });
}

/// Its payment was seen before the switch. As long as that stands, it counts.
#[test]
fn an_order_that_did_not_go_out_ends_if_its_payment_is_undone_after_the_switch() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        offer(&world, &orders, &creator, &buyer, ["sent"]).await;
        let unclear = shop_order(&world, &creator, &buyer, "unclear", HOUR).await;
        damage_record(&world, &creator).await;
        let requests = world.setups.feeds.host().requests();
        let unsent = requests.unsent(&creator).await.unwrap()[0];
        requests.start(&creator, unsent).await.unwrap().unwrap();
        let queued = shop_order(&world, &creator, &buyer, "queued", HOUR).await;
        let paid = shop_order(&world, &creator, &buyer, "paid", HOUR).await;
        let undone = Payment(1, &[("unclear", AMOUNT), ("queued", AMOUNT)]);
        undone.seen(&world, Some(0), now()).await;
        let payment = Payment(2, &[("paid", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;

        seller.account = account(1);
        world.connect_again(&mut seller).await;
        assert_order(&world, unclear, "sending", None).await;
        // As a later read finds out.
        let attempt = requests.unclear(&creator).await.unwrap()[0].attempt;
        requests.not_sent(attempt, true).await.unwrap();
        orders.send(&creator).await.unwrap();
        for id in [unclear, queued, paid] {
            assert_order(&world, id, "queued", None).await;
            assert!(!is_canceled(&world, id).await);
        }

        undone.seen(&world, None, now()).await;
        payment.seen(&world, Some(1), now()).await;
        orders.send(&creator).await.unwrap();
        assert_eq!(references(&buyer.requests().await), ["sent"]);
        for id in [unclear, queued] {
            assert_order(&world, id, "permanently_failed", None).await;
            let status = shop_status(&world, &creator, id).await;
            assert_eq!(status, ["canceled", "undetected"]);
        }
        let status = shop_status(&world, &creator, paid).await;
        assert_eq!(status, ["accepted", "confirmed"]);
        world.database.cleanup().await;
    });
}

/// Everything that waits in the app is tried again together, also with a request to the new account.
#[test]
fn a_request_that_still_waits_does_not_arrive_after_the_switch() {
    run(async |world| {
        let (mut seller, buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let mut stranger = world.buyer("stranger").await;
        let undone = shop_order(&world, &creator, &stranger, "undone", HOUR).await;
        let seen = shop_order(&world, &creator, &stranger, "seen", HOUR).await;
        orders.send(&creator).await.unwrap();
        // This order counts as accepted, but its buyer hasn't answered.
        let payment = Payment(1, &[("undone", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        payment.seen(&world, None, now()).await;
        assert_order(&world, undone, "waiting_for_buyer", Some("accepted")).await;
        let payment = Payment(2, &[("seen", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        assert_order(&world, seen, "waiting_for_buyer", Some("proposed")).await;

        seller.account = account(1);
        world.connect_again(&mut seller).await;
        assert!(!is_canceled(&world, seen).await);
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let next = shop_order(&world, &creator, &buyer, "next", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(&creator).await.unwrap();
        assert_order(&world, next, "sent", Some("proposed")).await;
        payment.seen(&world, None, now()).await;
        let requests = world.setups.feeds.host().requests();
        let send_again = async || {
            let undelivered = requests.undelivered(&creator).await.unwrap();
            orders.send_again(&creator, undelivered).await
        };
        send_again().await.unwrap();
        assert!(references(&stranger.requests().await).is_empty());
        assert_order(&world, next, "delivered", Some("proposed")).await;

        orders.send(&creator).await.unwrap();
        give(&world, &orders, &creator).await;
        send_again().await.unwrap();
        assert!(references(&stranger.requests().await).is_empty());
        assert_states(
            &world,
            &creator,
            &[(undone, "canceled"), (seen, "canceled")],
        )
        .await;
        world.database.cleanup().await;
    });
}

/// The app keeps a request that it couldn't get through, and saves the next one behind it.
#[test]
fn a_request_that_the_app_keeps_does_not_arrive_after_the_switch() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let kept = shop_order(&world, &creator, &buyer, "kept", HOUR).await;
        world.dispatch.unreachable("POST", "/ops");
        orders.send(&creator).await.unwrap();
        let payment = Payment(1, &[("kept", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;

        seller.account = account(1);
        let mut setup = world.begin(Some(&creator)).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("POST", "/ops");
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(creator.clone())));
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_order(&world, kept, "sending", None).await;
        assert!(!is_canceled(&world, kept).await);

        payment.seen(&world, None, now()).await;
        // It holds up what this buyer gets next.
        let next = shop_order(&world, &creator, &buyer, "next", HOUR).await;
        orders.send(&creator).await.unwrap();
        assert_order(&world, next, "sending", None).await;
        let requests = world.setups.feeds.host().requests();
        let send_again = async || {
            let undelivered = requests.undelivered(&creator).await.unwrap();
            orders.send_again(&creator, undelivered).await
        };
        send_again().await.unwrap();
        assert!(references(&buyer.requests().await).is_empty());

        // Once the server knows what became of it, it is withdrawn.
        world.setups.feeds.read(&creator).await.unwrap();
        orders.send(&creator).await.unwrap();
        give(&world, &orders, &creator).await;
        send_again().await.unwrap();
        assert_eq!(references(&buyer.requests().await), ["next"]);
        assert_states(&world, &creator, &[(kept, "canceled")]).await;
        world.database.cleanup().await;
    });
}

/// The order would stay open, although its buyer can still be told.
#[test]
fn a_switch_waits_until_what_became_of_a_request_is_recorded() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [order] = offer(&world, &orders, &creator, &buyer, ["order"]).await;
        forget_sending(&world, &[order]).await;
        let before = world.stored(&creator).await;
        let pool = world.database.pool();
        sqlx::query("ALTER TABLE outbox ADD CONSTRAINT trouble CHECK (request_hash IS NULL)")
            .execute(pool)
            .await
            .unwrap();
        seller.account = account(1);
        let mut setup = world.begin(Some(&creator)).await;
        let connected = world.approve(&mut seller, &mut setup).await;
        assert_eq!(connected, Err(SellerSetupError::Unavailable));
        assert_eq!(world.stored(&creator).await, before);
        assert_order(&world, order, "sending", None).await;

        sqlx::query("ALTER TABLE outbox DROP CONSTRAINT trouble")
            .execute(pool)
            .await
            .unwrap();
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(creator.clone())));
        assert_states(&world, &creator, &[(order, "canceled")]).await;
        give(&world, &orders, &creator).await;
        assert_eq!(shown(&mut buyer, "order").await, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

#[test]
fn a_switch_does_not_wait_for_a_request_whose_payment_has_been_seen() {
    run(async |world| {
        let (mut seller, buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [order] = offer(&world, &orders, &creator, &buyer, ["order"]).await;
        forget_sending(&world, &[order]).await;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        let pool = world.database.pool();
        sqlx::query("ALTER TABLE outbox ADD CONSTRAINT trouble CHECK (request_hash IS NULL)")
            .execute(pool)
            .await
            .unwrap();
        seller.account = account(1);
        world.connect_again(&mut seller).await;
        assert_order(&world, order, "sending", None).await;

        sqlx::query("ALTER TABLE outbox DROP CONSTRAINT trouble")
            .execute(pool)
            .await
            .unwrap();
        world.setups.feeds.read(&creator).await.unwrap();
        orders.send(&creator).await.unwrap();
        assert_order(&world, order, "delivered", Some("proposed")).await;
        payment.seen(&world, Some(1), now()).await;
        let status = shop_status(&world, &creator, order).await;
        assert_eq!(status, ["accepted", "confirmed"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_that_is_recorded_first_keeps_its_order() {
    run(async |world| {
        let (mut seller, buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [order] = offer(&world, &orders, &creator, &buyer, ["order"]).await;
        seller.account = account(1);
        let mut setup = world.begin(Some(&creator)).await;
        world.answer(&mut seller, &setup).await;

        // The payment is being recorded, and the switch waits for that.
        let mut lock = world.database.pool().begin().await.unwrap();
        sqlx::query("LOCK TABLE marketplace_timely_amount_matched_outpoints IN SHARE MODE")
            .execute(&mut *lock)
            .await
            .unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        let ((), connected, ()) = tokio::join!(
            payment.seen(&world, Some(0), now()),
            async {
                waiting(&world, 1).await;
                Box::pin(world.setups.complete(&mut setup, WAIT)).await
            },
            async {
                waiting(&world, 2).await;
                lock.commit().await.unwrap();
            }
        );
        assert_eq!(connected, Ok(Some(creator.clone())));
        assert!(!is_canceled(&world, order).await);
        assert_states(&world, &creator, &[(order, "proposed")]).await;
        world.database.cleanup().await;
    });
}

/// Whoever records that takes the lock of the order first, and then the one of the app.
#[test]
fn the_switch_waits_while_a_receipt_is_recorded() {
    run(async |world| {
        let (mut seller, buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [order] = offer(&world, &orders, &creator, &buyer, ["order"]).await;
        seller.account = account(1);
        let mut setup = world.begin(Some(&creator)).await;
        world.answer(&mut seller, &setup).await;

        let mut receipt = world.database.pool().begin().await.unwrap();
        let row = "SELECT 1 FROM outbox WHERE marketplace_preparation_id = $1 FOR UPDATE";
        let row = sqlx::query(row).bind(order);
        row.execute(&mut *receipt).await.unwrap();
        let (connected, ()) = tokio::join!(world.setups.complete(&mut setup, WAIT), async {
            waiting(&world, 1).await;
            let app = sqlx::query("SELECT 1 FROM seller_apps FOR UPDATE");
            app.execute(&mut *receipt).await.unwrap();
            receipt.commit().await.unwrap();
        });
        assert_eq!(connected, Ok(Some(creator.clone())));
        assert_states(&world, &creator, &[(order, "canceled")]).await;
        world.database.cleanup().await;
    });
}

#[test]
fn the_addresses_of_an_account_go_on_where_they_stopped() {
    run(async |world| {
        let (mut seller, buyer, _) = market(&world).await;
        let creator = seller.creator.clone();
        let mut order = 0;
        // The account, its first new address, and how many orders take one.
        for (index, first, orders) in [(0, 0, 2), (1, 0, 0), (0, 2, 1), (1, 0, 1), (0, 3, 0)] {
            seller.account = account(index);
            world.connect_again(&mut seller).await;
            // As after a crash before the first order.
            let stored = world.stored(&creator).await.unwrap();
            assert_eq!(
                stored.bitcoin_account,
                Some(stored_account(&seller.account))
            );
            assert_eq!(world.next_address().await, first);
            for _ in 0..orders {
                order += 1;
                shop_order(&world, &creator, &buyer, &format!("order {order}"), HOUR).await;
            }
            assert_eq!(world.next_address().await, first + orders);
        }
        world.database.cleanup().await;
    });
}

/// The server didn't note which addresses belong to the accounts that a seller left on Paykit v0.1.
#[test]
fn the_addresses_go_on_after_a_switch_on_paykit_v01() {
    run(async |world| {
        let mut seller = world.seller("seller", 1).await;
        world.add_seller(&seller).await;
        world.set_next_address(7).await;
        for statement in [
            "UPDATE creators SET bitcoin_account_generation = 1",
            "INSERT INTO creator_bitcoin_account_rotations
                 (id, creator_id, from_generation, to_generation)
             SELECT gen_random_uuid(), id, 0, 1 FROM creators",
        ] {
            let statement = sqlx::query(statement);
            statement.execute(world.database.pool()).await.unwrap();
        }
        world.connect_again(&mut seller).await;
        for index in [0, 2, 1] {
            seller.account = account(index);
            world.connect_again(&mut seller).await;
            assert_eq!(world.next_address().await, 7);
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_from_v01_can_bring_another_account() {
    run(async |world| {
        let buyer = world.buyer("buyer").await;
        let mut seller = world.seller("seller", 0).await;
        world.add_seller(&seller).await;
        let creator = seller.creator.clone();
        // Nobody can cancel what went out, or may have gone out, on Paykit v0.1.
        let older = shop_order(&world, &creator, &buyer, "older", HOUR).await;
        sqlx::query(
            "UPDATE outbox SET status = 'handed_off', sdk_outbound_message_id = '1',
                 sdk_event_id = id::text, sdk_payment_request_id = id::text",
        )
        .execute(world.database.pool())
        .await
        .unwrap();
        let tried = shop_order(&world, &creator, &buyer, "tried", HOUR).await;
        sqlx::query("UPDATE outbox SET status = 'handed_off' WHERE status = 'queued'")
            .execute(world.database.pool())
            .await
            .unwrap();
        let unsent = shop_order(&world, &creator, &buyer, "unsent", HOUR).await;
        let prepared = prepared_order(&world, &creator, &buyer, "prepared").await;

        seller.account = account(1);
        world.connect(&mut seller).await;
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(1))));
        assert_eq!(world.next_address().await, 0);
        assert_order(&world, older, "handed_off", None).await;
        assert_order(&world, tried, "handed_off", None).await;
        assert_order(&world, unsent, "permanently_failed", None).await;
        assert_eq!(shop_status(&world, &creator, unsent).await[0], "canceled");
        let (_, status) = ask(&world, &creator, prepared, "status").await;
        assert_eq!(status["state"], "voided");
        let payment = Payment(1, &[("older", AMOUNT), ("tried", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        for id in [older, tried] {
            assert!(!is_canceled(&world, id).await);
            let status = shop_status(&world, &creator, id).await;
            assert_eq!(status, ["accepted", "confirmed"]);
        }
        world.database.cleanup().await;
    });
}

/// The seller removed the shop in Bitkit and connects it again. Its new app has the label of the
/// old one, to which the buyers can't answer any more.
#[test]
fn a_new_app_cancels_the_requests_of_the_removed_one_that_nobody_paid() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let sent = ["open", "seen", "proven", "found", "accepted"];
        let [open, seen, proven, found, accepted] =
            offer(&world, &orders, &creator, &buyer, sent).await;
        let unconfirmed = Payment(1, &[("seen", AMOUNT)]);
        unconfirmed.seen(&world, Some(0), now()).await;
        pay(&world, &mut buyer, "proven").await;
        accept(&world, &mut buyer, "accepted").await;
        // No later app of the seller can read a proof that this one hasn't read.
        world.setups.feeds.read(&creator).await.unwrap();
        forget_sending(&world, &[found]).await;
        let unsent = shop_order(&world, &creator, &buyer, "unsent", HOUR).await;
        let removed = world.apps().await[0].0;
        seller.remove(seller.app()).await;

        world.connect_again(&mut seller).await;
        assert_ne!(world.assert_one_working_app().await, removed);
        assert_eq!(world.next_address().await, 6);
        let states = [
            (open, "canceled"),
            (found, "canceled"),
            (accepted, "canceled"),
            (seen, "proposed"),
            (proven, "proof_submitted"),
        ];
        assert_states(&world, &creator, &states).await;
        orders.send(&creator).await.unwrap();
        assert_order(&world, unsent, "delivered", Some("proposed")).await;
        give(&world, &orders, &creator).await;
        for (reference, status) in [
            ("open", RequestStatus::Cancelled),
            ("found", RequestStatus::Cancelled),
            ("seen", RequestStatus::Open),
            ("unsent", RequestStatus::Open),
        ] {
            assert_eq!(shown(&mut buyer, reference).await, status, "{reference}");
        }

        // The payments that were there before still count.
        unconfirmed.seen(&world, Some(1), now()).await;
        let payment = Payment(2, &[("proven", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        give(&world, &orders, &creator).await;
        assert_eq!(receipted(&mut buyer).await, ["proven"]);
        let paid = [(seen, "accepted"), (proven, "proof_submitted")];
        assert_states(&world, &creator, &paid).await;

        // A renewal of the new app cancels nothing.
        world.connect_again(&mut seller).await;
        assert_order(&world, unsent, "delivered", Some("proposed")).await;
        assert!(!is_canceled(&world, unsent).await);
        world.database.cleanup().await;
    });
}

/// The new version can't read the state of the app before, but the seller's Dispatch still has that
/// app's records.
#[test]
fn a_new_app_goes_on_with_the_orders_of_an_app_that_cannot_be_read() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let feeds = &world.setups.feeds;
        let [paid] = offer(&world, &orders, &creator, &buyer, ["paid"]).await;
        pay(&world, &mut buyer, "paid").await;
        feeds.read(&creator).await.unwrap();
        let [late] = offer(&world, &orders, &creator, &buyer, ["late"]).await;
        let app = world.apps().await[0].0;
        feeds.close_idle(Duration::ZERO);
        world.write_other_version(app).await;

        let refused = feeds.read(&creator).await;
        assert!(matches!(refused, Err(SellerFeedError::ReconnectRequired)));
        // This one is paid and proven while no app of the seller reads it.
        pay(&world, &mut buyer, "late").await;
        let payments = Payment(1, &[("paid", AMOUNT), ("late", AMOUNT)]);
        payments.seen(&world, Some(1), now()).await;
        let states = [(paid, "proof_submitted"), (late, "accepted")];
        assert_states(&world, &creator, &states).await;

        let mut setup = world.begin(Some(&creator)).await;
        seller.remove(world.app_id(app).await).await;
        let connected = world.approve(&mut seller, &mut setup).await;
        assert_eq!(connected, Ok(Some(creator.clone())));
        assert_ne!(world.assert_one_working_app().await, app);
        assert_states(&world, &creator, &states).await;
        give(&world, &orders, &creator).await;
        assert_eq!(receipted(&mut buyer).await, ["paid"]);
        assert!(!is_canceled(&world, late).await);
        assert_eq!(references(&buyer.requests().await), ["late", "paid"]);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_of_locks_follows_the_same_rule() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let lock = lock(&creator, 'G');
        let mut ids = Vec::new();
        for reference in ["open", "seen", "accepted"] {
            ids.push(locks_order(&world, &creator, &buyer, &lock, reference).await);
        }
        orders.send(&creator).await.unwrap();
        let drained = self::lock(&creator, '0');
        ids.push(locks_order(&world, &creator, &buyer, &drained, UNSENT).await);
        let [open, seen, accepted, unsent] = ids[..] else {
            unreachable!();
        };
        let payment = Payment(1, &[("seen", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        accept(&world, &mut buyer, "accepted").await;

        seller.account = account(1);
        world.connect_again(&mut seller).await;
        for (id, canceled) in [
            (open, true),
            (unsent, true),
            (seen, false),
            (accepted, false),
        ] {
            assert_eq!(is_canceled(&world, id).await, canceled);
        }
        assert_order(&world, accepted, "delivered", Some("accepted")).await;
        orders.send(&creator).await.unwrap();
        assert_order(&world, unsent, "permanently_failed", None).await;
        give(&world, &orders, &creator).await;
        assert_eq!(shown(&mut buyer, "open").await, RequestStatus::Cancelled);
        assert_eq!(shown(&mut buyer, "seen").await, RequestStatus::Open);
        // A later payment doesn't count, as for an order of the Shop.
        let late = Payment(2, &[("open", AMOUNT)]);
        late.seen(&world, Some(1), now()).await;
        let addresses = BitcoinOrders::new(world.database.pool(), Arc::clone(&world.crypto));
        let (payer, payee) = (buyer.app.identity(), seller.identity.public());
        let address = orders::address("open");
        let found = addresses.at_address(&address, &payer, &payee).await;
        assert_eq!(found.unwrap(), Some(BitcoinOrder::Unpaid));

        let invoices = InvoiceStore::new(world.database.pool(), Arc::clone(&world.crypto));
        let bundle = parse_bundle_id(UNSENT).unwrap();
        let status = invoices.lookup(&creator, &bundle).await.unwrap().unwrap();
        assert_eq!(status.request_state().as_str(), "canceled");
        let drains = PaymentDrainStore::new(world.database.pool(), Arc::clone(&world.crypto));
        assert!(drains.create(&drained).await.unwrap().completed());
        world.database.cleanup().await;
    });
}

/// Before the readers have been told, and before the seller's app says so.
#[test]
fn locks_hears_at_once_that_sent_requests_are_canceled() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let invoices = InvoiceStore::new(world.database.pool(), Arc::clone(&world.crypto));
        let told = async |bundle| {
            let bundle = parse_bundle_id(bundle).unwrap();
            let status = invoices.lookup(&creator, &bundle).await.unwrap().unwrap();
            status.request_state().as_str()
        };
        // Of an invoice whose deadline Locks has set.
        let told_v2 = async || {
            let bundle = parse_bundle_id(DATED).unwrap();
            let status = invoices.provider_v2_status(&creator, &bundle).await;
            status.unwrap().unwrap().request_state.as_str()
        };
        let drains = PaymentDrainStore::new(world.database.pool(), Arc::clone(&world.crypto));
        let sent = [
            (lock(&creator, 'G'), PROPOSED, "proposed"),
            (lock(&creator, '0'), ACCEPTED, "accepted"),
        ];
        for (lock, bundle, _) in &sent {
            locks_order(&world, &creator, &buyer, lock, bundle).await;
        }
        locks_order_v2(&world, &creator, &buyer, &lock(&creator, '0'), DATED, 1).await;
        orders.send(&creator).await.unwrap();
        accept(&world, &mut buyer, ACCEPTED).await;
        world.setups.feeds.read(&creator).await.unwrap();
        for (_, bundle, state) in &sent {
            assert_eq!(told(bundle).await, *state);
        }
        assert_eq!(told_v2().await, "proposed");

        // The readers can't pay a request of an app that the seller has removed.
        seller.remove(seller.app()).await;
        world.connect_again(&mut seller).await;
        for (lock, bundle, _) in &sent {
            assert_eq!(told(bundle).await, "canceled");
            let drain = drains.create(lock).await.unwrap();
            assert_eq!(drain.cancellation_enqueued_count(), 0);
            assert!(drain.completed());
        }
        assert_eq!(told_v2().await, "canceled");
        give(&world, &orders, &creator).await;
        world.setups.feeds.read(&creator).await.unwrap();
        for (_, bundle, _) in &sent {
            assert_eq!(told(bundle).await, "canceled");
        }
        assert_eq!(told_v2().await, "canceled");
        assert_eq!(shown(&mut buyer, PROPOSED).await, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

/// The seller connects again in their Bitkit and shares this USDT address, or none.
async fn connect_in(
    world: &World,
    bitkit: &Paykit,
    seller: &mut SellerWallet,
    usdt_address: Option<[u8; 20]>,
) {
    let mut setup = world.begin(Some(&seller.creator)).await;
    world
        .answer_in(bitkit, seller, setup.url(), usdt_address.as_ref())
        .await;
    let connected = world.setups.complete(&mut setup, WAIT).await;
    assert_eq!(connected, Ok(Some(seller.creator.clone())));
}

/// The buyer pays the order with this reference in USDT, and the proof waits in their app.
async fn accept_in_usdt(
    world: &World,
    arbitrum: &Arbitrum,
    buyer: &mut Buyer,
    seller: &SellerWallet,
    reference: &str,
) {
    let request = request_of(buyer, reference).await;
    let payer = Account::new(1);
    let transfer = arbitrum.transfer(&payer, account_of(&request), PRICE, now());
    let (from, to) = (buyer.app.identity(), seller.identity.public());
    world.rail.set_next_proof(payer.proof(&from, &to, transfer));
    world.dispatch.unreachable_after("POST", "/inbox", 1);
    buyer.try_pay(&request).await.unwrap();
    assert_eq!(world.dispatch.faults_left(), 0);
}

#[test]
fn another_usdt_address_ends_the_open_orders_that_name_the_old_one() {
    run(async |mut world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let arbitrum = Arbitrum::start().await;
        pay_with(&world, USDT_ENDPOINT);
        world.setups.usdt = true;
        let bitkit = world.sellers_bitkit(&mut seller).await;
        let stored = async |index, address: [u8; 20]| {
            let stored = world.stored(&creator).await.unwrap();
            let expected = stored_account(&account(index));
            assert_eq!(stored.bitcoin_account, Some(expected));
            let expected = UsdtAddress::from_bytes(&address).unwrap();
            assert_eq!(stored.usdt_address, Some(expected));
        };
        connect_in(&world, &bitkit, &mut seller, Some([0x22; 20])).await;
        stored(0, [0x22; 20]).await;

        let bitcoin = shop_order(&world, &creator, &buyer, "bitcoin", HOUR).await;
        let both = usdt_order(&world, &creator, &buyer, "both").await;
        let dollars = usdt_only_order(&world, &creator, &buyer, "dollars").await;
        let lock = lock(&creator, 'G');
        let locks = locks_usdt_order(&world, &creator, &buyer, &lock, "locks").await;
        let accepted = usdt_only_order(&world, &creator, &buyer, "accepted").await;
        orders.send(&creator).await.unwrap();
        // An approval without an address leaves it as it is.
        connect_in(&world, &bitkit, &mut seller, None).await;
        stored(0, [0x22; 20]).await;
        for id in [bitcoin, both, dollars, locks, accepted] {
            assert!(!is_canceled(&world, id).await);
        }
        accept_in_usdt(&world, &arbitrum, &mut buyer, &seller, "accepted").await;
        let unsent = usdt_only_order(&world, &creator, &buyer, "unsent").await;

        connect_in(&world, &bitkit, &mut seller, Some([0x33; 20])).await;
        stored(0, [0x33; 20]).await;
        // The account is still the same, and three of the orders have an address of it.
        assert_eq!(world.next_address().await, 3);
        assert!(is_canceled(&world, locks).await);
        let states = [
            (bitcoin, "proposed"),
            (both, "canceled"),
            (dollars, "canceled"),
            (unsent, "canceled"),
            (accepted, "accepted"),
        ];
        assert_states(&world, &creator, &states).await;
        give(&world, &orders, &creator).await;
        assert_eq!(shown(&mut buyer, "dollars").await, RequestStatus::Cancelled);
        assert_eq!(shown(&mut buyer, "bitcoin").await, RequestStatus::Open);

        // The accepted one is paid at the old address.
        buyer.app.flush().await.unwrap();
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;
        orders.give(&creator).await.unwrap();
        assert!(seen(&world, &creator, accepted).await.paid);
        assert_eq!(receipted(&mut buyer).await, ["accepted"]);

        // Another account leaves the orders in USDT alone, and the address.
        let dollars = usdt_only_order(&world, &creator, &buyer, "dollars 2").await;
        let both = usdt_order(&world, &creator, &buyer, "both 2").await;
        orders.send(&creator).await.unwrap();
        seller.account = account(1);
        connect_in(&world, &bitkit, &mut seller, None).await;
        stored(1, [0x33; 20]).await;
        let states = [
            (bitcoin, "canceled"),
            (both, "canceled"),
            (dollars, "proposed"),
        ];
        assert_states(&world, &creator, &states).await;

        // Both at once.
        let bitcoin = shop_order(&world, &creator, &buyer, "bitcoin 3", HOUR).await;
        orders.send(&creator).await.unwrap();
        seller.account = account(2);
        connect_in(&world, &bitkit, &mut seller, Some([0x44; 20])).await;
        stored(2, [0x44; 20]).await;
        assert_states(
            &world,
            &creator,
            &[(bitcoin, "canceled"), (dollars, "canceled")],
        )
        .await;
        world.database.cleanup().await;
    });
}

/// The reader can pay such an invoice in USDT or in Bitcoin, so a change of either ends it.
#[test]
fn an_invoice_of_locks_in_usdt_follows_the_same_rule() {
    let address = Some([0x33; 20]);
    // The account and the address that the creator shares next, and whether Locks sets the deadline.
    for (index, usdt_address, dated) in [
        (0, address, false),
        (0, address, true),
        (1, None, false),
        (1, None, true),
    ] {
        run(async move |mut world| {
            let (mut seller, mut buyer, orders) = market(&world).await;
            let creator = seller.creator.clone();
            let arbitrum = Arbitrum::start().await;
            pay_with(&world, USDT_ENDPOINT);
            world.setups.usdt = true;
            let bitkit = world.sellers_bitkit(&mut seller).await;
            connect_in(&world, &bitkit, &mut seller, Some([0x22; 20])).await;
            let lock = lock(&creator, 'G');
            let invoice = async |buyer: &Buyer, bundle| {
                if dated {
                    locks_usdt_order_v2(&world, &creator, buyer, &lock, bundle).await
                } else {
                    locks_usdt_order(&world, &creator, buyer, &lock, bundle).await
                }
            };
            let invoices = orders::invoices(&world);
            let told = async |bundle| {
                let bundle = parse_bundle_id(bundle).unwrap();
                if dated {
                    let status = invoices.provider_v2_status(&creator, &bundle).await;
                    let status = status.unwrap().unwrap();
                    (status.request_state.as_str(), status.payment_state)
                } else {
                    let status = invoices.lookup(&creator, &bundle).await.unwrap().unwrap();
                    let payment = status.payment_state().as_str();
                    (status.request_state().as_str(), payment)
                }
            };
            for bundle in [PROPOSED, ACCEPTED] {
                invoice(&buyer, bundle).await;
            }
            orders.send(&creator).await.unwrap();
            accept_in_usdt(&world, &arbitrum, &mut buyer, &seller, ACCEPTED).await;
            let unsent = invoice(&buyer, UNSENT).await;

            seller.account = account(index);
            connect_in(&world, &bitkit, &mut seller, usdt_address).await;
            for bundle in [PROPOSED, UNSENT] {
                assert_eq!(told(bundle).await, ("canceled", "undetected"));
            }
            assert_eq!(told(ACCEPTED).await, ("accepted", "undetected"));
            let drains = PaymentDrainStore::new(world.database.pool(), Arc::clone(&world.crypto));
            let drain = async || {
                let drain = drains.create(&lock).await.unwrap();
                (drain.accepted_count(), drain.terminal_count())
            };
            assert_eq!(drain().await, (1, 2));
            orders.send(&creator).await.unwrap();
            assert_order(&world, unsent, "permanently_failed", None).await;
            give(&world, &orders, &creator).await;
            assert_eq!(shown(&mut buyer, PROPOSED).await, RequestStatus::Cancelled);
            let requests = buyer.requests().await;
            assert_eq!(references(&requests), [PROPOSED, ACCEPTED]);

            // The accepted one is paid at the old address.
            buyer.app.flush().await.unwrap();
            world.setups.feeds.read(&creator).await.unwrap();
            look(&world, &arbitrum).await;
            assert_eq!(drain().await, (1, 2));
            give(&world, &orders, &creator).await;
            assert_eq!(told(ACCEPTED).await, ("accepted", "confirmed"));
            assert_eq!(drain().await, (0, 3));
            assert_eq!(receipted(&mut buyer).await, [ACCEPTED]);
            world.database.cleanup().await;
        });
    }
}

/// Lets every creator through: what is under test comes after.
struct AnySession;

#[async_trait]
impl SessionValidator for AnySession {
    async fn validate(&self, _: &CreatorPubky) -> Result<(), SessionValidationError> {
        Ok(())
    }
}

/// Reads where the money goes, and holds the first request there until the test lets it go on.
struct HeldReceiving {
    sellers: SellerApps,
    held: AtomicBool,
    read: Notify,
    go_on: Notify,
}

#[async_trait]
impl CreatorReceivingProvider for HeldReceiving {
    async fn receiving(
        &self,
        creator: &CreatorPubky,
    ) -> Result<ReceivingDetails, PersistenceError> {
        let receiving = CreatorReceivingProvider::receiving(&self.sellers, creator).await;
        if !self.held.swap(true, Ordering::SeqCst) {
            self.read.notify_one();
            self.go_on.notified().await;
        }
        receiving
    }
}

/// Locks ends a purchase for good when it hears of a conflict, so it has to ask again instead.
#[test]
fn an_invoice_for_a_lock_never_names_the_usdt_address_that_the_creator_is_leaving() {
    run(async |mut world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        pay_with(&world, USDT_ENDPOINT);
        world.setups.usdt = true;
        let bitkit = world.sellers_bitkit(&mut seller).await;
        connect_in(&world, &bitkit, &mut seller, Some([0x22; 20])).await;

        let receiving = Arc::new(HeldReceiving {
            sellers: world.setups.feeds.host().apps().clone(),
            held: AtomicBool::new(false),
            read: Notify::new(),
            go_on: Notify::new(),
        });
        let config = world.config();
        let service = ProviderV2Service::new(
            Arc::new(AnySession),
            Arc::new(world.setups.feeds.host().clone()),
            Arc::clone(&receiving) as _,
            orders::invoices(&world),
            config.paykit.app_id.clone(),
            BitcoinNetwork::Regtest,
        )
        .with_usdt(true);
        let router = provider_v2_router(Arc::new(service))
            .layer(Extension(Arc::new(SignedServiceAuth::from_config(&config))));
        let deadline = (now() + HOUR).replace_nanosecond(0).unwrap();
        let body = serde_json_canonicalizer::to_vec(&json!({
            "bundle_id": UNSENT,
            "lock_resource": lock(&creator, 'G').to_string(),
            "reader": buyer.reader.to_string(),
            "deadline": deadline.format(&Rfc3339).unwrap(),
            "payment": {
                "recipient_pubky": creator.to_string(),
                "amount": "5000000",
                "asset": "USDT",
                "minimum_confirmations": 1,
            },
        }))
        .unwrap();
        let ask = async || {
            let key = SigningKey::from_bytes(&SHOP_KEY);
            let signature = key.sign(&signature_preimage("POST", "/v2/invoices", &body));
            let request = Request::post("/v2/invoices")
                .header(
                    "X-Paykit-Signature",
                    URL_SAFE_NO_PAD.encode(signature.to_bytes()),
                )
                .body(Body::from(body.clone()))
                .unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            let status = response.status();
            let answer = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
            (status, serde_json::from_slice::<Value>(&answer).unwrap())
        };

        let ((status, answer), ()) = tokio::join!(ask(), async {
            let read = tokio::time::timeout(Duration::from_secs(60), receiving.read.notified());
            read.await.expect("the request reads where the money goes");
            connect_in(&world, &bitkit, &mut seller, Some([0x33; 20])).await;
            receiving.go_on.notify_one();
        });
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(answer["error"]["code"], "dependency_unavailable");

        let (status, answer) = ask().await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        orders.send(&creator).await.unwrap();
        let reference = world.crypto.locks_payment_reference(&creator, UNSENT);
        let request = request_of(&mut buyer, &reference).await;
        assert_eq!(account_of(&request), Address::repeat_byte(0x33));
        world.database.cleanup().await;
    });
}

/// The buyer hasn't heard of the switch yet. The Shop learns whom to pay back.
#[test]
fn a_usdt_payment_that_crosses_the_switch_can_be_paid_back() {
    run(async |mut world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let arbitrum = Arbitrum::start().await;
        pay_with(&world, USDT_ENDPOINT);
        world.setups.usdt = true;
        let bitkit = world.sellers_bitkit(&mut seller).await;
        connect_in(&world, &bitkit, &mut seller, Some([0x22; 20])).await;
        let id = usdt_only_order(&world, &creator, &buyer, "order").await;
        orders.send(&creator).await.unwrap();
        let request = request_of(&mut buyer, "order").await;
        connect_in(&world, &bitkit, &mut seller, Some([0x33; 20])).await;

        let payer = Account::new(1);
        let transfer = arbitrum.transfer(&payer, account_of(&request), PRICE, now());
        report_transfer(&world, &mut buyer, &seller, "order", &payer, transfer).await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;
        give(&world, &orders, &creator).await;
        assert_states(&world, &creator, &[(id, "canceled")]).await;
        assert!(!seen(&world, &creator, id).await.paid);
        assert!(receipted(&mut buyer).await.is_empty());
        let (_, status) = ask(&world, &creator, id, "status").await;
        let sender = format!("{:#x}", payer.address());
        assert_eq!(status["usdt_arbitrum"]["payment_address"], sender);
        world.database.cleanup().await;
    });
}

/// Everybody's Homeserver. That of one identity can be away.
struct Homeservers {
    files: Arc<dyn HomeserverReader>,
    away: Arc<Mutex<Option<[u8; 32]>>>,
}

impl HomeserverReader for Homeservers {
    fn get(
        &self,
        identity: [u8; 32],
        path: String,
        limit_ms: Option<u64>,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        if *self.away.lock().unwrap() == Some(identity) {
            return Box::pin(async { Err(TransportError::Timeout) });
        }
        self.files.get(identity, path, limit_ms)
    }
}

/// How a seller ends their open requests.
enum Change {
    UsdtAddress,
    BitcoinAccount,
    NewApp,
}

/// The app can't take in a proof while the Homeserver of the buyer is away. They paid before the
/// change, so the seller has the money and decides. A lock doesn't open by itself.
fn a_usdt_proof_waits_during(change: Change) {
    run(async move |mut world| {
        let away = Arc::<Mutex<_>>::default();
        let homeservers = Homeservers {
            files: Arc::clone(world.dispatch.files()) as _,
            away: Arc::clone(&away),
        };
        let host = world.host_reading(Arc::new(homeservers));
        world.setups.feeds = Arc::new(SellerFeeds::new(host));
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let app = seller.app();
        let arbitrum = Arbitrum::start().await;
        pay_with(&world, USDT_ENDPOINT);
        world.setups.usdt = true;
        let mut bitkit = world.sellers_bitkit(&mut seller).await;
        connect_in(&world, &bitkit, &mut seller, Some([0x22; 20])).await;
        let order = usdt_order(&world, &creator, &buyer, "order").await;
        let lock = lock(&creator, 'G');
        locks_usdt_order_v2(&world, &creator, &buyer, &lock, PROPOSED).await;
        orders.send(&creator).await.unwrap();
        let invoices = orders::invoices(&world);
        let told = async || {
            let bundle = parse_bundle_id(PROPOSED).unwrap();
            let status = invoices.provider_v2_status(&creator, &bundle).await;
            let status = status.unwrap().unwrap();
            let paid_on_time = status.usdt_arbitrum.map(|usdt| usdt.paid_on_time);
            let request = status.request_state.as_str();
            (request, status.payment_state, paid_on_time)
        };

        let payers = [1, 2].map(Account::new);
        let mut sent = Vec::new();
        for (payer, reference) in payers.iter().zip(["order", PROPOSED]) {
            let request = request_of(&mut buyer, reference).await;
            sent.push(arbitrum.transfer(payer, account_of(&request), PRICE, now()));
        }
        // The app knows the buyer's identity document for ten minutes.
        world.dispatch.advance_ms(11 * 60_000);
        *away.lock().unwrap() = Some(buyer.app.identity());
        for ((payer, reference), transfer) in payers.iter().zip(["order", PROPOSED]).zip(sent) {
            report_transfer(&world, &mut buyer, &seller, reference, payer, transfer).await;
        }
        world.setups.feeds.read(&creator).await.unwrap();
        assert_states(&world, &creator, &[(order, "proposed")]).await;
        assert_eq!(told().await, ("proposed", "undetected", None));

        match change {
            Change::UsdtAddress => {
                connect_in(&world, &bitkit, &mut seller, Some([0x33; 20])).await;
            }
            Change::BitcoinAccount => {
                seller.account = account(1);
                connect_in(&world, &bitkit, &mut seller, None).await;
            }
            Change::NewApp => {
                seller.remove(app).await;
                connect_in(&world, &bitkit, &mut seller, None).await;
            }
        }
        assert_eq!(told().await, ("canceled", "undetected", None));

        *away.lock().unwrap() = None;
        let settle = async || {
            orders.read(&creator).await;
            look(&world, &arbitrum).await;
            give(&world, &orders, &creator).await;
        };
        settle().await;
        if let Change::NewApp = change {
            // The new app can't read what the buyer sent before. The seller's Bitkit can, and puts
            // it into the records that all of their apps share.
            assert_eq!(seen(&world, &creator, order).await.usdt, None);
            read_all(&mut bitkit).await;
            settle().await;
        }
        assert_eq!(told().await, ("canceled", "confirmed", Some(false)));
        assert!(receipted(&mut buyer).await.is_empty());
        let for_the_seller = Seen {
            payment_state: "confirmed".into(),
            paid: false,
            usdt: Some(SeenTransfer {
                units: PRICE.to_string(),
                confirmed: true,
                amount_matched: false,
                paid_on_time: false,
                finalized: false,
                not_credited: Some("request_ended".into()),
            }),
        };
        assert_eq!(seen(&world, &creator, order).await, for_the_seller);
        let (_, status) = ask(&world, &creator, order, "status").await;
        let sender = format!("{:#x}", payers[0].address());
        assert_eq!(status["usdt_arbitrum"]["payment_address"], sender);
        world.database.cleanup().await;
    });
}

#[test]
fn a_usdt_proof_that_waits_during_a_change_of_the_address_is_for_the_seller_to_decide() {
    a_usdt_proof_waits_during(Change::UsdtAddress);
}

#[test]
fn a_usdt_proof_that_waits_during_a_change_of_the_account_is_for_the_seller_to_decide() {
    a_usdt_proof_waits_during(Change::BitcoinAccount);
}

#[test]
fn a_usdt_proof_that_waits_during_a_change_of_the_app_is_for_the_seller_to_decide() {
    a_usdt_proof_waits_during(Change::NewApp);
}

/// It sells for the seller under its own label, and holds no right to say where money goes.
#[test]
fn another_shop_of_the_seller_cannot_state_an_account() {
    run(async |world| {
        let (mut seller, buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [open] = offer(&world, &orders, &creator, &buyer, ["open"]).await;
        let before = world.stored(&creator).await;
        let other = world.other_shop(&mut seller).await;
        let mut setup = world.begin(Some(&creator)).await;
        let message = signed_account(other.app(), setup.url(), &account(1), None).unwrap();
        post_message(&world.http, setup.url(), &message)
            .await
            .unwrap();
        world.approve_only(&mut seller, &setup).await;
        world.dispatch.advance_ms(1_000);
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Err(SellerSetupError::InvalidAccount));
        assert_eq!(world.stored(&creator).await, before);
        let unchanged = ("delivered".to_owned(), Some("proposed".to_owned()));
        assert_eq!(order(&world, open).await, unchanged);
        assert!(!is_canceled(&world, open).await);
        world.database.cleanup().await;
    });
}
