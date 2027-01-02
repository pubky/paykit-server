//! Sending to each buyer apart from the rest: what happens while a buyer is looked up on a
//! Homeserver that doesn't answer yet, or while the seller's own Dispatch doesn't answer.
#![recursion_limit = "256"]

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use axum::http::StatusCode;
use homeservers::Homeservers;
use orders::{
    AMOUNT, HOUR, Orders, Payment, ask, assert_order, market, now, order, owed, pass_pause, pay,
    receipted, receipts, references, shop, shop_order, shop_status, wait_for,
};
use paykit_sdk_v02::{PaykitError, RequestStatus, ResendSelection};
use paykit_server::{
    application::marketplace_preparation::PrepareMarketplaceRequest,
    config::BitcoinNetwork,
    domain::{
        invoice::CriterionAsset,
        locks::{CreatorPubky, parse_reader},
    },
    seller_app::SellerAppError,
    seller_connections::seller_preparation,
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_orders::SellerOrders,
};
use pubky_dispatch_client::{
    app::{AppError, Delivery},
    transport::TransportError,
};
use sellers::{Buyer, SellerWallet, World, at_once, run, soon};
use silent_dispatch::SilentDispatch;
use uuid::Uuid;

mod common;
#[path = "fixtures/homeservers.rs"]
mod homeservers;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/silent_dispatch.rs"]
mod silent_dispatch;

/// The name under which Paykit keeps its state in an app.
const PAYKIT: &str = "paykit";
/// By then a feed that couldn't be read is read again.
const READ_AGAIN: Duration = Duration::from_secs(3);

/// The buyer asks for all that the seller's app has sent them since then. It queues that again with its
/// next read.
async fn ask_again_for(buyer: &mut Buyer, seller: &SellerWallet, since_ms: u64) {
    let since = ResendSelection::default().with_accepted_from_ms(since_ms);
    let asked = buyer.app.request_resend(seller.identity.public(), since);
    asked.await.unwrap();
}

/// The IDs of the messages that the seller's app still has to send.
async fn queued(orders: &Orders, creator: &CreatorPubky) -> Vec<String> {
    let queued = orders.feeds().with(creator, |paykit| {
        Box::pin(async { Ok(paykit.app().queued_messages(PAYKIT).await?) })
    });
    let queued = queued.await.unwrap();
    queued.into_iter().map(|message| message.msg_id).collect()
}

/// Whether the buyer's Dispatch has taken this message from the seller's app.
async fn has_arrived(orders: &Orders, creator: &CreatorPubky, message: String) -> bool {
    let delivery = orders.feeds().with(creator, move |paykit| {
        Box::pin(async move { Ok(paykit.app().delivery(&message).await?) })
    });
    matches!(delivery.await.unwrap(), Some(Delivery::Accepted { .. }))
}

/// A connected seller and a buyer who has allowed them, whose Homeserver doesn't answer from now on.
async fn silent_market(world: &mut World) -> (SellerWallet, Buyer, Orders, Arc<Homeservers>) {
    let (seller, buyer, _) = market(world).await;
    let homeservers = Homeservers::new(world);
    let host = world.host_reading(Arc::clone(&homeservers) as _);
    world.setups.feeds = Arc::new(SellerFeeds::new(host));
    let orders = Orders::new(Arc::clone(&world.setups.feeds));
    homeservers.silence(&buyer);
    (seller, buyer, orders, homeservers)
}

/// Sends the seller's orders, and returns once their buyer is being looked up.
async fn send(orders: &Orders, creator: &CreatorPubky, homeservers: &Homeservers) {
    SellerOrders::send(orders, creator).await.unwrap();
    homeservers.until(true).await;
}

/// The buyer's Homeserver answers at last. Returns once everything that waited for it is done.
async fn answer(orders: &Orders, buyer: &Buyer, homeservers: &Homeservers) {
    homeservers.restore(buyer);
    homeservers.give_up();
    orders.feeds().wait_until_sent().await;
}

/// Every look-up of a silent buyer takes too long, until the app has nothing left to send.
async fn give_up_on_all(orders: &Orders, homeservers: &Homeservers) {
    let sent = orders.feeds().wait_until_sent();
    let give_up = async {
        loop {
            homeservers.give_up();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let done = async {
        tokio::select! {
            () = sent => {}
            () = give_up => {}
        }
    };
    soon("every buyer's turn", done).await;
}

async fn failures(world: &World, id: Uuid) -> i32 {
    sqlx::query_scalar(
        "SELECT failure_count FROM outbox
         WHERE COALESCE(marketplace_preparation_id, invoice_id) = $1",
    )
    .bind(id)
    .fetch_one(world.database.pool())
    .await
    .unwrap()
}

#[test]
fn an_order_canceled_while_its_buyer_is_looked_up_never_goes_out() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        send(&orders, creator, &homeservers).await;
        assert_order(&world, id, "sent", Some("proposed")).await;
        let (status, answered) = ask(&world, creator, id, "cancel").await;
        assert_eq!(status, StatusCode::OK, "{answered}");
        assert_eq!(shop_status(&world, creator, id).await[0], "canceled");

        answer(&orders, &buyer, &homeservers).await;
        assert_eq!(buyer.requests().await, []);
        orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        shop_order(&world, creator, &buyer, "next", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_eq!(references(&buyer.requests().await), ["next"]);
        world.database.cleanup().await;
    });
}

/// Whoever got the request now would pay twice.
#[test]
fn an_order_paid_while_its_buyer_is_looked_up_never_goes_out() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        shop_order(&world, creator, &buyer, "order", HOUR).await;
        send(&orders, creator, &homeservers).await;
        // The payment can still be replaced, so the request can't be canceled yet.
        let payment = [("order", AMOUNT)];
        let payment = Payment(1, &payment);
        payment.seen(&world, Some(0), now()).await;
        answer(&orders, &buyer, &homeservers).await;
        assert_eq!(buyer.requests().await, []);

        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        shop_order(&world, creator, &buyer, "next", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_eq!(references(&buyer.requests().await), ["next"]);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_paid_in_a_block_while_its_buyer_is_looked_up_never_goes_out() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        shop_order(&world, creator, &buyer, "order", HOUR).await;
        shop_order(&world, creator, &buyer, "next", HOUR).await;
        send(&orders, creator, &homeservers).await;
        let payment = [("order", AMOUNT)];
        Payment(1, &payment).seen(&world, Some(1), now()).await;
        answer(&orders, &buyer, &homeservers).await;
        assert_eq!(references(&buyer.requests().await), ["next"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_who_connects_again_while_a_buyer_is_looked_up_sends_the_request_once() {
    run(async |mut world| {
        let (mut seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = seller.creator.clone();
        let id = shop_order(&world, &creator, &buyer, "order", HOUR).await;
        send(&orders, &creator, &homeservers).await;
        world.connect_again(&mut seller).await;
        assert!(homeservers.keep_waiting());
        answer(&orders, &buyer, &homeservers).await;
        assert_order(&world, id, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

/// Its buyer asks for their request again, and the app reads that when the seller connects.
#[test]
fn what_an_app_finds_to_send_as_its_seller_connects_goes_out() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        ask_again_for(&mut buyer, &seller, 0).await;

        world.dispatch.lose_answer("POST", "/inbox");
        world.connect_again(&mut seller).await;
        orders.feeds().wait_until_sent().await;
        assert_eq!(world.dispatch.faults_left(), 0);
        world.database.cleanup().await;
    });
}

/// The seller may never get another order with which it would go out.
#[test]
fn what_stays_in_the_app_goes_out_with_a_later_read() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        shop_order(&world, creator, &buyer, "order", 24 * HOUR).await;
        orders.send(creator).await.unwrap();
        let feeds = orders.feeds();
        feeds.wait_until_sent().await;
        ask_again_for(&mut buyer, &seller, 0).await;
        world.dispatch.unreachable("POST", "/inbox");
        feeds.read(creator).await.unwrap();
        feeds.wait_until_sent().await;
        assert_eq!(world.dispatch.faults_left(), 0);

        // The app stays open.
        world.dispatch.unreachable("POST", "/inbox");
        feeds.read(creator).await.unwrap();
        feeds.wait_until_sent().await;
        assert_eq!(world.dispatch.faults_left(), 1);
        world.dispatch.advance_ms(60 * 60 * 1000);
        feeds.read(creator).await.unwrap();
        feeds.wait_until_sent().await;
        assert_eq!(world.dispatch.faults_left(), 0);

        // The app is closed, and nobody uses it until the next day.
        world.dispatch.unreachable("POST", "/inbox");
        feeds.close_idle(Duration::ZERO);
        let day = sqlx::query("UPDATE seller_apps SET read_at = read_at - INTERVAL '1 day'");
        day.execute(world.database.pool()).await.unwrap();
        feeds.read_quiet_sellers().await.unwrap();
        feeds.wait_until_sent().await;
        assert_eq!(world.dispatch.faults_left(), 0);

        let left = queued(&orders, creator).await;
        assert_eq!(left.len(), 1);
        world.dispatch.advance_ms(60 * 60 * 1000);
        orders.read(creator).await;
        assert!(queued(&orders, creator).await.is_empty());
        assert!(has_arrived(&orders, creator, left[0].clone()).await);
        world.database.cleanup().await;
    });
}

#[test]
fn what_goes_out_again_changes_no_order() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let paid = shop_order(&world, creator, &buyer, "paid", 24 * HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "paid").await;
        let payment = Payment(1, &[("paid", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        let canceled = shop_order(&world, creator, &buyer, "canceled", 24 * HOUR).await;
        let open = shop_order(&world, creator, &buyer, "open", 24 * HOUR).await;
        orders.send(creator).await.unwrap();
        ask(&world, creator, canceled, "cancel").await;
        orders.read(creator).await;
        orders.give(creator).await.unwrap();
        orders.read(creator).await;

        let states = async |buyer: &mut Buyer| {
            let requests = buyer.requests().await;
            let states = requests.into_iter().map(|it| (it.record, it.status));
            let states: Vec<_> = states.collect();
            let mut answers = Vec::new();
            for id in [paid, canceled, open] {
                let order = order(&world, id).await;
                answers.push((
                    order,
                    owed(&world, id).await,
                    shop_status(&world, creator, id).await,
                ));
            }
            (states, answers, receipts(buyer).await)
        };
        let before = states(&mut buyer).await;
        assert_eq!(receipted(&mut buyer).await, ["paid"]);
        ask_again_for(&mut buyer, &seller, 0).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.read(creator).await;
        assert_eq!(world.dispatch.faults_left(), 0);
        let left = queued(&orders, creator).await;
        assert!(!left.is_empty());
        for _ in 0..2 {
            world.dispatch.advance_ms(60 * 60 * 1000);
            orders.read(creator).await;
            assert!(queued(&orders, creator).await.is_empty());
            assert_eq!(states(&mut buyer).await, before);
        }
        for message in left {
            assert!(has_arrived(&orders, creator, message).await);
        }
        world.database.cleanup().await;
    });
}

/// The Dispatch can lose the seller's account when their app has just read all of its feed. What it has
/// read counts all the same.
#[test]
fn a_payment_gets_its_receipt_although_sending_what_is_queued_fails() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        shop_order(&world, creator, &buyer, "order", 24 * HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        orders.read(creator).await;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;

        // The app is opened again, and reads something that it needs to do nothing about. So all that its
        // Dispatch has to take is how far it has read.
        orders.feeds().close_idle(Duration::ZERO);
        ask_again_for(&mut buyer, &seller, world.dispatch.now_ms() + 1).await;
        world.dispatch.hold_back_next("POST", "/ops");
        let lose_account = async {
            while world.dispatch.held_back_now() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            world.lose_account(&seller, true).await;
            world.dispatch.let_go();
        };
        let read = orders.feeds().read(creator);
        let lost = soon("the end of a read", lose_account);
        let (read, ()) = tokio::join!(read, lost);
        assert!(read.unwrap().0);
        world.lose_account(&seller, false).await;

        // This was the try of this hour.
        world.dispatch.hold_back_next("POST", "/ops");
        let read = soon("a read that sends nothing", orders.read(creator));
        assert!(read.await);
        world.dispatch.let_go();
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

/// Many can be out of reach at the same time and for days, as when the Homeserver of all of them is away.
#[test]
fn everything_is_tried_once_an_hour_for_each_buyer_and_holds_up_no_order() {
    run(async |mut world| {
        let (seller, _, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        let key = seller.identity.public();
        let create = async |index| {
            let mut buyer = world.buyer(&format!("away{index}")).await;
            buyer.app.keep_peer(&key).await.unwrap();
            buyer
        };
        let away = at_once(0..70, create);
        for (index, buyer) in away.iter().enumerate() {
            homeservers.silence(buyer);
            let reference = format!("away{index}");
            shop_order(&world, creator, buyer, &reference, 24 * HOUR).await;
        }
        SellerOrders::send(&orders, creator).await.unwrap();
        give_up_on_all(&orders, &homeservers).await;

        for round in ["first", "second"] {
            world.dispatch.advance_ms(60 * 60 * 1000);
            homeservers.take_given_up();
            orders.feeds().read(creator).await.unwrap();
            homeservers.until(true).await;
            orders.feeds().read(creator).await.unwrap();
            let mut buyer = world.buyer(round).await;
            buyer.app.keep_peer(&key).await.unwrap();
            let id = shop_order(&world, creator, &buyer, round, HOUR).await;
            SellerOrders::send(&orders, creator).await.unwrap();
            // At worst it waits until one of those who are being looked up has taken too long.
            homeservers.give_up();
            wait_for(&world, id, "delivered", Some("proposed")).await;
            give_up_on_all(&orders, &homeservers).await;
            let given_up = homeservers.take_given_up();
            assert_eq!(given_up.len(), away.len());
            // When many are looked up at once, some get only a short time at first, and one more look.
            assert!(given_up.values().all(|&times| times <= 2), "{given_up:?}");

            orders.feeds().read(creator).await.unwrap();
            let nobody_asked = orders.feeds().wait_until_sent();
            soon("a read with nothing to send", nobody_asked).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_app_that_was_closed_while_a_buyer_is_looked_up_sends_the_request_once() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        send(&orders, creator, &homeservers).await;
        orders.feeds().close_idle(Duration::ZERO);
        let mut served = tokio::task::JoinSet::new();
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = async {
                // Opened again, it looks the buyer up once more.
                tokio::time::sleep(Duration::from_secs(1)).await;
                homeservers.restore(&buyer);
                while orders::order(&world, id).await.0 != "delivered" {
                    homeservers.give_up();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            } => {}
        }
        assert_eq!(references(&buyer.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

/// The buyer is looked up for the app as it was open before. Opened again, it knows nothing of that.
#[test]
fn an_order_that_ends_while_its_app_is_opened_again_never_goes_out() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        let canceled = shop_order(&world, creator, &buyer, "canceled", HOUR).await;
        shop_order(&world, creator, &buyer, "paid", HOUR).await;
        send(&orders, creator, &homeservers).await;
        orders.feeds().close_idle(Duration::ZERO);
        orders.feeds().read(creator).await.unwrap();
        let (status, answered) = ask(&world, creator, canceled, "cancel").await;
        assert_eq!(status, StatusCode::OK, "{answered}");
        let payment = [("paid", AMOUNT)];
        Payment(1, &payment).seen(&world, Some(1), now()).await;
        assert!(homeservers.keep_waiting());

        answer(&orders, &buyer, &homeservers).await;
        assert_eq!(buyer.requests().await, []);
        orders.give(creator).await.unwrap();
        shop_order(&world, creator, &buyer, "next", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_eq!(references(&buyer.requests().await), ["next"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_server_that_was_replaced_while_a_buyer_is_looked_up_sends_nothing() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        send(&orders, creator, &homeservers).await;
        let later = orders::restarted(&world);
        later.feeds().read(creator).await.unwrap();
        answer(&orders, &buyer, &homeservers).await;
        assert_eq!(buyer.requests().await, []);
        assert_order(&world, id, "sent", Some("proposed")).await;

        let requests = later.feeds().host().requests();
        let waiting = requests.undelivered(creator).await.unwrap();
        later.send_again(creator, waiting).await.unwrap();
        assert_order(&world, id, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

/// The buyer's Homeserver stops answering when the app needs their newest file again to read what
/// they write.
async fn fall_silent(world: &World, buyer: &Buyer, homeservers: &Homeservers) {
    world.dispatch.advance_ms(11 * 60 * 1_000);
    homeservers.silence(buyer);
}

/// Anyone can write to a seller.
#[test]
fn a_new_order_does_not_wait_until_somebody_who_wrote_is_looked_up() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        homeservers.restore(&buyer);
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        fall_silent(&world, &buyer, &homeservers).await;
        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();

        let other = world.buyer("other").await;
        let preparation = seller_preparation(
            Arc::clone(orders.feeds()),
            Arc::new(shop(&world)),
            &world.config().paykit,
            BitcoinNetwork::Regtest,
        )
        .with_request_deadline(HOUR);
        let new = PrepareMarketplaceRequest {
            creator: creator.clone(),
            reader: other.reader.clone(),
            reference: Uuid::new_v4().to_string(),
            amount: AMOUNT,
            asset: CriterionAsset::Btc,
            accepted_assets: None,
            operation_id: "new".to_owned(),
            payment_window_seconds: HOUR.as_secs(),
            description: None,
        };
        preparation.prepare(new).await.unwrap();
        homeservers.until(true).await;
        assert_order(&world, id, "delivered", Some("proposed")).await;

        answer(&orders, &buyer, &homeservers).await;
        orders.feeds().read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        world.database.cleanup().await;
    });
}

/// Without a proof, the request of an order that is paid gets canceled.
#[test]
fn a_paid_order_is_not_canceled_while_somebody_who_wrote_is_looked_up() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        homeservers.restore(&buyer);
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        fall_silent(&world, &buyer, &homeservers).await;
        pay(&world, &mut buyer, "order").await;
        let payment = [("order", AMOUNT)];
        Payment(1, &payment).seen(&world, Some(1), now()).await;
        SellerOrders::give(&orders, creator).await.unwrap();
        homeservers.until(true).await;

        answer(&orders, &buyer, &homeservers).await;
        orders.feeds().read(creator).await.unwrap();
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

/// However many buyers of one seller can't be looked up yet.
#[test]
fn an_order_does_not_wait_for_the_buyers_of_other_sellers() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        homeservers.restore(&buyer);
        let mut other = world.seller("other", 1).await;
        world.connect(&mut other).await;
        // Nobody gets further than their Homeservers, so they need no wallet each.
        let mut silent = world.buyer("silent").await;
        for number in 0..100 {
            let identity = world.dispatch.identity(&format!("silent{number}"));
            let key = identity.unwrap().key().id();
            silent.reader = parse_reader(&format!("pubky{key}")).unwrap();
            homeservers.silence(&silent);
            shop_order(&world, &other.creator, &silent, &number.to_string(), HOUR).await;
        }
        send(&orders, &other.creator, &homeservers).await;

        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        SellerOrders::send(&orders, creator).await.unwrap();
        let delivered = async {
            while orders::order(&world, id).await.0 != "delivered" {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let delivered = tokio::time::timeout(Duration::from_secs(10), delivered).await;
        assert!(delivered.is_ok(), "the order waits for the others");
        assert_eq!(references(&buyer.requests().await), ["order"]);
        assert!(homeservers.keep_waiting());
        world.database.cleanup().await;
    });
}

/// A try that failed puts the next one off.
#[test]
fn a_receipt_that_waits_for_its_buyer_has_not_failed() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        homeservers.restore(&buyer);
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        orders.feeds().read(creator).await.unwrap();
        let payment = [("order", AMOUNT)];
        Payment(1, &payment).seen(&world, Some(1), now()).await;

        homeservers.silence(&buyer);
        // The app knows them for ten minutes without another look-up.
        world.dispatch.advance_ms(11 * 60 * 1_000);
        SellerOrders::give(&orders, creator).await.unwrap();
        homeservers.until(true).await;
        SellerOrders::give(&orders, creator).await.unwrap();
        assert_eq!(failures(&world, id).await, 0);
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
        // Their Dispatch from before is still tried, and can't be reached either.
        world.dispatch.unreachable("POST", "/inbox");
        homeservers.give_up();
        orders.feeds().wait_until_sent().await;
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_eq!(failures(&world, id).await, 1);
        assert_eq!(receipted(&mut buyer).await, [""; 0]);

        homeservers.restore(&buyer);
        world.dispatch.advance_ms(60_000);
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

/// Until the other order's payment is in a block, nothing goes to the buyer.
#[test]
fn a_receipt_goes_out_once_the_buyers_other_order_no_longer_holds_it_up() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        homeservers.restore(&buyer);
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        orders.feeds().read(creator).await.unwrap();

        homeservers.silence(&buyer);
        // The app knows them for ten minutes without another look-up.
        world.dispatch.advance_ms(11 * 60 * 1_000);
        shop_order(&world, creator, &buyer, "other", HOUR).await;
        send(&orders, creator, &homeservers).await;
        Payment(1, &[("order", AMOUNT)])
            .seen(&world, Some(1), now())
            .await;
        SellerOrders::give(&orders, creator).await.unwrap();
        let other = [("other", AMOUNT)];
        let other = Payment(2, &other);
        other.seen(&world, Some(0), now()).await;
        answer(&orders, &buyer, &homeservers).await;
        assert_eq!(receipted(&mut buyer).await, [""; 0]);

        other.seen(&world, Some(1), now()).await;
        for _ in 0..2 {
            pass_pause(&world).await;
            orders.give(creator).await.unwrap();
        }
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(references(&buyer.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

/// While a cancellation is on its way, nobody else tries it for a minute.
#[test]
fn a_cancellation_that_was_on_its_way_when_the_server_stopped_goes_out_after_a_minute() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        homeservers.restore(&buyer);
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        // The app knows them for ten minutes without another look-up.
        world.dispatch.advance_ms(11 * 60 * 1_000);
        homeservers.silence(&buyer);
        let (status, answered) = ask(&world, creator, id, "cancel").await;
        assert_eq!(status, StatusCode::OK, "{answered}");
        SellerOrders::give(&orders, creator).await.unwrap();
        homeservers.until(true).await;
        assert_eq!(shop_status(&world, creator, id).await[0], "canceled");

        let restarted = orders::restarted(&world);
        restarted.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await.as_deref(), Some("cancellation"));
        assert_eq!(buyer.requests().await[0].status, RequestStatus::Open);
        sqlx::query("UPDATE outbox SET next_attempt_at = next_attempt_at - INTERVAL '1 minute'")
            .execute(world.database.pool())
            .await
            .unwrap();
        restarted.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(failures(&world, id).await, 0);
        assert_eq!(buyer.requests().await[0].status, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

/// Once a day the server reads the feed of a seller whose app isn't open. It also tries again to send what
/// the app has queued, but the next seller's turn doesn't wait for that.
#[test]
fn the_daily_read_does_not_wait_for_a_buyer_who_cannot_be_reached() {
    run(async |mut world| {
        let (seller, mut buyer, orders, homeservers) = silent_market(&mut world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        send(&orders, creator, &homeservers).await;
        let feeds = orders.feeds();
        feeds.close_idle(Duration::ZERO);
        homeservers.give_up();
        feeds.wait_until_sent().await;
        sqlx::query("UPDATE seller_apps SET read_at = read_at - INTERVAL '25 hours'")
            .execute(world.database.pool())
            .await
            .unwrap();
        let started = Instant::now();
        feeds.read_quiet_sellers().await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(5));
        homeservers.until(true).await;
        homeservers.give_up();
        feeds.wait_until_sent().await;
        assert_order(&world, id, "sent", Some("proposed")).await;

        homeservers.restore(&buyer);
        world.dispatch.advance_ms(60_000);
        let waiting = feeds.host().requests().undelivered(creator).await.unwrap();
        orders.send_again(creator, waiting).await.unwrap();
        assert_order(&world, id, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

/// Has the server ask every Dispatch on a way of its own.
fn ask_on_own_way(world: &mut World) -> (Orders, Arc<SilentDispatch>) {
    let way = SilentDispatch::new(world);
    let host = world.host_asking(Arc::clone(&way) as _);
    world.setups.feeds = Arc::new(SellerFeeds::new(host));
    (Orders::new(Arc::clone(&world.setups.feeds)), way)
}

/// From now on, the seller's Dispatch doesn't answer. The app has found out with an order, whose request
/// it keeps.
async fn silence_dispatch(
    world: &World,
    way: &SilentDispatch,
    seller: &SellerWallet,
    buyer: &Buyer,
    orders: &Orders,
) {
    shop_order(world, &seller.creator, buyer, "kept", HOUR).await;
    way.silence(seller);
    let gives_up = async {
        loop {
            way.until_waiting().await;
            way.give_up();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        sent = SellerOrders::send(orders, &seller.creator) => sent.unwrap(),
        () = gives_up => {}
    }
}

/// What goes to a buyer needs the seller's Dispatch too. So until that answers, new tries would get
/// nowhere, and each would keep the app from the seller's orders for a while.
#[test]
fn nothing_is_tried_again_while_the_sellers_dispatch_does_not_answer() {
    run(async |mut world| {
        let (seller, mut buyer, _) = market(&world).await;
        let (orders, way) = ask_on_own_way(&mut world);
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let request = shop_order(&world, creator, &stranger, "request", HOUR).await;
        let mut owed_ids = Vec::new();
        for reference in ["known", "new"] {
            owed_ids.push(shop_order(&world, creator, &buyer, reference, HOUR).await);
            orders.send(creator).await.unwrap();
            pay(&world, &mut buyer, reference).await;
        }
        assert_order(&world, request, "waiting_for_buyer", Some("proposed")).await;
        orders.read(creator).await;
        // The app has made the receipt of the first one.
        let known = Payment(1, &[("known", AMOUNT)]);
        known.seen(&world, Some(1), now()).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        let new = Payment(2, &[("new", AMOUNT)]);
        new.seen(&world, Some(1), now()).await;
        pass_pause(&world).await;
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);

        silence_dispatch(&world, &way, &seller, &buyer, &orders).await;
        let requests = orders.feeds().host().requests();
        for reference in ["second", "third"] {
            let waiting = requests.undelivered(creator).await.unwrap();
            let sent = SellerOrders::send_again(&orders, creator, waiting);
            assert!(soon("a request", sent).await.is_err());
            let given = SellerOrders::give(&orders, creator);
            assert!(soon("a receipt", given).await.is_err());
            // The app saves a new order at once.
            shop_order(&world, creator, &buyer, reference, HOUR).await;
            let sent = SellerOrders::send(&orders, creator);
            soon("an order", sent).await.unwrap();
        }
        for &id in &owed_ids {
            assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
        }
        assert_eq!(failures(&world, owed_ids[1]).await, 0);

        way.restore();
        orders.read(creator).await;
        let waiting = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, waiting).await.unwrap();
        orders.give(creator).await.unwrap();
        assert_eq!(references(&stranger.requests().await), ["request"]);
        assert_eq!(receipted(&mut buyer).await, ["known", "new"]);
        assert_eq!(
            references(&buyer.requests().await),
            ["kept", "known", "new", "second", "third"]
        );
        for id in owed_ids {
            assert_eq!(owed(&world, id).await, None);
        }
        world.database.cleanup().await;
    });
}

/// How `retry` ends if it waits for the app while an order finds out that the seller's Dispatch doesn't
/// answer.
async fn try_behind_an_order(
    world: &World,
    way: &SilentDispatch,
    seller: &SellerWallet,
    buyer: &Buyer,
    orders: &Orders,
    retry: impl Future<Output = Result<(), SellerFeedError>>,
) -> Result<(), SellerFeedError> {
    shop_order(world, &seller.creator, buyer, "new", HOUR).await;
    way.silence(seller);
    let sent = SellerOrders::send(orders, &seller.creator);
    let tried = async {
        way.until_waiting().await;
        let give_up = async {
            // The retry waits for the app then.
            let waits = orders.feeds().wait_until_needed(&seller.creator);
            soon("the retry", waits).await;
            way.give_up();
        };
        tokio::join!(soon("a retry", retry), give_up).0
    };
    let (sent, tried) = tokio::join!(soon("an order", sent), tried);
    sent.unwrap();
    tried
}

/// Whether a request to the seller's Dispatch took too long.
fn is_timeout(tried: &Result<(), SellerFeedError>) -> bool {
    matches!(
        tried,
        Err(SellerFeedError::App(SellerAppError::Paykit(
            PaykitError::Client(AppError::Transport(TransportError::Timeout))
        )))
    )
}

#[test]
fn a_request_that_waited_for_an_order_does_not_ask_a_silent_dispatch_again() {
    run(async |mut world| {
        let (seller, buyer, _) = market(&world).await;
        let (orders, way) = ask_on_own_way(&mut world);
        let creator = &seller.creator;
        let stranger = world.buyer("stranger").await;
        shop_order(&world, creator, &stranger, "request", HOUR).await;
        orders.send(creator).await.unwrap();
        let requests = orders.feeds().host().requests();
        let waiting = requests.undelivered(creator).await.unwrap();
        assert_eq!(waiting.len(), 1);

        let retry = SellerOrders::send_again(&orders, creator, waiting);
        let tried = try_behind_an_order(&world, &way, &seller, &buyer, &orders, retry).await;
        assert!(is_timeout(&tried), "{tried:?}");
        world.database.cleanup().await;
    });
}

/// Without a proof, the request of an order that is paid gets canceled. The server first reads the feed.
#[test]
fn a_cancellation_that_waited_for_an_order_does_not_ask_a_silent_dispatch_again() {
    run(async |mut world| {
        let (seller, buyer, _) = market(&world).await;
        let (orders, way) = ask_on_own_way(&mut world);
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;

        let retry = SellerOrders::give(&orders, creator);
        let tried = try_behind_an_order(&world, &way, &seller, &buyer, &orders, retry).await;
        assert!(is_timeout(&tried), "{tried:?}");
        assert_eq!(owed(&world, id).await.as_deref(), Some("closing"));
        world.database.cleanup().await;
    });
}

/// While a server runs, somebody reads the feed as well. That goes on without an answer, also when it
/// interrupts the app as it tries to send what it has kept.
#[test]
fn a_new_order_waits_for_nothing_while_the_sellers_dispatch_does_not_answer() {
    run(async |mut world| {
        let (seller, mut buyer, _) = market(&world).await;
        let (orders, way) = ask_on_own_way(&mut world);
        let creator = &seller.creator;
        silence_dispatch(&world, &way, &seller, &buyer, &orders).await;
        let order = async |reference| {
            shop_order(&world, creator, &buyer, reference, HOUR).await;
            let sent = SellerOrders::send(&orders, creator);
            soon("an order", sent).await.unwrap();
        };
        let new_orders = async {
            for (before, after) in [("second", "third"), ("fourth", "fifth")] {
                way.until_waiting().await;
                way.give_up();
                order(before).await;
                tokio::time::sleep(READ_AGAIN).await;
                order(after).await;
            }
        };
        tokio::select! {
            () = orders.feeds().follow(creator) => panic!("the seller needn't connect again"),
            () = new_orders => {}
        }

        way.restore();
        orders.read(creator).await;
        let requests = orders.feeds().host().requests();
        let waiting = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, waiting).await.unwrap();
        assert_eq!(
            references(&buyer.requests().await),
            ["fifth", "fourth", "kept", "second", "third"]
        );
        world.database.cleanup().await;
    });
}
