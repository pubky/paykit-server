//! Orders that the seller cancels after their activation.
#![recursion_limit = "256"]

use std::time::Duration;

use axum::http::StatusCode;
use orders::{
    AMOUNT, HOUR, Orders, Payment, ask, assert_order, market, now, owed, pass_pause, pay, pay_with,
    prepared_order, proof, receipted, references, restarted, shop_order, shop_status, usdt_order,
};
use paykit_sdk_v02::{PaykitError, RequestStatus};
use paykit_server::{
    domain::{locks::CreatorPubky, receiving::USDT_ENDPOINT},
    seller_app::SellerAppError,
    seller_feeds::SellerFeedError,
    seller_orders::SellerOrders,
};
use pubky_dispatch_client::{app::AppError, store::StoreError};
use sellers::{Buyer, World, run};
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};
use tokio::sync::oneshot;
use uuid::Uuid;

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;

/// Cancels an order, and returns when that was.
async fn cancel(world: &World, creator: &CreatorPubky, id: Uuid) -> Value {
    let (status, answer) = ask(world, creator, id, "cancel").await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["invoice_id"], json!(id));
    assert_eq!(answer.as_object().unwrap().len(), 2);
    answer["canceled_at"].clone()
}

async fn refusal(world: &World, creator: &CreatorPubky, id: Uuid, request: &str) -> Value {
    let (status, answer) = ask(world, creator, id, request).await;
    assert_eq!(status, StatusCode::CONFLICT, "{answer}");
    answer["error"]["code"].clone()
}

fn assert_taken_over(used: Result<(), SellerFeedError>) {
    assert!(
        matches!(
            used,
            Err(SellerFeedError::App(SellerAppError::Paykit(
                PaykitError::Client(AppError::Store(StoreError::InUse))
            )))
        ),
        "{used:?}"
    );
}

/// Holds back the next statement that can change what a buyer is owed, until the answer is dropped.
async fn hold_back_next_owed(world: &World) -> Transaction<'static, Postgres> {
    let pool = world.database.pool();
    sqlx::raw_sql(
        "CREATE SEQUENCE owed_changes;
         CREATE FUNCTION hold_back_owed() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             IF NEXTVAL('owed_changes') = 1 THEN
                 PERFORM PG_ADVISORY_XACT_LOCK(168);
             END IF;
             RETURN NULL;
         END $$;
         CREATE TRIGGER hold_back_owed BEFORE UPDATE OF owed ON outbox
             FOR EACH STATEMENT EXECUTE FUNCTION hold_back_owed()",
    )
    .execute(pool)
    .await
    .unwrap();
    let mut held = pool.begin().await.unwrap();
    sqlx::query("SELECT PG_ADVISORY_XACT_LOCK(168)")
        .execute(&mut *held)
        .await
        .unwrap();
    held
}

/// Waits until [`hold_back_next_owed`] holds a statement back.
async fn owed_held_back(world: &World) {
    while !sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (
             SELECT 1 FROM pg_locks JOIN pg_database ON pg_database.oid = pg_locks.database
             WHERE locktype = 'advisory' AND NOT granted AND datname = CURRENT_DATABASE()
         )",
    )
    .fetch_one(world.database.pool())
    .await
    .unwrap()
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The first message to the buyer about this order doesn't get through, and the second try does.
async fn give_at_second_try(world: &World, orders: &Orders, creator: &CreatorPubky, id: Uuid) {
    world.dispatch.unreachable("POST", "/inbox");
    orders.give(creator).await.unwrap();
    assert_eq!(world.dispatch.faults_left(), 0);
    assert!(owed(world, id).await.is_some());

    pass_pause(world).await;
    orders.give(creator).await.unwrap();
    assert_eq!(owed(world, id).await, None);
}

/// What the buyer's app shows of each request, by the references of their orders.
async fn shown(buyer: &mut Buyer) -> Vec<(String, RequestStatus)> {
    let requests = buyer.requests().await;
    let mut shown: Vec<_> = requests
        .into_iter()
        .map(|request| (request.payment_reference, request.status))
        .collect();
    shown.sort_by(|left, right| left.0.cmp(&right.0));
    shown
}

#[test]
fn an_order_canceled_before_its_request_went_out_never_goes_out() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        let canceled_at = cancel(&world, creator, id).await;
        orders.send(creator).await.unwrap();
        restarted(&world).send(creator).await.unwrap();
        assert_order(&world, id, "permanently_failed", None).await;
        assert!(shown(&mut buyer).await.is_empty());
        assert_eq!(
            shop_status(&world, creator, id).await,
            ["canceled", "undetected"]
        );

        // A repeat changes nothing, and the Shop can still note how the order ended.
        assert_eq!(cancel(&world, creator, id).await, canceled_at);
        assert_eq!(refusal(&world, creator, id, "void").await, "invoice_active");
        let (status, _) = ask(&world, creator, id, "resolve").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(cancel(&world, creator, id).await, canceled_at);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_canceled_while_its_request_goes_out_is_withdrawn() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        // The app is open and up to date, so that the held message is the request.
        orders.send(creator).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        world.dispatch.hold_back_next("POST", "/inbox");
        let (sent, ()) = tokio::join!(orders.send(creator), async {
            while world.dispatch.held_back_now() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            cancel(&world, creator, id).await;
            SellerOrders::give(&orders, creator).await.unwrap();
            assert_order(&world, id, "sent", Some("proposed")).await;
            assert_eq!(shop_status(&world, creator, id).await[0], "canceled");
            world.dispatch.let_go();
        });
        sent.unwrap();
        assert_order(&world, id, "delivered", Some("proposed")).await;
        assert_eq!(shop_status(&world, creator, id).await[0], "canceled");
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        let canceled = ("order".to_owned(), RequestStatus::Cancelled);
        assert_eq!(shown(&mut buyer).await, [canceled]);

        // The same when nothing went out, which would be tried again otherwise.
        let failed = shop_order(&world, creator, &buyer, "failed", HOUR).await;
        let requests = world.setups.feeds.host().requests();
        let unsent = requests.unsent(creator).await.unwrap()[0];
        let (attempt, _) = requests.start(creator, unsent).await.unwrap().unwrap();
        cancel(&world, creator, failed).await;
        requests.not_sent(attempt, true).await.unwrap();
        assert_order(&world, failed, "permanently_failed", None).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_canceled_request_that_still_waits_is_not_tried_again() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let waiting = shop_order(&world, creator, &stranger, "waiting", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, waiting, "waiting_for_buyer", Some("proposed")).await;
        world.setups.feeds.read(creator).await.unwrap();
        let sent = shop_order(&world, creator, &buyer, "sent", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_order(&world, sent, "sent", Some("proposed")).await;

        for id in [waiting, sent] {
            cancel(&world, creator, id).await;
        }
        orders.give(creator).await.unwrap();
        for id in [waiting, sent] {
            assert_eq!(owed(&world, id).await, None);
            assert_eq!(shop_status(&world, creator, id).await[0], "canceled");
        }
        // The seller's own cancellation doesn't mean that their requests have arrived.
        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, waiting, "waiting_for_buyer", Some("canceled")).await;
        assert_order(&world, sent, "sent", Some("canceled")).await;
        let requests = world.setups.feeds.host().requests();
        assert!(requests.undelivered(creator).await.unwrap().is_empty());
        assert!(!requests.has_work(creator).await.unwrap());

        // Now both could arrive.
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let restarted = restarted(&world);
        restarted.send(creator).await.unwrap();
        restarted.give(creator).await.unwrap();
        restarted.feeds().read(creator).await.unwrap();
        for buyer in [&mut stranger, &mut buyer] {
            let shown = shown(buyer).await;
            assert!(
                shown
                    .iter()
                    .all(|(_, status)| *status != RequestStatus::Open),
                "{shown:?}"
            );
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_canceled_request_that_never_arrived_does_not_arrive_later() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let canceled = shop_order(&world, creator, &stranger, "canceled", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, canceled, "waiting_for_buyer", Some("proposed")).await;
        cancel(&world, creator, canceled).await;
        orders.give(creator).await.unwrap();

        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_order(&world, next, "sent", Some("proposed")).await;
        let requests = world.setups.feeds.host().requests();
        let undelivered = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, undelivered).await.unwrap();
        assert_order(&world, next, "delivered", Some("proposed")).await;
        assert!(references(&stranger.requests().await).is_empty());
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_does_not_arrive_while_its_cancellation_is_tried_again() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let delivered = shop_order(&world, creator, &buyer, "delivered", HOUR).await;
        let waiting = shop_order(&world, creator, &stranger, "waiting", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, delivered, "delivered", Some("proposed")).await;
        assert_order(&world, waiting, "waiting_for_buyer", Some("proposed")).await;

        // The app keeps the first cancellation, and saves the other one behind it. The next try
        // comes at once, and fails as well.
        for id in [delivered, waiting] {
            cancel(&world, creator, id).await;
        }
        for _ in 0..2 {
            world.dispatch.unreachable("POST", "/ops");
        }
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        for id in [delivered, waiting] {
            assert!(owed(&world, id).await.is_some());
        }

        // Now the waiting request could arrive. The first try finds the other cancellation still kept.
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        for _ in 0..2 {
            pass_pause(&world).await;
            orders.give(creator).await.unwrap();
            assert!(shown(&mut stranger).await.is_empty());
        }
        for id in [delivered, waiting] {
            assert_eq!(owed(&world, id).await, None);
        }
        let canceled = ("delivered".to_owned(), RequestStatus::Cancelled);
        assert_eq!(shown(&mut buyer).await, [canceled]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_canceled_request_does_not_arrive_with_that_of_another_order() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let delivered = shop_order(&world, creator, &buyer, "delivered", HOUR).await;
        let waiting = shop_order(&world, creator, &stranger, "waiting", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, waiting, "waiting_for_buyer", Some("proposed")).await;
        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_order(&world, next, "sent", Some("proposed")).await;

        // The app keeps the first cancellation, and saves the other one behind it.
        for id in [delivered, waiting] {
            cancel(&world, creator, id).await;
        }
        world.dispatch.unreachable("POST", "/ops");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);

        // Now the canceled request could arrive.
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);

        // While it can't be canceled, it doesn't go out.
        let requests = world.setups.feeds.host().requests();
        let undelivered = requests.undelivered(creator).await.unwrap();
        world.dispatch.unreachable("POST", "/ops");
        orders.send_again(creator, undelivered).await.unwrap();
        assert!(shown(&mut stranger).await.is_empty());
        assert_eq!(world.dispatch.faults_left(), 0);

        let undelivered = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, undelivered).await.unwrap();
        assert_order(&world, next, "delivered", Some("proposed")).await;
        assert!(shown(&mut stranger).await.is_empty());
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_learns_that_their_order_was_canceled() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let accepted = shop_order(&world, creator, &buyer, "accepted", HOUR).await;
        orders.send(creator).await.unwrap();
        // Their app tells the seller so, and the proof after it doesn't get through.
        buyer.requests().await;
        world.dispatch.unreachable_after("POST", "/inbox", 1);
        pay(&world, &mut buyer, "accepted").await;
        assert_eq!(world.dispatch.faults_left(), 0);
        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, accepted, "delivered", Some("accepted")).await;
        let delivered = shop_order(&world, creator, &buyer, "delivered", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, delivered, "delivered", Some("proposed")).await;

        for id in [accepted, delivered] {
            let canceled_at = cancel(&world, creator, id).await;
            assert_eq!(cancel(&world, creator, id).await, canceled_at);
        }
        // The first message doesn't get through.
        world.dispatch.unreachable("POST", "/inbox");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        let requests = world.setups.feeds.host().requests();
        let mut left = Vec::new();
        for id in [accepted, delivered] {
            left.extend(owed(&world, id).await);
        }
        assert!(!left.is_empty(), "somebody hasn't heard of it yet");
        pass_pause(&world).await;
        assert!(requests.has_work(creator).await.unwrap());
        restarted(&world).give(creator).await.unwrap();
        assert!(!requests.has_work(creator).await.unwrap());

        // The app that made a payment goes on showing it.
        assert_eq!(
            shown(&mut buyer).await,
            [
                ("accepted".to_owned(), RequestStatus::Paid),
                ("delivered".to_owned(), RequestStatus::Cancelled)
            ]
        );
        world.setups.feeds.close_idle(Duration::ZERO);
        world.setups.feeds.read(creator).await.unwrap();
        for id in [accepted, delivered] {
            assert_eq!(owed(&world, id).await, None);
            assert_eq!(shop_status(&world, creator, id).await[0], "canceled");
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_with_a_payment_that_counts_is_not_canceled() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut ids = Vec::new();
        for reference in ["in no block", "in a block", "too little", "gone"] {
            ids.push(shop_order(&world, creator, &buyer, reference, HOUR).await);
        }
        orders.send(creator).await.unwrap();
        let [unconfirmed, confirmed, too_little, gone] = ids[..] else {
            unreachable!();
        };
        for (transaction, reference, sats, confirmations) in [
            (1, "in no block", AMOUNT, Some(0)),
            (2, "in a block", AMOUNT, Some(1)),
            (3, "too little", AMOUNT - 1, Some(1)),
            (4, "gone", AMOUNT, Some(0)),
            (4, "gone", AMOUNT, None),
        ] {
            let payment = Payment(transaction, &[(reference, sats)]);
            payment.seen(&world, confirmations, now()).await;
        }
        for (id, state) in [(unconfirmed, "proposed"), (confirmed, "accepted")] {
            let refused = refusal(&world, creator, id, "cancel").await;
            assert_eq!(refused, "payment_detected");
            assert_eq!(shop_status(&world, creator, id).await[0], state);
        }
        for id in [too_little, gone] {
            cancel(&world, creator, id).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_that_crosses_the_cancellation_never_completes_the_order() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let feeds = &world.setups.feeds;

        // The buyer pays before they hear of it.
        let crossing = shop_order(&world, creator, &buyer, "crossing", HOUR).await;
        orders.send(creator).await.unwrap();
        buyer.requests().await;
        let canceled_at = cancel(&world, creator, crossing).await;
        pay(&world, &mut buyer, "crossing").await;
        // The proof was there first, and the server saw no payment yet.
        let proven = shop_order(&world, creator, &buyer, "proven", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "proven").await;
        feeds.read(creator).await.unwrap();
        assert_eq!(owed(&world, proven).await.as_deref(), Some("receipt"));
        cancel(&world, creator, proven).await;

        let payment = Payment(1, &[("crossing", AMOUNT), ("proven", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        // Whether the server hears of the proof before the buyer hears from it or after that.
        for _ in 0..2 {
            feeds.read(creator).await.unwrap();
            orders.give(creator).await.unwrap();
            restarted(&world).give(creator).await.unwrap();
        }
        for id in [crossing, proven] {
            assert_eq!(owed(&world, id).await, None);
            assert_eq!(
                shop_status(&world, creator, id).await,
                ["canceled", "confirmed"]
            );
        }
        assert!(receipted(&mut buyer).await.is_empty());
        assert_eq!(cancel(&world, creator, crossing).await, canceled_at);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_canceled_while_its_receipt_waits_gets_none() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;

        // Another use of the app is under way. Meanwhile the payment is gone for a moment.
        let (done, busy) = oneshot::channel::<()>();
        let other = world.setups.feeds.with(creator, |_| {
            Box::pin(async move {
                busy.await.unwrap();
                Ok(())
            })
        });
        let (other, given, ()) = tokio::join!(other, orders.give(creator), async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            payment.seen(&world, None, now()).await;
            cancel(&world, creator, id).await;
            payment.seen(&world, Some(1), now()).await;
            done.send(()).unwrap();
        });
        other.unwrap();
        given.unwrap();
        assert!(receipted(&mut buyer).await.is_empty());
        assert_eq!(owed(&world, id).await, None, "the buyer has heard of it");
        assert_eq!(
            shop_status(&world, creator, id).await,
            ["canceled", "confirmed"]
        );
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_with_a_receipt_is_not_canceled() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        payment.seen(&world, None, now()).await;
        assert_eq!(
            refusal(&world, creator, id, "cancel").await,
            "payment_detected"
        );
        assert_eq!(
            shop_status(&world, creator, id).await,
            ["proof_submitted", "undetected"]
        );
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_whose_receipt_is_on_its_way_is_not_canceled() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);

        payment.seen(&world, None, now()).await;
        let refused = refusal(&world, creator, id, "cancel").await;
        assert_eq!(refused, "payment_detected");
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
        pass_pause(&world).await;
        restarted(&world).give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

/// The app has no record of the receipt until its Dispatch has answered.
#[test]
fn an_order_is_not_canceled_while_it_is_unclear_whether_it_has_a_receipt() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        world.dispatch.unreachable("POST", "/ops");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);

        payment.seen(&world, None, now()).await;
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        let refused = refusal(&world, creator, id, "cancel").await;
        assert_eq!(refused, "payment_detected");
        // The next read sends it again.
        world.setups.feeds.read(creator).await.unwrap();
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

/// The server can stop right before the app makes the receipt.
#[test]
fn an_order_is_not_canceled_until_it_is_known_that_it_has_no_receipt() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        let host = world.host();
        let requests = host.requests();
        let receipt = requests.owed(creator).await.unwrap().remove(0);
        let (app, _) = world.apps().await[0].clone();
        let app = host.apps().load(app).await.unwrap();
        let (_, store) = host.open(&app).await.unwrap();
        payment.seen(&world, Some(0), now()).await;
        let issued = requests.issue_receipt(&store, &receipt).await.unwrap();
        assert_eq!(issued, Some(false));
        payment.seen(&world, Some(1), now()).await;
        let issued = requests.issue_receipt(&store, &receipt).await.unwrap();
        assert_eq!(issued, Some(true));

        payment.seen(&world, None, now()).await;
        let refused = refusal(&world, creator, id, "cancel").await;
        assert_eq!(refused, "payment_detected");
        let orders = restarted(&world);
        orders.give(creator).await.unwrap();
        cancel(&world, creator, id).await;
        orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

/// This server doesn't know about the receipt, because another one has taken over the app.
#[test]
fn an_order_whose_receipt_another_server_issued_is_not_canceled() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        orders.feeds().read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        let later = restarted(&world);
        world.dispatch.unreachable("POST", "/inbox");
        later.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);

        payment.seen(&world, None, now()).await;
        pass_pause(&world).await;
        assert_taken_over(orders.give(creator).await);
        let refused = refusal(&world, creator, id, "cancel").await;
        assert_eq!(refused, "payment_detected");
        later.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_server_that_is_out_of_date_issues_no_receipt() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        orders.feeds().read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        let later = restarted(&world);
        later.feeds().read(creator).await.unwrap();

        assert_taken_over(orders.give(creator).await);
        payment.seen(&world, None, now()).await;
        cancel(&world, creator, id).await;
        later.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

/// This server's app doesn't know the request, which another one has sent.
#[test]
fn a_server_that_is_out_of_date_puts_nothing_off() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        orders.feeds().read(creator).await.unwrap();
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        let later = restarted(&world);
        later.send(creator).await.unwrap();
        cancel(&world, creator, id).await;

        assert_taken_over(orders.give(creator).await);
        let tries: i32 = sqlx::query_scalar("SELECT failure_count FROM outbox")
            .fetch_one(world.database.pool())
            .await
            .unwrap();
        assert_eq!(tries, 0);
        later.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(buyer.requests().await[0].status, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

/// Another server takes over the app while this one records that there will be no receipt, and
/// stops right before it finds out the same.
#[test]
fn an_order_without_a_receipt_can_be_canceled_after_another_server_took_over() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "unfit", HOUR).await;
        orders.send(creator).await.unwrap();
        world.rail.set_next_proof(proof("no order"));
        buyer.pay().await;
        orders.feeds().read(creator).await.unwrap();
        let payment = Payment(1, &[("unfit", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        let held = hold_back_next_owed(&world).await;
        let (given, ()) = tokio::join!(orders.give(creator), async {
            owed_held_back(&world).await;
            let host = world.host();
            let requests = host.requests();
            let receipt = requests.owed(creator).await.unwrap().remove(0);
            let (app, _) = world.apps().await[0].clone();
            let app = host.apps().load(app).await.unwrap();
            let (_, store) = host.open(&app).await.unwrap();
            let issued = requests.issue_receipt(&store, &receipt).await.unwrap();
            assert_eq!(issued, Some(true));
            drop(held);
        });
        assert_taken_over(given);
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));

        let orders = restarted(&world);
        orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        payment.seen(&world, None, now()).await;
        cancel(&world, creator, id).await;
        orders.give(creator).await.unwrap();
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

/// This server saw the payment in a block that came too late for a receipt. The chain then has it
/// in an earlier one, and another server takes over the app and makes the receipt.
#[test]
fn a_receipt_that_another_server_issued_is_still_delivered() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        orders.feeds().read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        payment.seen(&world, Some(1), now() + 26 * HOUR).await;
        let held = hold_back_next_owed(&world).await;
        let later = restarted(&world);
        let (given, ()) = tokio::join!(orders.give(creator), async {
            owed_held_back(&world).await;
            payment.seen(&world, None, now()).await;
            payment.seen(&world, Some(1), now()).await;
            world.dispatch.unreachable("POST", "/inbox");
            later.give(creator).await.unwrap();
            assert_eq!(world.dispatch.faults_left(), 0);
            drop(held);
        });
        assert_taken_over(given);
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));

        pass_pause(&world).await;
        later.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_receipt_on_its_way_to_another_buyer_holds_up_no_cancellation() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut other = world.buyer("other").await;
        other.allow(&seller).await;
        shop_order(&world, creator, &other, "other", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut other, "other").await;
        let unfit = shop_order(&world, creator, &buyer, "unfit", HOUR).await;
        orders.send(creator).await.unwrap();
        world.rail.set_next_proof(proof("no order"));
        buyer.pay().await;
        orders.feeds().read(creator).await.unwrap();
        let payment = Payment(1, &[("other", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        world.dispatch.unreachable("POST", "/ops");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);

        let payment = Payment(2, &[("unfit", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        payment.seen(&world, None, now()).await;
        cancel(&world, creator, unfit).await;
        world.database.cleanup().await;
    });
}

/// Such a payment holds up all requests that wait in the seller's app.
#[test]
fn a_payment_in_no_block_holds_up_no_receipt_or_cancellation_of_another_buyer() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let stranger = world.buyer("stranger").await;
        let paid = shop_order(&world, creator, &buyer, "paid", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "paid").await;
        world.setups.feeds.read(creator).await.unwrap();
        let canceled = shop_order(&world, creator, &buyer, "canceled", HOUR).await;
        let unconfirmed = shop_order(&world, creator, &stranger, "unconfirmed", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, unconfirmed, "waiting_for_buyer", Some("proposed")).await;
        let payment = Payment(1, &[("unconfirmed", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        let refused = refusal(&world, creator, unconfirmed, "cancel").await;
        assert_eq!(refused, "payment_detected");

        cancel(&world, creator, canceled).await;
        give_at_second_try(&world, &orders, creator, canceled).await;
        let payment = Payment(2, &[("paid", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        give_at_second_try(&world, &orders, creator, paid).await;
        let canceled = ("canceled".to_owned(), RequestStatus::Cancelled);
        assert!(shown(&mut buyer).await.contains(&canceled));
        assert_eq!(receipted(&mut buyer).await, ["paid"]);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_without_a_receipt_can_be_canceled_once_its_payment_was_undone() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let unfit = shop_order(&world, creator, &buyer, "unfit", HOUR).await;
        orders.send(creator).await.unwrap();
        world.rail.set_next_proof(proof("no order"));
        buyer.pay().await;
        // The block of this one comes too late for a receipt.
        let late = shop_order(&world, creator, &buyer, "late", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "late").await;
        // The server can't check the proof of this one yet.
        let unchecked = usdt_order(&world, creator, &buyer, "unchecked").await;
        orders.send(creator).await.unwrap();
        pay_with(&world, USDT_ENDPOINT);
        buyer.pay().await;
        world.setups.feeds.read(creator).await.unwrap();

        let ids = [unfit, late, unchecked];
        let paid = ["unfit", "late", "unchecked"].map(|reference| (reference, AMOUNT));
        let payment = Payment(1, &paid);
        payment.seen(&world, Some(0), now()).await;
        payment.seen(&world, Some(1), now() + 26 * HOUR).await;
        orders.give(creator).await.unwrap();
        for id in ids {
            let refused = refusal(&world, creator, id, "cancel").await;
            assert_eq!(refused, "payment_detected");
        }
        payment.seen(&world, None, now() + 27 * HOUR).await;
        for id in ids {
            cancel(&world, creator, id).await;
        }
        orders.give(creator).await.unwrap();
        for id in ids {
            assert_eq!(owed(&world, id).await, None);
            assert_eq!(shop_status(&world, creator, id).await[0], "canceled");
        }
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

#[test]
fn only_an_activated_order_of_the_seller_can_be_canceled() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let prepared = prepared_order(&world, creator, &buyer, "prepared").await;
        assert_eq!(
            refusal(&world, creator, prepared, "cancel").await,
            "invoice_not_activated"
        );
        let (status, _) = ask(&world, creator, prepared, "void").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            refusal(&world, creator, prepared, "cancel").await,
            "lifecycle_terminal"
        );

        let older = world.seller("older", 1).await;
        world.add_seller(&older).await;
        let theirs = shop_order(&world, &older.creator, &buyer, "theirs", HOUR).await;
        for (creator, id) in [(creator, Uuid::new_v4()), (creator, theirs)] {
            let (status, _) = ask(&world, creator, id, "cancel").await;
            assert_eq!(status, StatusCode::NOT_FOUND);
        }
        // Requests that may have gone out through Paykit v0.1 can't be withdrawn.
        for (status, sent) in [
            ("handed_off", Some("1")),
            ("handed_off", None),
            ("permanently_failed", Some("1")),
        ] {
            sqlx::query(
                "UPDATE outbox
                 SET status = $2, sdk_outbound_message_id = $3, sdk_event_id = $3,
                     sdk_payment_request_id = $3
                 WHERE marketplace_preparation_id = $1",
            )
            .bind(theirs)
            .bind(status)
            .bind(sent)
            .execute(world.database.pool())
            .await
            .unwrap();
            assert_eq!(
                refusal(&world, &older.creator, theirs, "cancel").await,
                "invoice_active"
            );
        }
        world.database.cleanup().await;
    });
}
