//! Servers that stop while they send a request: its buyer gets exactly one.
#![recursion_limit = "256"]

use std::{sync::Arc, time::Duration};

use axum::http::StatusCode;
use orders::{
    AMOUNT, HOUR, Payment, ask, assert_order, market, now, owed, pass_payment_deadlines, pay,
    receipted, references, restarted, shop_order, shop_status,
};
use paykit_sdk_v02::RequestStatus;
use paykit_server::{
    domain::locks::CreatorPubky, seller_feeds::SellerFeeds, seller_orders::SellerOrders,
};
use pubky_dispatch_client::app::KEPT_BATCH_ANSWER_MS;
use sellers::{Buyer, World, run};
use sqlx::PgPool;
use tokio::{runtime::Runtime, task::JoinSet};
use uuid::Uuid;

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;

/// A server that sends a seller's orders. It stops at once, with whatever it is doing.
struct Server(Runtime);

impl Server {
    fn start(world: &World, creator: &CreatorPubky) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_stack_size(16 << 20)
            .enable_all()
            .build()
            .unwrap();
        let _entered = runtime.enter();
        let pool = PgPool::connect_lazy(world.database.database_url()).unwrap();
        let feeds = SellerFeeds::new(world.host_on(&pool));
        let orders = Arc::new(SellerOrders::new(Arc::new(feeds)));
        let creator = creator.clone();
        runtime.spawn(async move { orders.send(&creator).await });
        Self(runtime)
    }

    fn stop(self) {
        tokio::task::block_in_place(|| self.0.shutdown_timeout(Duration::from_secs(10)));
    }
}

async fn until<F: Future<Output = bool>>(done: impl Fn() -> F) {
    let wait = async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(30), wait).await;
    waited.expect("it takes too long");
}

/// A server that has made the request of an order, and whose first message about it is still on
/// its way.
async fn sending(world: &World, creator: &CreatorPubky, id: Uuid) -> Server {
    // One that a stopped server left on its way still counts.
    let held = world.dispatch.held_back_now();
    world.dispatch.hold_back_next("POST", "/ops");
    let server = Server::start(world, creator);
    until(async || world.dispatch.held_back_now() > held).await;
    assert_order(world, id, "sending", None).await;
    server
}

/// A server stops while its first message about an order's request is on its way.
async fn crash_while_sending(world: &World, creator: &CreatorPubky, id: Uuid) {
    sending(world, creator, id).await.stop();
    world.dispatch.let_go();
    assert_order(world, id, "sending", None).await;
}

/// A server stops when it has sent an order's request and before that is on the order.
async fn crash_before_saving(world: &World, creator: &CreatorPubky, id: Uuid) {
    let server = sending(world, creator, id).await;
    let mut order = world.database.pool().begin().await.unwrap();
    sqlx::query("SELECT 1 FROM outbox WHERE marketplace_preparation_id = $1 FOR UPDATE")
        .bind(id)
        .execute(&mut *order)
        .await
        .unwrap();
    world.dispatch.let_go();
    until(async || {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
             WHERE datname = CURRENT_DATABASE() AND wait_event_type = 'Lock')",
        )
        .fetch_one(world.database.pool())
        .await
        .unwrap()
    })
    .await;
    server.stop();
    order.rollback().await.unwrap();
    assert_order(world, id, "sending", None).await;
}

/// A restarted server gets the order's request to its buyer. They get each of the `expected`
/// requests once, also after another restart.
async fn assert_arrives_once(
    world: &World,
    creator: &CreatorPubky,
    buyer: &mut Buyer,
    id: Uuid,
    expected: &[&str],
) {
    for _ in 0..2 {
        let orders = restarted(world);
        orders.feeds().read(creator).await.unwrap();
        orders.send(creator).await.unwrap();
        let requests = orders.feeds().host().requests();
        let undelivered = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, undelivered).await.unwrap();
        assert_order(world, id, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), expected);
    }
}

async fn cancel(world: &World, creator: &CreatorPubky, id: Uuid) {
    let (status, answer) = ask(world, creator, id, "cancel").await;
    assert_eq!(status, StatusCode::OK, "{answer}");
}

#[test]
fn a_request_goes_out_after_a_crash_before_its_sending() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        let requests = world.setups.feeds.host().requests();
        let unsent = requests.unsent(creator).await.unwrap()[0];
        assert!(requests.start(creator, unsent).await.unwrap().is_some());
        assert_arrives_once(&world, creator, &mut buyer, id, &["order"]).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_that_went_out_before_a_crash_is_not_sent_again() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        crash_before_saving(&world, creator, id).await;
        assert_eq!(references(&buyer.requests().await), ["order"]);
        assert_arrives_once(&world, creator, &mut buyer, id, &["order"]).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_that_a_crash_left_waiting_goes_out_once() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        crash_while_sending(&world, creator, id).await;
        assert!(buyer.requests().await.is_empty());

        // While the request still waits, or the feed can't be read, nothing is decided.
        let orders = restarted(&world);
        world.dispatch.unreachable("POST", "/ops");
        orders.feeds().read(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_order(&world, id, "sending", None).await;
        // The first request for the feed asks for the time, to send again.
        world.dispatch.unreachable_after("GET", "/feed", 1);
        assert!(orders.feeds().read(creator).await.is_err());
        assert_eq!(world.dispatch.faults_left(), 0);
        orders.send(creator).await.unwrap();
        assert_order(&world, id, "sending", None).await;
        assert_arrives_once(&world, creator, &mut buyer, id, &["order"]).await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_takes_over_what_became_of_its_request() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let mut ids = Vec::new();
        for reference in ["rejected", "proven", "elsewhere", "canceled"] {
            let id = shop_order(&world, creator, &buyer, reference, HOUR).await;
            crash_before_saving(&world, creator, id).await;
            match reference {
                "rejected" => {
                    let request = buyer.requests().await[0].request;
                    buyer.app.reject_request(&request, None).await.unwrap();
                }
                "proven" => pay(&world, &mut buyer, reference).await,
                "elsewhere" => {}
                _ => cancel(&world, creator, id).await,
            }
            ids.push(id);
        }
        let [rejected, proven, elsewhere, canceled] = ids[..] else {
            unreachable!();
        };
        let payment = Payment(1, &[("proven", AMOUNT), ("elsewhere", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;

        let orders = restarted(&world);
        let requests = orders.feeds().host().requests();
        orders.feeds().read(creator).await.unwrap();
        assert_order(&world, rejected, "delivered", Some("rejected")).await;
        assert_order(&world, proven, "delivered", Some("proof_submitted")).await;
        assert_order(&world, elsewhere, "delivered", Some("accepted")).await;
        assert_order(&world, canceled, "delivered", Some("proposed")).await;
        assert!(requests.unsent(creator).await.unwrap().is_empty());

        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["proven"]);
        let shown = buyer.requests().await;
        assert_eq!(
            references(&shown),
            ["canceled", "elsewhere", "proven", "rejected"]
        );
        let withdrawn = shown
            .iter()
            .find(|request| request.payment_reference == "canceled");
        assert_eq!(withdrawn.unwrap().status, RequestStatus::Cancelled);
        assert_eq!(shop_status(&world, creator, canceled).await[0], "canceled");
        world.database.cleanup().await;
    });
}

/// Its buyer may have the request, so somebody has to look soon.
#[test]
fn an_order_canceled_after_a_crash_is_still_served() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        crash_before_saving(&world, creator, id).await;
        cancel(&world, creator, id).await;
        let orders = restarted(&world);
        let mut served = JoinSet::new();
        let withdrawn = async {
            loop {
                let shown = buyer.requests().await;
                if shown[0].status == RequestStatus::Cancelled {
                    return shown.len();
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::select! {
            () = orders.serve(&mut served) => {}
            shown = tokio::time::timeout(Duration::from_secs(30), withdrawn) => {
                assert_eq!(shown.expect("the buyer hears of it"), 1);
            }
        }
        served.shutdown().await;
        world.database.cleanup().await;
    });
}

/// After 30 days the app gives up what it couldn't send, or doesn't know to have sent.
#[test]
fn a_request_that_the_app_gave_up_is_withdrawn_or_never_went_out() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let sent = shop_order(&world, creator, &buyer, "sent", HOUR).await;
        world.dispatch.lose_answer("POST", "/ops");
        crash_before_saving(&world, creator, sent).await;
        assert_eq!(world.dispatch.faults_left(), 0);
        world.dispatch.advance_ms(KEPT_BATCH_ANSWER_MS);
        restarted(&world).feeds().read(creator).await.unwrap();
        assert_order(&world, sent, "permanently_failed", Some("canceled")).await;
        assert_eq!(shop_status(&world, creator, sent).await[0], "canceled");

        let unsent = shop_order(&world, creator, &buyer, "unsent", HOUR).await;
        crash_while_sending(&world, creator, unsent).await;
        world.dispatch.advance_ms(KEPT_BATCH_ANSWER_MS);
        pass_payment_deadlines(&world).await;
        for orders in [restarted(&world), restarted(&world)] {
            orders.feeds().read(creator).await.unwrap();
            orders.send(creator).await.unwrap();
            orders.give(creator).await.unwrap();
            assert_order(&world, unsent, "permanently_failed", None).await;
            assert_order(&world, sent, "permanently_failed", Some("canceled")).await;
        }
        let shown = buyer.requests().await;
        assert!(
            shown
                .iter()
                .all(|request| request.status != RequestStatus::Open)
        );
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_that_never_went_out_ends_with_its_payment_deadline() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        let requests = world.setups.feeds.host().requests();
        let unsent = requests.unsent(creator).await.unwrap()[0];
        assert!(requests.start(creator, unsent).await.unwrap().is_some());
        pass_payment_deadlines(&world).await;
        requests.expire().await.unwrap();
        assert_order(&world, id, "sending", None).await;

        let orders = restarted(&world);
        orders.feeds().read(creator).await.unwrap();
        orders.send(creator).await.unwrap();
        assert_order(&world, id, "permanently_failed", None).await;
        assert!(buyer.requests().await.is_empty());
        world.database.cleanup().await;
    });
}

/// What the removed app couldn't send is gone with it. The rest is in the new one's records.
#[test]
fn a_new_app_finds_out_what_the_removed_one_sent() {
    run(async |world| {
        let (mut seller, mut buyer, _) = market(&world).await;
        let creator = seller.creator.clone();
        let sent = shop_order(&world, &creator, &buyer, "sent", HOUR).await;
        crash_before_saving(&world, &creator, sent).await;
        assert_eq!(references(&buyer.requests().await), ["sent"]);
        let unsent = shop_order(&world, &creator, &buyer, "unsent", HOUR).await;
        crash_while_sending(&world, &creator, unsent).await;

        let (app, _) = world.apps().await[0].clone();
        seller.remove(world.app_id(app).await).await;
        // Following the feed ends when it finds that out.
        restarted(&world).feeds().follow(&creator).await;
        assert_order(&world, unsent, "sending", None).await;
        world.connect_again(&mut seller).await;
        assert_ne!(world.assert_one_working_app().await, app);
        let expected = ["sent", "unsent"];
        assert_arrives_once(&world, &creator, &mut buyer, unsent, &expected).await;
        // The new app can't tell whether that one has arrived.
        assert_order(&world, sent, "sent", Some("proposed")).await;
        world.database.cleanup().await;
    });
}

/// The Shop's next try is an order of its own, so neither takes the other's request for its own.
#[test]
fn a_new_try_after_a_cancellation_is_told_apart_from_the_first() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let first = shop_order(&world, creator, &buyer, "first", HOUR).await;
        orders.send(creator).await.unwrap();
        buyer.requests().await;
        cancel(&world, creator, first).await;
        let second = shop_order(&world, creator, &buyer, "second", HOUR).await;
        crash_while_sending(&world, creator, second).await;
        // The buyer hasn't heard of the cancellation.
        pay(&world, &mut buyer, "first").await;

        let expected = ["first", "second"];
        assert_arrives_once(&world, creator, &mut buyer, second, &expected).await;
        let orders = restarted(&world);
        orders.feeds().read(creator).await.unwrap();
        orders.give(creator).await.unwrap();
        assert_eq!(shop_status(&world, creator, first).await[0], "canceled");
        assert_eq!(owed(&world, first).await, None);
        assert!(receipted(&mut buyer).await.is_empty());
        assert_order(&world, second, "delivered", Some("proposed")).await;
        world.database.cleanup().await;
    });
}
