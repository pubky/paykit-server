//! Servers that stop while they send a request: its buyer gets exactly one.
#![recursion_limit = "256"]

use std::{sync::Arc, time::Duration};

use axum::http::StatusCode;
use orders::{
    AMOUNT, BITCOIN, HOUR, Orders, Payment, address, ask, assert_order, damage_record, invoices,
    is_let_in, lock, locks_order, market, now, owed, pass_pause, pass_payment_deadlines, pay,
    receipted, references, repair_record, repeated_order, restarted, shop, shop_order, shop_status,
    usdt_order,
};
use paykit_sdk_v02::{
    Asset, Decimal, PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload,
    PaymentReference, RequestDestination, RequestDraft, RequestStatus,
};
use paykit_server::{
    application::{
        marketplace_preparation::{PrepareMarketplaceError, PrepareMarketplaceRequest},
        payment_request_status::PaymentRequestStatusOperations,
    },
    config::BitcoinNetwork,
    domain::{
        invoice::CriterionAsset,
        locks::{CreatorPubky, parse_bundle_id},
    },
    persistence::{PersistenceError, RequestDelivery, SentRequest, identity_key},
    seller_connections::seller_preparation,
    seller_feeds::SellerFeeds,
    seller_setup::SellerSetupError,
};
use pubky_dispatch_client::app::KEPT_BATCH_ANSWER_MS;
use sellers::{Buyer, SellerWallet, WAIT, World, account, read_all, run};
use serde_json::Value;
use sqlx::PgPool;
use tokio::{runtime::Runtime, task::JoinSet};
use uuid::Uuid;

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;

const BUNDLE: &str = "000G40R40M30E209185GR38E1W";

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
        let orders = Orders::new(Arc::new(feeds));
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
    world.dispatch.hold_back_next("POST", "/ops");
    let server = Server::start(world, creator);
    until(async || world.dispatch.held_back_now() > 0).await;
    assert_order(world, id, "sending", None).await;
    server
}

/// A server stops while its first message about an order's request is on its way.
async fn crash_while_sending(world: &World, creator: &CreatorPubky, id: Uuid) {
    sending(world, creator, id).await.stop();
    world.dispatch.let_go();
    assert_order(world, id, "sending", None).await;
}

/// A server stops when its app has an order's request and before that is on the order. Its buyer
/// hasn't got it yet.
async fn crash_before_sending(world: &World, creator: &CreatorPubky, id: Uuid) {
    let server = sending(world, creator, id).await;
    let mut order = world.database.pool().begin().await.unwrap();
    let row =
        "SELECT 1 FROM outbox WHERE $1 IN (marketplace_preparation_id, invoice_id) FOR UPDATE";
    let locked = sqlx::query(row).bind(id).execute(&mut *order).await;
    assert_eq!(locked.unwrap().rows_affected(), 1);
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

/// A server stops when it has sent an order's request and before that is on the order.
async fn crash_before_saving(world: &World, creator: &CreatorPubky, id: Uuid) {
    crash_before_sending(world, creator, id).await;
    // As when the next one stops too, once it has sent what waits in the app.
    let host = world.host();
    let app = host.apps().load(world.apps().await[0].0).await.unwrap();
    let (mut paykit, _) = Box::pin(host.open(&app)).await.unwrap();
    paykit.send_apart(false);
    Box::pin(paykit.flush()).await.unwrap();
    assert_order(world, id, "sending", None).await;
}

/// The seller's Dispatch takes an order's request, and its answer gets lost.
async fn lose_answer(world: &World, creator: &CreatorPubky, id: Uuid) {
    world.dispatch.lose_answer("POST", "/ops");
    restarted(world).send(creator).await.unwrap();
    assert_eq!(world.dispatch.faults_left(), 0);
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

/// Marks the seller's only unsent order as one whose request goes out now, and stops there.
async fn start_only(world: &World, creator: &CreatorPubky) {
    let requests = world.setups.feeds.host().requests();
    let [unsent] = requests.unsent(creator).await.unwrap()[..] else {
        panic!("one unsent order");
    };
    assert!(requests.start(creator, unsent).await.unwrap().is_some());
}

/// The seller asks a buyer for a payment that is no order of the server.
async fn ask_elsewhere(world: &World, creator: &CreatorPubky, buyer: &Buyer, reference: &str) {
    let endpoint = (
        PaymentEndpointIdentifier::new(BITCOIN).unwrap(),
        PaymentEndpointPayload::new(&address("elsewhere")).unwrap(),
    );
    let amount = PaymentAmount {
        asset: Asset::new("btc").unwrap(),
        value: Decimal::new("0.00000100").unwrap(),
    };
    let draft = RequestDraft::new(
        amount,
        PaymentReference::new(reference).unwrap(),
        RequestDestination::Endpoints([endpoint].into()),
    );
    let buyer = identity_key(&buyer.reader).unwrap();
    let sent = world.setups.feeds.with(creator, move |paykit| {
        Box::pin(async move {
            Box::pin(paykit.send_request(buyer, draft)).await?;
            Ok(())
        })
    });
    sent.await.unwrap();
    world.setups.feeds.wait_until_sent().await;
}

async fn reject(buyer: &mut Buyer, reference: &str) {
    let shown = buyer.requests().await;
    let request = shown
        .iter()
        .find(|request| request.payment_reference == reference);
    let request = request.unwrap().request;
    buyer.app.reject_request(&request, None).await.unwrap();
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

/// It is the first message about the order.
#[test]
fn a_buyer_whom_a_crash_kept_out_is_let_in_after_it() {
    run(async |world| {
        let (seller, _, _) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let id = shop_order(&world, creator, &stranger, "order", HOUR).await;
        crash_while_sending(&world, creator, id).await;
        let orders = restarted(&world);
        orders.read(creator).await;
        let undelivered = orders.feeds().host().requests().undelivered(creator).await;
        orders
            .send_again(creator, undelivered.unwrap())
            .await
            .unwrap();
        assert_order(&world, id, "waiting_for_buyer", Some("proposed")).await;
        assert!(is_let_in(orders.feeds(), creator, &stranger).await);

        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        assert_arrives_once(&world, creator, &mut stranger, id, &["order"]).await;
        world.database.cleanup().await;
    });
}

/// A server first notes on the order that the app has its request, and then sends it.
#[test]
fn a_request_goes_out_once_after_a_crash_before_or_after_it_is_on_its_order() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let before = shop_order(&world, creator, &buyer, "before", HOUR).await;
        crash_before_sending(&world, creator, before).await;
        assert!(buyer.requests().await.is_empty());
        assert_arrives_once(&world, creator, &mut buyer, before, &["before"]).await;

        let after = shop_order(&world, creator, &buyer, "after", HOUR).await;
        world.dispatch.hold_back_next("POST", "/inbox");
        let server = Server::start(&world, creator);
        until(async || world.dispatch.held_back_now() > 0).await;
        server.stop();
        assert_order(&world, after, "sent", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["before"]);
        world.dispatch.let_go();
        assert_arrives_once(&world, creator, &mut buyer, after, &["after", "before"]).await;
        world.database.cleanup().await;
    });
}

/// Which orders end with the earlier account depends on what their buyers have answered.
#[test]
fn a_seller_changes_the_account_once_every_request_is_found() {
    run(async |world| {
        let (mut seller, mut buyer, _) = market(&world).await;
        let creator = seller.creator.clone();
        let before = world.stored(&creator).await;
        let id = shop_order(&world, &creator, &buyer, "order", HOUR).await;
        crash_while_sending(&world, &creator, id).await;

        seller.account = account(1);
        let mut setup = world.begin(Some(&creator)).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("POST", "/ops");
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_eq!(connected, Err(SellerSetupError::Unavailable));
        assert_eq!(world.stored(&creator).await, before);
        assert_order(&world, id, "sending", None).await;
        assert_eq!(shop_status(&world, &creator, id).await[0], Value::Null);

        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(creator.clone())));
        assert_ne!(world.stored(&creator).await, before);
        assert_eq!(shop_status(&world, &creator, id).await[0], "canceled");
        restarted(&world).give(&creator).await.unwrap();
        for request in buyer.requests().await {
            assert_eq!(request.status, RequestStatus::Cancelled);
        }
        assert_eq!(owed(&world, id).await, None);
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
        let paid = ["rejected", "proven", "elsewhere"].map(|reference| (reference, AMOUNT));
        Payment(1, &paid).seen(&world, Some(1), now()).await;
        for id in [rejected, proven, elsewhere] {
            let status = shop_status(&world, creator, id).await;
            assert_eq!(status, [Value::Null, "confirmed".into()]);
        }

        let orders = restarted(&world);
        let requests = orders.feeds().host().requests();
        orders.feeds().read(creator).await.unwrap();
        for (id, state) in [
            (rejected, "rejected"),
            (proven, "proof_submitted"),
            (elsewhere, "accepted"),
        ] {
            assert_eq!(shop_status(&world, creator, id).await, [state, "confirmed"]);
        }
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

#[test]
fn a_request_from_before_a_crash_does_not_arrive_once_its_order_has_ended() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        for (transaction, ended, next, confirmations) in [
            (0, "canceled", "after canceled", None),
            (1, "paid", "after paid", Some(1)),
            (2, "seen", "after seen", Some(0)),
        ] {
            let id = shop_order(&world, creator, &buyer, ended, HOUR).await;
            crash_while_sending(&world, creator, id).await;
            let paid = [(ended, AMOUNT)];
            let payment = Payment(transaction, &paid);
            if confirmations.is_some() {
                payment.seen(&world, confirmations, now()).await;
            } else {
                cancel(&world, creator, id).await;
            }

            // The buyer's next request waits behind the first one, which the server doesn't know about yet.
            let orders = restarted(&world);
            let next = shop_order(&world, creator, &buyer, next, HOUR).await;
            orders.send(creator).await.unwrap();
            assert_order(&world, next, "sending", None).await;
            assert_order(&world, id, "sending", None).await;

            orders.feeds().read(creator).await.unwrap();
            let requests = orders.feeds().host().requests();
            let undelivered = requests.undelivered(creator).await.unwrap();
            orders.send_again(creator, undelivered).await.unwrap();
            let shown = buyer.requests().await;
            assert!(!references(&shown).contains(&ended));

            if confirmations.is_some() {
                payment.seen(&world, Some(1), now()).await;
            }
            let undelivered = requests.undelivered(creator).await.unwrap();
            orders.send_again(creator, undelivered).await.unwrap();
            assert_order(&world, next, "delivered", Some("proposed")).await;
        }
        let shown = buyer.requests().await;
        let expected = ["after canceled", "after paid", "after seen"];
        assert_eq!(references(&shown), expected);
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
        lose_answer(&world, creator, sent).await;
        // A payment doesn't undo that.
        let payment = Payment(1, &[("sent", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        world.dispatch.advance_ms(KEPT_BATCH_ANSWER_MS);
        let orders = restarted(&world);
        orders.feeds().read(creator).await.unwrap();
        orders.feeds().wait_until_sent().await;
        assert_order(&world, sent, "permanently_failed", Some("canceled")).await;
        assert_eq!(owed(&world, sent).await, None);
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

/// Then nothing that follows a read is done, as when a restored app has caught up.
#[test]
fn a_read_in_which_the_store_closes_does_not_count() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let creator = &seller.creator;
        // A server with an app that has given up the order's request and hasn't canceled it yet.
        let given_up = async |reference| {
            let id = shop_order(&world, creator, &buyer, reference, HOUR).await;
            lose_answer(&world, creator, id).await;
            world.dispatch.advance_ms(KEPT_BATCH_ANSWER_MS);
            let orders = restarted(&world);
            let received = orders.feeds().with(creator, move |paykit| {
                Box::pin(async move {
                    Box::pin(paykit.receive(None)).await?;
                    Ok(())
                })
            });
            received.await.unwrap();
            (id, orders)
        };
        let (first, orders) = given_up("first").await;
        let feeds = orders.feeds();
        let (read, ()) = tokio::join!(feeds.read(creator), close_store_in_cancellation(&world));
        assert!(read.is_err());
        assert_order(&world, first, "sending", None).await;
        assert!(feeds.read(creator).await.unwrap().0);
        assert_order(&world, first, "permanently_failed", Some("canceled")).await;

        let (_, orders) = given_up("second").await;
        let preparation = seller_preparation(
            Arc::clone(orders.feeds()),
            Arc::new(shop(&world)),
            &world.config().paykit,
            BitcoinNetwork::Regtest,
        )
        .with_request_deadline(HOUR);
        let reference = Uuid::new_v4().to_string();
        let new = || PrepareMarketplaceRequest {
            creator: creator.clone(),
            reader: buyer.reader.clone(),
            reference: reference.clone(),
            amount: AMOUNT,
            asset: CriterionAsset::Btc,
            accepted_assets: None,
            operation_id: "new".to_owned(),
            payment_window_seconds: HOUR.as_secs(),
            description: None,
        };
        let order = preparation.prepare(new());
        let (order, ()) = tokio::join!(order, close_store_in_cancellation(&world));
        let unavailable = PrepareMarketplaceError::CreatorSessionUnavailable;
        assert_eq!(order.unwrap_err(), unavailable);
        preparation.prepare(new()).await.unwrap();
        world.database.cleanup().await;
    });
}

/// The app has just made a cancellation, and loses its database when it notes that.
async fn close_store_in_cancellation(world: &World) {
    world.dispatch.hold_back_next("POST", "/ops");
    until(async || world.dispatch.held_back_now() > 0).await;
    sqlx::raw_sql(
        "CREATE SEQUENCE writes;
         CREATE FUNCTION lose_first_write() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             IF NEXTVAL('writes') = 1 THEN
                 PERFORM PG_TERMINATE_BACKEND(PG_BACKEND_PID());
             END IF;
             RETURN NULL;
         END $$;
         CREATE TRIGGER lose_first_write BEFORE INSERT ON seller_app_state
             FOR EACH STATEMENT EXECUTE FUNCTION lose_first_write()",
    )
    .execute(world.database.pool())
    .await
    .unwrap();
    world.dispatch.let_go();
    until(async || {
        sqlx::query_scalar("SELECT IS_CALLED FROM writes")
            .fetch_one(world.database.pool())
            .await
            .unwrap()
    })
    .await;
    sqlx::raw_sql(
        "DROP TRIGGER lose_first_write ON seller_app_state;
         DROP FUNCTION lose_first_write;
         DROP SEQUENCE writes",
    )
    .execute(world.database.pool())
    .await
    .unwrap();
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
        // Its buyer may have paid it in time, so somebody has to look soon.
        assert!(requests.has_work(creator).await.unwrap());
        assert_eq!(requests.apps_with_work().await.unwrap().len(), 1);

        let orders = restarted(&world);
        orders.feeds().read(creator).await.unwrap();
        orders.send(creator).await.unwrap();
        assert_order(&world, id, "permanently_failed", None).await;
        assert!(!requests.has_work(creator).await.unwrap());
        assert!(requests.apps_with_work().await.unwrap().is_empty());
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

/// A new app that doesn't list the request of an order can't tell for sure whether it went out. A
/// payment in Bitcoin counts whichever request the buyer pays, so that order goes out again.
#[test]
fn an_order_in_usdt_is_asked_for_once() {
    run(async |world| {
        let (mut seller, mut buyer, _) = market(&world).await;
        let creator = seller.creator.clone();
        let bitcoin = shop_order(&world, &creator, &buyer, "bitcoin", HOUR).await;
        crash_before_saving(&world, &creator, bitcoin).await;
        let usdt = usdt_order(&world, &creator, &buyer, "usdt").await;
        crash_before_saving(&world, &creator, usdt).await;
        assert_order(&world, bitcoin, "sending", None).await;
        assert_eq!(references(&buyer.requests().await), ["bitcoin", "usdt"]);

        let orders = restarted(&world);
        let records = orders.feeds().with(&creator, |paykit| {
            Box::pin(async move {
                Box::pin(paykit.receive(None)).await?;
                let sales = paykit.payee_activity().await?;
                Ok(sales.iter().map(|sale| sale.record).collect::<Vec<_>>())
            })
        });
        let records = records.await.unwrap();
        assert_eq!(records.len(), 2);
        seller.remove(seller.app()).await;
        for record in &records {
            let dropped = world
                .dispatch
                .drop_record(&seller.origin, &seller.identity, record);
            dropped.await.unwrap();
        }
        world.connect_again(&mut seller).await;
        for _ in 0..2 {
            let orders = restarted(&world);
            orders.feeds().read(&creator).await.unwrap();
            orders.send(&creator).await.unwrap();
            assert_order(&world, bitcoin, "delivered", Some("proposed")).await;
            assert_order(&world, usdt, "sending", None).await;
        }
        let expected = ["bitcoin", "bitcoin", "usdt"];
        assert_eq!(references(&buyer.requests().await), expected);

        // It ends as any other order that nobody has paid.
        let seen = async || {
            let (status, answer) = ask(&world, &creator, usdt, "status").await;
            assert_eq!(status, StatusCode::OK, "{answer}");
            let facts = ["proposal_delivery_state", "request_state", "payment_state"];
            facts.map(|fact| answer[fact].clone())
        };
        let waits = ["pending".into(), Value::Null, "undetected".into()];
        assert_eq!(seen().await, waits);
        sqlx::query(
            "UPDATE marketplace_payment_preparations SET payment_deadline = CLOCK_TIMESTAMP()",
        )
        .execute(world.database.pool())
        .await
        .unwrap();
        let requests = world.setups.feeds.host().requests();
        requests.expire().await.unwrap();
        let over = ["pending".into(), Value::Null, "expired".into()];
        assert_eq!(seen().await, over);
        assert!(!requests.has_work(&creator).await.unwrap());
        world.database.cleanup().await;
    });
}

/// Before that its buyer may have it and can't be told of a cancellation, so there is none, also while
/// the new app hasn't looked for it yet.
#[test]
fn an_order_in_usdt_goes_on_once_its_request_turns_up() {
    run(async |world| {
        let (mut seller, mut buyer, _) = market(&world).await;
        let mut bitkit = world.sellers_bitkit(&mut seller).await;
        let creator = seller.creator.clone();
        let id = usdt_order(&world, &creator, &buyer, "order").await;
        crash_before_saving(&world, &creator, id).await;
        assert_eq!(references(&buyer.requests().await), ["order"]);
        read_all(&mut bitkit).await;
        let record = bitkit.payee_activity().await.unwrap().entries[0].record;

        let (app, _) = world.apps().await[0].clone();
        seller.remove(world.app_id(app).await).await;
        let dropped = world
            .dispatch
            .drop_record(&seller.origin, &seller.identity, &record);
        dropped.await.unwrap();
        let mut setup = world.begin(Some(&creator)).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("GET", "/feed");
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Err(SellerSetupError::Unavailable));
        assert_eq!(world.dispatch.faults_left(), 0);
        let refused = async || {
            let (status, answer) = ask(&world, &creator, id, "cancel").await;
            assert_eq!(status, StatusCode::CONFLICT, "{answer}");
            assert_eq!(answer["error"]["code"], "invoice_active");
        };
        refused().await;
        let orders = restarted(&world);
        assert_eq!(orders.feeds().resume().await.unwrap(), 0);
        assert_order(&world, id, "sending", None).await;
        refused().await;

        // The seller goes on at another Dispatch, and their Bitkit brings its records along.
        read_all(&mut bitkit).await;
        world.go_on_elsewhere(&mut seller).await;
        Box::pin(bitkit.app_mut().refresh_identity()).await.unwrap();
        read_all(&mut bitkit).await;
        orders.feeds().read(&creator).await.unwrap();
        assert_order(&world, id, "sent", Some("proposed")).await;
        cancel(&world, &creator, id).await;
        orders.give(&creator).await.unwrap();
        let [request] = &buyer.requests().await[..] else {
            panic!("one request");
        };
        assert_eq!(request.status, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

/// A stranger's orders that end after the seller has removed the app and connected another one, which
/// can't open the records of their requests, or doesn't find them if they are `lost`: one is paid, one
/// is canceled, and of a paid one nobody knows whether its request went out. The stranger hasn't
/// allowed the seller.
async fn ended_with_removed_app(
    world: &World,
    seller: &mut SellerWallet,
    stranger: &Buyer,
    orders: &Orders,
    lost: bool,
) -> [Uuid; 2] {
    let creator = seller.creator.clone();
    let (mut ids, mut records) = (Vec::new(), Vec::new());
    for name in ["paid", "canceled"] {
        let id = shop_order(world, &creator, stranger, name, HOUR).await;
        orders.send(&creator).await.unwrap();
        assert_order(world, id, "waiting_for_buyer", Some("proposed")).await;
        records.push(damage_record(world, &creator).await.0);
        ids.push(id);
    }
    let unclear = shop_order(world, &creator, stranger, "unclear", HOUR).await;
    start_only(world, &creator).await;

    seller.remove(seller.app()).await;
    for record in records.iter().filter(|_| lost) {
        let dropped = world
            .dispatch
            .drop_record(&seller.origin, &seller.identity, record);
        dropped.await.unwrap();
    }
    world.connect_again(seller).await;
    let [paid, canceled] = ids[..] else {
        panic!("two orders");
    };
    let payment = Payment(1, &[("paid", AMOUNT), ("unclear", AMOUNT)]);
    payment.seen(world, Some(1), now()).await;
    cancel(world, &creator, canceled).await;
    assert_eq!(owed(world, paid).await.as_deref(), Some("closing"));
    assert_eq!(owed(world, canceled).await.as_deref(), Some("cancellation"));
    // An app that has read everything knows that this one never went out.
    let expected = if lost { "queued" } else { "sending" };
    assert_order(world, unclear, expected, None).await;
    [paid, canceled]
}

/// What the removed app couldn't send is gone with it, so it can't arrive with something else.
#[test]
fn a_removed_app_holds_up_no_request_of_the_new_one() {
    run(async |world| {
        let (mut seller, _, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let mut stranger = world.buyer("stranger").await;
        let mut late = world.buyer("late").await;
        ended_with_removed_app(&world, &mut seller, &stranger, &orders, false).await;

        let ids = [
            shop_order(&world, &creator, &stranger, "again", HOUR).await,
            shop_order(&world, &creator, &late, "late", HOUR).await,
        ];
        orders.send(&creator).await.unwrap();
        for id in ids {
            assert_order(&world, id, "waiting_for_buyer", Some("proposed")).await;
        }
        stranger.allow(&seller).await;
        late.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let requests = orders.feeds().host().requests();
        let undelivered = requests.undelivered(&creator).await.unwrap();
        assert_eq!(undelivered.len(), 2);
        orders.send_again(&creator, undelivered).await.unwrap();
        for id in ids {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        assert_eq!(references(&stranger.requests().await), ["again"]);
        assert_eq!(references(&late.requests().await), ["late"]);
        world.database.cleanup().await;
    });
}

/// Nobody can tell those buyers any more that their orders have ended. That is certain only once the
/// new app has read everything.
#[test]
fn what_a_removed_app_owed_ends_once_the_new_one_has_read_everything() {
    run(async |world| {
        let (mut seller, _, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let stranger = world.buyer("stranger").await;
        let ended = ended_with_removed_app(&world, &mut seller, &stranger, &orders, true).await;

        for (day, path) in [(1, "/feed"), (2, "/records?collection")] {
            // An app lists its records again under each new certificate.
            let expires_at = world.dispatch.now_ms() + day * 24 * 60 * 60 * 1_000;
            seller.set_expiry(seller.app(), expires_at).await;
            world.dispatch.unreachable("GET", path);
            // It says that it has to wait.
            let _ = orders.give(&creator).await;
            assert_eq!(world.dispatch.faults_left(), 0);
            for id in ended {
                assert!(owed(&world, id).await.is_some());
            }
            pass_pause(&world).await;
            // The Dispatch answers again.
            world.setups.feeds.read(&creator).await.unwrap();
        }
        orders.give(&creator).await.unwrap();
        for id in ended {
            assert_eq!(owed(&world, id).await, None);
        }
        world.database.cleanup().await;
    });
}

/// The record that the new app can't open yet can be the one of that order. Until it can, this holds up
/// nobody else.
#[test]
fn a_removed_app_owes_a_cancellation_until_the_new_one_can_open_the_record() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let id = shop_order(&world, &creator, &buyer, "order", HOUR).await;
        orders.send(&creator).await.unwrap();
        assert_eq!(references(&buyer.requests().await), ["order"]);
        assert_order(&world, id, "delivered", Some("proposed")).await;
        let damaged = damage_record(&world, &creator).await;
        seller.remove(seller.app()).await;
        world.connect_again(&mut seller).await;
        cancel(&world, &creator, id).await;

        for name in ["next", "last"] {
            orders.give(&creator).await.unwrap();
            assert_eq!(owed(&world, id).await.as_deref(), Some("cancellation"));
            pass_pause(&world).await;
            let next = shop_order(&world, &creator, &buyer, name, HOUR).await;
            orders.send(&creator).await.unwrap();
            assert_order(&world, next, "delivered", Some("proposed")).await;
        }
        repair_record(&world, &creator, damaged).await;
        orders.give(&creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        let mut requests = buyer.requests().await;
        requests.retain(|request| request.status == RequestStatus::Cancelled);
        assert_eq!(references(&requests), ["order"]);
        world.database.cleanup().await;
    });
}

/// The app doesn't list a record that it can't open, and that can be the order's request.
#[test]
fn a_request_whose_record_the_app_cannot_open_is_not_sent_again() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        crash_before_saving(&world, creator, id).await;
        damage_record(&world, creator).await;

        for orders in [restarted(&world), restarted(&world)] {
            orders.feeds().read(creator).await.unwrap();
            orders.send(creator).await.unwrap();
            assert_order(&world, id, "sending", None).await;
        }
        assert_eq!(references(&buyer.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

/// Its buyer may have it and can't be told that the order has ended, so they can still pay it.
#[test]
fn an_order_whose_request_nobody_can_find_is_not_canceled() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        crash_before_saving(&world, creator, id).await;
        damage_record(&world, creator).await;
        let orders = restarted(&world);
        orders.feeds().read(creator).await.unwrap();
        let refused = async || {
            let (status, answer) = ask(&world, creator, id, "cancel").await;
            assert_eq!(status, StatusCode::CONFLICT, "{answer}");
            answer["error"]["code"].clone()
        };
        assert_eq!(refused().await, "invoice_active");

        // It holds up no other order.
        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_order(&world, next, "sent", Some("proposed")).await;
        let requests = orders.feeds().host().requests();
        let undelivered = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, undelivered).await.unwrap();
        assert_order(&world, next, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["next", "order"]);

        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        assert_eq!(refused().await, "payment_detected");
        payment.seen(&world, Some(1), now()).await;
        let paid = ["accepted", "confirmed"].map(Value::from);
        assert_eq!(shop_status(&world, creator, id).await, paid);
        world.database.cleanup().await;
    });
}

/// Its request can still wait in the app, which would send it together with the others to this buyer.
#[test]
fn a_paid_order_whose_request_nobody_can_find_holds_up_its_buyers_others() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let mut other = world.buyer("other").await;
        other.allow(&seller).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        crash_before_sending(&world, creator, id).await;
        damage_record(&world, creator).await;
        let orders = restarted(&world);
        orders.feeds().read(creator).await.unwrap();
        assert_order(&world, id, "sending", None).await;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;

        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        let another = shop_order(&world, creator, &other, "another", HOUR).await;
        let requests = orders.feeds().host().requests();
        for (gone, expected) in [(false, vec![]), (true, vec!["next", "order"])] {
            if gone {
                payment.seen(&world, None, now()).await;
            }
            orders.send(creator).await.unwrap();
            let undelivered = requests.undelivered(creator).await.unwrap();
            orders.send_again(creator, undelivered).await.unwrap();
            assert_eq!(references(&buyer.requests().await), expected);
            assert_order(&world, another, "delivered", Some("proposed")).await;
        }
        assert_order(&world, next, "delivered", Some("proposed")).await;
        world.database.cleanup().await;
    });
}

/// The app can't tell any more whether the request went out, so nothing else will.
#[test]
fn a_payment_counts_although_the_app_cannot_open_the_record_of_its_request() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let shop = shop_order(&world, creator, &buyer, "shop", HOUR).await;
        crash_before_saving(&world, creator, shop).await;
        damage_record(&world, creator).await;
        let bundle = parse_bundle_id(BUNDLE).unwrap();
        let locks = locks_order(&world, creator, &buyer, &lock(creator, 'G'), BUNDLE).await;
        crash_before_saving(&world, creator, locks).await;
        damage_record(&world, creator).await;
        let asked = references(&buyer.requests().await).len();
        assert_eq!(asked, 2);

        let paid = Payment(1, &[("shop", AMOUNT), (BUNDLE, AMOUNT)]);
        let states = async || {
            let [shop, _] = shop_status(&world, creator, shop).await;
            let locks = invoices(&world).lookup(creator, &bundle).await.unwrap();
            (shop, locks.unwrap().request_state().as_str())
        };
        paid.seen(&world, Some(1), now()).await;
        // The buyer can have declined, as long as that can still be found out.
        assert_eq!(states().await, (Value::Null, "proposed"));
        for _ in 0..2 {
            let orders = restarted(&world);
            orders.feeds().read(creator).await.unwrap();
            assert_eq!(states().await, ("accepted".into(), "accepted"));
            paid.seen(&world, None, now()).await;
            assert_eq!(states().await, (Value::Null, "proposed"));
            // Its buyer may have the request, so they don't get another one.
            orders.send(creator).await.unwrap();
            paid.seen(&world, Some(1), now()).await;
            assert_eq!(states().await, ("accepted".into(), "accepted"));
        }
        assert_eq!(references(&buyer.requests().await).len(), asked);
        world.database.cleanup().await;
    });
}

#[test]
fn a_record_that_the_app_cannot_open_holds_up_no_other_order() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        shop_order(&world, creator, &buyer, "damaged", HOUR).await;
        orders.send(creator).await.unwrap();
        damage_record(&world, creator).await;
        let sent = shop_order(&world, creator, &buyer, "sent", HOUR).await;
        crash_before_saving(&world, creator, sent).await;
        let unsent = shop_order(&world, creator, &buyer, "unsent", HOUR).await;
        start_only(&world, creator).await;
        for _ in 0..2 {
            let orders = restarted(&world);
            orders.feeds().read(creator).await.unwrap();
            orders.send(creator).await.unwrap();
            assert_order(&world, sent, "delivered", Some("proposed")).await;
            // The damaged record could be of this one's request.
            assert_order(&world, unsent, "sending", None).await;
        }
        assert_eq!(references(&buyer.requests().await), ["damaged", "sent"]);
        // Nobody can pay it any more then.
        pass_payment_deadlines(&world).await;
        let requests = orders.feeds().host().requests();
        assert!(!requests.has_work(creator).await.unwrap());
        assert!(requests.apps_with_work().await.unwrap().is_empty());
        world.database.cleanup().await;
    });
}

/// Nothing is canceled without the record, so the order can still be paid if its payment is undone.
#[test]
fn a_paid_request_whose_record_the_app_cannot_open_is_not_closed() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let stranger = world.buyer("stranger").await;
        let paid = shop_order(&world, creator, &stranger, "paid", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, paid, "waiting_for_buyer", Some("proposed")).await;
        damage_record(&world, creator).await;
        let payment = Payment(1, &[("paid", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, paid).await.as_deref(), Some("closing"));

        // Nor when the request of another order is sent again.
        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_order(&world, next, "sent", Some("proposed")).await;
        let requests = world.setups.feeds.host().requests();
        let undelivered = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, undelivered).await.unwrap();
        assert_order(&world, next, "delivered", Some("proposed")).await;
        assert_eq!(owed(&world, paid).await.as_deref(), Some("closing"));

        payment.seen(&world, None, now()).await;
        assert_eq!(owed(&world, paid).await, None);
        world.database.cleanup().await;
    });
}

/// The app keeps what it reports until that is acknowledged, also if the server stops in between.
#[test]
fn what_an_app_reports_is_acknowledged_by_the_next_good_read() {
    async fn kept(orders: &Orders, creator: &CreatorPubky) -> usize {
        let kept = orders.feeds().with(creator, |paykit| {
            Box::pin(async move { Ok(paykit.app_mut().pending_duty_events().await?.len()) })
        });
        kept.await.unwrap()
    }
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        lose_answer(&world, creator, id).await;
        world.dispatch.advance_ms(KEPT_BATCH_ANSWER_MS);

        let read = restarted(&world);
        assert_eq!(kept(&read, creator).await, 0);
        let received = read.feeds().with(creator, |paykit| {
            Box::pin(async move {
                Box::pin(paykit.receive(None)).await?;
                Ok(())
            })
        });
        received.await.unwrap();

        let orders = restarted(&world);
        assert_eq!(kept(&orders, creator).await, 1);
        orders.feeds().read(creator).await.unwrap();
        assert_eq!(kept(&orders, creator).await, 0);
        // The order goes by the app's records.
        assert_order(&world, id, "permanently_failed", Some("canceled")).await;
        world.database.cleanup().await;
    });
}

/// With the app that was sending, nobody may be left who finds out about the request.
#[test]
fn a_payment_counts_once_the_app_that_was_sending_has_ended() {
    run(async |world| {
        let (mut seller, mut buyer, _) = market(&world).await;
        let creator = seller.creator.clone();
        let sent = shop_order(&world, &creator, &buyer, "sent", HOUR).await;
        crash_before_saving(&world, &creator, sent).await;
        assert_eq!(references(&buyer.requests().await), ["sent"]);
        let unsent = shop_order(&world, &creator, &buyer, "unsent", HOUR).await;
        crash_while_sending(&world, &creator, unsent).await;
        let paid = ["sent", "unsent"].map(|reference| (reference, AMOUNT));
        Payment(1, &paid).seen(&world, Some(1), now()).await;
        let assert_state = async |state: Value| {
            for id in [sent, unsent] {
                let status = shop_status(&world, &creator, id).await;
                assert_eq!(status, [state.clone(), "confirmed".into()]);
            }
        };
        assert_state(Value::Null).await;

        let (app, _) = world.apps().await[0].clone();
        seller.remove(world.app_id(app).await).await;
        restarted(&world).feeds().follow(&creator).await;
        assert_eq!(world.apps().await, [(app, "ended".to_owned())]);
        assert_state("accepted".into()).await;

        // The Shop has heard that, so a new app doesn't take it back. It finds one request, and
        // doesn't ask for the other payment a second time.
        world.connect_again(&mut seller).await;
        assert_state("accepted".into()).await;
        for _ in 0..2 {
            let orders = restarted(&world);
            orders.feeds().read(&creator).await.unwrap();
            orders.send(&creator).await.unwrap();
            assert_order(&world, sent, "sent", Some("accepted")).await;
            assert_order(&world, unsent, "queued", None).await;
            assert_eq!(references(&buyer.requests().await), ["sent"]);
            assert_state("accepted".into()).await;
        }
        world.database.cleanup().await;
    });
}

/// The Shop has heard of the payment while the app couldn't go on, and doesn't hear otherwise.
#[test]
fn a_payment_still_counts_once_the_app_that_was_sending_is_renewed() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let (app, _) = world.apps().await[0].clone();
        let expiry = world.dispatch.now_ms() + 60_000;
        seller.set_expiry(world.app_id(app).await, expiry).await;
        orders.feeds().read(&creator).await.unwrap();
        let id = shop_order(&world, &creator, &buyer, "order", HOUR).await;
        crash_before_saving(&world, &creator, id).await;
        Payment(1, &[("order", AMOUNT)])
            .seen(&world, Some(1), now())
            .await;
        let status = [Value::Null, "confirmed".into()];
        assert_eq!(shop_status(&world, &creator, id).await, status);

        world.dispatch.advance_ms(60_001);
        restarted(&world).feeds().follow(&creator).await;
        assert_eq!(world.apps().await, [(app, "ended".to_owned())]);
        let status = ["accepted", "confirmed"];
        assert_eq!(shop_status(&world, &creator, id).await, status);

        world.connect_again(&mut seller).await;
        assert_eq!(world.apps().await, [(app, "ready".to_owned())]);
        // The renewed app has found the request.
        assert_order(&world, id, "delivered", Some("accepted")).await;
        assert_eq!(shop_status(&world, &creator, id).await, status);

        let orders = restarted(&world);
        orders.feeds().read(&creator).await.unwrap();
        orders.send(&creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("accepted")).await;
        assert_eq!(references(&buyer.requests().await), ["order"]);
        assert_eq!(shop_status(&world, &creator, id).await, status);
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

#[test]
fn an_order_never_takes_the_request_of_another() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let first = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let second = repeated_order(&world, creator, &buyer, "order", "second").await;
        start_only(&world, creator).await;
        let expected = ["order"; 2];
        assert_arrives_once(&world, creator, &mut buyer, second, &expected).await;
        let third = repeated_order(&world, creator, &buyer, "order", "third").await;
        crash_before_saving(&world, creator, third).await;
        let expected = ["order"; 3];
        assert_arrives_once(&world, creator, &mut buyer, third, &expected).await;
        for earlier in [first, second] {
            assert_order(&world, earlier, "delivered", Some("proposed")).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_that_two_orders_could_have_sent_is_given_to_neither() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let first = shop_order(&world, creator, &buyer, "order", HOUR).await;
        crash_before_saving(&world, creator, first).await;
        let second = repeated_order(&world, creator, &buyer, "order", "second").await;
        start_only(&world, creator).await;
        for _ in 0..2 {
            let orders = restarted(&world);
            orders.feeds().read(creator).await.unwrap();
            orders.send(creator).await.unwrap();
            for order in [first, second] {
                assert_order(&world, order, "sending", None).await;
            }
            assert_eq!(references(&buyer.requests().await), ["order"]);
        }
        world.database.cleanup().await;
    });
}

/// Another app of the seller can have used the same reference.
#[test]
fn an_order_takes_no_request_that_may_not_be_its_own() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let mut other = world.buyer("other").await;
        other.allow(&seller).await;
        ask_elsewhere(&world, creator, &other, "order").await;
        let order = shop_order(&world, creator, &buyer, "order", HOUR).await;
        start_only(&world, creator).await;
        assert_arrives_once(&world, creator, &mut buyer, order, &["order"]).await;
        assert_eq!(references(&other.requests().await), ["order"]);

        // The server can't tell which of the two is the order's.
        let twice = shop_order(&world, creator, &buyer, "twice", HOUR).await;
        crash_before_saving(&world, creator, twice).await;
        world.setups.feeds.close_idle(Duration::ZERO);
        ask_elsewhere(&world, creator, &buyer, "twice").await;
        reject(&mut buyer, "order").await;
        let orders = restarted(&world);
        orders.feeds().read(creator).await.unwrap();
        orders.send(creator).await.unwrap();
        assert_order(&world, twice, "sending", None).await;
        assert_order(&world, order, "delivered", Some("rejected")).await;
        assert_eq!(
            references(&buyer.requests().await),
            ["order", "twice", "twice"]
        );
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_takes_no_other_request_while_its_own_still_waits() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        ask_elsewhere(&world, creator, &buyer, "order").await;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        crash_while_sending(&world, creator, id).await;
        let orders = restarted(&world);
        world.dispatch.unreachable("POST", "/ops");
        orders.feeds().read(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_order(&world, id, "sending", None).await;
        assert_eq!(references(&buyer.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_that_cannot_be_recorded_holds_up_no_other() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let answered = shop_order(&world, creator, &buyer, "answered", HOUR).await;
        orders.send(creator).await.unwrap();
        let mut unclear = Vec::new();
        for reference in ["first", "second", "third"] {
            let id = shop_order(&world, creator, &buyer, reference, HOUR).await;
            crash_before_saving(&world, creator, id).await;
            reject(&mut buyer, reference).await;
            unclear.push(id);
        }
        reject(&mut buyer, "answered").await;
        let trouble = unclear.remove(1);
        sqlx::query(&format!(
            "ALTER TABLE outbox ADD CONSTRAINT trouble
             CHECK (status = 'sending' OR marketplace_preparation_id <> '{trouble}')"
        ))
        .execute(world.database.pool())
        .await
        .unwrap();
        let orders = restarted(&world);
        orders.feeds().read(creator).await.unwrap();
        assert_order(&world, trouble, "sending", None).await;
        for id in unclear.into_iter().chain([answered]) {
            assert_order(&world, id, "delivered", Some("rejected")).await;
        }

        // The app has nothing new to tell by then.
        sqlx::query("ALTER TABLE outbox DROP CONSTRAINT trouble")
            .execute(world.database.pool())
            .await
            .unwrap();
        orders.feeds().read(creator).await.unwrap();
        assert_order(&world, trouble, "delivered", Some("rejected")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_who_declined_before_a_crash_has_not_accepted_by_paying() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "declined", HOUR).await;
        crash_before_saving(&world, creator, id).await;
        reject(&mut buyer, "declined").await;
        let payment = Payment(1, &[("declined", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        restarted(&world).feeds().read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(
            shop_status(&world, creator, id).await,
            ["rejected", "confirmed"]
        );
        world.database.cleanup().await;
    });
}

/// The answer of the buyer can be in the part of the feed that the app hasn't read.
#[test]
fn an_unfinished_read_tells_nothing_of_an_unclear_request() {
    run(async |world| {
        let (mut seller, mut buyer, _) = market(&world).await;
        let creator = seller.creator.clone();
        let id = shop_order(&world, &creator, &buyer, "declined", HOUR).await;
        crash_before_saving(&world, &creator, id).await;
        reject(&mut buyer, "declined").await;
        let payment = Payment(1, &[("declined", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;

        // With only one of its rights, the app does nothing until the seller renews them.
        let label = world.stored(&creator).await.unwrap().label.unwrap();
        let rights = [
            format!("paykit_request:{label}"),
            "paykit_settlements".to_owned(),
            "paykit_contacts".to_owned(),
        ];
        let orders = restarted(&world);
        let app = seller.app();
        seller.set_rights(app, rights[..1].to_vec()).await;
        orders.feeds().read(&creator).await.unwrap();
        assert_order(&world, id, "sending", None).await;
        assert_eq!(owed(&world, id).await, None);

        world.dispatch.advance_ms(1_000);
        seller.set_rights(app, rights.to_vec()).await;
        // The app asks for its keys with the first read, which can fail.
        orders.feeds().read(&creator).await.ok();
        seller.answer_apps().await;
        orders.feeds().read(&creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        assert_eq!(owed(&world, id).await, None);
        world.database.cleanup().await;
    });
}

/// A server can lose the app to another one before it notes what it has found out.
#[test]
fn a_server_ends_no_try_that_another_one_began() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        start_only(&world, creator).await;
        let requests = world.setups.feeds.host().requests();
        let found = requests.unclear(creator).await.unwrap().remove(0);
        // The other server finds out the same, and tries again.
        requests.not_sent(found.attempt, true).await.unwrap();
        start_only(&world, creator).await;

        requests.not_sent(found.attempt, true).await.unwrap();
        assert_order(&world, id, "sending", None).await;
        let request = SentRequest {
            message_id: "message".into(),
            request_hash: [7; 32],
            sent_at: None,
            proposal_expires_at: None,
            delivery: RequestDelivery::Delivered,
            answer: None,
            transfer: None,
        };
        assert_eq!(
            requests.sent(creator, found.attempt, &request).await,
            Err(PersistenceError::Conflict)
        );
        assert_order(&world, id, "sending", None).await;
        world.database.cleanup().await;
    });
}
