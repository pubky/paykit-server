//! One Paykit v0.2 request for each order, and what the buyer answers to it.
#![recursion_limit = "256"]

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use common::marketplace_rig::Batch;
use homeservers::Homeservers;
use orders::{
    HOUR, Orders, address, assert_order, is_let_in, lock, locks_order, market, market_with,
    pass_pause, pass_payment_deadlines, pass_proposal_expiry, payable_script, references,
    restarted, shop_order, wait_for,
};
use paykit_lib_v02::bodies::PaymentDeadline;
use paykit_sdk_v02::{MessageDelivery, ResendSelection};
use paykit_server::{
    Server,
    application::setup_status::SetupStatus,
    domain::locks::CreatorPubky,
    persistence::identity_key,
    seller_app::SellerAppError,
    seller_connections::seller_status,
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_orders::SellerOrders,
    startup::{StartupError, initialize_database},
};
use pubky_dispatch::limits::Limits;
use pubky_dispatch_client::clock::Clock;
use pubky_dispatch_core::records::IDENTITY_PATH;
use pubky_dispatch_signer::UserConfirmed;
use sellers::{Buyer, SellerWallet, World, run, soon, until_held_back};
use time::OffsetDateTime;
use tokio::{
    sync::{Notify, oneshot},
    task::JoinSet,
};
use uuid::Uuid;

mod common;
#[path = "fixtures/homeservers.rs"]
mod homeservers;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;

const PAYKIT: &str = "paykit";

async fn deadline_ms(world: &World, id: Uuid) -> u64 {
    let deadline: OffsetDateTime = sqlx::query_scalar(
        "SELECT payment_deadline FROM marketplace_payment_preparations WHERE id = $1
         UNION ALL SELECT payment_deadline FROM invoices WHERE id = $1",
    )
    .bind(id)
    .fetch_one(world.database.pool())
    .await
    .unwrap();
    (deadline.unix_timestamp_nanos() / 1_000_000)
        .try_into()
        .unwrap()
}

/// The other tests rely on it to refuse what a real app can't pay.
#[test]
fn the_tests_buyer_reads_an_address_as_paykit_defines_it() {
    let vectors = include_str!("../../paykit-server/tests/fixtures/bitcoin-payment-proofs.json");
    let vectors: serde_json::Value = serde_json::from_str(vectors).unwrap();
    for vector in vectors["payloads"].as_array().unwrap() {
        let [endpoint, payload] =
            ["payment_endpoint_identifier", "payload"].map(|field| vector[field].as_str().unwrap());
        let script = payable_script(endpoint, payload).map(|script| script.to_hex_string());
        assert_eq!(script.as_deref(), vector["script"].as_str(), "{vector}");
    }
}

#[test]
fn an_order_reaches_its_buyer_once_and_is_paid_at_its_own_address() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let shop = shop_order(&world, creator, &buyer, "shop", HOUR).await;
        let locks = locks_order(&world, creator, &buyer, &lock(creator, 'G'), "locks-1").await;
        orders.send(creator).await.unwrap();
        for id in [shop, locks] {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        // Neither sending again nor a restart sends another one.
        orders.send(creator).await.unwrap();
        world.setups.feeds.close_idle(Duration::ZERO);
        orders.send(creator).await.unwrap();
        let requests = buyer.requests().await;
        assert_eq!(references(&requests), ["locks-1", "shop"]);
        let label = world.stored(creator).await.unwrap().label;
        for request in &requests {
            assert_eq!(request.amount.asset.as_str(), "btc");
            assert_eq!(request.amount.value.to_string(), "0.00000100");
            assert_eq!(request.label, label);
            // Nobody can start to pay after the order's deadline, but a block can come later.
            let is_shop = request.payment_reference == "shop";
            let deadline = deadline_ms(&world, if is_shop { shop } else { locks }).await;
            assert!(request.proposal_expires_at_ms.unwrap() < deadline);
            let mined_by = PaymentDeadline::At(deadline + 24 * 60 * 60 * 1_000);
            assert_eq!(request.payment_deadline, Some(mined_by));
        }

        let first = requests
            .iter()
            .find(|request| request.payment_reference == "shop");
        let first = first.unwrap().request;
        let paid = Box::pin(buyer.app.pay_request(&first, Default::default())).await;
        paid.outcome.unwrap();
        let offered = world.rail.selections();
        let [(endpoints, _)] = offered.as_slice() else {
            panic!("one payment");
        };
        let [endpoint] = endpoints.as_slice() else {
            panic!("one address");
        };
        assert_eq!(endpoint.payload.as_str(), address("shop"));

        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, shop, "delivered", Some("proof_submitted")).await;
        assert_order(&world, locks, "delivered", Some("proposed")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_renewal_keeps_the_delivered_and_the_waiting_request() {
    run(async |world| {
        let (mut seller, mut first, orders) = market(&world).await;
        let mut second = world.buyer("second").await;
        let delivered = shop_order(&world, &seller.creator, &first, "first", HOUR).await;
        let waiting = shop_order(&world, &seller.creator, &second, "second", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        assert_order(&world, delivered, "delivered", Some("proposed")).await;
        assert_order(&world, waiting, "waiting_for_buyer", Some("proposed")).await;
        assert_eq!(second.requests().await, []);

        world.connect_again(&mut seller).await;
        second.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let requests = world.setups.feeds.host().requests();
        let undelivered = requests.undelivered(&seller.creator).await.unwrap();
        assert_eq!(undelivered.len(), 1);
        orders
            .send_again(&seller.creator, undelivered)
            .await
            .unwrap();
        assert_order(&world, waiting, "delivered", Some("proposed")).await;
        assert!(
            requests
                .undelivered(&seller.creator)
                .await
                .unwrap()
                .is_empty()
        );

        for (buyer, reference) in [(&mut first, "first"), (&mut second, "second")] {
            assert_eq!(references(&buyer.requests().await), [reference]);
            buyer.pay().await;
        }
        world.setups.feeds.read(&seller.creator).await.unwrap();
        for id in [delivered, waiting] {
            assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        }
        world.database.cleanup().await;
    });
}

/// The buyer's app can't reach that of the seller until it has taken its new certificate.
#[test]
fn a_refusal_right_after_a_renewal_arrives_with_the_next_try() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let id = shop_order(&world, &creator, &buyer, "order", HOUR).await;
        orders.send(&creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        world.dispatch.advance_ms(1_000);
        let expiry = world.dispatch.now_ms() + 3_600_000;
        seller.set_expiry(seller.app(), expiry).await;
        buyer.app.reject_request(&request, None).await.unwrap();
        world.setups.feeds.read(&creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proposed")).await;

        buyer.requests().await;
        world.setups.feeds.read(&creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_answer_read_before_a_crash_is_recorded_after_it() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();

        // The app has read the answer, and the server stops before it is on the order.
        let read = world.setups.feeds.with(&seller.creator, |paykit| {
            Box::pin(async move {
                sellers::read_all(paykit).await;
                Ok(())
            })
        });
        read.await.unwrap();
        assert_order(&world, id, "delivered", Some("proposed")).await;
        world.setups.feeds.close_idle(Duration::ZERO);

        world.setups.feeds.read(&seller.creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        world.database.cleanup().await;
    });
}

/// The app then knows more than it has stored, such as how far it has read. If it went on like that, it
/// could tell the Dispatch so, and the answers would be gone.
#[test]
fn a_read_that_is_cut_short_loses_no_answer() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut second = world.buyer("second").await;
        second.allow(&seller).await;
        let mut sold = Vec::new();
        for (mut buyer, reference) in [(buyer, "one"), (second, "two")] {
            sold.push(shop_order(&world, creator, &buyer, reference, HOUR).await);
            orders.send(creator).await.unwrap();
            let request = buyer.requests().await[0].request;
            buyer.app.reject_request(&request, None).await.unwrap();
        }

        // The first answers are in the app's memory, and wait to be stored.
        let pool = world.database.pool();
        let mut hold = pool.begin().await.unwrap();
        let held = sqlx::query("SELECT 1 FROM seller_apps FOR UPDATE");
        held.execute(&mut *hold).await.unwrap();
        let cut = Arc::new(Notify::new());
        let read = world.setups.feeds.with(creator, {
            let cut = Arc::clone(&cut);
            move |paykit| {
                Box::pin(async move {
                    tokio::select! {
                        _ = Box::pin(paykit.receive(None)) => Ok(()),
                        () = cut.notified() => panic!("the read is cut short"),
                    }
                })
            }
        });
        let before = reads(&world);
        let (read, ()) = tokio::join!(read, async {
            while !waits_for_lock(&world).await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(reads(&world) > before);
            cut.notify_one();
        });
        assert!(matches!(read, Err(SellerFeedError::Stopped)));
        hold.rollback().await.unwrap();

        orders.send(creator).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        for id in sold {
            assert_order(&world, id, "delivered", Some("rejected")).await;
        }
        world.database.cleanup().await;
    });
}

/// How often the seller's app has asked for its feed.
fn reads(world: &World) -> usize {
    let lines = world.dispatch.trace().lines;
    let labels = lines.iter().map(|line| &line.label);
    let reads = labels.filter(|it| it.starts_with("{seller") && it.contains("/feed"));
    reads.count()
}

async fn waits_for_lock(world: &World) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
         WHERE datname = CURRENT_DATABASE() AND wait_event_type = 'Lock')",
    )
    .fetch_one(world.database.pool())
    .await
    .unwrap()
}

/// Lets the seller's app take what is in its feed, without recording anything.
async fn use_app(world: &World, creator: &CreatorPubky) {
    let used = world.setups.feeds.with(creator, |paykit| {
        Box::pin(async move {
            sellers::read_all(paykit).await;
            Ok(())
        })
    });
    used.await.unwrap();
}

#[test]
fn an_answer_that_no_read_reported_is_recorded() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let feeds = &world.setups.feeds;
        feeds.read(creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();

        // The app takes the answer during another use, as when it sends something again.
        use_app(&world, creator).await;
        assert_order(&world, id, "delivered", Some("proposed")).await;
        feeds.read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_answer_from_before_the_removal_of_the_app_is_recorded() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        world.setups.feeds.read(&seller.creator).await.unwrap();
        buyer.pay().await;
        use_app(&world, &seller.creator).await;
        seller.remove(seller.app()).await;

        let removed = world.setups.feeds.read(&seller.creator).await;
        assert!(matches!(removed, Err(SellerFeedError::ReconnectRequired)));
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_app_ends_only_once_its_answers_are_recorded() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let id = shop_order(&world, &creator, &buyer, "order", HOUR).await;
        orders.send(&creator).await.unwrap();
        world.setups.feeds.read(&creator).await.unwrap();
        buyer.pay().await;
        use_app(&world, &creator).await;
        seller.remove(seller.app()).await;

        let change_table = async |change| {
            let change = format!("ALTER TABLE payment_request_lifecycles {change}");
            let changed = sqlx::query(&change).execute(world.database.pool()).await;
            changed.unwrap();
        };
        change_table("ADD CONSTRAINT no_proofs CHECK (request_state <> 'proof_submitted')").await;
        let failed = world.setups.feeds.read(&creator).await;
        assert!(matches!(
            failed,
            Err(SellerFeedError::App(SellerAppError::Persistence(_)))
        ));
        assert_order(&world, id, "delivered", Some("proposed")).await;

        change_table("DROP CONSTRAINT no_proofs").await;
        let removed = world.setups.feeds.read(&creator).await;
        assert!(matches!(removed, Err(SellerFeedError::ReconnectRequired)));
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_with_an_answer_has_arrived() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        for (known, reference) in [("sent", "first"), ("permanently_failed", "second")] {
            let id = shop_order(&world, creator, &buyer, reference, HOUR).await;
            world.dispatch.lose_answer("POST", "/inbox");
            orders.send(creator).await.unwrap();
            assert_order(&world, id, "sent", Some("proposed")).await;
            sqlx::query("UPDATE outbox SET status = $2 WHERE marketplace_preparation_id = $1")
                .bind(id)
                .bind(known)
                .execute(world.database.pool())
                .await
                .unwrap();
            let requests = buyer.requests().await;
            let request = requests
                .iter()
                .find(|request| request.payment_reference == reference);
            let request = request.unwrap().request;
            buyer.app.reject_request(&request, None).await.unwrap();
            world.setups.feeds.read(creator).await.unwrap();
            assert_order(&world, id, "delivered", Some("rejected")).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn only_its_own_seller_sends_an_order() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        let other = world.seller("other", 1).await;
        let requests = world.setups.feeds.host().requests();
        let request = requests.unsent(&seller.creator).await.unwrap()[0];
        let started = requests.start(&other.creator, request).await.unwrap();
        assert!(started.is_none());
        assert_order(&world, id, "queued", None).await;
        let started = requests.start(&seller.creator, request).await.unwrap();
        assert!(started.is_some());
        world.database.cleanup().await;
    });
}

#[test]
fn an_app_that_can_not_list_its_requests_yet_reads_on_later() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();

        // An app lists its requests again under each new certificate.
        let expires_at = world.dispatch.now_ms() + 24 * 60 * 60 * 1000;
        seller.set_expiry(seller.app(), expires_at).await;
        world.dispatch.unreachable("GET", "/records?collection");
        let feeds = &world.setups.feeds;
        feeds.read(&seller.creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_order(&world, id, "delivered", Some("proposed")).await;
        feeds.read(&seller.creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_send_with_an_unclear_end_holds_up_no_other_order() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let feeds = &world.setups.feeds;
        let unclear = shop_order(&world, creator, &buyer, "unclear", HOUR).await;
        // While the app is open here, another opening takes over its store.
        feeds.read(creator).await.unwrap();
        let (app, _) = world.apps().await[0].clone();
        let other = world.host();
        let app = other.apps().load(app).await.unwrap();
        let _other = Box::pin(other.open(&app)).await.unwrap();
        let sent = orders.send(creator).await;
        assert!(matches!(sent, Err(SellerFeedError::App(_))));
        assert_order(&world, unclear, "sending", None).await;

        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, unclear, "sending", None).await;
        assert_order(&world, next, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["next"]);

        // The store took nothing of the first one, so it goes out now.
        feeds.read(creator).await.unwrap();
        assert_order(&world, unclear, "queued", None).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, unclear, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["next", "unclear"]);
        world.database.cleanup().await;
    });
}

/// Sends the seller's new order while their Dispatch can't be reached. The app keeps its request,
/// and has to get it through before it can send another one.
async fn send_unreachable(world: &World, orders: &Orders, creator: &CreatorPubky) {
    world.dispatch.unreachable("POST", "/ops");
    orders.send(creator).await.unwrap();
    assert_eq!(world.dispatch.faults_left(), 0);
}

/// The app saves a request behind one that it has kept, without a try.
#[test]
fn a_request_behind_one_that_was_kept_goes_out_at_once() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let first = shop_order(&world, creator, &buyer, "first", HOUR).await;
        send_unreachable(&world, &orders, creator).await;
        assert_order(&world, first, "sending", None).await;
        let second = shop_order(&world, creator, &buyer, "second", HOUR).await;
        orders.send(creator).await.unwrap();
        // The server hasn't read the feed since.
        assert_eq!(references(&buyer.requests().await), ["first", "second"]);
        orders.read(creator).await;
        for id in [first, second] {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        world.database.cleanup().await;
    });
}

/// The seller's Dispatch takes what the app has kept, but never answers.
#[test]
fn what_the_app_has_kept_goes_out_only_while_nobody_needs_the_app() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        shop_order(&world, creator, &buyer, "first", HOUR).await;
        send_unreachable(&world, &orders, creator).await;
        world.dispatch.hold_back("POST", "/ops");
        for (tried, name) in ["second", "third"].into_iter().enumerate() {
            shop_order(&world, creator, &buyer, name, HOUR).await;
            let sent = soon("an order", SellerOrders::send(&orders, creator)).await;
            sent.unwrap();
            until_held_back(&world, tried + 1).await;
        }
        world.dispatch.let_go();
        let sent = orders.feeds().wait_until_sent();
        soon("the end of sending", sent).await;
        assert_eq!(
            references(&buyer.requests().await),
            ["first", "second", "third"]
        );
        world.database.cleanup().await;
    });
}

/// An app can be in the middle of saving when somebody else needs it. That goes on, and the next user
/// starts from what it leaves.
#[test]
fn an_order_that_cuts_off_what_the_app_saves_goes_out_at_once() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut ids = vec![shop_order(&world, creator, &buyer, "first", HOUR).await];
        send_unreachable(&world, &orders, creator).await;
        world.dispatch.hold_back("POST", "/ops");
        ids.push(shop_order(&world, creator, &buyer, "second", HOUR).await);
        SellerOrders::send(&orders, creator).await.unwrap();
        until_held_back(&world, 1).await;
        ids.push(shop_order(&world, creator, &buyer, "third", HOUR).await);

        // The Dispatch answers, and what it says waits to be stored.
        let mut hold = world.database.pool().begin().await.unwrap();
        let held = sqlx::query("SELECT 1 FROM seller_apps FOR UPDATE");
        held.execute(&mut *hold).await.unwrap();
        world.dispatch.let_go();
        let saves = async {
            while !waits_for_lock(&world).await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        soon("saving", saves).await;
        let (sent, ()) = tokio::join!(SellerOrders::send(&orders, creator), async {
            // The app sees within a tenth of a second that somebody needs it.
            tokio::time::sleep(Duration::from_secs(1)).await;
            hold.rollback().await.unwrap();
        });
        sent.unwrap();
        let sent = orders.feeds().wait_until_sent();
        soon("the end of sending", sent).await;
        assert_eq!(
            references(&buyer.requests().await),
            ["first", "second", "third"]
        );
        orders.read(creator).await;
        for id in ids {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        world.database.cleanup().await;
    });
}

/// Reads the seller's feed, which also sends what the app has kept, and tries what hasn't arrived.
async fn next_round(orders: &Orders, creator: &CreatorPubky) {
    orders.read(creator).await;
    let undelivered = orders.feeds().host().requests().undelivered(creator).await;
    let sent = orders.send_again(creator, undelivered.unwrap()).await;
    sent.unwrap();
}

/// The app keeps a request that its Dispatch doesn't take now, and saves the next one behind it.
#[test]
fn requests_that_the_app_has_kept_count_as_delivered_after_the_next_read() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let dispatch = &world.dispatch;
        let troubles: [(&str, &dyn Fn()); 3] = [
            ("unreachable", &|| dispatch.unreachable("POST", "/ops")),
            ("refused", &|| {
                dispatch.refuse("POST", "/ops", 403, "not_current")
            }),
            ("recovering", &|| {
                dispatch.refuse("POST", "/ops", 503, "recovery_required")
            }),
        ];
        let mut expected = Vec::new();
        for (name, trouble) in troubles {
            let mut kept = Vec::new();
            for number in 1..=2 {
                let reference = format!("{name} {number}");
                kept.push(shop_order(&world, creator, &buyer, &reference, HOUR).await);
                expected.push(reference);
            }
            trouble();
            orders.send(creator).await.unwrap();
            assert_eq!(dispatch.faults_left(), 0, "{name}");
            for &id in &kept {
                assert_order(&world, id, "sending", None).await;
            }
            next_round(&orders, creator).await;
            for &id in &kept {
                assert_order(&world, id, "delivered", Some("proposed")).await;
            }
        }
        expected.sort_unstable();
        assert_eq!(references(&buyer.requests().await), expected);
        world.database.cleanup().await;
    });
}

/// The app keeps a request that it couldn't send. If the seller removes another of their apps, which
/// changes the keys, it may have to drop that one.
#[test]
fn a_request_that_the_app_has_dropped_is_sent_anew() {
    for reaches_dispatch in [false, true] {
        run(async move |world| {
            let (mut seller, mut buyer, orders) = market(&world).await;
            let creator = seller.creator.clone();
            let feeds = &world.setups.feeds;
            let bitkit = world.sellers_bitkit(&mut seller).await;
            feeds.read(&creator).await.unwrap();
            let id = shop_order(&world, &creator, &buyer, "order", HOUR).await;
            if reaches_dispatch {
                world.dispatch.lose_answer("POST", "/ops");
                orders.send(&creator).await.unwrap();
                assert_eq!(world.dispatch.faults_left(), 0);
            } else {
                send_unreachable(&world, &orders, &creator).await;
            }
            assert_order(&world, id, "sending", None).await;
            assert_eq!(buyer.requests().await, []);

            seller.remove(bitkit.app().cert().app_id()).await;
            feeds.read(&creator).await.unwrap();
            // The Dispatch has the first one, and the app has dropped the other.
            if reaches_dispatch {
                assert_order(&world, id, "sent", Some("proposed")).await;
            } else {
                assert_order(&world, id, "queued", None).await;
            }
            for _ in 0..2 {
                orders.send(&creator).await.unwrap();
                next_round(&orders, &creator).await;
            }
            assert_order(&world, id, "delivered", Some("proposed")).await;
            assert_eq!(references(&buyer.requests().await), ["order"]);
            world.database.cleanup().await;
        });
    }
}

/// The Dispatch has room for one payment only.
#[test]
fn a_request_that_is_refused_again_and_again_is_tried_less_often_until_its_order_ends() {
    run(async |world| {
        let limits = Limits {
            max_record_keys: 1,
            ..Limits::default()
        };
        let (seller, mut buyer, orders) = market_with(&world, limits).await;
        let creator = &seller.creator;
        shop_order(&world, creator, &buyer, "first", HOUR).await;
        orders.send(creator).await.unwrap();
        let id = shop_order(&world, creator, &buyer, "second", HOUR).await;
        let is_tried = async || {
            let before = writes(&world);
            orders.send(creator).await.unwrap();
            assert_order(&world, id, "queued", None).await;
            writes(&world) > before
        };
        for _ in 0..2 {
            assert!(is_tried().await);
        }
        for _ in 0..3 {
            // The next try has to wait.
            assert!(!is_tried().await);
            pass_pause(&world).await;
            assert!(is_tried().await);
        }
        assert_eq!(references(&buyer.requests().await), ["first"]);
        pass_payment_deadlines(&world).await;
        pass_pause(&world).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, id, "permanently_failed", None).await;
        world.database.cleanup().await;
    });
}

/// They can have moved to a Dispatch that has more room. The next order finds out.
#[test]
fn a_seller_without_room_can_get_new_orders_once_they_connect_again() {
    run(async |world| {
        let limits = Limits {
            max_record_keys: 1,
            ..Limits::default()
        };
        let (mut seller, buyer, orders) = market_with(&world, limits).await;
        let creator = seller.creator.clone();
        let status = async || {
            let status = seller_status(Arc::clone(orders.feeds()), false);
            status.status(&creator).await
        };
        for reference in ["first", "second"] {
            assert_eq!(status().await, SetupStatus::Ready);
            shop_order(&world, &creator, &buyer, reference, HOUR).await;
            orders.send(&creator).await.unwrap();
        }
        assert_eq!(status().await, SetupStatus::Unavailable);
        world.dispatch.advance_ms(1_000);
        world.connect_again(&mut seller).await;
        assert_eq!(status().await, SetupStatus::Ready);
        world.database.cleanup().await;
    });
}

/// The Dispatch refuses a removed app before the seller's signer has published the removal, and
/// also when it has lost the seller's data. Only what is published ends the app, at its first use.
#[test]
fn an_app_ends_once_its_removal_is_published() {
    run(async |world| {
        let (mut seller, buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let id = shop_order(&world, &creator, &buyer, "order", HOUR).await;
        let app = seller.app();
        // The signer is cut off once the Dispatch has taken the removal.
        world.dispatch.unreachable("PUT", "/identity");
        let confirmed = UserConfirmed::shown_and_confirmed();
        let removed = Box::pin(seller.signer.revoke(app, None, confirmed)).await;
        assert!(removed.is_err());
        assert_eq!(world.dispatch.faults_left(), 0);
        for _ in 0..2 {
            let _ = orders.send(&creator).await;
            let _ = orders.feeds().read(&creator).await;
            assert_eq!(world.apps().await[0].1, "ready");
            assert_order(&world, id, "queued", None).await;
        }

        seller.signer.resume().await.unwrap();
        shop_order(&world, &creator, &buyer, "next", HOUR).await;
        let sent = orders.send(&creator).await;
        assert!(matches!(sent, Err(SellerFeedError::ReconnectRequired)));
        assert_eq!(world.apps().await[0].1, "ended");
        world.database.cleanup().await;
    });
}

/// Whether Locks learns that an order without a request has expired.
async fn has_expired(world: &World, id: Uuid) -> bool {
    let error: Option<String> =
        sqlx::query_scalar("SELECT error_class FROM outbox WHERE invoice_id = $1")
            .bind(id)
            .fetch_one(world.database.pool())
            .await
            .unwrap();
    error.as_deref() == Some("proposal_expired")
}

#[test]
fn an_order_that_ended_before_it_went_out_never_goes_out() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let short = Duration::from_secs(1);
        let expired = shop_order(&world, creator, &buyer, "expired", short).await;
        let drained = locks_order(&world, creator, &buyer, &lock(creator, 'G'), "locks-1").await;
        // As after a drain.
        sqlx::query(
            "UPDATE lock_payment_generations SET current_generation = current_generation + 1",
        )
        .execute(world.database.pool())
        .await
        .unwrap();
        let open = locks_order(&world, creator, &buyer, &lock(creator, '0'), "locks-2").await;
        tokio::time::sleep(short).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, expired, "permanently_failed", None).await;
        assert_order(&world, drained, "permanently_failed", None).await;
        assert!(has_expired(&world, drained).await);
        assert_order(&world, open, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["locks-2"]);
        world.database.cleanup().await;
    });
}

#[test]
fn others_use_the_app_while_many_requests_go_out_again() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        for number in 0..6 {
            shop_order(&world, creator, &stranger, &format!("order-{number}"), HOUR).await;
        }
        orders.send(creator).await.unwrap();
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let requests = world.setups.feeds.host().requests();
        let waiting = requests.undelivered(creator).await.unwrap();
        assert_eq!(waiting.len(), 6);

        world.dispatch.hold_back_next("POST", "/inbox");
        let feeds = &world.setups.feeds;
        let (sent, (new, left)) = tokio::join!(orders.send_again(creator, waiting), async {
            while world.dispatch.held_back_now() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let new = shop_order(&world, creator, &buyer, "new", HOUR).await;
            // Somebody else waits for the app before the first message is out.
            let left = feeds.with(creator, |paykit| {
                Box::pin(async { Ok(paykit.app().queued_messages(PAYKIT).await?.len()) })
            });
            let (left, new_sent, ()) = tokio::join!(left, orders.send(creator), async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                world.dispatch.let_go();
            });
            new_sent.unwrap();
            (new, left.unwrap())
        });
        sent.unwrap();
        assert_ne!(left, 0, "they went out in one go");
        assert_order(&world, new, "delivered", Some("proposed")).await;
        assert!(requests.undelivered(creator).await.unwrap().is_empty());
        assert_eq!(stranger.requests().await.len(), 6);
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_who_cannot_be_reached_holds_up_nobody_else() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let nobody = Buyer {
            reader: paykit_server::domain::locks::parse_reader(
                "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy",
            )
            .unwrap(),
            app: world.buyer("other").await.app,
        };
        let unreachable = shop_order(&world, &seller.creator, &nobody, "nobody", HOUR).await;
        let reachable = shop_order(&world, &seller.creator, &buyer, "buyer", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        assert_order(&world, reachable, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["buyer"]);
        assert_order(&world, unreachable, "sent", Some("proposed")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn two_calls_for_an_order_send_its_request_once() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let homeservers = Homeservers::new(&world);
        let host = world.host_reading(Arc::clone(&homeservers) as _);
        let feeds = Arc::new(SellerFeeds::new(host));
        let orders = Orders::new(Arc::clone(&feeds));
        // This one doesn't know what the first one works on.
        let others = Orders::new(feeds);
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        homeservers.silence(&buyer);
        let restored = async {
            homeservers.until(true).await;
            // Long enough for the other call to get as far.
            tokio::time::sleep(Duration::from_millis(500)).await;
            SellerOrders::send(&orders, creator).await.unwrap();
            homeservers.restore(&buyer);
            homeservers.give_up();
        };
        let (first, second, ()) =
            tokio::join!(orders.send(creator), others.send(creator), restored);
        first.unwrap();
        second.unwrap();
        let mut served = JoinSet::new();
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = wait_for(&world, id, "delivered", Some("proposed")) => {}
        }
        assert_eq!(references(&buyer.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_who_can_be_reached_again_gets_the_request_at_the_next_try() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        let files = world.dispatch.files();
        let key = identity_key(&buyer.reader).unwrap();
        let identity = files.file(key, IDENTITY_PATH).unwrap();
        files.remove(key, IDENTITY_PATH);
        let mut served = JoinSet::new();
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = async {
                wait_for(&world, id, "sent", Some("proposed")).await;
                files.put(key, IDENTITY_PATH, identity);
                wait_for(&world, id, "delivered", Some("proposed")).await;
            } => {}
        }
        assert_eq!(references(&buyer.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

/// A buyer has half an hour to pay, and can take some of it to allow the seller.
#[test]
fn a_buyer_who_allows_the_seller_late_gets_their_requests_at_the_next_try() {
    run(async |world| {
        let (seller, _, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let names = ["one", "two", "three", "four", "five", "six"];
        let mut ids = Vec::new();
        for name in names {
            ids.push(shop_order(&world, creator, &stranger, name, HOUR).await);
        }
        orders.send(creator).await.unwrap();
        let requests = world.setups.feeds.host().requests();
        let after_a_minute = async || {
            world.dispatch.advance_ms(60_000);
            let waiting = requests.undelivered(creator).await.unwrap();
            orders.send_again(creator, waiting).await.unwrap();
        };
        for _ in 0..10 {
            after_a_minute().await;
        }
        for id in &ids {
            assert_order(&world, *id, "waiting_for_buyer", Some("proposed")).await;
        }
        stranger.allow(&seller).await;
        after_a_minute().await;
        for id in ids {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        let requests = stranger.requests().await;
        let mut requests = references(&requests);
        requests.sort_by_key(|name| names.iter().position(|it| it == name));
        assert_eq!(requests, names);
        world.database.cleanup().await;
    });
}

/// Makes an order for a buyer who hasn't allowed the seller, and lets ten minutes pass.
async fn refused_for_long(
    world: &World,
    orders: &Orders,
    creator: &CreatorPubky,
    buyer: &Buyer,
) -> Uuid {
    let id = shop_order(world, creator, buyer, "order", HOUR).await;
    orders.send(creator).await.unwrap();
    let requests = world.setups.feeds.host().requests();
    for _ in 0..10 {
        world.dispatch.advance_ms(60_000);
        let waiting = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, waiting).await.unwrap();
    }
    sqlx::query(
        "UPDATE payment_request_lifecycles
         SET proposal_recorded_at = proposal_recorded_at - INTERVAL '10 minutes'",
    )
    .execute(world.database.pool())
    .await
    .unwrap();
    assert_order(world, id, "waiting_for_buyer", Some("proposed")).await;
    id
}

/// Once they take the newer one, the older one doesn't look refused any more.
#[test]
fn a_buyer_who_allows_the_seller_gets_an_older_and_a_newer_request_at_the_next_try() {
    run(async |world| {
        let (seller, _, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let old = refused_for_long(&world, &orders, creator, &stranger).await;
        let new = shop_order(&world, creator, &stranger, "new", HOUR).await;
        orders.send(creator).await.unwrap();
        for id in [old, new] {
            assert_order(&world, id, "waiting_for_buyer", Some("proposed")).await;
        }

        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let requests = world.setups.feeds.host().requests();
        let waiting = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, waiting).await.unwrap();
        for id in [old, new] {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        assert_eq!(stranger.requests().await.len(), 2);
        world.database.cleanup().await;
    });
}

/// Asks the seller's app for what it has sent the buyer in this very moment, which is nothing. That
/// only tells it that the buyer is there.
async fn write_to(world: &World, buyer: &mut Buyer, seller: &SellerWallet) {
    let now = world.dispatch.clock().now_ms();
    let nothing = ResendSelection::default()
        .with_accepted_from_ms(now)
        .with_accepted_until_ms(now);
    let asked = buyer.app.request_resend(seller.identity.public(), nothing);
    let asked = Box::pin(asked).await.unwrap();
    let there = buyer.app.message_delivery(&asked).await.unwrap();
    assert!(
        matches!(there, Some(MessageDelivery::Accepted { .. })),
        "{there:?}"
    );
}

/// The server tries the request again only every half a minute.
#[test]
fn a_buyer_who_allows_the_seller_and_writes_gets_the_request_at_once() {
    run(async |world| {
        let (seller, _, orders) = market(&world).await;
        let mut stranger = world.buyer("stranger").await;
        let id = refused_for_long(&world, &orders, &seller.creator, &stranger).await;
        let mut served = JoinSet::new();
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                assert_order(&world, id, "waiting_for_buyer", Some("proposed")).await;
                stranger.allow(&seller).await;
                write_to(&world, &mut stranger, &seller).await;
                let written = Instant::now();
                wait_for(&world, id, "delivered", Some("proposed")).await;
                let time = written.elapsed();
                println!("delivered after {time:.1?}");
                assert!(time < Duration::from_secs(10), "{time:?}");
            } => {}
        }
        assert_eq!(references(&stranger.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_who_writes_and_still_refuses_the_seller_is_tried_once() {
    run(async |world| {
        let (seller, _, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let id = refused_for_long(&world, &orders, creator, &stranger).await;
        let tries = async || {
            let message: String = sqlx::query_scalar("SELECT message_id FROM outbox")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
            let there = world.setups.feeds.with(creator, move |paykit| {
                Box::pin(async move { Ok(paykit.message_delivery(&message).await?) })
            });
            match there.await.unwrap() {
                Some(MessageDelivery::WaitingForAdmission { tries, .. }) => tries,
                there => panic!("{there:?}"),
            }
        };
        let before = tries().await;
        write_to(&world, &mut stranger, &seller).await;
        let mut served = JoinSet::new();
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = async {
                let tried = async {
                    while tries().await == before {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                };
                tokio::time::timeout(Duration::from_secs(10), tried).await.unwrap();
                tokio::time::sleep(Duration::from_secs(5)).await;
                assert_eq!(tries().await, before + 1);
            } => {}
        }
        assert_order(&world, id, "waiting_for_buyer", Some("proposed")).await;
        assert!(stranger.requests().await.is_empty());
        world.database.cleanup().await;
    });
}

/// How many changes the seller's apps have asked the seller's Dispatch for.
fn writes(world: &World) -> usize {
    let lines = world.dispatch.trace().lines;
    let labels = lines.iter().map(|line| &line.label);
    let writes = labels
        .filter(|it| it.starts_with("{seller") && it.contains("POST") && it.ends_with("/ops"));
    writes.count()
}

#[test]
fn a_new_buyer_can_write_to_the_seller_before_they_have_allowed_them() {
    run(async |world| {
        let (seller, _, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        assert!(!is_let_in(orders.feeds(), creator, &stranger).await);
        // Letting them in takes one change, once.
        for (reference, changes) in [("one", 2), ("two", 1)] {
            let id = shop_order(&world, creator, &stranger, reference, HOUR).await;
            let before = writes(&world);
            orders.send(creator).await.unwrap();
            assert_order(&world, id, "waiting_for_buyer", Some("proposed")).await;
            assert_eq!(writes(&world), before + changes, "{reference}");
            assert!(is_let_in(orders.feeds(), creator, &stranger).await);
        }
        write_to(&world, &mut stranger, &seller).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_blocked_buyer_is_let_in_only_once_the_seller_unblocks_them() {
    run(async |world| {
        let (mut seller, _, orders) = market(&world).await;
        let mut stranger = world.buyer("stranger").await;
        stranger.allow(&seller).await;
        let key = identity_key(&stranger.reader).unwrap();
        let mut bitkit = world.sellers_bitkit(&mut seller).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &stranger, "order", HOUR).await;
        bitkit.block(&key).await.unwrap();
        orders.read(creator).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, id, "queued", None).await;
        assert!(!is_let_in(orders.feeds(), creator, &stranger).await);

        bitkit.unblock(&key).await.unwrap();
        orders.read(creator).await;
        pass_pause(&world).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proposed")).await;
        assert!(is_let_in(orders.feeds(), creator, &stranger).await);
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_nobody_accepted_in_time_expires() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        let requests = world.setups.feeds.host().requests();
        requests.expire().await.unwrap();
        assert_order(&world, id, "delivered", Some("proposed")).await;
        pass_proposal_expiry(&world).await;
        requests.expire().await.unwrap();
        assert_order(&world, id, "delivered", Some("proposal_expired")).await;

        // Reading that nobody has answered changes nothing, an answer still does.
        world.setups.feeds.close_idle(Duration::ZERO);
        world.setups.feeds.read(&seller.creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proposal_expired")).await;
        buyer.pay().await;
        world.setups.feeds.read(&seller.creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_is_served_until_no_order_is_open() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut served = JoinSet::new();
        let first = shop_order(&world, creator, &buyer, "first", HOUR).await;
        // As after a restart.
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = wait_for(&world, first, "delivered", Some("proposed")) => {}
        }
        assert_eq!(served.len(), 1);
        buyer.pay().await;
        wait_for(&world, first, "delivered", Some("proof_submitted")).await;

        let second = shop_order(&world, creator, &buyer, "second", HOUR).await;
        orders.new_order(creator);
        wait_for(&world, second, "delivered", Some("proposed")).await;
        pass_payment_deadlines(&world).await;
        orders.new_order(creator);
        let ended = tokio::time::timeout(Duration::from_secs(30), served.join_next()).await;
        ended
            .expect("nobody waits for this seller")
            .unwrap()
            .unwrap();
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_with_a_new_app_is_not_served_twice() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let mut served = JoinSet::new();
        let first = shop_order(&world, &seller.creator, &buyer, "first", HOUR).await;
        // The app's wait for news outlasts the app.
        world.dispatch.hold_back_next("GET", "wait=");
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = async {
                wait_for(&world, first, "delivered", Some("proposed")).await;
                while world.dispatch.held_back_now() == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            } => {}
        }
        seller.remove(seller.app()).await;
        world.connect_again(&mut seller).await;
        buyer.allow(&seller).await;

        let second = shop_order(&world, &seller.creator, &buyer, "second", HOUR).await;
        orders.new_order(&seller.creator);
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = wait_for(&world, second, "delivered", Some("proposed")) => {}
        }
        assert_eq!(served.len(), 1);
        world.dispatch.let_go();
        world.database.cleanup().await;
    });
}

/// That doesn't make it readable.
#[test]
fn an_unreadable_app_is_not_opened_again_and_again_for_its_orders() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        world.write_other_version(world.apps().await[0].0).await;
        let opening = async || -> Uuid {
            sqlx::query_scalar("SELECT writer FROM seller_apps")
                .fetch_one(world.database.pool())
                .await
                .unwrap()
        };
        let orders = restarted(&world);
        let mut served = JoinSet::new();
        let looked = async {
            while orders.feeds().unusable() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // The first look has ended.
            tokio::time::sleep(Duration::from_secs(1)).await;
            let first = opening().await;
            for _ in 0..3 {
                orders.new_order(&seller.creator);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            assert_eq!(opening().await, first);
        };
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = looked => {}
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_new_order_of_a_quiet_seller_goes_out_at_once() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let mut served = JoinSet::new();
        let ordered = async {
            // The server has looked for open orders and found none.
            tokio::time::sleep(Duration::from_secs(1)).await;
            let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
            orders.new_order(&seller.creator);
            let sent = wait_for(&world, id, "delivered", Some("proposed"));
            tokio::time::timeout(Duration::from_secs(5), sent).await
        };
        tokio::select! {
            () = orders.serve(&mut served) => {}
            sent = ordered => sent.expect("sent before the next look"),
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_that_is_in_use_holds_up_the_end_of_no_other() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let used = shop_order(&world, creator, &buyer, "used", HOUR).await;
        let other = shop_order(&world, creator, &buyer, "other", HOUR).await;
        pass_payment_deadlines(&world).await;
        // As while a payment is recorded.
        let mut payment = world.database.pool().begin().await.unwrap();
        sqlx::query("SELECT 1 FROM outbox WHERE marketplace_preparation_id = $1 FOR UPDATE")
            .bind(used)
            .execute(&mut *payment)
            .await
            .unwrap();
        let requests = world.setups.feeds.host().requests();
        let expired = tokio::time::timeout(Duration::from_secs(10), requests.expire());
        expired.await.expect("it waits").unwrap();
        assert_order(&world, other, "permanently_failed", None).await;
        assert_order(&world, used, "queued", None).await;

        payment.rollback().await.unwrap();
        requests.expire().await.unwrap();
        assert_order(&world, used, "permanently_failed", None).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_server_starts_again_with_its_sellers() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let older = world.seller("older", 1).await;
        world.add_seller(&older).await;
        let config = world.config();
        initialize_database(&config).await.unwrap().close().await;

        // One seller's record in the place of another's is found.
        sqlx::query(
            "UPDATE creators SET credential_envelope =
             (SELECT credential_envelope FROM creators WHERE NOT EXISTS
              (SELECT 1 FROM seller_apps WHERE seller_apps.creator_id = creators.id))",
        )
        .execute(world.database.pool())
        .await
        .unwrap();
        let started = initialize_database(&config).await;
        assert!(matches!(started, Err(StartupError::CreatorIntegrity)));
        world.database.cleanup().await;
    });
}

#[test]
fn a_running_server_sends_the_orders_and_looks_after_the_apps() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let mut quiet = world.seller("quiet", 1).await;
        world.connect(&mut quiet).await;
        sqlx::query("UPDATE seller_apps SET read_at = read_at - INTERVAL '1 day'")
            .execute(world.database.pool())
            .await
            .unwrap();
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;

        let pool = world.database.pool().clone();
        let chain = Arc::new(Batch(Vec::new()));
        let server = Server::build_with_sellers(world.config(), pool, world.host(), chain)
            .await
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let running = tokio::spawn(server.run_until(listener, async {
            let _ = stopped.await;
        }));
        wait_for(&world, id, "delivered", Some("proposed")).await;
        buyer.pay().await;
        wait_for(&world, id, "delivered", Some("proof_submitted")).await;
        let apps = world.setups.feeds.host().apps();
        let all_read = async {
            while !apps.unread_for_a_day().await.unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let all_read = tokio::time::timeout(Duration::from_secs(30), all_read).await;
        all_read.expect("the quiet seller is read too");

        let started = tokio::time::Instant::now();
        stop.send(()).unwrap();
        running.await.unwrap().unwrap();
        assert!(started.elapsed() < Duration::from_secs(10));
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_fails_unsent_when_it_can_no_longer_go_out() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let requests = world.setups.feeds.host().requests();
        let late = shop_order(&world, &seller.creator, &buyer, "late", HOUR).await;
        requests.expire().await.unwrap();
        assert_order(&world, late, "queued", None).await;
        pass_payment_deadlines(&world).await;
        requests.expire().await.unwrap();
        assert_order(&world, late, "permanently_failed", None).await;

        let app = seller.app();
        seller.remove(app).await;
        // Following the feed ends when it finds that out.
        world.setups.feeds.follow(&seller.creator).await;
        let lock = lock(&seller.creator, 'G');
        let removed = locks_order(&world, &seller.creator, &buyer, &lock, "removed").await;
        let sent = orders.send(&seller.creator).await;
        assert!(matches!(sent, Err(SellerFeedError::ReconnectRequired)));
        assert_order(&world, removed, "queued", None).await;
        requests.expire().await.unwrap();
        assert_order(&world, removed, "permanently_failed", None).await;
        assert!(has_expired(&world, removed).await);

        world.connect_again(&mut seller).await;
        let next = shop_order(&world, &seller.creator, &buyer, "next", HOUR).await;
        requests.expire().await.unwrap();
        orders.send(&seller.creator).await.unwrap();
        assert_order(&world, next, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["next"]);
        world.database.cleanup().await;
    });
}
