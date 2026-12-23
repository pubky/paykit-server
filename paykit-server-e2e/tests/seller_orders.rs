//! One Paykit v0.2 request for each order, and what the buyer answers to it.

use std::{sync::Arc, time::Duration};

use common::marketplace_rig::Batch;
use orders::{
    HOUR, address, assert_order, lock, locks_order, market, pass_payment_deadlines,
    pass_proposal_expiry, payable_script, references, shop_order, wait_for,
};
use paykit_lib_v02::bodies::PaymentDeadline;
use paykit_server::{
    Server,
    domain::locks::CreatorPubky,
    persistence::{
        CreatorStore, InvoiceStore, OutboxRetryClass, OutboxStore, PaymentRequestLifecycleStore,
    },
    seller_feeds::SellerFeedError,
    startup::{StartupError, initialize_database},
};
use sellers::{Buyer, World, run};
use time::OffsetDateTime;
use tokio::{sync::oneshot, task::JoinSet};
use uuid::Uuid;

mod common;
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
fn a_request_with_an_answer_has_arrived() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        world.dispatch.lose_answer("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_order(&world, id, "sent", Some("proposed")).await;
        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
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
            let (left, ()) = tokio::join!(left, async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                world.dispatch.let_go();
            });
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

/// The older sender has to leave these sellers' orders alone, and nothing here may end the
/// orders of the others.
#[test]
fn each_sender_takes_only_the_orders_of_its_own_sellers() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let older = world.seller("older", 1).await;
        world.add_v01_seller(&older).await;
        let ours = shop_order(&world, &seller.creator, &buyer, "ours", HOUR).await;
        let theirs = shop_order(&world, &older.creator, &buyer, "theirs", HOUR).await;
        let outbox = OutboxStore::new(world.database.pool(), Arc::clone(&world.crypto));
        assert_eq!(outbox.due_creator_ids(&[], 10).await.unwrap().len(), 1);

        orders.send(&seller.creator).await.unwrap();
        pass_payment_deadlines(&world).await;
        let requests = world.setups.feeds.host().requests();
        requests.expire().await.unwrap();
        assert_order(&world, ours, "delivered", Some("proposed")).await;
        assert_order(&world, theirs, "queued", None).await;
        let claimed = outbox.claim(Uuid::new_v4(), 10, HOUR).await.unwrap();
        assert_eq!(claimed.len(), 1);
        assert_order(&world, theirs, "leased", None).await;
        world.database.cleanup().await;
    });
}

/// Ends the time that the older sender has for an order.
async fn end_lease(world: &World, id: Uuid) {
    sqlx::query("UPDATE outbox SET lease_expires_at = NOW() WHERE marketplace_preparation_id = $1")
        .bind(id)
        .execute(world.database.pool())
        .await
        .unwrap();
}

/// A seller who moves over while the older sender has begun three of their orders: it tries the
/// first one again later, stopped during the second, and is still at the third.
async fn moved_seller(
    world: &World,
    buyer: &mut Buyer,
) -> (sellers::SellerWallet, OutboxStore, [Uuid; 3]) {
    let mut seller = world.seller("moved", 1).await;
    world.add_v01_seller(&seller).await;
    buyer.allow(&seller).await;
    let outbox = OutboxStore::new(world.database.pool(), Arc::clone(&world.crypto));
    let mut orders = Vec::new();
    for reference in ["retried", "stopped", "begun"] {
        let id = shop_order(world, &seller.creator, buyer, reference, HOUR).await;
        let claimed = outbox.claim(Uuid::new_v4(), 10, HOUR).await.unwrap();
        let [claim] = claimed.as_slice() else {
            panic!("one order at a time");
        };
        if reference == "retried" {
            let class = paykit_server::persistence::OutboxRetryClass::AdapterUnavailable;
            assert!(outbox.mark_retryable(claim, HOUR, class).await.unwrap());
        }
        orders.push(id);
    }
    end_lease(world, orders[1]).await;
    world.connect(&mut seller).await;
    (seller, outbox, orders.try_into().unwrap())
}

#[test]
fn orders_that_the_older_sender_left_go_out_once() {
    run(async |world| {
        let (_, mut buyer, orders) = market(&world).await;
        let (seller, outbox, [retried, stopped, begun]) = moved_seller(&world, &mut buyer).await;
        let creator = &seller.creator;
        assert!(outbox.delivery_available().await.unwrap());
        for _ in 0..2 {
            orders.send(creator).await.unwrap();
            for id in [retried, stopped] {
                assert_order(&world, id, "delivered", Some("proposed")).await;
            }
            assert_order(&world, begun, "leased", None).await;
        }
        assert_eq!(references(&buyer.requests().await), ["retried", "stopped"]);

        end_lease(&world, begun).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, begun, "delivered", Some("proposed")).await;
        assert_eq!(
            references(&buyer.requests().await),
            ["begun", "retried", "stopped"]
        );
        world.database.cleanup().await;
    });
}

#[test]
fn orders_that_the_older_sender_left_can_expire() {
    run(async |world| {
        let (_, mut buyer, _) = market(&world).await;
        let (_, outbox, [retried, stopped, begun]) = moved_seller(&world, &mut buyer).await;
        pass_payment_deadlines(&world).await;
        let requests = world.setups.feeds.host().requests();
        requests.expire().await.unwrap();
        for id in [retried, stopped] {
            assert_order(&world, id, "permanently_failed", None).await;
        }
        assert_order(&world, begun, "leased", None).await;
        assert!(outbox.delivery_available().await.unwrap());

        end_lease(&world, begun).await;
        requests.expire().await.unwrap();
        assert_order(&world, begun, "permanently_failed", None).await;
        world.database.cleanup().await;
    });
}

#[test]
fn the_older_workers_leave_a_moved_seller_alone() {
    run(async |world| {
        let mut buyer = world.buyer("buyer").await;
        let mut seller = world.seller("seller", 0).await;
        world.add_v01_seller(&seller).await;
        buyer.allow(&seller).await;
        let (pool, crypto) = (world.database.pool(), &world.crypto);
        let creators = CreatorStore::new(pool, Arc::clone(crypto));
        creators.mark_setup_complete(&seller.creator).await.unwrap();
        let lifecycles = PaymentRequestLifecycleStore::new(pool, Arc::clone(crypto));
        let outbox = OutboxStore::new(pool, Arc::clone(crypto));
        let id = shop_order(&world, &seller.creator, &buyer, "older", HOUR).await;
        sqlx::query("UPDATE outbox SET status = 'handed_off', sdk_outbound_message_id = '1'")
            .execute(pool)
            .await
            .unwrap();
        let claim = || outbox.claim_reconciliation(Uuid::new_v4(), 10, HOUR);
        assert_eq!(creators.ready_ids().await.unwrap().len(), 1);
        assert_eq!(lifecycles.creator_ids().await.unwrap().len(), 1);
        let claimed = claim().await.unwrap();
        assert_eq!(claimed.len(), 1);
        let failed = OutboxRetryClass::Reconciliation;
        let failed = outbox.retry_reconciliation(&claimed[0], Duration::ZERO, failed);
        assert!(failed.await.unwrap());
        assert!(!outbox.delivery_available().await.unwrap());
        let resource = lock(&seller.creator, 'G');
        locks_order(&world, &seller.creator, &buyer, &resource, "locks").await;
        sqlx::query(
            "INSERT INTO buyer_contacts (invoice_id, creator_id, reader_lookup_hash)
             SELECT id, creator_id, reader_lookup_hash FROM invoices",
        )
        .execute(pool)
        .await
        .unwrap();
        let invoices = InvoiceStore::new(pool, Arc::clone(crypto));
        let contact = async || {
            sqlx::query("UPDATE buyer_contacts SET next_attempt_at = NOW()")
                .execute(pool)
                .await
                .unwrap();
            invoices.claim_buyer_contact().await.unwrap()
        };
        assert!(contact().await.is_some());

        world.connect(&mut seller).await;
        // Nobody clears that failure any more.
        assert!(outbox.delivery_available().await.unwrap());
        assert!(creators.ready_ids().await.unwrap().is_empty());
        assert!(lifecycles.creator_ids().await.unwrap().is_empty());
        assert!(claim().await.unwrap().is_empty());
        assert!(contact().await.is_none());
        assert_order(&world, id, "handed_off", None).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_server_starts_again_with_its_sellers() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let older = world.seller("older", 1).await;
        world.add_v01_seller(&older).await;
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
        let removed = shop_order(&world, &seller.creator, &buyer, "removed", HOUR).await;
        let sent = orders.send(&seller.creator).await;
        assert!(matches!(sent, Err(SellerFeedError::ReconnectRequired)));
        assert_order(&world, removed, "queued", None).await;
        requests.expire().await.unwrap();
        assert_order(&world, removed, "permanently_failed", None).await;

        world.connect_again(&mut seller).await;
        let next = shop_order(&world, &seller.creator, &buyer, "next", HOUR).await;
        requests.expire().await.unwrap();
        orders.send(&seller.creator).await.unwrap();
        assert_order(&world, next, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["next"]);
        world.database.cleanup().await;
    });
}
