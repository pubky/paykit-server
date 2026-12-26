//! Orders that are paid from another wallet than the one that got the request.
#![recursion_limit = "256"]

use std::time::Duration;

use axum::http::StatusCode;
use orders::{
    AMOUNT, HOUR, Payment, address, ask, assert_order, lock, locks_order, market, now, owed,
    pass_pause, pass_payment_deadlines, pass_proposal_expiry, pay, proof, prove_payment_of,
    receipted, references, restarted, shop_order, shop_status, waiting,
};
use paykit_sdk_v02::{PayOutcome, RequestStatus, rail::Behaviour};
use sellers::{Buyer, World, run};
use uuid::Uuid;

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;

/// How the buyer's app shows the request with this reference.
async fn shown(buyer: &mut Buyer, reference: &str) -> RequestStatus {
    let requests = buyer.requests().await;
    let request = requests
        .iter()
        .find(|request| request.payment_reference == reference);
    request.unwrap().status.clone()
}

async fn assert_owed(world: &World, id: Uuid, expected: Option<&str>) {
    assert_eq!(owed(world, id).await.as_deref(), expected);
}

#[test]
fn an_order_paid_from_another_wallet_is_accepted_and_closed_right_away() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let shop = shop_order(&world, creator, &buyer, "shop", HOUR).await;
        let locks = locks_order(&world, creator, &buyer, &lock(creator, 'G'), "locks-1").await;
        orders.send(creator).await.unwrap();
        let payment = Payment(1, &[("shop", AMOUNT), ("locks-1", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        for id in [shop, locks] {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        orders.give(creator).await.unwrap();
        for reference in ["shop", "locks-1"] {
            assert_eq!(shown(&mut buyer, reference).await, RequestStatus::Open);
        }
        payment.seen(&world, Some(1), now()).await;
        for id in [shop, locks] {
            assert_order(&world, id, "delivered", Some("accepted")).await;
        }
        assert_eq!(
            shop_status(&world, creator, shop).await,
            ["accepted", "confirmed"]
        );

        // The server may stop between closing a request and noting it.
        let closed = world.setups.feeds.with(creator, |paykit| {
            Box::pin(async move {
                let sale = paykit.payee_activity().await?[0].record;
                Ok(paykit.cancel_sent_request(&sale, None).await?)
            })
        });
        closed.await.unwrap();
        let restarted = restarted(&world);
        restarted.feeds().read(creator).await.unwrap();
        restarted.give(creator).await.unwrap();
        for _ in 0..2 {
            for (id, reference) in [(shop, "shop"), (locks, "locks-1")] {
                assert_owed(&world, id, None).await;
                assert_order(&world, id, "delivered", Some("accepted")).await;
                assert_eq!(shown(&mut buyer, reference).await, RequestStatus::Cancelled);
            }
            payment.seen(&world, Some(3), now()).await;
            restarted.feeds().close_idle(Duration::ZERO);
            restarted.feeds().read(creator).await.unwrap();
        }
        assert_eq!(shop_status(&world, creator, shop).await[0], "accepted");
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_that_is_paid_already_is_not_asked_for() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let shop = shop_order(&world, creator, &buyer, "shop", HOUR).await;
        let locks = locks_order(&world, creator, &buyer, &lock(creator, 'G'), "locks-1").await;
        let less = shop_order(&world, creator, &buyer, "less", HOUR).await;
        let requests = world.setups.feeds.host().requests();
        let part = Payment(2, &[("less", AMOUNT - 1)]);
        part.seen(&world, Some(1), now()).await;
        assert_eq!(requests.unsent(creator).await.unwrap().len(), 3);
        let payment = Payment(1, &[("shop", AMOUNT), ("locks-1", AMOUNT)]);
        for confirmations in [0, 1] {
            payment.seen(&world, Some(confirmations), now()).await;
            orders.send(creator).await.unwrap();
            for id in [shop, locks] {
                assert_order(&world, id, "queued", None).await;
            }
        }
        assert_eq!(shop_status(&world, creator, shop).await[1], "confirmed");
        assert_eq!(references(&buyer.requests().await), ["less"]);

        // The payment may come right before the request goes out.
        payment.seen(&world, None, now()).await;
        let unsent = requests.unsent(creator).await.unwrap();
        assert_eq!(unsent.len(), 2);
        payment.seen(&world, Some(1), now()).await;
        for id in unsent {
            assert!(requests.start(creator, id).await.unwrap().is_none());
        }

        // Without it the orders have to be paid again.
        payment.seen(&world, None, now()).await;
        orders.send(creator).await.unwrap();
        for id in [shop, locks, less] {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_that_is_paid_while_its_request_goes_out_is_closed() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        // The app is open and up to date, so that the held message is the request.
        orders.send(creator).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        for (transaction, reference) in [(1, "shop"), (2, "locks-1")] {
            let id = if reference == "shop" {
                shop_order(&world, creator, &buyer, reference, HOUR).await
            } else {
                locks_order(&world, creator, &buyer, &lock(creator, 'G'), reference).await
            };
            world.dispatch.hold_back_next("POST", "/inbox");
            let (sent, ()) = tokio::join!(orders.send(creator), async {
                while world.dispatch.held_back_now() == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert_order(&world, id, "sent", Some("proposed")).await;
                // The server looks no further at a payment with this many blocks.
                let payment = Payment(transaction, &[(reference, AMOUNT)]);
                payment.seen(&world, Some(6), now()).await;
                world.dispatch.let_go();
            });
            sent.unwrap();
            assert_order(&world, id, "delivered", Some("accepted")).await;
            assert_owed(&world, id, Some("closing")).await;
            orders.give(creator).await.unwrap();
            assert_owed(&world, id, None).await;
            assert_eq!(shown(&mut buyer, reference).await, RequestStatus::Cancelled);
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_expired_order_that_is_paid_in_time_is_accepted() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let shop = shop_order(&world, creator, &buyer, "shop", HOUR).await;
        let locks = locks_order(&world, creator, &buyer, &lock(creator, 'G'), "locks-1").await;
        orders.send(creator).await.unwrap();
        pass_proposal_expiry(&world).await;
        let requests = world.setups.feeds.host().requests();
        requests.expire().await.unwrap();
        for id in [shop, locks] {
            assert_order(&world, id, "delivered", Some("proposal_expired")).await;
        }
        // Its block may come after the payment window.
        let payment = Payment(1, &[("shop", AMOUNT), ("locks-1", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        payment.seen(&world, Some(1), now() + 2 * HOUR).await;
        requests.expire().await.unwrap();
        for id in [shop, locks] {
            assert_order(&world, id, "delivered", Some("accepted")).await;
            assert_owed(&world, id, Some("closing")).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_that_does_not_pay_the_order_accepts_nothing() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut ids = Vec::new();
        for reference in ["too little", "too late"] {
            ids.push(shop_order(&world, creator, &buyer, reference, HOUR).await);
        }
        let locks = lock(creator, 'G');
        ids.push(locks_order(&world, creator, &buyer, &locks, "locks-1").await);
        orders.send(creator).await.unwrap();
        for (transaction, reference, sats, seen_at) in [
            (1, "too little", AMOUNT - 1, now()),
            (2, "too late", AMOUNT, now() + 2 * HOUR),
            (3, "locks-1", AMOUNT, now() + 2 * HOUR),
        ] {
            let payment = Payment(transaction, &[(reference, sats)]);
            payment.seen(&world, Some(1), seen_at).await;
        }
        for id in ids {
            assert_order(&world, id, "delivered", Some("proposed")).await;
            assert_owed(&world, id, None).await;
        }
        world.database.cleanup().await;
    });
}

/// Their requests went out through Paykit v0.1, where nobody reads the buyers' answers any more.
#[test]
fn orders_from_before_a_seller_moved_are_still_credited() {
    run(async |world| {
        let mut buyer = world.buyer("buyer").await;
        let mut seller = world.seller("seller", 0).await;
        world.add_seller(&seller).await;
        let creator = seller.creator.clone();
        let mut ids = Vec::new();
        for reference in ["proposed", "unread", "declined", "unpaid"] {
            ids.push(shop_order(&world, &creator, &buyer, reference, HOUR).await);
        }
        let [proposed, unread, declined, unpaid] = ids.try_into().unwrap();
        let locks = locks_order(&world, &creator, &buyer, &lock(&creator, 'G'), "locks-1").await;
        let pool = world.database.pool();
        sqlx::query(
            "UPDATE outbox SET status = 'handed_off', sdk_outbound_message_id = '1',
                 sdk_event_id = id::text, sdk_payment_request_id = id::text",
        )
        .execute(pool)
        .await
        .unwrap();
        for (id, state) in [
            (proposed, "proposed"),
            (declined, "rejected"),
            (unpaid, "proposed"),
        ] {
            sqlx::query(
                "INSERT INTO payment_request_lifecycles
                     (marketplace_preparation_id, sdk_payment_request_id, request_state,
                      last_event_at, last_stream_item_id)
                 SELECT marketplace_preparation_id, sdk_payment_request_id, $2, NOW(), 1
                 FROM outbox WHERE marketplace_preparation_id = $1",
            )
            .bind(id)
            .bind(state)
            .execute(pool)
            .await
            .unwrap();
        }
        world.connect(&mut seller).await;
        buyer.allow(&seller).await;
        let orders = orders::orders(&world);

        let status = async |id| shop_status(&world, &creator, id).await;
        let paid = [
            ("proposed", AMOUNT),
            ("unread", AMOUNT),
            ("declined", AMOUNT),
        ];
        let paid = [paid.as_slice(), &[("locks-1", AMOUNT)]].concat();
        let payment = Payment(1, &paid);
        payment.seen(&world, Some(0), now()).await;
        assert_eq!(status(proposed).await, ["proposed", "detected"]);
        // The first block comes after the payment window.
        for (confirmations, later) in [(1, 2 * HOUR), (6, 3 * HOUR)] {
            let seen_at = now() + later;
            payment.seen(&world, Some(confirmations), seen_at).await;
            orders.send(&creator).await.unwrap();
            orders.give(&creator).await.unwrap();
            for id in [proposed, unread] {
                assert_eq!(status(id).await, ["accepted", "confirmed"]);
            }
            assert_eq!(status(declined).await, ["rejected", "confirmed"]);
            assert_eq!(status(unpaid).await, ["proposed", "undetected"]);
        }
        let locks: (String, bool) =
            sqlx::query_as("SELECT payment_status, amount_matched FROM invoices WHERE id = $1")
                .bind(locks)
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(locks, ("confirmed".to_owned(), true));
        assert!(buyer.requests().await.is_empty());
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_who_declined_first_has_not_accepted_by_paying() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "declined", HOUR).await;
        orders.send(creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        // The same when they canceled it.
        for state in ["rejected", "canceled"] {
            sqlx::query("UPDATE payment_request_lifecycles SET request_state = $1")
                .bind(state)
                .execute(world.database.pool())
                .await
                .unwrap();
            let payment = Payment(1, &[("declined", AMOUNT)]);
            payment.seen(&world, Some(1), now()).await;
            world.setups.feeds.close_idle(Duration::ZERO);
            world.setups.feeds.read(creator).await.unwrap();
            assert_order(&world, id, "delivered", Some(state)).await;
            assert_owed(&world, id, None).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_who_paid_can_no_longer_decline() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        buyer.app.reject_request(&request, None).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        orders.give(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("accepted")).await;
        assert_owed(&world, id, None).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_refusal_that_comes_along_with_the_payment_is_recorded_after_it() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();

        // Both wait until the state of the request can be written, the payment first.
        let mut lock = world.database.pool().begin().await.unwrap();
        sqlx::query("SELECT 1 FROM payment_request_lifecycles FOR UPDATE")
            .execute(&mut *lock)
            .await
            .unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        let ((), (), ()) = tokio::join!(
            payment.seen(&world, Some(1), now()),
            async {
                waiting(&world, 1).await;
                world.setups.feeds.read(creator).await.unwrap();
            },
            async {
                waiting(&world, 2).await;
                lock.commit().await.unwrap();
            }
        );
        assert_order(&world, id, "delivered", Some("accepted")).await;
        assert_owed(&world, id, Some("closing")).await;
        world.database.cleanup().await;
    });
}

/// The payments go by the addresses of the orders, and the answers by the orders.
#[test]
fn the_payments_and_the_refusals_of_two_orders_do_not_wait_for_each_other() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let pool = world.database.pool();
        let mut made: Vec<(Uuid, Uuid, String)> = Vec::new();
        let [first, last] = loop {
            let reference = format!("order {}", made.len());
            let id = shop_order(&world, creator, &buyer, &reference, HOUR).await;
            let row =
                sqlx::query_scalar("SELECT id FROM outbox WHERE marketplace_preparation_id = $1");
            let row: Uuid = row.bind(id).fetch_one(pool).await.unwrap();
            made.push((row, id, reference));
            made.sort();
            // The address of the first one comes last.
            let pair = made.windows(2);
            let mut pair = pair.filter(|pair| address(&pair[0].2) > address(&pair[1].2));
            if let Some([first, last]) = pair.next() {
                break [first.clone(), last.clone()];
            }
        };
        orders.send(creator).await.unwrap();
        for request in buyer.requests().await {
            let request = request.request;
            buyer.app.reject_request(&request, None).await.unwrap();
        }

        // Both wait for the first order, the answers before the payment.
        let mut lock = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM outbox WHERE id = $1 FOR UPDATE")
            .bind(first.0)
            .execute(&mut *lock)
            .await
            .unwrap();
        let paid = [(first.2.as_str(), AMOUNT), (last.2.as_str(), AMOUNT)];
        let payment = Payment(1, &paid);
        let (read, (), ()) = tokio::join!(
            world.setups.feeds.read(creator),
            async {
                waiting(&world, 1).await;
                payment.seen(&world, Some(1), now()).await;
            },
            async {
                waiting(&world, 2).await;
                lock.commit().await.unwrap();
            }
        );
        read.unwrap();
        for id in [first.1, last.1] {
            assert_order(&world, id, "delivered", Some("rejected")).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_does_not_wait_for_a_request_that_is_not_out_yet() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        let mut lock = world.database.pool().begin().await.unwrap();
        sqlx::query("SELECT 1 FROM outbox WHERE marketplace_preparation_id = $1 FOR UPDATE")
            .bind(id)
            .execute(&mut *lock)
            .await
            .unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        let seen = payment.seen(&world, Some(1), now());
        let seen = tokio::time::timeout(Duration::from_secs(10), seen).await;
        lock.commit().await.unwrap();
        seen.expect("the payment is recorded");
        world.database.cleanup().await;
    });
}

#[test]
fn a_proof_that_comes_after_the_closing_still_gets_its_receipt() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        buyer.requests().await;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        pass_payment_deadlines(&world).await;
        orders.give(creator).await.unwrap();
        assert_owed(&world, id, None).await;

        // The buyer's app hadn't heard of it yet.
        pay_unread(&world, &mut buyer, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        orders.give(creator).await.unwrap();
        assert_owed(&world, id, None).await;
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        assert_eq!(shown(&mut buyer, "order").await, RequestStatus::Paid);
        world.database.cleanup().await;
    });
}

/// The buyer's app begins to pay and hears nothing more. Then the request is closed, and the app
/// reads that before it goes on with its payment.
fn pay_across_the_closing(behaviour: Behaviour) {
    run(async move |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let request = buyer.open_request().await;
        prove_payment_of(&world, &request);
        world.rail.next(behaviour);
        let begun = buyer.try_pay(&request).await.unwrap();
        let (PayOutcome::Pending { attempt_id, .. } | PayOutcome::Uncertain { attempt_id, .. }) =
            begun
        else {
            panic!("{begun:?}");
        };
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        assert_owed(&world, id, None).await;
        assert_order(&world, id, "delivered", Some("accepted")).await;
        buyer.requests().await;

        if behaviour == Behaviour::Hang {
            let amount = request.amount.clone();
            let rail = &world.rail;
            rail.confirm_payment(&attempt_id, None, amount, proof("order"));
        }
        let resumed = buyer.app.resume_payments().await.unwrap();
        assert!(
            matches!(resumed[..], [PayOutcome::Paid { .. }]),
            "{resumed:?}"
        );
        assert_eq!(world.rail.executions(&attempt_id), 1);
        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        orders.give(creator).await.unwrap();
        assert_owed(&world, id, None).await;
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        assert_eq!(shown(&mut buyer, "order").await, RequestStatus::Paid);
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_whose_app_was_closed_right_after_paying_still_gets_a_receipt() {
    pay_across_the_closing(Behaviour::LoseAnswer);
}

#[test]
fn a_payment_under_way_goes_on_after_the_closing() {
    pay_across_the_closing(Behaviour::Hang);
}

/// The buyer pays their only request before their app reads anything new.
async fn pay_unread(world: &World, buyer: &mut Buyer, reference: &str) {
    let request = buyer.app.requests().await.unwrap().entries.remove(0);
    assert_eq!(prove_payment_of(world, &request), address(reference));
    let paid = Box::pin(buyer.app.pay_request(&request.request, Default::default())).await;
    paid.outcome.unwrap();
}

#[test]
fn a_proof_that_waits_in_the_feed_is_read_before_the_closing() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        assert_order(&world, id, "delivered", Some("accepted")).await;
        restarted(&world).give(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        assert_owed(&world, id, None).await;
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_paid_request_that_never_arrived_is_not_sent_any_more() {
    run(async |world| {
        let (seller, _, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let id = shop_order(&world, creator, &stranger, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, id, "waiting_for_buyer", Some("proposed")).await;
        let requests = world.setups.feeds.host().requests();
        assert_eq!(requests.undelivered(creator).await.unwrap().len(), 1);
        let payment = Payment(1, &[("order", AMOUNT)]);
        for confirmations in [0, 1] {
            payment.seen(&world, Some(confirmations), now()).await;
            assert!(requests.undelivered(creator).await.unwrap().is_empty());
        }

        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        orders.give(creator).await.unwrap();
        assert_owed(&world, id, None).await;
        let requests = stranger.requests().await;
        assert!(
            requests
                .iter()
                .all(|request| request.status != RequestStatus::Open)
        );
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_that_was_undone_closes_nothing() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        assert_owed(&world, id, Some("closing")).await;
        payment.seen(&world, None, now()).await;
        orders.give(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("accepted")).await;
        assert_owed(&world, id, None).await;
        assert_eq!(shown(&mut buyer, "order").await, RequestStatus::Open);
        // Once it is back, the request is closed after all.
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        assert_owed(&world, id, None).await;
        assert_eq!(shown(&mut buyer, "order").await, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

#[test]
fn a_refusal_that_came_after_the_payment_counts_once_that_was_undone() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        buyer.app.reject_request(&request, None).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("accepted")).await;

        payment.seen(&world, None, now()).await;
        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_that_was_replaced_closes_nothing() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        for (transaction, reference, confirmations) in [(1, "unconfirmed", 0), (3, "confirmed", 1)]
        {
            let id = shop_order(&world, creator, &buyer, reference, HOUR).await;
            orders.send(creator).await.unwrap();
            // Its block is undone first.
            let payment = Payment(transaction, &[(reference, AMOUNT)]);
            for confirmations in [1, 0] {
                payment.seen(&world, Some(confirmations), now()).await;
                assert_owed(&world, id, Some("closing")).await;
            }
            let less = Payment(transaction + 1, &[(reference, AMOUNT - 1)]);
            less.seen(&world, Some(confirmations), now()).await;
            assert_owed(&world, id, None).await;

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
fn a_closing_that_has_begun_ends_also_when_the_payment_was_undone() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);

        // The buyer's app will no longer pay the request, so the order can't open again.
        payment.seen(&world, None, now()).await;
        world.setups.feeds.close_idle(Duration::ZERO);
        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("accepted")).await;
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_owed(&world, id, None).await;
        assert_eq!(shown(&mut buyer, "order").await, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

/// Everything that waits in the app is tried again together. As long as the payment can still be
/// replaced, its request can't be taken back, so nothing goes out to its buyer. Others don't wait.
#[test]
fn a_request_whose_payment_has_been_seen_does_not_arrive_with_another() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let paid = shop_order(&world, creator, &stranger, "paid", 24 * HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, paid, "waiting_for_buyer", Some("proposed")).await;
        let payment = Payment(1, &[("paid", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;

        // Now the paid request could arrive.
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_order(&world, next, "sent", Some("proposed")).await;
        // A new request goes out alone.
        assert!(stranger.requests().await.is_empty());
        let requests = world.setups.feeds.host().requests();
        let send_again = async || {
            let undelivered = requests.undelivered(creator).await.unwrap();
            orders.send_again(creator, undelivered).await
        };
        send_again().await.unwrap();
        assert!(stranger.requests().await.is_empty());
        assert_order(&world, next, "delivered", Some("proposed")).await;
        assert_owed(&world, paid, None).await;
        // Once an hour, a read sends everything that waits.
        world.dispatch.advance_ms(60 * 60 * 1000);
        orders.read(creator).await;
        assert!(stranger.requests().await.is_empty());
        assert_owed(&world, paid, None).await;

        // A block ends that.
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        assert_owed(&world, paid, None).await;

        // The closed request holds up nothing.
        let last = shop_order(&world, creator, &buyer, "last", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_order(&world, last, "sent", Some("proposed")).await;
        send_again().await.unwrap();
        assert_order(&world, last, "delivered", Some("proposed")).await;
        assert!(stranger.requests().await.is_empty());
        world.database.cleanup().await;
    });
}

/// Everything that waits in the app is tried again together, and a paid request is taken back before
/// that.
#[test]
fn a_request_taken_back_for_another_order_does_not_open_again() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let paid = shop_order(&world, creator, &stranger, "paid", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, paid, "waiting_for_buyer", Some("proposed")).await;
        let payment = Payment(1, &[("paid", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        assert_owed(&world, paid, Some("closing")).await;

        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_order(&world, next, "sent", Some("proposed")).await;
        let requests = world.setups.feeds.host().requests();
        let undelivered = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, undelivered).await.unwrap();
        assert_order(&world, next, "delivered", Some("proposed")).await;

        // The app never sends that request any more, so its order can't open again.
        payment.seen(&world, None, now()).await;
        assert_owed(&world, paid, Some("cancellation")).await;
        orders.give(creator).await.unwrap();
        assert_owed(&world, paid, None).await;
        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, paid, "waiting_for_buyer", Some("accepted")).await;
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        assert!(stranger.requests().await.is_empty());
        world.database.cleanup().await;
    });
}

/// Another server has taken over the app, and goes by its own view of the payment.
#[test]
fn a_server_that_is_out_of_date_closes_no_request() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let paid = shop_order(&world, creator, &stranger, "paid", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, paid, "waiting_for_buyer", Some("proposed")).await;
        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_order(&world, next, "sent", Some("proposed")).await;
        // It tries that one again as soon as it has the app.
        let later = restarted(&world);
        world.dispatch.unreachable("POST", "/inbox");
        later.feeds().read(creator).await.unwrap();
        later.feeds().wait_until_sent().await;
        assert_eq!(world.dispatch.faults_left(), 0);
        let payment = Payment(1, &[("paid", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;

        let requests = world.setups.feeds.host().requests();
        let undelivered = requests.undelivered(creator).await.unwrap();
        // It may notice that before it gets to that request.
        let _ = orders.send_again(creator, undelivered).await;
        assert_owed(&world, paid, Some("closing")).await;
        // Without the payment the buyer is asked again.
        payment.seen(&world, None, now()).await;
        assert_owed(&world, paid, None).await;
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let undelivered = requests.undelivered(creator).await.unwrap();
        later.send_again(creator, undelivered).await.unwrap();
        assert_eq!(shown(&mut stranger, "paid").await, RequestStatus::Open);
        world.database.cleanup().await;
    });
}

/// A block can be undone and the payment come into another one, or never.
#[test]
fn a_request_whose_payment_left_its_block_is_not_taken_back() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let paid = shop_order(&world, creator, &stranger, "paid", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, paid, "waiting_for_buyer", Some("proposed")).await;
        let payment = Payment(1, &[("paid", AMOUNT)]);
        for confirmations in [1, 0] {
            payment.seen(&world, Some(confirmations), now()).await;
            assert_owed(&world, paid, Some("closing")).await;
        }

        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        world.dispatch.unreachable("POST", "/inbox");
        orders.send(creator).await.unwrap();
        assert_order(&world, next, "sent", Some("proposed")).await;
        let requests = world.setups.feeds.host().requests();
        let undelivered = requests.undelivered(creator).await.unwrap();
        orders.send_again(creator, undelivered).await.unwrap();
        assert_owed(&world, paid, Some("closing")).await;
        assert!(stranger.requests().await.is_empty());
        assert_order(&world, next, "delivered", Some("proposed")).await;

        // Without the payment the order has to be paid again, so its request goes out.
        payment.seen(&world, None, now()).await;
        assert_owed(&world, paid, None).await;
        let undelivered = requests.undelivered(creator).await.unwrap();
        assert_eq!(undelivered.len(), 1);
        orders.send_again(creator, undelivered).await.unwrap();
        assert_eq!(shown(&mut stranger, "paid").await, RequestStatus::Open);
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_can_decline_an_order_again_once_its_payment_was_undone() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        let arrived = shop_order(&world, creator, &buyer, "arrived", HOUR).await;
        let waiting = shop_order(&world, creator, &stranger, "waiting", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, waiting, "waiting_for_buyer", Some("proposed")).await;
        let payment = Payment(1, &[("arrived", AMOUNT), ("waiting", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        payment.seen(&world, None, now()).await;

        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, arrived, "delivered", Some("rejected")).await;
        // The other one goes out after all.
        let requests = world.setups.feeds.host().requests();
        let undelivered = requests.undelivered(creator).await.unwrap();
        assert_eq!(undelivered.len(), 1);
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        orders.send_again(creator, undelivered).await.unwrap();
        assert_order(&world, waiting, "delivered", Some("accepted")).await;
        assert_eq!(shown(&mut stranger, "waiting").await, RequestStatus::Open);
        world.database.cleanup().await;
    });
}

/// The answer to a request about "order" that comes in while a payment to it is being recorded.
async fn asked_meanwhile<T>(world: &World, asked: impl Future<Output = T>) -> T {
    let mut lock = world.database.pool().begin().await.unwrap();
    sqlx::query("LOCK TABLE bitcoin_observations IN SHARE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let payment = Payment(1, &[("order", AMOUNT)]);
    let ((), answer, ()) = tokio::join!(
        payment.seen(world, Some(1), now()),
        async {
            waiting(world, 1).await;
            asked.await
        },
        async {
            waiting(world, 2).await;
            lock.commit().await.unwrap();
        }
    );
    answer
}

#[test]
fn an_order_is_not_canceled_while_its_payment_is_recorded() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        let asked = ask(&world, creator, id, "cancel");
        let (status, answer) = asked_meanwhile(&world, asked).await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(answer["error"]["code"], "payment_detected");
        world.database.cleanup().await;
    });
}

#[test]
fn an_invoice_can_be_asked_for_again_while_its_payment_is_recorded() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let lock = lock(creator, 'G');
        let id = locks_order(&world, creator, &buyer, &lock, "order").await;
        let asked = locks_order(&world, creator, &buyer, &lock, "order");
        assert_eq!(asked_meanwhile(&world, asked).await, id);
        world.database.cleanup().await;
    });
}
