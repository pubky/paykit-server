//! What Locks hears about the requests of its invoices, and how it ends those of a lock.
#![recursion_limit = "256"]

use std::sync::Arc;

use orders::{
    AMOUNT, Payment, assert_order, invoices, lock, locks_order, locks_order_v2, market, now, order,
    owed, pass_proposal_expiry, pay, prove_payment_of, receipted, restarted,
};
use paykit_sdk_v02::RequestStatus;
use paykit_server::{
    application::payment_request_status::PaymentRequestStatusOperations,
    domain::locks::{CreatorPubky, PubkyLockResource, parse_bundle_id},
    persistence::{PaymentDrainSnapshot, PaymentDrainStore},
    seller_setup::SellerSetupError,
};
use sellers::{Buyer, WAIT, World, account, run};

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;

const FIRST: &str = "000G40R40M30E209185GR38E1W";
const SECOND: &str = "000G40R40M30E209185GR38E20";
const THIRD: &str = "000G40R40M30E209185GR38E24";
const FOURTH: &str = "000G40R40M30E209185GR38E28";

/// The state of an invoice's request, as Locks hears it.
async fn told(world: &World, creator: &CreatorPubky, bundle: &str) -> &'static str {
    let bundle = parse_bundle_id(bundle).unwrap();
    let summary = invoices(world).lookup(creator, &bundle).await.unwrap();
    summary.unwrap().request_state().as_str()
}

/// As [`told`], for an invoice whose deadline Locks sets, with the state of its payment, and
/// whether that had the confirmations in time.
async fn told_v2(
    world: &World,
    creator: &CreatorPubky,
    bundle: &str,
) -> (&'static str, &'static str, bool) {
    let bundle = parse_bundle_id(bundle).unwrap();
    let status = invoices(world).provider_v2_status(creator, &bundle).await;
    let status = status.unwrap().unwrap();
    (
        status.request_state.as_str(),
        status.payment_state,
        status.first_threshold_satisfied.is_some(),
    )
}

/// How many invoices the server asks the chain about.
async fn watched(world: &World) -> usize {
    let targets = invoices(world).observation_targets().await.unwrap();
    targets.len()
}

/// Lets two days pass for every invoice, more than any of them has to be paid.
async fn pass_deadlines(world: &World) {
    sqlx::query(
        "WITH of_locks AS (
             UPDATE invoice_provider_v2
             SET proposal_expires_at = proposal_expires_at - INTERVAL '2 days',
                 deadline = deadline - INTERVAL '2 days'
         )
         UPDATE invoices
         SET invoice_created_at = invoice_created_at - INTERVAL '2 days',
             proposal_expires_at = proposal_expires_at - INTERVAL '2 days',
             payment_deadline = payment_deadline - INTERVAL '2 days',
             first_amount_matched_observed_at =
                 first_amount_matched_observed_at - INTERVAL '2 days'",
    )
    .execute(world.database.pool())
    .await
    .unwrap();
}

async fn reject(buyer: &mut Buyer, reference: &str) {
    let mut requests = buyer.requests().await;
    requests.retain(|request| request.payment_reference == reference);
    let request = &requests[0].request;
    buyer.app.reject_request(request, None).await.unwrap();
}

async fn drain(world: &World, lock: &PubkyLockResource) -> PaymentDrainSnapshot {
    let drains = PaymentDrainStore::new(world.database.pool(), Arc::clone(&world.crypto));
    drains.create(lock).await.unwrap()
}

/// How many invoices a drain still waits for, how many have ended, and whether it is complete.
fn progress(drain: &PaymentDrainSnapshot) -> (u64, u64, bool) {
    assert_eq!(drain.cancellation_enqueued_count(), 0);
    (
        drain.accepted_count(),
        drain.terminal_count(),
        drain.completed(),
    )
}

#[test]
fn locks_hears_that_a_reader_accepted() {
    run(async |world| {
        let (seller, mut reader, orders) = market(&world).await;
        let creator = &seller.creator;
        locks_order(&world, creator, &reader, &lock(creator, 'G'), FIRST).await;
        assert_eq!(told(&world, creator, FIRST).await, "proposed");
        orders.send(creator).await.unwrap();
        assert_eq!(told(&world, creator, FIRST).await, "proposed");
        pay(&world, &mut reader, FIRST).await;
        world.setups.feeds.read(creator).await.unwrap();
        assert_eq!(told(&world, creator, FIRST).await, "accepted");
        for confirmations in [0, 1] {
            let payment = Payment(1, &[(FIRST, AMOUNT)]);
            payment.seen(&world, Some(confirmations), now()).await;
            orders.give(creator).await.unwrap();
            assert_eq!(told(&world, creator, FIRST).await, "accepted");
        }
        pass_deadlines(&world).await;
        assert_eq!(told(&world, creator, FIRST).await, "accepted");
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_from_another_wallet_accepts_the_request() {
    run(async |world| {
        let (seller, mut reader, orders) = market(&world).await;
        let creator = &seller.creator;
        locks_order(&world, creator, &reader, &lock(creator, 'G'), FIRST).await;
        orders.send(creator).await.unwrap();
        let payment = Payment(1, &[(FIRST, AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        // Its first block can come after the deadline.
        pass_deadlines(&world).await;
        assert_eq!(told(&world, creator, FIRST).await, "proposed");
        payment.seen(&world, Some(1), now()).await;
        assert_eq!(told(&world, creator, FIRST).await, "accepted");
        // The server closes the request, which says nothing about the purchase.
        orders.give(creator).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        assert_eq!(reader.requests().await[0].status, RequestStatus::Cancelled);
        assert_eq!(told(&world, creator, FIRST).await, "accepted");
        world.database.cleanup().await;
    });
}

/// The server may have stopped while it sent the request, and the reader may have declined it.
#[test]
fn a_payment_counts_once_it_is_known_whether_the_request_went_out() {
    run(async |world| {
        let (seller, reader, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = locks_order(&world, creator, &reader, &lock(creator, 'G'), FIRST).await;
        let requests = world.setups.feeds.host().requests();
        let unsent = requests.unsent(creator).await.unwrap()[0];
        assert!(requests.start(creator, unsent).await.unwrap().is_some());
        assert_eq!(order(&world, id).await.0, "sending");
        let payment = Payment(1, &[(FIRST, AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        assert_eq!(told(&world, creator, FIRST).await, "proposed");
        // Nothing went out, and an order that is paid is sent no more.
        world.setups.feeds.read(creator).await.unwrap();
        orders.send(creator).await.unwrap();
        assert_eq!(told(&world, creator, FIRST).await, "accepted");
        world.database.cleanup().await;
    });
}

/// With the app that was sending, nobody may be left who finds out about the request.
#[test]
fn a_payment_counts_once_the_app_that_was_sending_has_ended() {
    run(async |world| {
        let (mut seller, reader, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let id = locks_order(&world, &creator, &reader, &lock(&creator, 'G'), FIRST).await;
        let requests = world.setups.feeds.host().requests();
        let unsent = requests.unsent(&creator).await.unwrap()[0];
        assert!(requests.start(&creator, unsent).await.unwrap().is_some());
        let payment = Payment(1, &[(FIRST, AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        assert_eq!(told(&world, &creator, FIRST).await, "proposed");

        seller.remove(seller.app()).await;
        assert!(world.setups.feeds.read(&creator).await.is_err());
        assert_eq!(world.apps().await[0].1, "ended");
        assert_eq!(told(&world, &creator, FIRST).await, "accepted");

        // Locks has heard that, so a new app doesn't take it back until it has read.
        let mut setup = world.begin(Some(&creator)).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("POST", "/ops");
        let waits = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(waits, Err(SellerSetupError::Unavailable));
        assert_eq!(world.apps().await[0].1, "approved");
        assert_eq!(order(&world, id).await.0, "sending");
        assert_eq!(told(&world, &creator, FIRST).await, "accepted");
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(creator.clone())));
        orders.send(&creator).await.unwrap();
        assert_eq!(order(&world, id).await.0, "queued");
        assert_eq!(told(&world, &creator, FIRST).await, "accepted");
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_nobody_answers_expires_with_its_payment_deadline() {
    run(async |world| {
        let (seller, reader, orders) = market(&world).await;
        let creator = &seller.creator;
        locks_order(&world, creator, &reader, &lock(creator, 'G'), FIRST).await;
        orders.send(creator).await.unwrap();
        pass_proposal_expiry(&world).await;
        assert_eq!(told(&world, creator, FIRST).await, "proposed");
        pass_deadlines(&world).await;
        assert_eq!(told(&world, creator, FIRST).await, "proposal_expired");
        world.database.cleanup().await;
    });
}

#[test]
fn locks_hears_that_a_reader_declined() {
    run(async |world| {
        let (seller, mut reader, orders) = market(&world).await;
        let creator = &seller.creator;
        locks_order(&world, creator, &reader, &lock(creator, 'G'), FIRST).await;
        orders.send(creator).await.unwrap();
        reject(&mut reader, FIRST).await;
        world.setups.feeds.read(creator).await.unwrap();
        assert_eq!(told(&world, creator, FIRST).await, "rejected");
        world.database.cleanup().await;
    });
}

#[test]
fn a_drain_withdraws_the_requests_that_are_open() {
    run(async |world| {
        let (seller, mut reader, orders) = market(&world).await;
        let creator = &seller.creator;
        let lock_g = lock(creator, 'G');
        let sent = locks_order(&world, creator, &reader, &lock_g, FIRST).await;
        locks_order(&world, creator, &reader, &lock_g, SECOND).await;
        let of_another = lock(creator, '0');
        let other = locks_order(&world, creator, &reader, &of_another, THIRD).await;
        orders.send(creator).await.unwrap();
        reject(&mut reader, SECOND).await;
        world.setups.feeds.read(creator).await.unwrap();
        let unsent = locks_order(&world, creator, &reader, &lock_g, FOURTH).await;

        let drained = drain(&world, &lock_g).await;
        assert_eq!(progress(&drained), (1, 2, false));
        assert_order(&world, unsent, "permanently_failed", None).await;
        assert_eq!(owed(&world, unsent).await, None);
        assert_eq!(owed(&world, sent).await.as_deref(), Some("cancellation"));
        orders.send(creator).await.unwrap();
        orders.give(creator).await.unwrap();
        let mut shown = Vec::new();
        for request in reader.requests().await {
            shown.push((request.payment_reference, request.status));
        }
        shown.sort_by(|(one, _), (other, _)| one.cmp(other));
        assert_eq!(
            shown,
            [
                (FIRST.to_owned(), RequestStatus::Cancelled),
                (SECOND.to_owned(), RequestStatus::Rejected),
                (THIRD.to_owned(), RequestStatus::Open),
            ]
        );
        assert_order(&world, other, "delivered", Some("proposed")).await;
        // The first reader can have paid before they heard that.
        world.setups.feeds.read(creator).await.unwrap();
        for (bundle, state) in [
            (FIRST, "proposed"),
            (SECOND, "rejected"),
            (THIRD, "proposed"),
            (FOURTH, "canceled"),
        ] {
            assert_eq!(told(&world, creator, bundle).await, state);
        }

        // Locks may ask again.
        let again = drain(&world, &lock_g).await;
        assert_eq!(again.drain_id(), drained.drain_id());
        assert_eq!(progress(&again), (1, 2, false));
        pass_deadlines(&world).await;
        watched(&world).await;
        assert_eq!(told(&world, creator, FIRST).await, "proposal_expired");
        assert_eq!(progress(&drain(&world, &lock_g).await), (0, 3, true));
        world.database.cleanup().await;
    });
}

/// The first reader has declined before the creator gives up the lock. The second one has too, but the
/// server hears of it only afterwards.
#[test]
fn a_drain_ends_once_every_reader_has_declined() {
    run(async |world| {
        let (seller, mut reader, orders) = market(&world).await;
        let creator = &seller.creator;
        let [both, first] = ['G', '0'].map(|last| lock(creator, last));
        for (lock, bundle) in [(&both, FIRST), (&both, SECOND), (&first, THIRD)] {
            locks_order(&world, creator, &reader, lock, bundle).await;
        }
        orders.send(creator).await.unwrap();
        for bundle in [FIRST, THIRD] {
            reject(&mut reader, bundle).await;
        }
        world.setups.feeds.read(creator).await.unwrap();
        reject(&mut reader, SECOND).await;
        assert_eq!(progress(&drain(&world, &first).await), (0, 1, true));
        assert_eq!(progress(&drain(&world, &both).await), (1, 1, false));
        world.setups.feeds.read(creator).await.unwrap();
        for _ in 0..2 {
            assert_eq!(told(&world, creator, SECOND).await, "rejected");
            assert_eq!(progress(&drain(&world, &both).await), (0, 2, true));
            orders.give(creator).await.unwrap();
            world.setups.feeds.read(creator).await.unwrap();
        }
        world.database.cleanup().await;
    });
}

/// The app shows their request only as canceled then.
#[test]
fn a_drain_lasts_until_the_deadline_when_a_reader_declines_as_their_request_is_withdrawn() {
    run(async |world| {
        let (seller, mut reader, orders) = market(&world).await;
        let creator = &seller.creator;
        let lock = lock(creator, 'G');
        locks_order(&world, creator, &reader, &lock, FIRST).await;
        orders.send(creator).await.unwrap();
        reject(&mut reader, FIRST).await;
        assert_eq!(progress(&drain(&world, &lock).await), (1, 0, false));
        orders.give(creator).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        assert_eq!(told(&world, creator, FIRST).await, "proposed");
        assert_eq!(progress(&drain(&world, &lock).await), (1, 0, false));
        pass_deadlines(&world).await;
        watched(&world).await;
        assert_eq!(told(&world, creator, FIRST).await, "proposal_expired");
        assert_eq!(progress(&drain(&world, &lock).await), (0, 1, true));
        world.database.cleanup().await;
    });
}

/// The first reader paid in Bitkit, which reports it later, the second one from another wallet, and
/// the third one too late.
#[test]
fn a_bitcoin_payment_counts_until_the_deadline_of_a_withdrawn_request() {
    run(async |world| {
        let (seller, mut reader, orders) = market(&world).await;
        let creator = &seller.creator;
        let lock = lock(creator, 'G');
        locks_order(&world, creator, &reader, &lock, FIRST).await;
        orders.send(creator).await.unwrap();
        let request = reader.open_request().await;
        prove_payment_of(&world, &request);
        world.dispatch.unreachable_after("POST", "/inbox", 1);
        reader.try_pay(&request).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        locks_order_v2(&world, creator, &reader, &lock, SECOND, 1).await;
        locks_order(&world, creator, &reader, &lock, THIRD).await;
        orders.send(creator).await.unwrap();

        assert_eq!(progress(&drain(&world, &lock).await), (3, 0, false));
        // The reader hears that the requests are withdrawn.
        orders.give(creator).await.unwrap();
        assert_eq!(watched(&world).await, 3);
        let payment = Payment(1, &[(FIRST, AMOUNT), (SECOND, AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        let open = ("proposed", "undetected", false);
        assert_eq!(told_v2(&world, creator, SECOND).await, open);
        let mut shown = Vec::new();
        for request in reader.requests().await {
            shown.push((request.payment_reference, request.status));
        }
        shown.sort_by(|(one, _), (other, _)| one.cmp(other));
        let expected = [
            (FIRST, RequestStatus::Paid),
            (SECOND, RequestStatus::Cancelled),
            (THIRD, RequestStatus::Cancelled),
        ];
        assert_eq!(shown, expected.map(|(bundle, is)| (bundle.to_owned(), is)));

        world.setups.feeds.read(creator).await.unwrap();
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        assert_eq!(told(&world, creator, FIRST).await, "accepted");
        let paid = ("accepted", "confirmed", true);
        assert_eq!(told_v2(&world, creator, SECOND).await, paid);
        assert_eq!(told(&world, creator, THIRD).await, "proposed");
        assert_eq!(receipted(&mut reader).await, [FIRST]);
        assert_eq!(progress(&drain(&world, &lock).await), (1, 2, false));

        pass_deadlines(&world).await;
        watched(&world).await;
        for _ in 0..2 {
            assert_eq!(told(&world, creator, THIRD).await, "proposal_expired");
            assert_eq!(progress(&drain(&world, &lock).await), (0, 3, true));
            let late = Payment(2, &[(THIRD, AMOUNT)]);
            late.seen(&world, Some(1), now()).await;
        }
        world.database.cleanup().await;
    });
}

/// A payment that is undone takes nothing back of what the reader has to hear.
#[test]
fn a_reader_hears_that_their_request_is_withdrawn_also_after_a_payment_that_is_undone() {
    run(async |world| {
        let (seller, mut reader, orders) = market(&world).await;
        let creator = &seller.creator;
        let lock = lock(creator, 'G');
        let id = locks_order(&world, creator, &reader, &lock, FIRST).await;
        orders.send(creator).await.unwrap();
        assert_eq!(progress(&drain(&world, &lock).await), (1, 0, false));
        let payment = Payment(1, &[(FIRST, AMOUNT)]);
        for (confirmations, expected) in [(Some(1), "closing"), (None, "cancellation")] {
            payment.seen(&world, confirmations, now()).await;
            assert_eq!(owed(&world, id).await.as_deref(), Some(expected));
        }
        orders.give(creator).await.unwrap();
        assert_eq!(reader.requests().await[0].status, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

/// Nobody can be told that such a request is over.
#[test]
fn a_drain_waits_for_requests_from_before_the_creator_moved() {
    run(async |world| {
        let mut reader = world.buyer("reader").await;
        let mut seller = world.seller("seller", 0).await;
        world.add_seller(&seller).await;
        let creator = seller.creator.clone();
        let lock = lock(&creator, 'G');
        // The first request went out, and the second one may have.
        for (bundle, sent) in [(FIRST, Some("1")), (SECOND, None)] {
            let id = locks_order(&world, &creator, &reader, &lock, bundle).await;
            sqlx::query(
                "UPDATE outbox SET status = 'handed_off', sdk_outbound_message_id = $2
                 WHERE invoice_id = $1",
            )
            .bind(id)
            .bind(sent)
            .execute(world.database.pool())
            .await
            .unwrap();
        }
        world.connect(&mut seller).await;
        reader.allow(&seller).await;

        assert_eq!(progress(&drain(&world, &lock).await), (2, 0, false));
        let payment = Payment(1, &[(FIRST, AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        assert_eq!(told(&world, &creator, FIRST).await, "accepted");
        assert_eq!(told(&world, &creator, SECOND).await, "proposed");
        assert_eq!(progress(&drain(&world, &lock).await), (1, 1, false));
        pass_deadlines(&world).await;
        payment.seen(&world, Some(2), now()).await;
        assert_eq!(told(&world, &creator, FIRST).await, "accepted");
        assert_eq!(told(&world, &creator, SECOND).await, "proposal_expired");
        assert_eq!(progress(&drain(&world, &lock).await), (0, 2, true));
        world.database.cleanup().await;
    });
}

/// Its reader may have it already, or get it any moment.
#[test]
fn a_drain_waits_for_a_request_that_is_on_its_way() {
    run(async |world| {
        let (mut seller, reader, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [lock_g, lock_0] = ['G', '0'].map(|last| lock(&creator, last));
        for (bundle, lock) in [(FIRST, &lock_g), (SECOND, &lock_0)] {
            let id = locks_order(&world, &creator, &reader, lock, bundle).await;
            let requests = world.setups.feeds.host().requests();
            let unsent = requests.unsent(&creator).await.unwrap()[0];
            assert!(requests.start(&creator, unsent).await.unwrap().is_some());
            assert_eq!(order(&world, id).await.0, "sending");
            assert_eq!(progress(&drain(&world, lock).await), (1, 0, false));
            assert_eq!(told(&world, &creator, bundle).await, "proposed");
            if bundle == FIRST {
                // Nothing went out. The server finds that out with this read, and doesn't try it again.
                world.setups.feeds.read(&creator).await.unwrap();
                assert_order(&world, id, "permanently_failed", None).await;
                assert!(requests.unsent(&creator).await.unwrap().is_empty());
                orders.send(&creator).await.unwrap();
                assert_order(&world, id, "permanently_failed", None).await;
            } else {
                // Without the app, nobody finds that out.
                seller.remove(seller.app()).await;
                assert!(world.setups.feeds.read(&creator).await.is_err());
                assert_eq!(order(&world, id).await.0, "sending");
            }
            assert_eq!(progress(&drain(&world, lock).await), (1, 0, false));
        }
        pass_deadlines(&world).await;
        watched(&world).await;
        for (bundle, lock) in [(FIRST, &lock_g), (SECOND, &lock_0)] {
            assert_eq!(told(&world, &creator, bundle).await, "proposal_expired");
            assert_eq!(progress(&drain(&world, lock).await), (0, 1, true));
        }
        world.database.cleanup().await;
    });
}

/// The server stopped after it had sent the request, and before it knew that.
#[test]
fn a_request_that_was_on_its_way_is_withdrawn_too() {
    run(async |world| {
        let (seller, mut reader, _) = market(&world).await;
        let creator = &seller.creator;
        let lock = lock(creator, 'G');
        let id = locks_order(&world, creator, &reader, &lock, FIRST).await;
        world.dispatch.lose_answer("POST", "/ops");
        restarted(&world).send(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        let host = world.host();
        let app = host.apps().load(world.apps().await[0].0).await.unwrap();
        let (mut paykit, _) = Box::pin(host.open(&app)).await.unwrap();
        paykit.send_apart(false);
        Box::pin(paykit.flush()).await.unwrap();
        assert_eq!(reader.requests().await[0].status, RequestStatus::Open);
        assert_eq!(order(&world, id).await.0, "sending");
        assert_eq!(progress(&drain(&world, &lock).await), (1, 0, false));

        let orders = restarted(&world);
        orders.read(creator).await;
        orders.give(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proposed")).await;
        assert_eq!(reader.requests().await[0].status, RequestStatus::Cancelled);
        assert_eq!(told(&world, creator, FIRST).await, "proposed");
        assert_eq!(progress(&drain(&world, &lock).await), (1, 0, false));
        world.database.cleanup().await;
    });
}

/// The creator removes the app, or takes the right to sell from it, after they gave up the lock.
#[test]
fn a_drain_ends_with_the_deadline_also_without_the_creators_app() {
    for removed in [true, false] {
        run(async move |world| {
            let (mut seller, reader, orders) = market(&world).await;
            let creator = seller.creator.clone();
            let lock = lock(&creator, 'G');
            locks_order(&world, &creator, &reader, &lock, FIRST).await;
            orders.send(&creator).await.unwrap();
            assert_eq!(progress(&drain(&world, &lock).await), (1, 0, false));
            if removed {
                seller.remove(seller.app()).await;
            } else {
                seller.take_right_to_sell().await;
            }
            // Without its rights, the app may not be able to tell the reader.
            let _ = orders.give(&creator).await;
            let read = world.setups.feeds.read(&creator).await;
            assert!(!removed || read.is_err());
            assert_eq!(told(&world, &creator, FIRST).await, "proposed");
            assert_eq!(progress(&drain(&world, &lock).await), (1, 0, false));
            pass_deadlines(&world).await;
            watched(&world).await;
            assert_eq!(told(&world, &creator, FIRST).await, "proposal_expired");
            assert_eq!(progress(&drain(&world, &lock).await), (0, 1, true));
            world.database.cleanup().await;
        });
    }
}

#[test]
fn a_drain_waits_for_the_requests_that_a_removed_app_has_sent() {
    run(async |world| {
        let (mut seller, reader, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let lock = lock(&creator, 'G');
        for bundle in [FIRST, SECOND] {
            locks_order(&world, &creator, &reader, &lock, bundle).await;
        }
        orders.send(&creator).await.unwrap();
        let unsent = locks_order(&world, &creator, &reader, &lock, THIRD).await;
        seller.remove(seller.app()).await;
        assert!(world.setups.feeds.read(&creator).await.is_err());

        assert_eq!(progress(&drain(&world, &lock).await), (2, 1, false));
        assert_order(&world, unsent, "permanently_failed", None).await;
        let states = [
            (FIRST, "proposed"),
            (SECOND, "proposed"),
            (THIRD, "canceled"),
        ];
        for (bundle, state) in states {
            assert_eq!(told(&world, &creator, bundle).await, state);
        }
        Payment(1, &[(FIRST, AMOUNT)])
            .seen(&world, Some(1), now())
            .await;
        assert_eq!(told(&world, &creator, FIRST).await, "accepted");
        assert_eq!(progress(&drain(&world, &lock).await), (1, 2, false));
        pass_deadlines(&world).await;
        watched(&world).await;
        assert_eq!(told(&world, &creator, SECOND).await, "proposal_expired");
        assert_eq!(progress(&drain(&world, &lock).await), (0, 3, true));
        world.database.cleanup().await;
    });
}

/// A lock can be drained before that and after it.
#[test]
fn locks_hears_which_requests_end_when_a_creator_changes_the_account() {
    run(async |world| {
        let (mut seller, mut reader, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [first, second] = ['G', '0'].map(|last| lock(&creator, last));
        for (lock, bundle) in [(&first, FIRST), (&first, SECOND), (&second, THIRD)] {
            locks_order(&world, &creator, &reader, lock, bundle).await;
        }
        orders.send(&creator).await.unwrap();
        reader.requests().await;
        Payment(1, &[(SECOND, AMOUNT)])
            .seen(&world, Some(1), now())
            .await;

        // The creator removes the app, gives up the second lock, and comes back.
        seller.remove(seller.app()).await;
        assert!(world.setups.feeds.read(&creator).await.is_err());
        assert_eq!(progress(&drain(&world, &second).await), (1, 0, false));
        seller.account = account(1);
        world.connect_again(&mut seller).await;
        let states = [
            (FIRST, "canceled"),
            (SECOND, "accepted"),
            (THIRD, "proposed"),
        ];
        for (bundle, state) in states {
            assert_eq!(told(&world, &creator, bundle).await, state);
        }
        // A new drain counts a paid invoice only the next time.
        for expected in [(1, 1, false), (0, 2, true)] {
            assert_eq!(progress(&drain(&world, &first).await), expected);
        }
        // A drain that already waits for an invoice does so until its deadline.
        assert_eq!(progress(&drain(&world, &second).await), (1, 0, false));
        pass_deadlines(&world).await;
        watched(&world).await;
        assert_eq!(progress(&drain(&world, &second).await), (0, 1, true));
        assert_eq!(told(&world, &creator, THIRD).await, "proposal_expired");
        world.database.cleanup().await;
    });
}

/// The confirmations can come after the deadline, and a payment in time is told from its first look
/// on.
#[test]
fn a_payment_that_came_in_time_opens_the_lock_once_it_has_its_confirmations() {
    for minimum in [0, 1, 2, 6] {
        run(async move |world| {
            let (seller, reader, orders) = market(&world).await;
            let creator = &seller.creator;
            let lock = lock(creator, 'G');
            for bundle in [FIRST, SECOND, THIRD, FOURTH] {
                locks_order_v2(&world, creator, &reader, &lock, bundle, minimum).await;
            }
            orders.send(creator).await.unwrap();
            let paid = Payment(2, &[(FIRST, AMOUNT)]);
            let dropped = Payment(3, &[(SECOND, AMOUNT)]);
            for payment in [&paid, &dropped] {
                payment.seen(&world, Some(0), now()).await;
            }
            let in_block = Payment(6, &[(FOURTH, AMOUNT)]);
            in_block.seen(&world, Some(1), now()).await;
            assert_eq!(progress(&drain(&world, &lock).await), (4, 0, false));
            // A drain waits for no more confirmations than Locks.
            let (waiting, targets) = match minimum {
                0 => ((0, 4, true), 3),
                1 => ((2, 2, false), 3),
                _ => ((3, 1, false), 4),
            };
            pass_deadlines(&world).await;
            assert_eq!(watched(&world).await, targets);
            // Neither too small nor too late a payment takes the place of the one in time.
            for (transaction, sats) in [(4, AMOUNT - 1), (5, AMOUNT)] {
                let another = Payment(transaction, &[(FIRST, sats)]);
                another.seen(&world, Some(6), now()).await;
            }
            assert_eq!(watched(&world).await, targets);
            for (bundle, expected) in [
                (FIRST, ("proposed", "undetected", false)),
                (SECOND, ("proposed", "undetected", false)),
                (FOURTH, ("accepted", "confirmed", minimum <= 1)),
            ] {
                assert_eq!(told_v2(&world, creator, bundle).await, expected);
            }
            assert_eq!(progress(&drain(&world, &lock).await), waiting);

            for confirmations in 1..u32::from(minimum) {
                for payment in [&paid, &in_block] {
                    payment.seen(&world, Some(confirmations), now()).await;
                }
                assert_eq!(watched(&world).await, targets);
                for bundle in [FIRST, FOURTH] {
                    let expected = ("accepted", "confirmed", false);
                    assert_eq!(told_v2(&world, creator, bundle).await, expected);
                }
                assert_eq!(progress(&drain(&world, &lock).await), waiting);
            }
            for payment in [&paid, &in_block] {
                let confirmations = u32::from(minimum.max(1));
                payment.seen(&world, Some(confirmations), now()).await;
            }
            dropped.seen(&world, None, now()).await;
            // The server may still learn of a payment for the other two.
            assert_eq!(watched(&world).await, 2);
            for (bundle, expected) in [
                (FIRST, ("accepted", "confirmed", true)),
                (SECOND, ("proposal_expired", "expired", minimum == 0)),
                (FOURTH, ("accepted", "confirmed", true)),
            ] {
                assert_eq!(told_v2(&world, creator, bundle).await, expected);
            }
            assert_eq!(progress(&drain(&world, &lock).await), (0, 4, true));
            world.database.cleanup().await;
        });
    }
}

/// A block can take the payment back, or show another one that came in time, for a week.
#[test]
fn a_payment_that_disappears_ends_the_purchase_at_the_deadline() {
    for minimum in [0, 1] {
        run(async move |world| {
            let (seller, reader, orders) = market(&world).await;
            let creator = &seller.creator;
            let lock = lock(creator, 'G');
            for bundle in [FIRST, SECOND] {
                locks_order_v2(&world, creator, &reader, &lock, bundle, minimum).await;
            }
            orders.send(creator).await.unwrap();
            let before = Payment(1, &[(FIRST, AMOUNT)]);
            let after = Payment(2, &[(SECOND, AMOUNT)]);
            for payment in [&before, &after] {
                payment.seen(&world, Some(0), now()).await;
            }
            before.seen(&world, None, now()).await;
            let open = ("proposed", "undetected", false);
            assert_eq!(told_v2(&world, creator, FIRST).await, open);
            pass_deadlines(&world).await;
            assert_eq!(watched(&world).await, 2);
            after.seen(&world, None, now()).await;
            assert_eq!(watched(&world).await, 2);
            for bundle in [FIRST, SECOND] {
                let over = ("proposal_expired", "expired", minimum == 0);
                assert_eq!(told_v2(&world, creator, bundle).await, over);
            }
            for _ in 0..3 {
                pass_deadlines(&world).await;
            }
            assert_eq!(watched(&world).await, 0);
            world.database.cleanup().await;
        });
    }
}

/// An earlier server let the deadline end this one, and its drain has counted it.
#[test]
fn an_invoice_that_has_expired_can_turn_out_paid() {
    run(async |world| {
        let (seller, reader, orders) = market(&world).await;
        let creator = &seller.creator;
        let lock = lock(creator, 'G');
        locks_order_v2(&world, creator, &reader, &lock, FIRST, 2).await;
        orders.send(creator).await.unwrap();
        let payment = Payment(1, &[(FIRST, AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        pass_deadlines(&world).await;
        assert_eq!(progress(&drain(&world, &lock).await), (1, 0, false));
        sqlx::query("UPDATE invoices SET payment_expired_at = NOW()")
            .execute(world.database.pool())
            .await
            .unwrap();
        for (confirmations, expected) in [
            (1, ("accepted", "expired", false)),
            (2, ("accepted", "confirmed", true)),
        ] {
            assert_eq!(watched(&world).await, 1);
            payment.seen(&world, Some(confirmations), now()).await;
            assert_eq!(told_v2(&world, creator, FIRST).await, expected);
            assert_eq!(progress(&drain(&world, &lock).await), (0, 1, true));
        }
        assert_eq!(watched(&world).await, 0);
        world.database.cleanup().await;
    });
}

/// Its confirmations came after the deadline, and an earlier server had nothing to tell Locks then.
#[test]
fn an_invoice_that_an_earlier_server_has_settled_can_turn_out_paid() {
    run(async |world| {
        let (seller, reader, orders) = market(&world).await;
        let creator = &seller.creator;
        let lock = lock(creator, 'G');
        locks_order_v2(&world, creator, &reader, &lock, FIRST, 6).await;
        orders.send(creator).await.unwrap();
        let payment = Payment(1, &[(FIRST, AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        pass_deadlines(&world).await;
        for statement in [
            "UPDATE bitcoin_observations SET confirmations = 6, block_time = NOW()",
            "UPDATE invoices
             SET first_amount_matched_observed_at = NOW(),
                 first_amount_matched_outpoint_lookup_hash = observation.outpoint_lookup_hash
             FROM bitcoin_observations observation",
        ] {
            sqlx::query(statement)
                .execute(world.database.pool())
                .await
                .unwrap();
        }
        for (watching, expected) in [
            (1, ("accepted", "expired", false)),
            (0, ("accepted", "confirmed", true)),
        ] {
            assert_eq!(told_v2(&world, creator, FIRST).await, expected);
            assert_eq!(watched(&world).await, watching);
            payment.seen(&world, Some(6), now()).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_drain_waits_for_the_payments_that_have_begun() {
    run(async |world| {
        let (seller, mut reader, orders) = market(&world).await;
        let creator = &seller.creator;
        let lock = lock(creator, 'G');
        let paid = locks_order(&world, creator, &reader, &lock, FIRST).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut reader, FIRST).await;
        world.setups.feeds.read(creator).await.unwrap();
        // This one is paid from another wallet, before its request goes out.
        let outside = locks_order(&world, creator, &reader, &lock, SECOND).await;
        Payment(1, &[(SECOND, AMOUNT)])
            .seen(&world, Some(0), now())
            .await;

        assert_eq!(progress(&drain(&world, &lock).await), (2, 0, false));
        assert_eq!(order(&world, paid).await.0, "delivered");
        assert_eq!(order(&world, outside).await.0, "queued");
        for (transaction, bundle) in [(1, SECOND), (2, FIRST)] {
            Payment(transaction, &[(bundle, AMOUNT)])
                .seen(&world, Some(1), now())
                .await;
            assert_eq!(told(&world, creator, bundle).await, "accepted");
        }
        assert_eq!(progress(&drain(&world, &lock).await), (0, 2, true));
        world.database.cleanup().await;
    });
}

/// Of one lock that the creator gives up before they change the account, and one after that.
#[test]
fn a_drain_waits_for_what_readers_pay_to_the_account_from_before() {
    run(async |world| {
        let (mut seller, reader, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let [before, after] = ['G', '0'].map(|last| lock(&creator, last));
        for (lock, bundle) in [
            (&before, FIRST),
            (&before, SECOND),
            (&after, THIRD),
            (&after, FOURTH),
        ] {
            locks_order_v2(&world, &creator, &reader, lock, bundle, 2).await;
        }
        orders.send(&creator).await.unwrap();
        let payment = Payment(1, &[(FIRST, AMOUNT), (THIRD, AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        assert_eq!(progress(&drain(&world, &before).await), (2, 0, false));

        seller.account = account(1);
        world.connect_again(&mut seller).await;
        // The reader of the second one can have paid before the creator gave up its lock.
        for (bundle, state) in [(SECOND, "proposed"), (FOURTH, "canceled")] {
            let unpaid = (state, "undetected", false);
            assert_eq!(told_v2(&world, &creator, bundle).await, unpaid);
        }
        for (confirmations, state, ended) in [
            (
                0,
                ("proposed", "undetected", false),
                [(2, 0, false), (1, 1, false)],
            ),
            (
                1,
                ("accepted", "confirmed", false),
                [(2, 0, false), (1, 1, false)],
            ),
            (
                2,
                ("accepted", "confirmed", true),
                [(1, 1, false), (0, 2, true)],
            ),
        ] {
            payment.seen(&world, Some(confirmations), now()).await;
            for (lock, bundle, ended) in [(&before, FIRST, ended[0]), (&after, THIRD, ended[1])] {
                assert_eq!(told_v2(&world, &creator, bundle).await, state);
                assert_eq!(progress(&drain(&world, lock).await), ended);
            }
        }
        pass_deadlines(&world).await;
        watched(&world).await;
        assert_eq!(progress(&drain(&world, &before).await), (0, 2, true));
        world.database.cleanup().await;
    });
}

/// The reader who has the request may still pay it, and the other one never gets theirs.
#[test]
fn a_drain_ends_if_payments_to_the_account_from_before_are_undone() {
    run(async |world| {
        let (mut seller, mut reader, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let lock = lock(&creator, 'G');
        locks_order_v2(&world, &creator, &reader, &lock, FIRST, 1).await;
        orders.send(&creator).await.unwrap();
        locks_order_v2(&world, &creator, &reader, &lock, SECOND, 1).await;
        let payment = Payment(1, &[(FIRST, AMOUNT), (SECOND, AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        assert_eq!(progress(&drain(&world, &lock).await), (2, 0, false));

        seller.account = account(1);
        world.connect_again(&mut seller).await;
        payment.seen(&world, None, now()).await;
        orders.send(&creator).await.unwrap();
        for (bundle, state) in [(FIRST, "proposed"), (SECOND, "canceled")] {
            let open = (state, "undetected", false);
            assert_eq!(told_v2(&world, &creator, bundle).await, open);
        }
        assert_eq!(reader.requests().await.len(), 1);
        assert_eq!(progress(&drain(&world, &lock).await), (2, 0, false));
        pass_deadlines(&world).await;
        assert_eq!(watched(&world).await, 2);
        for (bundle, state) in [(FIRST, "proposal_expired"), (SECOND, "canceled")] {
            let over = (state, "expired", false);
            assert_eq!(told_v2(&world, &creator, bundle).await, over);
        }
        assert_eq!(progress(&drain(&world, &lock).await), (0, 2, true));
        world.database.cleanup().await;
    });
}
