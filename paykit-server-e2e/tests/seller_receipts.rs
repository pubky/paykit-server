//! A buyer's proof becomes a receipt once their order is paid by the server's own records.
#![recursion_limit = "256"]

use std::{sync::Arc, time::Duration};

use homeservers::Homeservers;
use orders::{
    AMOUNT, BITCOIN, HOUR, Orders, Payment, assert_one_receipt, assert_order, hold_up_receipt,
    lock, locks_order, market, now, order, orders, owed, pass_pause, pass_payment_deadlines, pay,
    pay_with, proof, receipted, receipts, report_changed, restarted, shop_order, shop_status,
};
use paykit_lib_v02::bodies::PaymentProof;
use paykit_sdk_v02::NoticeKind;
use paykit_server::{
    domain::payment_request_lifecycle::PaymentRequestLifecycleState, seller_feeds::SellerFeeds,
};
use pubky_dispatch::limits::Limits;
use sellers::{read_all, run, soon};
use serde_json::json;
use tokio::task::JoinSet;

mod common;
#[path = "fixtures/homeservers.rs"]
mod homeservers;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;

/// A Dispatch keeps what an app has missed for 30 days.
const MONTH_MS: u64 = 31 * 24 * 60 * 60 * 1000;

#[test]
fn a_proof_gets_a_receipt_once_the_order_is_paid() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let feeds = &world.setups.feeds;

        // The proof comes first. The later looks at the chain don't read the feed.
        let id = shop_order(&world, creator, &buyer, "proof first", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "proof first").await;
        feeds.read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        let payment = Payment(1, &[("proof first", AMOUNT)]);
        orders.give(creator).await.unwrap();
        payment.seen(&world, Some(0), now()).await;
        orders.give(creator).await.unwrap();
        assert!(receipted(&mut buyer).await.is_empty());
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["proof first"]);

        // The server finds the proof and the block at the same look.
        shop_order(&world, creator, &buyer, "together", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "together").await;
        let payment = Payment(2, &[("together", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        feeds.read(creator).await.unwrap();
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["proof first", "together"]);

        // The payment is in a block before the proof, which comes before the server closes the
        // request.
        shop_order(&world, creator, &buyer, "block first", HOUR).await;
        orders.send(creator).await.unwrap();
        let payment = Payment(3, &[("block first", AMOUNT)]);
        payment.seen(&world, Some(3), now()).await;
        pay(&world, &mut buyer, "block first").await;
        feeds.read(creator).await.unwrap();
        orders.give(creator).await.unwrap();
        assert_eq!(
            receipted(&mut buyer).await,
            ["block first", "proof first", "together"]
        );
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_seen_in_time_gets_a_receipt_also_when_its_block_is_late() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        // An order has an hour to be paid, and its request takes a block up to 24 hours later.
        payment.seen(&world, Some(1), now() + 24 * HOUR).await;
        world.setups.feeds.read(creator).await.unwrap();
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_stays_paid_without_a_receipt_when_its_block_comes_more_than_a_day_late() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        payment.seen(&world, Some(1), now() + 26 * HOUR).await;
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
        orders.give(creator).await.unwrap();

        // Nobody asks about it again, also after further blocks.
        assert_eq!(owed(&world, id).await, None);
        payment.seen(&world, Some(6), now() + 27 * HOUR).await;
        assert_eq!(
            shop_status(&world, creator, id).await,
            ["proof_submitted", "confirmed"]
        );
        assert!(receipted(&mut buyer).await.is_empty());
        pass_payment_deadlines(&world).await;
        let requests = world.setups.feeds.host().requests();
        assert!(!requests.has_work(creator).await.unwrap());
        world.database.cleanup().await;
    });
}

/// The seller's Dispatch has dropped a part of its history that the server never read, so the app
/// can't tell for a while what it has missed.
#[test]
fn a_payment_gets_a_receipt_also_after_the_server_was_away_for_a_month() {
    run(async |world| {
        pay_with(&world, BITCOIN);
        let limits = Limits {
            checkpoint_behind: 1,
            ..Limits::default()
        };
        let mut seller = world.seller_on("seller", 0, limits).await;
        world.connect(&mut seller).await;
        let mut buyer = world.buyer("buyer").await;
        buyer.allow(&seller).await;
        let (creator, orders) = (seller.creator.clone(), orders(&world));

        let mut bitkit = world.sellers_bitkit(&mut seller).await;
        world.dispatch.advance_ms(MONTH_MS);
        let contact = world.dispatch.identity("contact").unwrap().public();
        bitkit.app_mut().invite(&contact).await.unwrap();
        world.setups.feeds.read(&creator).await.unwrap();

        shop_order(&world, &creator, &buyer, "order", HOUR).await;
        orders.send(&creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        world.setups.feeds.read(&creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        orders.give(&creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_receipt_comes_after_a_restart_when_nobody_reads_the_feed_any_more() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        world.setups.feeds.read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        pass_payment_deadlines(&world).await;

        let serve = async |orders: Orders, served: &mut JoinSet<()>| {
            let look = Duration::from_secs(1);
            let _ = tokio::time::timeout(look, orders.serve(served)).await;
        };
        // Nobody has to look after this seller yet.
        let mut served = JoinSet::new();
        serve(restarted(&world), &mut served).await;
        assert!(served.is_empty());
        payment.seen(&world, Some(1), now()).await;
        serve(restarted(&world), &mut served).await;
        assert_eq!(served.len(), 1);
        let given = async {
            while owed(&world, id).await.is_some() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), given)
            .await
            .unwrap();
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_gets_one_receipt() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        // A second payment to the same address changes nothing.
        for transaction in [1, 2] {
            let payment = Payment(transaction, &[("order", AMOUNT)]);
            payment.seen(&world, Some(1), now()).await;
        }
        world.setups.feeds.read(creator).await.unwrap();

        // The server stops after the receipt went out and before that is on the order.
        let stopped = world.host();
        let app = stopped.apps().load(world.apps().await[0].0).await.unwrap();
        let (mut paykit, _) = Box::pin(stopped.open(&app)).await.unwrap();
        let sale = paykit.payee_activity().await.unwrap()[0].record;
        let receipt = Box::pin(paykit.confirm_payment(&sale)).await.unwrap();
        let receipt = receipt.unwrap();
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
        let restarted = restarted(&world);
        restarted.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);

        // Reading everything again doesn't start it over.
        restarted.feeds().close_idle(Duration::ZERO);
        restarted.feeds().read(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None);
        assert_eq!(receipts(&mut buyer).await, [("order".to_owned(), receipt)]);
        world.database.cleanup().await;
    });
}

/// A server can lose the app to another one before it records what it has read.
#[test]
fn an_older_answer_does_not_replace_a_proof() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        let feeds = &world.setups.feeds;
        feeds.read(creator).await.unwrap();
        let sales = feeds.with(creator, |paykit| {
            Box::pin(async move { Ok(paykit.payee_activity().await?) })
        });
        let request = sales.await.unwrap()[0].request_hash.unwrap();
        for older in [
            PaymentRequestLifecycleState::Accepted,
            PaymentRequestLifecycleState::Canceled,
        ] {
            let requests = feeds.host().requests();
            requests
                .answered(creator, &[(request, older)], &[])
                .await
                .unwrap();
            assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        }

        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_transaction_counts_once_however_a_proof_spells_it() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let mut proof = proof("order");
        proof.insert("txid".to_owned(), json!("AB".repeat(32)));
        world.rail.set_next_proof(proof);
        buyer.pay().await;
        // The chain spells the same transaction in lower case.
        let payment = Payment(0xab, &[("order", AMOUNT)]);
        for confirmations in [0, 1, 2] {
            payment.seen(&world, Some(confirmations), now()).await;
            world.setups.feeds.read(creator).await.unwrap();
            orders.give(creator).await.unwrap();
        }
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        assert_eq!(owed(&world, id).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn a_receipt_that_did_not_get_through_goes_out_again() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        world.setups.feeds.read(creator).await.unwrap();

        world.dispatch.unreachable("POST", "/inbox");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert!(receipted(&mut buyer).await.is_empty());
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
        // Not at once again.
        orders.give(creator).await.unwrap();
        assert!(receipted(&mut buyer).await.is_empty());
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        assert_eq!(owed(&world, id).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_gets_one_receipt_when_the_seller_connects_again_while_it_is_on_its_way() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator.clone();
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        orders.feeds().read(creator).await.unwrap();

        hold_up_receipt(&world, &orders, creator, id).await;
        let connected = world.connect_again(&mut seller);
        soon("connecting", connected).await;
        assert_one_receipt(&world, &orders, creator, &mut buyer, id).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_receipt_that_is_tried_again_does_not_wait_for_what_others_are_sent() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let stranger = world.buyer("stranger").await;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        for number in 0..6 {
            shop_order(&world, creator, &stranger, &format!("other-{number}"), HOUR).await;
        }
        orders.send(creator).await.unwrap();
        world.setups.feeds.read(creator).await.unwrap();
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        // The oldest come first, so the receipt would be the last.
        world.dispatch.advance_ms(1_000);
        world.dispatch.unreachable("POST", "/inbox");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert!(receipted(&mut buyer).await.is_empty());

        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        assert_eq!(owed(&world, id).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn a_receipt_that_waits_does_not_hold_up_another_order_of_the_same_buyer() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut ids = Vec::new();
        for (transaction, reference) in [(1, "one"), (2, "two")] {
            ids.push(shop_order(&world, creator, &buyer, reference, HOUR).await);
            orders.send(creator).await.unwrap();
            pay(&world, &mut buyer, reference).await;
            let payment = Payment(transaction, &[(reference, AMOUNT)]);
            payment.seen(&world, Some(1), now()).await;
        }
        world.setups.feeds.read(creator).await.unwrap();

        // Only the first of the two receipts doesn't get through.
        world.dispatch.refuse("POST", "/inbox", 503, "unavailable");
        orders.give(creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_eq!(receipted(&mut buyer).await.len(), 1);
        let left = [owed(&world, ids[0]).await, owed(&world, ids[1]).await];
        assert_eq!(left.iter().flatten().count(), 1);
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["one", "two"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_receipt_waits_for_no_other_buyer() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let mut silent = world.buyer("silent").await;
        silent.allow(&seller).await;
        let homeservers = Homeservers::new(&world);
        let host = world.host_reading(Arc::clone(&homeservers) as _);
        let orders = Orders::new(Arc::new(SellerFeeds::new(host)));
        for (buyer, reference) in [(&mut silent, "silent"), (&mut buyer, "order")] {
            shop_order(&world, creator, buyer, reference, HOUR).await;
            orders.send(creator).await.unwrap();
            pay(&world, buyer, reference).await;
        }
        orders.feeds().read(creator).await.unwrap();
        let outputs = [("silent", AMOUNT), ("order", AMOUNT)];
        Payment(1, &outputs).seen(&world, Some(1), now()).await;

        // The app knows them for ten minutes without another look-up.
        world.dispatch.advance_ms(11 * 60 * 1_000);
        homeservers.silence(&silent);
        let receipt = async {
            homeservers.until(true).await;
            while receipted(&mut buyer).await.is_empty() {
                assert!(homeservers.keep_waiting());
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let mut served = JoinSet::new();
        tokio::select! {
            () = orders.serve(&mut served) => {}
            receipt = tokio::time::timeout(Duration::from_secs(30), receipt) => {
                receipt.expect("the receipt waits for another buyer");
            }
        }
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

#[test]
fn others_use_the_app_while_many_receipts_go_out() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let references: Vec<_> = (0..6).map(|number| format!("order-{number}")).collect();
        for reference in &references {
            shop_order(&world, creator, &buyer, reference, HOUR).await;
            orders.send(creator).await.unwrap();
            pay(&world, &mut buyer, reference).await;
        }
        world.setups.feeds.read(creator).await.unwrap();
        let outputs: Vec<_> = references.iter().map(|it| (it.as_str(), AMOUNT)).collect();
        Payment(1, &outputs).seen(&world, Some(1), now()).await;

        world.dispatch.hold_back_next("POST", "/inbox");
        let feeds = &world.setups.feeds;
        let (given, early) = tokio::join!(orders.give(creator), async {
            while world.dispatch.held_back_now() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // The first receipt isn't out yet.
            let other = feeds.with(creator, |_| Box::pin(async { Ok(()) }));
            let other = tokio::time::timeout(Duration::from_secs(30), other).await;
            let early = receipted(&mut buyer).await;
            world.dispatch.let_go();
            other.expect("the receipt holds the app").unwrap();
            early
        });
        given.unwrap();
        assert!(early.is_empty());
        assert_eq!(receipted(&mut buyer).await, references);
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_that_does_not_pay_the_order_gets_no_receipt() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        for reference in ["too little", "too late"] {
            shop_order(&world, creator, &buyer, reference, HOUR).await;
            orders.send(creator).await.unwrap();
            pay(&world, &mut buyer, reference).await;
        }
        world.setups.feeds.read(creator).await.unwrap();

        // Two payments aren't added up.
        for transaction in [1, 2] {
            let payment = Payment(transaction, &[("too little", AMOUNT - 1)]);
            payment.seen(&world, Some(1), now()).await;
        }
        orders.give(creator).await.unwrap();
        assert!(receipted(&mut buyer).await.is_empty());
        // One that is enough still counts.
        let payment = Payment(3, &[("too little", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["too little"]);

        let payment = Payment(4, &[("too late", AMOUNT)]);
        payment.seen(&world, Some(1), now() + 2 * HOUR).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["too little"]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_proof_that_does_not_fit_its_order_gets_no_receipt() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let other = shop_order(&world, creator, &buyer, "other", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "other").await;
        let mut misspelled = proof("misspelled");
        let script = misspelled["script"].as_str().unwrap().to_uppercase();
        misspelled.insert("script".to_owned(), json!(script));
        let mut by_transaction = proof("by transaction");
        by_transaction.insert("type".to_owned(), json!("bitcoin-onchain-txid"));

        let mut ids = Vec::new();
        for (transaction, reference, proof) in [
            (1, "unknown address", proof("no order")),
            (2, "another order's address", proof("other")),
            (3, "misspelled", misspelled),
            (4, "by transaction", by_transaction),
        ] {
            let id = shop_order(&world, creator, &buyer, reference, HOUR).await;
            orders.send(creator).await.unwrap();
            world.rail.set_next_proof(proof);
            buyer.pay().await;
            let payment = Payment(transaction, &[(reference, AMOUNT)]);
            payment.seen(&world, Some(1), now()).await;
            ids.push(id);
        }
        world.setups.feeds.read(creator).await.unwrap();
        orders.give(creator).await.unwrap();
        assert!(receipted(&mut buyer).await.is_empty());
        for id in ids {
            assert_order(&world, id, "delivered", Some("proof_submitted")).await;
            assert_eq!(owed(&world, id).await, None, "a request takes one proof");
        }

        // The other order's own proof still counts for it.
        let payment = Payment(5, &[("other", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        assert_eq!(owed(&world, other).await.as_deref(), Some("receipt"));
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["other"]);
        world.database.cleanup().await;
    });
}

/// Paykit gives a receipt only for a payment to the app that sent the request.
#[test]
fn a_proof_of_a_payment_to_another_app_gets_no_receipt() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let paid = (BITCOIN, proof("order"));
        let to_another = |proof: &mut PaymentProof| proof.payment_app_id = [9; 16];
        report_changed(&seller, &mut buyer, "order", paid, to_another).await;
        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        world.setups.feeds.read(creator).await.unwrap();
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
        orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, id).await, None, "it isn't tried again");
        assert!(receipted(&mut buyer).await.is_empty());
        world.database.cleanup().await;
    });
}

/// The seller's own Bitkit shows them that the buyer has paid twice.
#[test]
fn only_the_first_payment_that_a_buyer_reports_counts_for_an_order() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let mut bitkit = world.sellers_bitkit(&mut seller).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        orders.read(creator).await;
        let second = (BITCOIN, proof("another address"));
        report_changed(&seller, &mut buyer, "order", second, |_| ()).await;
        orders.read(creator).await;
        read_all(&mut bitkit).await;
        let told = bitkit.notices().await.unwrap();
        let told: Vec<_> = told.iter().map(|notice| notice.kind).collect();
        assert_eq!(told, [NoticeKind::DuplicatePaymentProof]);
        // The server has it in the log.
        let left = world.setups.feeds.with(creator, |paykit| {
            Box::pin(async move { Ok(paykit.notices().await?) })
        });
        assert!(left.await.unwrap().is_empty());

        let payment = Payment(1, &[("order", AMOUNT)]);
        payment.seen(&world, Some(1), now()).await;
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["order"]);
        assert_eq!(owed(&world, id).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn one_transaction_can_pay_two_orders() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let shop = shop_order(&world, creator, &buyer, "shop", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "shop").await;
        let locks = locks_order(&world, creator, &buyer, &lock(creator, 'G'), "locks-1").await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "locks-1").await;
        let both = Payment(1, &[("shop", AMOUNT), ("locks-1", AMOUNT)]);
        both.seen(&world, Some(1), now()).await;
        world.setups.feeds.read(creator).await.unwrap();
        orders.give(creator).await.unwrap();
        assert_eq!(receipted(&mut buyer).await, ["locks-1", "shop"]);
        for id in [shop, locks] {
            let (_, answer) = order(&world, id).await;
            assert_eq!(answer.as_deref(), Some("proof_submitted"));
        }
        world.database.cleanup().await;
    });
}
