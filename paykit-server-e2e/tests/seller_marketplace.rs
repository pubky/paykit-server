//! The Shop's way through the whole server on Paykit v0.2: signed requests over HTTP, the
//! sellers' and buyers' wallets, and the server's own workers.
#![recursion_limit = "256"]

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use alloy_primitives::Address;
use axum::http::StatusCode;
use common::marketplace_rig::{ACTIVATE, CANCEL, PREPARE, STATUS};
use homeservers::Homeservers;
use orders::{make_it, market, now, pay_request, pay_with, receipted, waiting};
use paykit_sdk_v02::{PaykitError, Refusal, RequestStatus};
use paykit_server::{
    application::create_invoice::derive_bip84_p2wpkh_address,
    config::{BitcoinNetwork, UsdtConfig},
    domain::{locks::CreatorPubky, receiving::USDT_ENDPOINT},
    persistence::identity_key,
    startup::initialize_database,
};
use pubky_dispatch::limits::Limits;
use pubky_dispatch_core::records::IDENTITY_PATH;
use running::{Running as Shop, SOON};
use sellers::{Buyer, SellerWallet, WAIT, World, run, stored_account};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use usdt::{Account, Arbitrum, account_of, report_transfer};
use uuid::Uuid;

mod common;
#[path = "fixtures/homeservers.rs"]
mod homeservers;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/running.rs"]
mod running;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/usdt.rs"]
mod usdt;

const SETUP_STATUS: &str = "/setup/status";
const PRICE: u64 = 50_000;

/// What an order costs, and for how many seconds it can be paid.
#[derive(Clone, Copy)]
struct Terms {
    amount: u64,
    asset: &'static str,
    accepted_assets: &'static [&'static str],
    window: u64,
}

const TERMS: Terms = Terms {
    amount: PRICE,
    asset: "BTC",
    accepted_assets: &["BTC"],
    window: 1_800,
};

impl Shop {
    async fn setup_status(&self, creator: &CreatorPubky) -> Value {
        let mut answers = Vec::new();
        for asset in [None, Some("BTC")] {
            let mut body = json!({"creator": creator.to_string()});
            if let Some(asset) = asset {
                body["asset"] = asset.into();
            }
            let (status, mut answer) = self.ask(SETUP_STATUS, body).await;
            assert_eq!(status, StatusCode::OK, "{answer}");
            answers.push(answer["status"].take());
        }
        answers.into()
    }

    async fn prepare(
        &self,
        seller: &SellerWallet,
        reader: &str,
        order: &str,
    ) -> (StatusCode, Value) {
        self.prepare_as(seller, reader, order, &format!("bind-{order}"), TERMS)
            .await
    }

    async fn prepare_as(
        &self,
        seller: &SellerWallet,
        reader: &str,
        order: &str,
        operation: &str,
        terms: Terms,
    ) -> (StatusCode, Value) {
        let body = json!({
            "creator": seller.creator.to_string(),
            "reader": reader,
            "reference": reference(order),
            "operation_id": operation,
            "amount": terms.amount.to_string(),
            "asset": terms.asset,
            "accepted_assets": terms.accepted_assets,
            "payment_window_seconds": terms.window,
            "description": "Two books",
        });
        self.ask(PREPARE, body).await
    }

    /// Prepares and activates an order, and returns its invoice.
    async fn order(&self, seller: &SellerWallet, buyer: &Buyer, order: &str) -> String {
        let activated = self.order_for(seller, buyer, order, TERMS).await;
        activated["invoice_id"].as_str().unwrap().to_owned()
    }

    /// Prepares and activates an order with these terms, and returns the answer.
    async fn order_for(
        &self,
        seller: &SellerWallet,
        buyer: &Buyer,
        order: &str,
        terms: Terms,
    ) -> Value {
        let (reader, operation) = (buyer.reader.to_string(), format!("bind-{order}"));
        let (status, prepared) = self
            .prepare_as(seller, &reader, order, &operation, terms)
            .await;
        assert_eq!(status, StatusCode::OK, "{prepared}");
        assert_eq!(prepared["state"], "prepared");
        assert_eq!(prepared["accepted_assets"], json!(terms.accepted_assets));
        let invoice = prepared["invoice_id"].as_str().unwrap();
        let (status, activated) = self.activate(seller, invoice, terms).await;
        assert_eq!(status, StatusCode::OK, "{activated}");
        assert_eq!(activated["state"], "active");
        activated
    }

    async fn activate(
        &self,
        seller: &SellerWallet,
        invoice: &str,
        terms: Terms,
    ) -> (StatusCode, Value) {
        let body = json!({
            "creator": seller.creator.to_string(),
            "invoice_id": invoice,
            "amount": terms.amount.to_string(),
            "asset": terms.asset,
        });
        self.ask(ACTIVATE, body).await
    }

    /// The answer to a request about an order.
    async fn about(&self, path: &str, seller: &SellerWallet, invoice: &str) -> (StatusCode, Value) {
        let creator = seller.creator.to_string();
        self.ask(path, json!({"creator": creator, "invoice_id": invoice}))
            .await
    }

    async fn status(&self, seller: &SellerWallet, invoice: &str) -> Value {
        let (status, answer) = self.about(STATUS, seller, invoice).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        answer
    }

    /// Asks for the status until it has these values.
    async fn wait_for(
        &self,
        seller: &SellerWallet,
        invoice: &str,
        expected: Value,
        time: Duration,
    ) {
        let expected = expected.as_object().unwrap();
        let there = async {
            loop {
                let status = self.status(seller, invoice).await;
                if expected
                    .iter()
                    .all(|(field, value)| status[field] == *value)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        if tokio::time::timeout(time, there).await.is_err() {
            let status = self.status(seller, invoice).await;
            panic!("{status}, not {expected:?}");
        }
    }
}

/// The Shop's own reference of an order.
fn reference(order: &str) -> String {
    let mut bytes = [0; 16];
    bytes[..order.len()].copy_from_slice(order.as_bytes());
    let reference = uuid::Builder::from_random_bytes(bytes).into_uuid();
    reference.to_string()
}

/// The address of the seller's nth order.
fn address(seller: &SellerWallet, index: i64) -> String {
    let account = stored_account(&seller.account);
    let network = BitcoinNetwork::Regtest;
    derive_bip84_p2wpkh_address(&account.xpub, account.account_index, &network, index).unwrap()
}

fn error(code: &str) -> Value {
    code.into()
}

#[test]
fn a_seller_sets_up_and_sells_an_order() {
    run(async |world| {
        pay_with(&world, "btc-regtest-p2wpkh");
        let mut seller = world.seller("seller", 0).await;
        let mut buyer = world.buyer("buyer").await;
        buyer.allow(&seller).await;
        let shop = Shop::start(&world).await;
        let new = json!(["setup_required", "setup_required"]);
        assert_eq!(shop.setup_status(&seller.creator).await, new);
        shop.set_up(&world, &mut seller).await;
        let ready = json!(["ready", "ready"]);
        assert_eq!(shop.setup_status(&seller.creator).await, ready);

        let invoice = shop.order(&seller, &buyer, "order-1").await;
        let sent = json!({"proposal_delivery_state": "delivered", "request_state": "proposed"});
        shop.wait_for(&seller, &invoice, sent, SOON).await;
        let request = buyer.open_request().await;
        let reference = &request.payment_reference;
        assert!(reference.len() == 32 && !invoice.replace('-', "").contains(reference));
        assert_ne!(*reference, self::reference("order-1"));

        // The payment is found and the receipt is sent after a restart.
        let chain = shop.stop().await;
        let address = pay_request(&world, &mut buyer).await;
        assert_eq!(address, self::address(&seller, 0));
        chain.pay(&address, PRICE);
        let shop = Shop::start_on(&world, chain).await;
        let paid = json!({"request_state": "proof_submitted", "paid_asset": "BTC"});
        shop.wait_for(&seller, &invoice, paid, SOON).await;
        let status = shop.status(&seller, &invoice).await;
        assert_eq!(status["bitcoin"]["amount_matched"], true);
        assert_eq!(status["bitcoin"]["paid_on_time"], true);
        let receipt = async {
            while receipted(&mut buyer).await.is_empty() {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        };
        tokio::time::timeout(SOON, receipt)
            .await
            .expect("a receipt");
        let (status, answer) = shop.about(CANCEL, &seller, &invoice).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(answer["error"]["code"], error("payment_detected"));
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_can_start_to_pay_until_a_minute_before_the_deadline() {
    let shortest = Terms {
        window: 300,
        ..TERMS
    };
    let in_dollars = Terms {
        amount: 500,
        asset: "USD",
        ..TERMS
    };
    for terms in [TERMS, shortest, in_dollars] {
        run(async move |world| {
            make_it(&world, now()).await;
            let (seller, mut buyer, _) = market(&world).await;
            let mut late = world.buyer("late").await;
            late.allow(&seller).await;
            let shop = Shop::start(&world).await;
            let missed = shop.order_for(&seller, &late, "order-1", terms).await;
            let order = shop.order_for(&seller, &buyer, "order-2", terms).await;
            let [missed, invoice] = [&missed, &order].map(|o| o["invoice_id"].as_str().unwrap());
            let sent = json!({"proposal_delivery_state": "delivered"});
            for invoice in [missed, invoice] {
                shop.wait_for(&seller, invoice, sent.clone(), SOON).await;
            }
            let request = late.open_request().await;

            let deadline = order["payment_deadline"].as_str().unwrap();
            let deadline = OffsetDateTime::parse(deadline, &Rfc3339).unwrap();
            make_it(&world, deadline - Duration::from_secs(75)).await;
            let address = pay_request(&world, &mut buyer).await;
            let price = order["payment_amounts"]["BTC"].as_str().unwrap();
            shop.chain.pay(&address, price.parse().unwrap());
            let paid = json!({"request_state": "proof_submitted", "paid_asset": "BTC"});
            shop.wait_for(&seller, invoice, paid, SOON).await;

            // The payment would arrive after the deadline, and the buyer would lose the money.
            world.dispatch.advance_ms(20_000);
            assert_eq!(late.requests().await[0].status, RequestStatus::Expired);
            let refused = late.try_pay(&request).await;
            assert!(
                matches!(refused, Err(PaykitError::Refused(Refusal::DeadlinePassed))),
                "{refused:?}"
            );
            shop.stop().await;
            world.database.cleanup().await;
        });
    }
}

#[test]
fn a_request_goes_out_right_after_the_activation() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        // The server has looked for open orders and found none. Its next look is ten seconds
        // after that.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let invoice = shop.order(&seller, &buyer, "order-1").await;
        let sent = json!({"proposal_delivery_state": "delivered"});
        shop.wait_for(&seller, &invoice, sent, Duration::from_secs(5))
            .await;
        shop.stop().await;
        world.database.cleanup().await;
    });
}

/// How long an order takes, from the Shop's first call until the buyer has the request.
async fn time_to_sell(shop: &Shop, seller: &SellerWallet, buyer: &Buyer, order: &str) -> Duration {
    let started = Instant::now();
    let invoice = shop.order(seller, buyer, order).await;
    let sent = json!({"proposal_delivery_state": "delivered"});
    shop.wait_for(seller, &invoice, sent, SOON).await;
    started.elapsed()
}

#[test]
fn buyers_who_cannot_be_reached_cost_the_others_no_time() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let mut other_seller = world.seller("other-seller", 1).await;
        world.connect(&mut other_seller).await;
        buyer.allow(&other_seller).await;
        let mut others = Vec::new();
        for name in ["silent", "nowhere", "another"] {
            let mut other = world.buyer(name).await;
            other.allow(&seller).await;
            others.push(other);
        }
        let [silent, nowhere, another] = &others[..] else {
            unreachable!()
        };
        let homeservers = Homeservers::new(&world);
        let host = world.host_reading(Arc::clone(&homeservers) as _);
        let shop = Shop::start_for(&world, Arc::default(), world.config(), host).await;
        let alone = time_to_sell(&shop, &seller, &buyer, "alone").await;
        let in_time = |time: Duration, when: &str| {
            println!("alone {alone:.1?}, {when} {time:.1?}");
            assert!(time < alone + Duration::from_secs(4), "{when}: {time:?}");
        };

        // They could still be reached when they ordered.
        let mut unreachable = Vec::new();
        for (buyer, order) in [(silent, "silent"), (nowhere, "nowhere")] {
            let reader = buyer.reader.to_string();
            let (status, prepared) = shop.prepare(&seller, &reader, order).await;
            assert_eq!(status, StatusCode::OK, "{prepared}");
            unreachable.push(prepared["invoice_id"].as_str().unwrap().to_owned());
        }
        homeservers.silence(silent);
        let nobody = identity_key(&nowhere.reader).unwrap();
        world.dispatch.files().remove(nobody, IDENTITY_PATH);
        for invoice in &unreachable {
            let (status, activated) = shop.activate(&seller, invoice, TERMS).await;
            assert_eq!(status, StatusCode::OK, "{activated}");
        }
        homeservers.until(true).await;
        let (same, other) = tokio::join!(
            time_to_sell(&shop, &seller, another, "while sent"),
            time_to_sell(&shop, &other_seller, &buyer, "elsewhere"),
        );
        in_time(same, "while the two are sent their requests");
        in_time(other, "at another seller");

        // Meanwhile nothing has failed, and the Shop gets its answers in time.
        let pending = shop.status(&seller, &unreachable[0]).await;
        assert_eq!(pending["proposal_delivery_state"], "pending", "{pending}");
        let reader = silent.reader.to_string();
        let (status, again) = shop.prepare(&seller, &reader, "silent").await;
        assert_eq!(status, StatusCode::OK, "{again}");
        assert_eq!(again["invoice_id"], json!(unreachable[0]));
        let started = Instant::now();
        let (status, answer) = shop.prepare(&seller, &reader, "silent-2").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(answer["error"]["code"], error("dependency_timeout"));
        assert!(started.elapsed() < Duration::from_secs(17));
        assert!(homeservers.keep_waiting());

        // Some time after the first try has failed, the server tries them again.
        homeservers.give_up();
        homeservers.until(false).await;
        homeservers.until(true).await;
        let time = time_to_sell(&shop, &seller, &buyer, "while tried").await;
        in_time(time, "while the two are tried again");
        assert!(homeservers.keep_waiting());

        for invoice in &unreachable {
            let (status, canceled) = shop.about(CANCEL, &seller, invoice).await;
            assert_eq!(status, StatusCode::OK, "{canceled}");
        }
        let time = time_to_sell(&shop, &seller, another, "while canceled").await;
        in_time(time, "while the two are canceled");
        assert!(homeservers.keep_waiting());
        homeservers.give_up();
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_server_that_stops_while_a_buyer_is_looked_up_sends_the_request_after_its_next_start() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let homeservers = Homeservers::new(&world);
        let host = world.host_reading(Arc::clone(&homeservers) as _);
        let shop = Shop::start_for(&world, Arc::default(), world.config(), host).await;
        let reader = buyer.reader.to_string();
        let (status, prepared) = shop.prepare(&seller, &reader, "order-1").await;
        assert_eq!(status, StatusCode::OK, "{prepared}");
        let invoice = prepared["invoice_id"].as_str().unwrap();
        homeservers.silence(&buyer);
        let (status, activated) = shop.activate(&seller, invoice, TERMS).await;
        assert_eq!(status, StatusCode::OK, "{activated}");
        homeservers.until(true).await;
        let started = Instant::now();
        shop.stop().await;
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(buyer.requests().await, []);

        let shop = Shop::start(&world).await;
        let sent = json!({"proposal_delivery_state": "delivered", "request_state": "proposed"});
        shop.wait_for(&seller, invoice, sent, SOON).await;
        assert_eq!(buyer.requests().await.len(), 1);
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_cancellation_goes_out_right_after_the_call() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        let invoice = shop.order(&seller, &buyer, "order-1").await;
        let sent = json!({"proposal_delivery_state": "delivered"});
        shop.wait_for(&seller, &invoice, sent, SOON).await;
        // The server has looked for something to do and found nothing.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (status, canceled) = shop.about(CANCEL, &seller, &invoice).await;
        assert_eq!(status, StatusCode::OK, "{canceled}");
        let invoice = invoice.parse().unwrap();
        let gone = async {
            while orders::owed(&world, invoice).await.is_some() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let gone = tokio::time::timeout(Duration::from_secs(5), gone).await;
        gone.expect("the buyer still can't see the cancellation");
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_second_order_with_the_same_reference_is_refused() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        let reader = buyer.reader.to_string();
        let first = shop.order(&seller, &buyer, "order-1").await;
        let activated = shop.activate(&seller, &first, TERMS).await;

        let (status, second) = shop
            .prepare_as(&seller, &reader, "order-1", "again", TERMS)
            .await;
        assert_eq!(status, StatusCode::OK, "{second}");
        let second = second["invoice_id"].as_str().unwrap().to_owned();
        for _ in 0..2 {
            let (status, answer) = shop.activate(&seller, &second, TERMS).await;
            assert_eq!(status, StatusCode::CONFLICT, "{answer}");
            assert_eq!(answer["error"]["code"], error("reference_in_use"));
            // The first one gets the same answer as before.
            assert_eq!(shop.activate(&seller, &first, TERMS).await, activated);
        }
        let sent = json!({"proposal_delivery_state": "delivered"});
        shop.wait_for(&seller, &first, sent, SOON).await;
        assert_eq!(buyer.requests().await.len(), 1);
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_waits_for_a_buyer_who_has_not_allowed_the_seller() {
    run(async |world| {
        let (seller, _, _) = market(&world).await;
        let mut stranger = world.buyer("stranger").await;
        let shop = Shop::start(&world).await;
        let invoice = shop.order(&seller, &stranger, "order-1").await;
        let waits = json!({"proposal_delivery_state": "waiting_for_buyer"});
        shop.wait_for(&seller, &invoice, waits, SOON).await;
        let (status, canceled) = shop.about(CANCEL, &seller, &invoice).await;
        assert_eq!(status, StatusCode::OK, "{canceled}");
        assert_eq!(canceled["invoice_id"], invoice);
        assert!(canceled["canceled_at"].is_string());
        assert_eq!(stranger.requests().await, []);
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_without_a_wallet_cannot_order() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let nobody = world.dispatch.identity("nobody").unwrap();
        let nobody = format!("pubky{}", nobody.key().id());
        let shop = Shop::start(&world).await;
        let (status, answer) = shop.prepare(&seller, &nobody, "order-1").await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(answer["error"]["code"], error("buyer_wallet_required"));

        // A file that can't be read doesn't say that there is no wallet.
        let key = world.dispatch.identity("buyer").unwrap().public();
        let buyer = buyer.reader.to_string();
        let files = world.dispatch.files();
        let file = files.file(key, IDENTITY_PATH).unwrap();
        files.put(key, IDENTITY_PATH, b"{}".to_vec());
        let (status, answer) = shop.prepare(&seller, &buyer, "order-2").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(answer["error"]["code"], error("dependency_unavailable"));
        files.put(key, IDENTITY_PATH, file);
        let (status, answer) = shop.prepare(&seller, &buyer, "order-2").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        // Neither refusal has used up an address.
        assert_eq!(world.next_address().await, 1);
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_is_no_wallet_for_their_own_purchases() {
    run(async |world| {
        let (seller, _, _) = market(&world).await;
        let mut other = world.seller("other", 1).await;
        world.connect(&mut other).await;
        let shop = Shop::start(&world).await;
        // The only app of this buyer is the one that sells for them.
        let buyer = other.creator.to_string();
        let (status, answer) = shop.prepare(&seller, &buyer, "order-1").await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(answer["error"]["code"], error("buyer_wallet_required"));
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_whose_app_cannot_send_gets_no_new_orders_until_it_can() {
    run(async |world| {
        let (mut seller, buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        let reader = buyer.reader.to_string();
        world.lose_account(&seller, true).await;
        let (status, answer) = shop.prepare(&seller, &reader, "order-1").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(
            answer["error"]["code"],
            error("creator_session_unavailable")
        );
        world.lose_account(&seller, false).await;

        take_rights(&world, &mut seller).await;
        let (status, answer) = shop.prepare(&seller, &reader, "order-1").await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(answer["error"]["code"], error("creator_session_invalid"));

        // The app goes on once the seller gives it back what it asked for.
        shop.set_up(&world, &mut seller).await;
        let (status, answer) = shop.prepare(&seller, &reader, "order-1").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(world.next_address().await, 1);
        shop.stop().await;
        world.database.cleanup().await;
    });
}

/// A Dispatch keeps a limited number of payments for each account.
#[test]
fn a_seller_whose_dispatch_is_full_gets_no_new_orders() {
    run(async |world| {
        pay_with(&world, "btc-regtest-p2wpkh");
        let limits = Limits {
            max_record_keys: 1,
            ..Limits::default()
        };
        let mut full = world.seller_on("full", 0, limits).await;
        let mut other = world.seller("other", 1).await;
        let mut buyer = world.buyer("buyer").await;
        for seller in [&mut full, &mut other] {
            world.connect(seller).await;
            buyer.allow(seller).await;
        }
        let shop = Shop::start(&world).await;
        let sent = json!({"proposal_delivery_state": "delivered", "request_state": "proposed"});
        let first = shop.order(&full, &buyer, "order-1").await;
        shop.wait_for(&full, &first, sent.clone(), SOON).await;
        assert_eq!(
            shop.setup_status(&full.creator).await,
            json!(["ready", "ready"])
        );

        // The next order finds no room and waits for it.
        let second = shop.order(&full, &buyer, "order-2").await;
        let found = async {
            let no_room = json!(["unavailable", "unavailable"]);
            while shop.setup_status(&full.creator).await != no_room {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        let found = tokio::time::timeout(SOON, found).await;
        found.expect("the seller still gets new orders");
        let status = shop.status(&full, &second).await;
        assert_eq!(status["proposal_delivery_state"], "pending", "{status}");
        assert_eq!(buyer.requests().await.len(), 1);
        let reader = buyer.reader.to_string();
        let (status, answer) = shop.prepare(&full, &reader, "order-3").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(
            answer["error"]["code"],
            error("creator_session_unavailable")
        );
        let (_, metrics) = shop.get("/metrics").await;
        assert!(metrics.contains("paykit_sellers_without_room 1"));

        // The other sellers sell as before.
        let order = shop.order(&other, &buyer, "order-4").await;
        shop.wait_for(&other, &order, sent, SOON).await;
        shop.stop().await;
        world.database.cleanup().await;
    });
}

/// The seller takes a right from the app that it needs. Returns the rights that it had.
async fn take_rights(world: &World, seller: &mut SellerWallet) -> Vec<String> {
    let app = seller.app();
    let rights = seller.rights(app);
    let label = world.stored(&seller.creator).await.unwrap().label.unwrap();
    let less = vec![format!("paykit_request:{label}")];
    assert_ne!(rights, less);
    seller.set_rights(app, less).await;
    rights
}

/// Nobody tells the server when a seller gives the app its rights back in their wallet. They have no
/// open order, so the server doesn't follow their feed, and a shop that sees the status asks for no
/// new one.
#[test]
fn a_seller_who_gives_the_app_its_rights_back_is_ready_again() {
    run(async |world| {
        let (mut seller, buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        let reader = buyer.reader.to_string();
        let rights = take_rights(&world, &mut seller).await;
        let refused = shop.prepare(&seller, &reader, "order-1").await;
        assert_ne!(refused.0, StatusCode::OK, "{}", refused.1);
        let gone = json!(["reconnect_required", "setup_required"]);
        assert_eq!(shop.setup_status(&seller.creator).await, gone);

        seller.set_rights(seller.app(), rights).await;
        let ready = async {
            while shop.setup_status(&seller.creator).await != json!(["ready", "ready"]) {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        };
        let ready = tokio::time::timeout(Duration::from_secs(90), ready).await;
        ready.expect("the seller has to connect again");
        // The app has asked for its keys.
        seller.answer_apps().await;
        let (status, answer) = shop.prepare(&seller, &reader, "order-1").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        shop.stop().await;
        world.database.cleanup().await;
    });
}

/// This version can't read that state, however often it tries.
#[test]
fn a_new_order_does_not_load_an_unreadable_state_again() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        world.write_other_version(world.apps().await[0].0).await;
        let shop = Shop::start(&world).await;
        let found = async {
            let gone = json!(["reconnect_required", "setup_required"]);
            while shop.setup_status(&seller.creator).await != gone {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        let found = tokio::time::timeout(SOON, found).await;
        found.expect("the server hasn't tried the app");
        let mut openings = Vec::new();
        for _ in 0..2 {
            let reader = buyer.reader.to_string();
            let (status, answer) = shop.prepare(&seller, &reader, "order-1").await;
            assert_eq!(status, StatusCode::CONFLICT, "{answer}");
            assert_eq!(answer["error"]["code"], error("creator_session_invalid"));
            let opening: Uuid = sqlx::query_scalar("SELECT writer FROM seller_apps")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
            openings.push(opening);
        }
        assert_eq!(openings[0], openings[1]);
        shop.stop().await;
        world.database.cleanup().await;
    });
}

/// It doesn't wait for the server's next look at that seller.
#[test]
fn a_new_order_finds_out_that_the_app_has_its_rights_back() {
    run(async |world| {
        let (mut seller, buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        let reader = buyer.reader.to_string();
        let prepare = async |seller: &SellerWallet, order| {
            let (status, answer) = shop.prepare(seller, &reader, order).await;
            (status, answer["error"]["code"].clone())
        };
        let app = seller.app();
        let asked = seller.rights(app);
        let sells = |right: &String| right.starts_with("paykit_request:");
        // Paykit refuses the right to sell without the others, but takes those without it.
        let (to_sell, others) = asked.iter().cloned().partition(sells);
        for (order, less) in [("order-1", to_sell), ("order-2", others)] {
            seller.set_rights(app, less).await;
            for _ in 0..2 {
                let refused = (StatusCode::CONFLICT, error("creator_session_invalid"));
                assert_eq!(prepare(&seller, order).await, refused);
            }

            seller.set_rights(app, asked.clone()).await;
            // The app takes its new certificate with this read and asks for the keys, and has read to
            // the end with the next.
            prepare(&seller, order).await;
            seller.answer_apps().await;
            assert_eq!(prepare(&seller, order).await, (StatusCode::OK, Value::Null));
        }
        shop.stop().await;
        world.database.cleanup().await;
    });
}

/// The seller takes the right to sell from the app after the order was prepared.
#[test]
fn an_order_waits_until_the_app_has_its_right_to_sell_back() {
    run(async |world| {
        let (mut seller, buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        let reader = buyer.reader.to_string();
        let (status, prepared) = shop.prepare(&seller, &reader, "order-1").await;
        assert_eq!(status, StatusCode::OK, "{prepared}");
        let app = seller.app();
        let asked = seller.rights(app);
        let mut others = asked.clone();
        others.retain(|right| !right.starts_with("paykit_request:"));
        seller.set_rights(app, others).await;
        let invoice = prepared["invoice_id"].as_str().unwrap();
        let (status, answer) = shop.activate(&seller, invoice, TERMS).await;
        assert_eq!(status, StatusCode::OK, "{answer}");

        let lost = async {
            let gone = json!(["reconnect_required", "setup_required"]);
            while shop.setup_status(&seller.creator).await != gone {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        };
        let lost = tokio::time::timeout(SOON, lost).await;
        lost.expect("the shop hears that the seller has to connect again");
        let status = shop.status(&seller, invoice).await;
        assert_eq!(status["proposal_delivery_state"], "pending", "{status}");

        // The next try comes up to a minute later.
        seller.set_rights(app, asked).await;
        world.dispatch.advance_ms(60_000);
        let sent = json!({"proposal_delivery_state": "delivered"});
        let next_try = Duration::from_secs(90);
        shop.wait_for(&seller, invoice, sent, next_try).await;
        assert_eq!(
            shop.setup_status(&seller.creator).await,
            json!(["ready", "ready"])
        );
        shop.stop().await;
        world.database.cleanup().await;
    });
}

/// The right to sell without a label covers every label.
#[test]
fn a_seller_who_gives_the_app_more_rights_goes_on_selling() {
    run(async |world| {
        pay_with(&world, "btc-regtest-p2wpkh");
        let (mut seller, mut buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        let label = world.stored(&seller.creator).await.unwrap().label;
        let app = seller.app();
        let asked = seller.rights(app);
        let more = [asked.clone(), vec!["paykit_manage_contacts".to_owned()]].concat();
        let any_label = asked.into_iter().map(|right| {
            let sells = right.starts_with("paykit_request:");
            if sells {
                "paykit_request".to_owned()
            } else {
                right
            }
        });
        for (index, rights) in (0..).zip([more, any_label.collect()]) {
            seller.set_rights(app, rights).await;
            world.dispatch.advance_ms(60_000);
            let order = format!("order-{index}");
            // The app takes its new certificate with this read, and has read to the end with the
            // next.
            let reader = buyer.reader.to_string();
            shop.prepare(&seller, &reader, &order).await;
            let invoice = shop.order(&seller, &buyer, &order).await;
            let sent = json!({"proposal_delivery_state": "delivered"});
            shop.wait_for(&seller, &invoice, sent, SOON).await;
            let request = buyer.open_request().await;
            assert_eq!(request.label, label);
            let paid_to = pay_request(&world, &mut buyer).await;
            assert_eq!(paid_to, address(&seller, index));
            shop.chain.pay(&paid_to, PRICE);
            let paid = json!({"request_state": "proof_submitted", "payment_state": "confirmed"});
            shop.wait_for(&seller, &invoice, paid, SOON).await;
            let receipt = async {
                while receipted(&mut buyer).await.len() < index as usize + 1 {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            };
            let receipt = tokio::time::timeout(SOON, receipt).await;
            receipt.expect("the buyer gets a receipt");
        }
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_who_removed_the_app_gets_no_new_orders_until_they_reconnect() {
    run(async |world| {
        let (mut seller, buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        let invoice = shop.order(&seller, &buyer, "order-1").await;
        let sent = json!({"proposal_delivery_state": "delivered"});
        shop.wait_for(&seller, &invoice, sent, SOON).await;

        let app = seller.app();
        seller.remove(app).await;
        let reader = buyer.reader.to_string();
        let (status, answer) = shop.prepare(&seller, &reader, "order-2").await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(answer["error"]["code"], error("creator_session_invalid"));
        let gone = json!(["reconnect_required", "setup_required"]);
        assert_eq!(shop.setup_status(&seller.creator).await, gone);

        // The payment of the earlier order still counts, and other sellers aren't affected.
        shop.chain.pay(&address(&seller, 0), PRICE);
        let paid = json!({"paid_asset": "BTC"});
        shop.wait_for(&seller, &invoice, paid, SOON).await;
        let (status, health) = shop.get("/health/ready").await;
        assert_eq!(status, StatusCode::OK, "{health}");

        shop.set_up(&world, &mut seller).await;
        let ready = json!(["ready", "ready"]);
        assert_eq!(shop.setup_status(&seller.creator).await, ready);
        let (status, answer) = shop.prepare(&seller, &reader, "order-2").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        shop.stop().await;
        world.database.cleanup().await;
    });
}

/// Bitkit offers a new account to a shop that it doesn't know any more.
#[test]
fn a_seller_who_removed_the_app_can_come_back_with_another_account() {
    run(async |world| {
        pay_with(&world, "btc-regtest-p2wpkh");
        let (mut seller, mut buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        let sent = json!({"proposal_delivery_state": "delivered"});
        let open = shop.order(&seller, &buyer, "order-1").await;
        shop.wait_for(&seller, &open, sent.clone(), SOON).await;
        let paid = shop.order(&seller, &buyer, "order-2").await;
        shop.wait_for(&seller, &paid, sent.clone(), SOON).await;
        seller.remove(seller.app()).await;
        // The payment to the earlier account counts, also if it comes after that.
        shop.chain.pay(&address(&seller, 1), PRICE);
        let confirmed = json!({"payment_state": "confirmed", "paid_asset": "BTC"});
        shop.wait_for(&seller, &paid, confirmed.clone(), SOON).await;

        seller.account = sellers::account(1);
        shop.set_up(&world, &mut seller).await;
        let ready = json!(["ready", "ready"]);
        assert_eq!(shop.setup_status(&seller.creator).await, ready);
        let status = shop.status(&seller, &open).await;
        assert_eq!(status["request_state"], "canceled");
        shop.wait_for(&seller, &paid, confirmed, SOON).await;

        let next = shop.order(&seller, &buyer, "order-3").await;
        shop.wait_for(&seller, &next, sent, SOON).await;
        let ended = async {
            loop {
                let requests = buyer.requests().await;
                let status = requests.iter().map(|request| &request.status);
                if status
                    .filter(|status| **status == RequestStatus::Open)
                    .count()
                    == 1
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        };
        let ended = tokio::time::timeout(SOON, ended).await;
        ended.expect("the buyer can still pay an earlier request");
        assert_eq!(pay_request(&world, &mut buyer).await, address(&seller, 0));
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn the_shop_sees_a_payment_while_the_request_is_still_on_its_way() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let shop = Shop::start(&world).await;
        // The app is open and up to date, so that the held message is the request.
        let (status, _) = shop
            .prepare(&seller, &buyer.reader.to_string(), "order-0")
            .await;
        assert_eq!(status, StatusCode::OK);
        world.dispatch.hold_back_next("POST", "/inbox");
        let invoice = shop.order(&seller, &buyer, "order-1").await;
        while world.dispatch.held_back_now() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        shop.chain.pay(&address(&seller, 1), PRICE);
        let paid = json!({"proposal_delivery_state": "pending", "request_state": "accepted",
            "paid_asset": "BTC"});
        shop.wait_for(&seller, &invoice, paid, SOON).await;
        let status = shop.status(&seller, &invoice).await;
        assert_eq!(status["bitcoin"]["amount_matched"], true);
        world.dispatch.let_go();
        let arrived = json!({"proposal_delivery_state": "delivered", "request_state": "accepted",
            "paid_asset": "BTC"});
        shop.wait_for(&seller, &invoice, arrived, SOON).await;
        shop.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_sells_orders_in_usdt() {
    const ADDRESS: &str = "0x6813Eb9362372EEF6200f3b1dbC3f819671cBA69";
    let in_usdt = Terms {
        amount: 5_000_000,
        asset: "USDT",
        accepted_assets: &["USDT"],
        ..TERMS
    };
    let in_both = Terms {
        accepted_assets: &["BTC", "USDT"],
        ..in_usdt
    };
    run(async move |world| {
        pay_with(&world, USDT_ENDPOINT);
        let mut seller = world.seller("seller", 0).await;
        let bitkit = world.sellers_bitkit(&mut seller).await;
        let arbitrum = Arbitrum::start().await;
        let mut config = world.config();
        config.usdt = Some(UsdtConfig {
            rpc_url: arbitrum.url.clone(),
            new_invoices: true,
        });
        let shop = Shop::start_with(&world, Arc::default(), config).await;
        let takes_usdt = json!({
            "creator": seller.creator.to_string(), "accepted_asset": "USDT"
        });
        let (_, answer) = shop.ask(SETUP_STATUS, takes_usdt.clone()).await;
        assert_eq!(answer["status"], "setup_required");
        let (link, flow) = shop.open_setup(&seller.creator).await;
        let shared = ADDRESS.parse::<Address>().unwrap().into_array();
        world
            .answer_in(&bitkit, &mut seller, &link, Some(&shared))
            .await;
        shop.finish_setup(&flow).await;
        let (_, answer) = shop.ask(SETUP_STATUS, takes_usdt).await;
        assert_eq!(answer["status"], "ready");
        let mut buyer = world.buyer("buyer").await;
        buyer.allow(&seller).await;

        let free = Terms {
            amount: 0,
            ..in_usdt
        };
        let reader = buyer.reader.to_string();
        let (status, answer) = shop
            .prepare_as(&seller, &reader, "order-0", "bind-0", free)
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");

        // The seller cancels the first order.
        let sent = json!({"proposal_delivery_state": "delivered", "request_state": "proposed"});
        let canceled = shop.order_for(&seller, &buyer, "order-1", in_both).await;
        let canceled = canceled["invoice_id"].as_str().unwrap();
        shop.wait_for(&seller, canceled, sent.clone(), SOON).await;
        let (status, answer) = shop.about(CANCEL, &seller, canceled).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        let ended = json!({"request_state": "canceled"});
        shop.wait_for(&seller, canceled, ended, SOON).await;
        while buyer.requests().await[0].status == RequestStatus::Open {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        // The buyer pays the second one.
        let order = shop.order_for(&seller, &buyer, "order-2", in_usdt).await;
        let invoice = order["invoice_id"].as_str().unwrap();
        shop.wait_for(&seller, invoice, sent, SOON).await;
        let request = buyer.open_request().await;
        assert_eq!(request.amount.asset.as_str(), "usdt");
        let address = account_of(&request);
        assert_eq!(address.to_string(), ADDRESS);
        let account = Account::new(1);
        let transfer = arbitrum.transfer(&account, address, in_usdt.amount, now());
        let reference = request.payment_reference;
        report_transfer(&world, &mut buyer, &seller, &reference, &account, transfer).await;
        let paid = json!({"request_state": "proof_submitted", "payment_state": "confirmed",
            "paid_asset": "USDT"});
        shop.wait_for(&seller, invoice, paid, SOON).await;
        while receipted(&mut buyer).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert_eq!(receipted(&mut buyer).await, [reference]);
        let (status, answer) = shop.about(CANCEL, &seller, invoice).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(answer["error"]["code"], error("payment_detected"));

        // An order that is being prepared while the seller changes the address doesn't name the
        // one before.
        let mut change = world.database.pool().begin().await.unwrap();
        sqlx::query(
            "UPDATE creators SET bitcoin_account_generation = bitcoin_account_generation + 1",
        )
        .execute(&mut *change)
        .await
        .unwrap();
        let ((status, answer), ()) = tokio::join!(
            shop.prepare_as(&seller, &reader, "order-3", "bind-3", in_usdt),
            async {
                waiting(&world, 1).await;
                change.commit().await.unwrap();
            }
        );
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        shop.stop().await;
        world.database.cleanup().await;
    });
}

/// How the operator lets USDT orders run out, for example before maintenance.
#[test]
fn an_open_order_is_still_paid_in_usdt_when_new_ones_no_longer_offer_it() {
    let in_usdt = Terms {
        amount: 5_000_000,
        asset: "USDT",
        accepted_assets: &["USDT"],
        ..TERMS
    };
    let in_both = Terms {
        accepted_assets: &["BTC", "USDT"],
        ..in_usdt
    };
    run(async move |mut world| {
        pay_with(&world, USDT_ENDPOINT);
        world.setups.usdt = true;
        let mut seller = world.seller("seller", 0).await;
        let bitkit = world.sellers_bitkit(&mut seller).await;
        let mut setup = world.begin(None).await;
        world
            .answer_in(&bitkit, &mut seller, setup.url(), Some(&[0x22; 20]))
            .await;
        world.setups.complete(&mut setup, WAIT).await.unwrap();
        let mut buyer = world.buyer("buyer").await;
        buyer.allow(&seller).await;
        let reader = buyer.reader.to_string();
        let arbitrum = Arbitrum::start().await;
        let config = |new_invoices| {
            let mut config = world.config();
            config.usdt = Some(UsdtConfig {
                rpc_url: arbitrum.url.clone(),
                new_invoices,
            });
            config
        };
        let shop = Shop::start_with(&world, Arc::default(), config(true)).await;
        let open = shop.order_for(&seller, &buyer, "order-1", in_usdt).await;
        let open = open["invoice_id"].as_str().unwrap();
        let chain = shop.stop().await;

        let shop = Shop::start_with(&world, chain, config(false)).await;
        let (status, answer) = shop
            .prepare_as(&seller, &reader, "order-2", "bind-2", in_usdt)
            .await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(answer["error"]["code"], error("asset_unsupported"));
        let (status, answer) = shop
            .prepare_as(&seller, &reader, "order-3", "bind-3", in_both)
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["accepted_assets"], json!(["BTC"]));
        let (status, answer) = shop
            .prepare_as(&seller, &reader, "order-1", "bind-order-1", in_usdt)
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["invoice_id"], *open);
        let takes_usdt = json!({
            "creator": seller.creator.to_string(), "accepted_asset": "USDT"
        });
        let (_, answer) = shop.ask(SETUP_STATUS, takes_usdt).await;
        assert_eq!(answer["status"], "ready");

        let sent = json!({"proposal_delivery_state": "delivered"});
        shop.wait_for(&seller, open, sent, SOON).await;
        let request = buyer.open_request().await;
        let (account, address) = (Account::new(1), account_of(&request));
        let transfer = arbitrum.transfer(&account, address, in_usdt.amount, now());
        let reference = request.payment_reference;
        report_transfer(&world, &mut buyer, &seller, &reference, &account, transfer).await;
        let paid = json!({"payment_state": "confirmed", "paid_asset": "USDT"});
        shop.wait_for(&seller, open, paid, SOON).await;
        shop.stop().await;
        world.database.cleanup().await;
    });
}

/// Orders, a copy of the database, more orders, a payment, and the copy is put back.
#[test]
fn a_server_goes_on_with_an_earlier_copy_of_its_database() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let mut other = world.buyer("other").await;
        other.allow(&seller).await;
        let shop = Shop::start(&world).await;
        let sent = json!({"proposal_delivery_state": "delivered", "request_state": "proposed"});
        let kept = shop.order(&seller, &buyer, "order-1").await;
        shop.wait_for(&seller, &kept, sent.clone(), SOON).await;
        let reader = other.reader.to_string();
        let (_, prepared) = shop.prepare(&seller, &reader, "order-2").await;
        let prepared = prepared["invoice_id"].as_str().unwrap();
        let chain = shop.stop().await;
        world.back_up().await;

        let shop = Shop::start_on(&world, chain).await;
        shop.activate(&seller, prepared, TERMS).await;
        let lost = shop.order(&seller, &other, "order-3").await;
        for invoice in [prepared, &lost] {
            shop.wait_for(&seller, invoice, sent.clone(), SOON).await;
        }
        let chain = shop.stop().await;
        let address = pay_request(&world, &mut buyer).await;
        chain.pay(&address, PRICE);
        // An order that nothing else tells of was paid too.
        chain.pay(&self::address(&seller, 3 + 19), PRICE);

        world.put_back().await;
        let mut config = world.config();
        let restored_at = now().format(&Rfc3339).unwrap();
        config.set_database_restored_at(&restored_at).unwrap();
        for _ in 0..2 {
            initialize_database(&config).await.unwrap();
        }
        let shop = Shop::start_on(&world, chain).await;
        let paid = json!({"request_state": "proof_submitted", "paid_asset": "BTC"});
        shop.wait_for(&seller, &kept, paid, SOON).await;
        assert_eq!(shop.status(&seller, prepared).await["state"], "voided");
        let (status, _) = shop.activate(&seller, prepared, TERMS).await;
        assert_eq!(status, StatusCode::CONFLICT);
        let (status, _) = shop.about(STATUS, &seller, &lost).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(other.requests().await.len(), 2);

        let new = shop.order(&seller, &buyer, "order-4").await;
        shop.wait_for(&seller, &new, sent, SOON).await;
        let address = pay_request(&world, &mut buyer).await;
        assert_eq!(address, self::address(&seller, 3 + 20 + 20));
        assert_eq!(receipted(&mut buyer).await.len(), 1);
        shop.stop().await;
        world.database.cleanup().await;
    });
}
