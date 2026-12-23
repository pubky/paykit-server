//! The Shop's way through the whole server on Paykit v0.2: signed requests over HTTP, the
//! sellers' and buyers' wallets, and the server's own workers.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use alloy_primitives::Address;
use async_trait::async_trait;
use axum::{Json, Router, http::StatusCode, routing::get};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bitcoin::{OutPoint, Txid, hashes::Hash};
use common::marketplace_rig::{ACTIVATE, CANCEL, PREPARE, STATUS};
use ed25519_dalek::{Signer, SigningKey};
use orders::{make_it, market, now, pay_with, prove_payment_of, receipted, waiting};
use paykit_sdk_v02::{PaykitError, Refusal, RequestStatus};
use paykit_server::{
    Server,
    application::create_invoice::derive_bip84_p2wpkh_address,
    bitcoin::{ObservationTarget, ObservedOutput},
    config::{BitcoinNetwork, Config, UsdtConfig},
    domain::{locks::CreatorPubky, receiving::USDT_ENDPOINT},
    http::auth::signature_preimage,
    workers::observer::{ElectrumPort, ObserverError},
};
use paykit_server_e2e::bitkit::approve_setup_link;
use pubky_dispatch_core::records::IDENTITY_PATH;
use sellers::{Buyer, SellerWallet, World, run, stored_account};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::{sync::oneshot, task::JoinHandle};
use usdt::{Account, Arbitrum, account_of, report_transfer};

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/usdt.rs"]
mod usdt;

const SETUP_STATUS: &str = "/setup/status";
const SHOP_QUERY: &str = "return_to=https%3A%2F%2Fshop.example%2Fmarketplace%2Fsettings&state=s";
/// Long enough for a few rounds of the server's workers.
const SOON: Duration = Duration::from_secs(45);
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

/// The chain, as the server's Electrum server shows it.
#[derive(Default)]
struct Chain(Mutex<Vec<ObservedOutput>>);

#[async_trait]
impl ElectrumPort for Chain {
    async fn observations(
        &self,
        targets: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError> {
        let outputs = self.0.lock().unwrap();
        let asked = |output: &&ObservedOutput| {
            let mut targets = targets.iter();
            targets.any(|target| target.address() == output.address)
        };
        Ok(outputs.iter().filter(asked).cloned().collect())
    }
}

impl Chain {
    /// A block with a payment to this address.
    fn pay(&self, address: &str, sats: u64) {
        let mut outputs = self.0.lock().unwrap();
        let transaction = u8::try_from(outputs.len() + 1).unwrap();
        outputs.push(ObservedOutput {
            network: BitcoinNetwork::Regtest,
            address: address.to_owned(),
            outpoint: OutPoint::new(Txid::from_byte_array([transaction; 32]), 0),
            sats,
            confirmations: 1,
            block_time: Some(now()),
            present: true,
        });
    }
}

/// The running server and the Shop's key.
struct Shop {
    address: String,
    http: reqwest::Client,
    chain: Arc<Chain>,
    stop: oneshot::Sender<()>,
    running: JoinHandle<()>,
}

impl Shop {
    async fn start(world: &World) -> Self {
        Self::start_on(world, Arc::default()).await
    }

    async fn start_on(world: &World, chain: Arc<Chain>) -> Self {
        Self::start_with(world, chain, world.config()).await
    }

    async fn start_with(world: &World, chain: Arc<Chain>, mut config: Config) -> Self {
        let pool = world.database.pool().clone();
        config.exchange_rate.url = exchange_rates().await.parse().unwrap();
        let server =
            Server::build_with_sellers(config, pool, world.host(), Arc::clone(&chain) as _)
                .await
                .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel::<()>();
        let running = tokio::spawn(async move {
            let stopped = async {
                let _ = stopped.await;
            };
            server.run_until(listener, stopped).await.unwrap();
        });
        Self {
            address,
            http: world.http.clone(),
            chain,
            stop,
            running,
        }
    }

    /// Stops the server. The chain goes on without it.
    async fn stop(self) -> Arc<Chain> {
        self.stop.send(()).unwrap();
        self.running.await.unwrap();
        self.chain
    }

    /// A signed request of the Shop's server.
    async fn ask(&self, path: &str, body: Value) -> (StatusCode, Value) {
        let key = SigningKey::from_bytes(&sellers::SHOP_KEY);
        let body = serde_json_canonicalizer::to_vec(&body).unwrap();
        let signature = key.sign(&signature_preimage("POST", path, &body));
        let request = self.http.post(format!("{}{path}", self.address)).header(
            "X-Paykit-Signature",
            URL_SAFE_NO_PAD.encode(signature.to_bytes()),
        );
        let response = request.body(body).send().await.unwrap();
        let status = StatusCode::from_u16(response.status().as_u16()).unwrap();
        let answer = response.text().await.unwrap();
        (status, serde_json::from_str(&answer).unwrap_or(Value::Null))
    }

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

    async fn get(&self, path: &str) -> (StatusCode, String) {
        let response = self.http.get(format!("{}{path}", self.address));
        let response = response.send().await.unwrap();
        let status = StatusCode::from_u16(response.status().as_u16()).unwrap();
        (status, response.text().await.unwrap())
    }

    /// The seller approves the link of the setup page in Bitkit, and the page asks for the
    /// outcome.
    async fn set_up(&self, world: &World, seller: &mut SellerWallet) {
        let (link, flow) = self.open_setup(&seller.creator).await;
        approve_setup_link(
            &mut seller.signer,
            seller.identity.key(),
            &world.http,
            &link,
            &seller.account,
        )
        .await
        .unwrap();
        world.dispatch.advance_ms(1_000);
        self.finish_setup(&flow).await;
    }

    /// Opens the setup page and returns its link and its flow.
    async fn open_setup(&self, creator: &CreatorPubky) -> (String, String) {
        let (status, page) = self
            .get(&format!("/setup?creator={creator}&{SHOP_QUERY}"))
            .await;
        assert_eq!(status, StatusCode::OK, "{page}");
        let between = |before: &str, after: &str| {
            let (_, rest) = page.split_once(before).unwrap();
            rest.split_once(after).unwrap().0.replace("&amp;", "&")
        };
        let flow = between("const flowId=\"", "\"");
        (between("data-url=\"", "\""), flow)
    }

    async fn finish_setup(&self, flow: &str) {
        let outcome = format!("{}/setup/{flow}/complete", self.address);
        let outcome = self.http.post(outcome).send().await.unwrap();
        assert_eq!(outcome.text().await.unwrap(), r#"{"status":"complete"}"#);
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

/// A feed in which a bitcoin costs 81,000 dollars. Returns its address.
async fn exchange_rates() -> String {
    let answer = async || {
        let now = now().unix_timestamp() * 1_000;
        Json(json!({"tickers": [
            {"base": "BTC", "quote": "USD", "lastPrice": "81000", "lastUpdatedAt": now},
        ]}))
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let feed = Router::new().route("/", get(answer));
    tokio::spawn(async { axum::serve(listener, feed).await.unwrap() });
    address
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

/// The buyer pays their only open request in Bitkit. Returns the address they paid.
async fn pay(world: &World, buyer: &mut Buyer) -> String {
    let address = prove_payment_of(world, &buyer.open_request().await);
    buyer.pay().await;
    address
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
        let address = pay(&world, &mut buyer).await;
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
            let address = pay(&world, &mut buyer).await;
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
        let refused = async |seller: &SellerWallet| {
            let (status, answer) = shop.prepare(seller, &reader, "order-1").await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
            assert_eq!(
                answer["error"]["code"],
                error("creator_session_unavailable")
            );
        };
        world.lose_account(&seller, true).await;
        refused(&seller).await;
        world.lose_account(&seller, false).await;

        let label = world.stored(&seller.creator).await.unwrap().label.unwrap();
        let app = seller.app();
        seller
            .set_rights(app, vec![format!("paykit_request:{label}")])
            .await;
        refused(&seller).await;

        // The app goes on once the seller gives it back what it asked for.
        shop.set_up(&world, &mut seller).await;
        let (status, answer) = shop.prepare(&seller, &reader, "order-1").await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(world.next_address().await, 1);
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
        assert_eq!(pay(&world, &mut buyer).await, address(&seller, 0));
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
        orders::wait_for(&world, invoice.parse().unwrap(), "sending", None).await;
        shop.chain.pay(&address(&seller, 1), PRICE);
        let paid = json!({"proposal_delivery_state": "pending", "request_state": null,
            "paid_asset": "BTC"});
        shop.wait_for(&seller, &invoice, paid, SOON).await;
        let status = shop.status(&seller, &invoice).await;
        assert_eq!(status["bitcoin"]["amount_matched"], true);
        world.dispatch.let_go();
        let accepted = json!({"request_state": "accepted", "paid_asset": "BTC"});
        shop.wait_for(&seller, &invoice, accepted, SOON).await;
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
