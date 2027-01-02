//! A whole server for tests, with a scripted chain, and a service that asks it over HTTP.
#![allow(dead_code)]

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use axum::{Json, Router, http::StatusCode, routing::get};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bitcoin::{OutPoint, Txid, hashes::Hash};
use ed25519_dalek::{Signer, SigningKey};
use paykit_server::{
    Server,
    bitcoin::{ObservationTarget, ObservedOutput},
    config::{BitcoinNetwork, Config},
    domain::locks::CreatorPubky,
    http::auth::signature_preimage,
    seller_app::SellerAppHost,
    workers::observer::{ElectrumPort, ObserverError},
};
use paykit_server_e2e::bitkit::approve_setup_link;
use serde_json::{Value, json};
use tokio::{sync::oneshot, task::JoinHandle};
use uuid::Uuid;

use crate::{
    common::marketplace_rig::{ACTIVATE, PREPARE, STATUS},
    orders::now,
    sellers::{Buyer, SHOP_KEY, SellerWallet, World},
};

/// Long enough for a few rounds of the server's workers.
pub const SOON: Duration = Duration::from_secs(45);
const SHOP_QUERY: &str = "return_to=https%3A%2F%2Fshop.example%2Fmarketplace%2Fsettings&state=s";

/// The chain, as the server's Electrum server shows it.
#[derive(Default)]
pub struct Chain(Mutex<Vec<ObservedOutput>>);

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
    pub fn pay(&self, address: &str, sats: u64) {
        let transaction = u8::try_from(self.0.lock().unwrap().len() + 1).unwrap();
        self.show(address, Txid::from_byte_array([transaction; 32]), sats);
        self.mine(address);
    }

    /// A block with everything that was sent to this address.
    pub fn mine(&self, address: &str) {
        for output in self.0.lock().unwrap().iter_mut() {
            if output.address == address && output.confirmations == 0 {
                output.confirmations = 1;
                output.block_time = Some(now());
            }
        }
    }

    /// This payment, in no block yet.
    pub fn show(&self, address: &str, transaction: Txid, sats: u64) {
        self.0.lock().unwrap().push(ObservedOutput {
            network: BitcoinNetwork::Regtest,
            address: address.to_owned(),
            outpoint: OutPoint::new(transaction, 0),
            sats,
            confirmations: 0,
            block_time: None,
            present: true,
        });
    }
}

/// A running server, and a service that signs its requests with [`SHOP_KEY`].
pub struct Running<C = Chain> {
    pub address: String,
    pub http: reqwest::Client,
    pub chain: Arc<C>,
    stop: oneshot::Sender<()>,
    running: JoinHandle<()>,
}

impl Running {
    pub async fn start(world: &World) -> Self {
        Self::start_on(world, Arc::default()).await
    }
}

impl<C: ElectrumPort + 'static> Running<C> {
    pub async fn start_on(world: &World, chain: Arc<C>) -> Self {
        Self::start_with(world, chain, world.config()).await
    }

    pub async fn start_with(world: &World, chain: Arc<C>, config: Config) -> Self {
        Self::start_for(world, chain, config, world.host()).await
    }

    /// A server with these sellers' apps.
    pub async fn start_for(
        world: &World,
        chain: Arc<C>,
        mut config: Config,
        sellers: SellerAppHost,
    ) -> Self {
        let pool = world.database.pool().clone();
        config.exchange_rate.url = exchange_rates().await.parse().unwrap();
        let server = Server::build_with_sellers(config, pool, sellers, Arc::clone(&chain) as _)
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
    pub async fn stop(self) -> Arc<C> {
        self.stop.send(()).unwrap();
        self.running.await.unwrap();
        self.chain
    }

    /// The answer to a signed request.
    pub async fn ask(&self, path: &str, body: Value) -> (StatusCode, Value) {
        let key = SigningKey::from_bytes(&SHOP_KEY);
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

    pub async fn get(&self, path: &str) -> (StatusCode, String) {
        let response = self.http.get(format!("{}{path}", self.address));
        let response = response.send().await.unwrap();
        let status = StatusCode::from_u16(response.status().as_u16()).unwrap();
        (status, response.text().await.unwrap())
    }

    /// The seller approves the link of the setup page in Bitkit, and the page asks for the
    /// outcome.
    pub async fn set_up(&self, world: &World, seller: &mut SellerWallet) {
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
    pub async fn open_setup(&self, creator: &CreatorPubky) -> (String, String) {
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

    pub async fn finish_setup(&self, flow: &str) {
        let outcome = format!("{}/setup/{flow}/complete", self.address);
        let outcome = self.http.post(outcome).send().await.unwrap();
        assert_eq!(outcome.text().await.unwrap(), r#"{"status":"complete"}"#);
    }

    /// Asks until the answer has these values, and returns it.
    pub async fn wait_for_answer(&self, path: &str, body: Value, expected: Value) -> Value {
        let expected = expected.as_object().unwrap();
        let mut last = Value::Null;
        let there = async {
            loop {
                let (status, answer) = self.ask(path, body.clone()).await;
                last = json!([status.as_u16(), answer]);
                let as_expected = |(field, value): (&String, &Value)| answer[field] == *value;
                if status == StatusCode::OK && expected.iter().all(as_expected) {
                    return answer;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        match tokio::time::timeout(SOON, there).await {
            Ok(answer) => answer,
            Err(_) => panic!("{last}, not {expected:?}"),
        }
    }

    /// Sells an order over 50,000 sats, see [`Self::sell_for`].
    pub async fn sell(&self, seller: &SellerWallet, buyer: &Buyer, name: &str) -> Uuid {
        self.sell_for(seller, buyer, name, ("50000", "BTC")).await
    }

    /// Prepares and activates an order at this price, and waits until its request has gone out.
    pub async fn sell_for(
        &self,
        seller: &SellerWallet,
        buyer: &Buyer,
        name: &str,
        (amount, asset): (&str, &str),
    ) -> Uuid {
        let mut reference = [0; 16];
        reference[..name.len()].copy_from_slice(name.as_bytes());
        let reference = uuid::Builder::from_random_bytes(reference).into_uuid();
        let creator = seller.creator.to_string();
        let prepare = json!({
            "creator": creator, "reader": buyer.reader.to_string(), "reference": reference,
            "operation_id": name, "amount": amount, "asset": asset, "accepted_assets": [asset],
            "payment_window_seconds": 1_800,
        });
        let (status, prepared) = self.ask(PREPARE, prepare).await;
        assert_eq!(status, StatusCode::OK, "{prepared}");
        let id = &prepared["invoice_id"];
        let activate =
            json!({"creator": creator, "invoice_id": id, "amount": amount, "asset": asset});
        let (status, activated) = self.ask(ACTIVATE, activate).await;
        assert_eq!(status, StatusCode::OK, "{activated}");
        let order = json!({"creator": creator, "invoice_id": id});
        let sent = json!({"proposal_delivery_state": "delivered"});
        self.wait_for_answer(STATUS, order, sent).await;
        id.as_str().unwrap().parse().unwrap()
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
