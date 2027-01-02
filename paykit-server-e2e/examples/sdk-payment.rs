//! A creator connects to the server, and a reader pays for one of the creator's locks.
//! Run through sdk-example/run.sh, which supplies disposable regtest infrastructure.
#![recursion_limit = "256"]

use std::{env, sync::Arc, time::Duration};

use axum::http::StatusCode;
use locks::{PRICE, invoice, publish_lock, requested};
use orders::{pay_request, receipted};
use paykit_server::{config::BitcoinNetwork, workers::observer::ElectrumAdapter};
use running::Running;
use sellers::{World, run};
use serde_json::{Value, json};

#[path = "../tests/common/mod.rs"]
mod common;
#[path = "../tests/fixtures/locks.rs"]
mod locks;
#[path = "../tests/fixtures/orders.rs"]
mod orders;
#[path = "../tests/fixtures/running.rs"]
mod running;
#[path = "../tests/fixtures/sellers.rs"]
mod sellers;

/// The reader's regtest wallet.
struct Bitcoin {
    http: reqwest::Client,
    url: String,
}

impl Bitcoin {
    /// A wallet with coins that can be spent.
    async fn start() -> Self {
        let node = env::var("EXAMPLE_BITCOIN_RPC").expect("run sdk-example/run.sh");
        let bitcoin = Self {
            http: reqwest::Client::new(),
            url: format!("{node}/wallet/reader"),
        };
        let chain = bitcoin.call(&node, "getblockchaininfo", json!([])).await;
        assert_eq!(chain["chain"], "regtest", "this is for regtest only");
        bitcoin.call(&node, "createwallet", json!(["reader"])).await;
        bitcoin.mine(101).await;
        bitcoin
    }

    async fn pay(&self, address: &str) -> Value {
        let amount = json!([address, format!("0.{PRICE:08}")]);
        self.call(&self.url, "sendtoaddress", amount).await
    }

    async fn mine(&self, blocks: u32) {
        let address = self.call(&self.url, "getnewaddress", json!([])).await;
        let mined = json!([blocks, address]);
        self.call(&self.url, "generatetoaddress", mined).await;
    }

    async fn call(&self, url: &str, method: &str, params: Value) -> Value {
        let request = json!({"jsonrpc": "1.0", "id": "", "method": method, "params": params});
        let request = self.http.post(url).json(&request);
        let request = request.basic_auth("example", Some("example"));
        let mut answer: Value = request.send().await.unwrap().json().await.unwrap();
        assert_eq!(answer["error"], Value::Null, "{method}");
        answer["result"].take()
    }
}

async fn checkout(world: World) {
    let bitcoin = Bitcoin::start().await;
    let mut creator = world.seller("creator", 0).await;
    world.connect(&mut creator).await;
    println!("{} approved the server's setup link.", creator.creator);
    let mut reader = world.buyer("reader").await;
    reader.allow(&creator).await;
    let lock = publish_lock(&world, &creator);

    let electrum = env::var("EXAMPLE_ELECTRUM").expect("run sdk-example/run.sh");
    let electrum =
        ElectrumAdapter::configured(electrum, BitcoinNetwork::Regtest, Duration::from_secs(5), 1);
    let server = Running::start_on(&world, Arc::new(electrum.unwrap())).await;
    let invoice = invoice(&lock, &reader.reader);
    let (status, answer) = server.ask("/invoices", invoice).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    requested(&mut reader).await;
    println!("{} received the payment request.", reader.reader);

    let address = pay_request(&world, &mut reader).await;
    // Never repeat this after a failure: the wallet may have paid.
    let transaction = bitcoin.pay(&address).await;
    println!("The reader paid {PRICE} regtest sats to {address} in {transaction}.");
    let accepted = json!({"request_state": "accepted"});
    server
        .wait_for("/payment-requests/status", &creator, accepted)
        .await;
    bitcoin.mine(6).await;
    let paid = json!({"status": "confirmed", "amount_matched": true, "confirmations": 6});
    server
        .wait_for("/transactions/status", &creator, paid)
        .await;
    println!("The server saw the payment with six confirmations.");

    let receipt = async {
        while receipted(&mut reader).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(45), receipt)
        .await
        .expect("a receipt");
    println!("PASS: the reader has the creator's receipt.");
    server.stop().await;
    world.database.cleanup().await;
}

fn main() {
    run(checkout);
}
