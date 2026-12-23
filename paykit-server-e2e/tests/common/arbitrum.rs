//! Fake Arbitrum One JSON-RPC, and the USDT transfers that the server saw on Paykit v0.1.

use std::sync::{Arc, Mutex};

use axum::{Json, Router, extract::State, routing::post};
use paykit_server::{
    crypto::{Crypto, EnvelopeContext},
    domain::receiving::USDT_TOKEN,
    persistence::MarketplacePreparationStore,
    usdt::ArbitrumVerifier,
};
use serde_json::{Value, json};
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

pub const CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
pub const SENDER: &str = "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf";
pub const RECIPIENT: &str = "0x2222222222222222222222222222222222222222";
pub const BLOCK: &str = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

pub fn fixture(index: usize) -> Value {
    serde_json::from_str::<Value>(include_str!("../fixtures/usdt-proofs.json")).unwrap()["proofs"]
        [index]
        .clone()
}

/// The request that proof `index` is for.
pub fn request_id(index: usize) -> String {
    let request = &fixture(index)["binding"]["paymentRequestId"];
    request.as_str().unwrap().to_owned()
}

/// The transfer that proof `index` names.
pub fn identity(index: usize) -> String {
    let proof = &fixture(index)["proof"];
    let part = |name: &str| proof[name].as_str().unwrap().to_owned();
    let (transaction, log) = (part("transaction_hash"), part("receipt_log_index"));
    format!("42161:{transaction}:{log}")
}

/// A transfer as the server stored it on Paykit v0.1.
pub struct StoredTransfer {
    pub identity: String,
    pub amount: u64,
    pub timestamp: OffsetDateTime,
    pub confirmations: i32,
    pub finalized: bool,
}

/// Stores that `transfer` was proven for `request`, unless that is stored already.
pub async fn store_transfer(
    pool: &PgPool,
    crypto: &Crypto,
    request: &str,
    transfer: StoredTransfer,
) {
    let creator = crypto.lookup_hash(CREATOR.as_bytes());
    let (invoice, order): (Option<Uuid>, Option<Uuid>) = sqlx::query_as(
        "SELECT invoice_id, marketplace_preparation_id FROM payment_request_lifecycles
         WHERE sdk_payment_request_id = $1",
    )
    .bind(request)
    .fetch_one(pool)
    .await
    .unwrap();
    let owner = invoice.or(order).unwrap();
    let hash = crypto.usdt_transfer_lookup_hash(transfer.identity.as_bytes());
    let id = Uuid::new_v4();
    let context = if invoice.is_some() {
        EnvelopeContext::usdt_observation(creator, id, owner)
    } else {
        EnvelopeContext::usdt_observation_for_marketplace(creator, id, owner)
    };
    let sender: [u8; 20] = alloy_primitives::hex::decode_to_array(SENDER).unwrap();
    let facts = (
        transfer.identity,
        transfer.amount,
        transfer.timestamp,
        sender,
    );
    let facts = postcard::to_allocvec(&facts).unwrap();
    sqlx::query(
        "INSERT INTO usdt_observations (id, invoice_id, marketplace_preparation_id,
             transfer_lookup_hash, observation_envelope, confirmations, present, finalized)
         VALUES ($1, $2, $3, $4, $5, $6, TRUE, $7) ON CONFLICT DO NOTHING",
    )
    .bind(id)
    .bind(invoice)
    .bind(order)
    .bind(hash.as_bytes().as_slice())
    .bind(crypto.encrypt(&context, &facts).unwrap().as_bytes())
    .bind(transfer.confirmations)
    .bind(transfer.finalized)
    .execute(pool)
    .await
    .unwrap();
    let id: Uuid =
        sqlx::query_scalar("SELECT id FROM usdt_observations WHERE transfer_lookup_hash = $1")
            .bind(hash.as_bytes().as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    let context = EnvelopeContext::usdt_observation_attempt(creator, id, owner);
    let attempt = [b"usdt-observation-attempt\0", request.as_bytes()].concat();
    sqlx::query(
        "INSERT INTO usdt_observation_attempts
             (observation_id, attempt_lookup_hash, attempt_envelope)
         VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
    )
    .bind(id)
    .bind(crypto.lookup_hash(&attempt).as_bytes().as_slice())
    .bind(
        crypto
            .encrypt(&context, request.as_bytes())
            .unwrap()
            .as_bytes(),
    )
    .execute(pool)
    .await
    .unwrap();
}

/// The server knows the transfer of proof `index` from Paykit v0.1, and looks it up again.
pub async fn see_transfer(pool: &PgPool, crypto: &Arc<Crypto>, index: usize, rpc: &Rpc) {
    let transfer = StoredTransfer {
        identity: identity(index),
        amount: 1,
        timestamp: OffsetDateTime::now_utc(),
        confirmations: 0,
        finalized: false,
    };
    store_transfer(pool, crypto, &request_id(index), transfer).await;
    // One verifier keeps the tip of the chain for five seconds.
    let verifier = ArbitrumVerifier::new(rpc.url.clone()).unwrap();
    MarketplacePreparationStore::new(pool, crypto.clone())
        .check_usdt_observations(&verifier)
        .await
        .unwrap();
}

#[derive(Clone)]
pub struct Chain {
    pub receipt: Value,
    pub chain_id: u64,
    pub head: u64,
    pub timestamp: i64,
    pub finalized: bool,
    pub reorg: bool,
    pub unavailable: bool,
}

impl Chain {
    pub fn new() -> Self {
        let hash = fixture(0)["proof"]["transaction_hash"].clone();
        let sender = "0x0000000000000000000000007e5f4552091a69125d5dfcb7b8c2659029395bdf";
        let topic = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";
        let recipient = format!("0x{}{}", "0".repeat(24), &RECIPIENT[2..]);
        Self {
            receipt: json!({"transactionHash":hash,"status":"0x1","blockNumber":"0x64","blockHash":BLOCK,
            "logs":[{"address":RECIPIENT,"transactionHash":hash,"blockHash":BLOCK,"removed":false,
                "logIndex":"0xe","topics":[topic],"data":"0x"}, {"address":USDT_TOKEN,"transactionHash":hash,"blockHash":BLOCK,"removed":false,
                "logIndex":"0xf", "topics":[topic,sender,recipient],"data":format!("0x{:064x}",50_000)}]}),
            chain_id: 42161,
            head: 101,
            timestamp: OffsetDateTime::now_utc().unix_timestamp(),
            finalized: false,
            reorg: false,
            unavailable: false,
        }
    }
}

#[derive(Clone)]
struct RpcState {
    pub chain: Arc<Mutex<Chain>>,
    pub requests: Arc<Mutex<Vec<(String, Value)>>>,
}

pub struct Rpc {
    pub chain: Arc<Mutex<Chain>>,
    pub verifier: ArbitrumVerifier,
    pub url: url::Url,
    pub requests: Arc<Mutex<Vec<(String, Value)>>>,
    pub task: tokio::task::JoinHandle<()>,
}
impl Drop for Rpc {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Rpc {
    pub async fn start() -> Self {
        async fn handle(State(state): State<RpcState>, Json(request): Json<Value>) -> Json<Value> {
            state.requests.lock().unwrap().push((
                request["method"].as_str().unwrap().to_owned(),
                request["params"].clone(),
            ));
            let chain = state.chain.lock().unwrap();
            if chain.unavailable {
                return Json(
                    json!({"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"unavailable"}}),
                );
            }
            let result = match request["method"].as_str().unwrap() {
                "eth_chainId" => json!(format!("0x{:x}", chain.chain_id)),
                "eth_getTransactionReceipt" => {
                    if request["params"][0] == chain.receipt["transactionHash"] {
                        chain.receipt.clone()
                    } else {
                        Value::Null
                    }
                }
                "eth_blockNumber" => json!(format!("0x{:x}", chain.head)),
                "eth_getBlockByNumber" if request["params"][0] == "finalized" => {
                    json!({"number":if chain.finalized {"0x64"}else{"0x63"}})
                }
                "eth_getBlockByNumber" => {
                    json!({"number":request["params"][0],"hash":if chain.reorg {"0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}else{BLOCK},"timestamp":format!("0x{:x}",chain.timestamp)})
                }
                _ => panic!("unexpected RPC"),
            };
            Json(json!({"jsonrpc":"2.0","id":1,"result":result}))
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url: url::Url = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let chain = Arc::new(Mutex::new(Chain::new()));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new().route("/", post(handle)).with_state(RpcState {
            chain: chain.clone(),
            requests: requests.clone(),
        });
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            chain,
            verifier: ArbitrumVerifier::new(url.clone()).unwrap(),
            url,
            requests,
            task,
        }
    }
}
