//! Accounts and transfers on a scripted Arbitrum, and buyers who pay in USDT there.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};

use alloy_primitives::{Address, B256, U256, hex, keccak256};
use alloy_sol_types::{SolStruct, eip712_domain, sol};
use axum::{Json, Router, extract::State, routing::post};
use bitcoin::secp256k1::{Message, PublicKey, Secp256k1, SecretKey};
use paykit_sdk_v02::{
    AttemptId, Paykit, PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload,
    RequestDestination, RequestView,
    rail::{
        EndpointSelection, PaymentEndpointCandidate, ProofCheck, Rail, RailDeclaration, RailError,
        RailOutcome, RailPayment, SettlementAnswer, Transfer as RailTransfer,
    },
};
use paykit_server::{
    domain::{
        locks::CreatorPubky,
        receiving::{USDT_TOKEN, UsdtAddress},
    },
    seller_payments::SellerPayments,
    usdt::ArbitrumVerifier,
    usdt_proof::signed_by,
};
use pubky_dispatch_client::transport::BoxFuture;
use pubky_dispatch_core::enc::pubky_id;
use serde_json::{Map, Value, json};
use time::OffsetDateTime;
use tokio::task::JoinHandle;
use url::Url;
use uuid::Uuid;

use crate::{
    orders::{ask, shop},
    sellers::{Buyer, SellerWallet, World, read_all},
};

/// The price of [`crate::orders::usdt_order`], in the smallest unit of USDT.
pub const PRICE: u64 = 5_000_000;

// Spelled out again instead of taken from the server, so that a change there fails the tests.
sol! {
    struct RequestBinding {
        string payer;
        string payee;
        string paymentAppId;
        string paymentRequestId;
        string paymentReference;
        string paymentEndpointIdentifier;
        string periodStartsAt;
        string periodEndsAt;
        string conversionQuoteId;
    }
    struct Erc20Payment {
        bytes32 transactionHash;
        uint256 receiptLogIndex;
        RequestBinding request;
    }
}

/// An account on Arbitrum.
pub struct Account(SecretKey);

impl Account {
    pub fn new(number: u8) -> Self {
        Self(SecretKey::from_slice(&[number; 32]).unwrap())
    }

    pub fn address(&self) -> Address {
        let public = PublicKey::from_secret_key(&Secp256k1::new(), &self.0);
        Address::from_slice(&keccak256(&public.serialize_uncompressed()[1..])[12..])
    }

    /// This account's proof that `payer` paid `payee` by `transfer`.
    pub fn proof(
        &self,
        payer: &[u8; 32],
        payee: &[u8; 32],
        transfer: Transfer,
    ) -> Map<String, Value> {
        let fixed = || "paykit-v0.2".to_owned();
        let digest = Erc20Payment {
            transactionHash: transfer.hash,
            receiptLogIndex: U256::from(transfer.index),
            request: RequestBinding {
                payer: pubky_id(payer),
                payee: pubky_id(payee),
                paymentAppId: fixed(),
                paymentRequestId: fixed(),
                paymentReference: fixed(),
                paymentEndpointIdentifier: "usdt-arbitrum-address".into(),
                periodStartsAt: String::new(),
                periodEndsAt: String::new(),
                conversionQuoteId: String::new(),
            },
        }
        .eip712_signing_hash(&eip712_domain! {
            name: "Paykit ERC20 Payment", version: "1", chain_id: 42161,
        });
        let (recovery, signature) = Secp256k1::new()
            .sign_ecdsa_recoverable(&Message::from_digest(digest.0), &self.0)
            .serialize_compact();
        let v = if recovery.to_i32() == 0 { 27 } else { 28 };
        let proof = json!({
            "type": "erc20-transfer-eip712",
            "chain_id": "42161",
            "transaction_hash": transfer.hash,
            "receipt_log_index": transfer.index.to_string(),
            "signature": hex::encode_prefixed([&signature[..], &[v]].concat()),
        });
        proof.as_object().unwrap().clone()
    }
}

/// A transaction, and the place of the transfer in its receipt.
#[derive(Clone, Copy)]
pub struct Transfer {
    hash: B256,
    index: u32,
}

impl Transfer {
    /// The transfer with this receipt, which has it where [`Arbitrum::transfer`] has it too.
    pub fn in_receipt(receipt: &Value) -> Self {
        let hash = receipt["transactionHash"].as_str().unwrap();
        Self {
            hash: hash.parse().unwrap(),
            index: 1,
        }
    }

    /// Its name in a proof and in the records of the server.
    pub fn identity(&self) -> String {
        format!("42161:{:#x}:{}", self.hash, self.index)
    }
}

type Chain = Arc<Mutex<Value>>;

/// A node that shows a chain as Paykit's USDT test cases write it: `chain_id`, `finalized_block`,
/// `blocks` by number and `receipts` by transaction hash. `null` is a node that can't answer.
pub struct Arbitrum {
    pub url: Url,
    chain: Chain,
    server: JoinHandle<()>,
}

impl Drop for Arbitrum {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Arbitrum {
    /// A chain without a block.
    pub async fn start() -> Self {
        let chain = json!({
            "chain_id": "0xa4b1", "finalized_block": "0x0", "blocks": {}, "receipts": {},
        });
        let chain = Arc::new(Mutex::new(chain));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let node = Router::new()
            .route("/", post(answer))
            .with_state(Arc::clone(&chain));
        let server = tokio::spawn(async move { axum::serve(listener, node).await.unwrap() });
        Self {
            url: url.parse().unwrap(),
            chain,
            server,
        }
    }

    /// The server's reader of the chain, without what it has read before.
    pub fn verifier(&self) -> ArbitrumVerifier {
        ArbitrumVerifier::new(self.url.clone()).unwrap()
    }

    /// Shows another chain. Returns the one before it.
    pub fn show(&self, chain: Value) -> Value {
        std::mem::replace(&mut *self.chain.lock().unwrap(), chain)
    }

    /// Mines a block at `time` with one transfer of USDT. It is the second log of its transaction.
    pub fn transfer(
        &self,
        from: &Account,
        to: Address,
        units: u64,
        time: OffsetDateTime,
    ) -> Transfer {
        let mut chain = self.chain.lock().unwrap();
        let number = format!("0x{:x}", head(&chain) + 1);
        let block = keccak256(&number);
        let hash = keccak256(block);
        let (from, to) = (from.address().into_word(), to.into_word());
        let log = |token: &str| {
            json!({
                "address": token,
                "topics": [keccak256("Transfer(address,address,uint256)"), from, to],
                "data": B256::from(U256::from(units)),
                "transactionHash": hash, "blockHash": block, "blockNumber": number,
                "logIndex": "0x7", "removed": false,
            })
        };
        let another_token = Address::repeat_byte(0x99).to_string();
        chain["receipts"][hash.to_string()] = json!({
            "transactionHash": hash, "status": "0x1", "blockNumber": number, "blockHash": block,
            "logs": [log(&another_token), log(USDT_TOKEN)],
        });
        let time = format!("0x{:x}", time.unix_timestamp());
        chain["blocks"][&number] = json!({ "hash": block, "timestamp": time });
        Transfer { hash, index: 1 }
    }

    /// Makes every block final.
    pub fn finalize(&self) {
        let mut chain = self.chain.lock().unwrap();
        chain["finalized_block"] = format!("0x{:x}", head(&chain)).into();
    }
}

/// How the seller's own Bitkit takes payments in USDT: as the server does, but it asks the chain
/// itself.
pub struct BitkitRail {
    payments: SellerPayments,
    /// `None`: it believes every proof.
    chain: Option<ArbitrumVerifier>,
}

impl BitkitRail {
    pub fn new(world: &World, arbitrum: &Arbitrum) -> Self {
        Self {
            payments: SellerPayments::new(world.database.pool(), Arc::clone(&world.crypto)),
            chain: Some(arbitrum.verifier()),
        }
    }

    /// For the app of a seller who credits whatever a proof says.
    pub fn unchecked(world: &World) -> Self {
        Self {
            payments: SellerPayments::new(world.database.pool(), Arc::clone(&world.crypto)),
            chain: None,
        }
    }
}

impl Rail for BitkitRail {
    fn declaration(&self) -> RailDeclaration {
        self.payments.declaration()
    }

    fn select_endpoints(
        &self,
        candidates: &[PaymentEndpointCandidate],
        amount: Option<&PaymentAmount>,
    ) -> Result<EndpointSelection, RailError> {
        self.payments.select_endpoints(candidates, amount)
    }

    fn endpoint_identifiers(&self) -> Vec<PaymentEndpointIdentifier> {
        self.payments.endpoint_identifiers()
    }

    fn transfer(
        &self,
        endpoint: &PaymentEndpointIdentifier,
        payload: &PaymentEndpointPayload,
        amount: &PaymentAmount,
    ) -> RailTransfer {
        self.payments.transfer(endpoint, payload, amount)
    }

    fn fraction_digits(&self, endpoint: &PaymentEndpointIdentifier) -> Option<u32> {
        self.payments.fraction_digits(endpoint)
    }

    fn pay(&self, payment: RailPayment) -> BoxFuture<'_, Result<RailOutcome, RailError>> {
        self.payments.pay(payment)
    }

    fn payment(&self, id: AttemptId) -> BoxFuture<'_, Result<Option<RailOutcome>, RailError>> {
        self.payments.payment(id)
    }

    fn verify(&self, check: ProofCheck) -> BoxFuture<'_, Result<Option<u64>, RailError>> {
        Box::pin(async move {
            let milliseconds =
                |time: OffsetDateTime| u64::try_from(time.unix_timestamp()).unwrap() * 1000;
            let Some(chain) = &self.chain else {
                return Ok(Some(milliseconds(OffsetDateTime::now_utc())));
            };
            let (payer, payee) = (&check.payer, &check.payee);
            let signed = signed_by(&check.endpoint_id, &check.proof, payer, payee).unwrap();
            let address = check.payload.unwrap().as_str().to_owned();
            let address = UsdtAddress::try_from(address).unwrap();
            let sent = chain.verify_signed(&address, &signed).await.unwrap();
            Ok(sent.map(|sent| milliseconds(sent.timestamp)))
        })
    }

    fn settlement_id(
        &self,
        endpoint: &PaymentEndpointIdentifier,
        proof: &Map<String, Value>,
    ) -> Option<Vec<u8>> {
        self.payments.settlement_id(endpoint, proof)
    }

    fn settlement_answer(
        &self,
        endpoint: &PaymentEndpointIdentifier,
        proof: &Map<String, Value>,
    ) -> SettlementAnswer {
        self.payments.settlement_answer(endpoint, proof)
    }
}

fn quantity(value: &str) -> u64 {
    u64::from_str_radix(value.strip_prefix("0x").unwrap(), 16).unwrap()
}

/// The highest block that the chain names.
fn head(chain: &Value) -> u64 {
    let blocks = chain["blocks"].as_object().unwrap().keys();
    let blocks = blocks.map(String::as_str);
    let highest = blocks.chain(chain["finalized_block"].as_str());
    highest.map(quantity).max().unwrap_or(0)
}

async fn answer(State(chain): State<Chain>, Json(request): Json<Value>) -> Json<Value> {
    let chain = chain.lock().unwrap();
    if chain.is_null() {
        let error = json!({ "code": -32000, "message": "unavailable" });
        return Json(json!({ "jsonrpc": "2.0", "id": request["id"], "error": error }));
    }
    let asked = request["params"][0].as_str().unwrap_or_default();
    let result = match request["method"].as_str().unwrap() {
        "eth_chainId" => chain["chain_id"].clone(),
        "eth_blockNumber" => json!(format!("0x{:x}", head(&chain))),
        "eth_getTransactionReceipt" => chain["receipts"][asked].clone(),
        "eth_getBlockByNumber" if asked == "finalized" => {
            json!({ "number": chain["finalized_block"] })
        }
        "eth_getBlockByNumber" => match &chain["blocks"][asked] {
            Value::Null => Value::Null,
            block => json!({
                "number": asked, "hash": block["hash"], "timestamp": block["timestamp"],
            }),
        },
        method => panic!("unexpected call {method}"),
    };
    Json(json!({ "jsonrpc": "2.0", "id": request["id"], "result": result }))
}

/// The account that a buyer's app reads from an endpoint: the payload is the address alone. If
/// it has letters in both cases, they are its EIP-55 checksum. `None` if the app can't pay there.
pub fn payable_account(endpoint: &str, payload: &str) -> Option<Address> {
    let digits = payload.strip_prefix("0x")?;
    let is_hex = digits.len() == 40 && digits.bytes().all(|digit| digit.is_ascii_hexdigit());
    if endpoint != "usdt-arbitrum-address" || !is_hex {
        return None;
    }
    let one_case = digits == digits.to_lowercase() || digits == digits.to_uppercase();
    let account = if one_case {
        digits.parse::<Address>().ok()?
    } else {
        Address::parse_checksummed(payload, None).ok()?
    };
    (account != Address::ZERO).then_some(account)
}

/// Where a request can be paid in USDT.
pub fn account_of(request: &RequestView) -> Address {
    let RequestDestination::Endpoints(endpoints) = &request.destination else {
        panic!("a request without endpoints");
    };
    let mut payable = endpoints
        .iter()
        .filter_map(|(endpoint, payload)| payable_account(endpoint.as_str(), payload.as_str()));
    payable.next().expect("an address that an app can pay")
}

/// The buyer's open request for the order with this reference.
pub async fn request_of(buyer: &mut Buyer, reference: &str) -> RequestView {
    let mut requests = buyer.requests().await.into_iter();
    let request = requests.find(|request| request.payment_reference == reference);
    request.expect("a request of this order")
}

/// The buyer's app reports this proof for the order with this reference.
pub async fn report(world: &World, buyer: &mut Buyer, reference: &str, proof: Map<String, Value>) {
    let request = request_of(buyer, reference).await;
    world.rail.set_next_proof(proof);
    buyer.try_pay_converted(&request).await.unwrap();
}

/// The buyer's app reports that `account` paid the order with this reference by `transfer`.
pub async fn report_transfer(
    world: &World,
    buyer: &mut Buyer,
    seller: &SellerWallet,
    reference: &str,
    account: &Account,
    transfer: Transfer,
) {
    let payer = buyer.app.identity();
    let proof = account.proof(&payer, &seller.identity.public(), transfer);
    report(world, buyer, reference, proof).await;
}

/// The record of the order with this reference in one of the seller's apps.
pub async fn record_of(paykit: &mut Paykit, reference: &str) -> [u8; 32] {
    let sales = paykit.payee_activity().await.unwrap();
    let sale = sales.iter().find(|sale| {
        let of_sale = sale.payment_reference.as_ref();
        of_sale.is_some_and(|of_sale| of_sale.as_str() == reference)
    });
    sale.unwrap().record
}

/// The seller's Bitkit credits the transfer of the order with this reference, and sends the receipt.
pub async fn credit_in(bitkit: &mut Paykit, reference: &str) -> String {
    read_all(bitkit).await;
    let record = record_of(bitkit, reference).await;
    let credited = Box::pin(bitkit.confirm_payment(&record)).await;
    credited.unwrap().expect("a receipt")
}

/// The server asks the chain about every proof that it still asks about.
pub async fn look(world: &World, arbitrum: &Arbitrum) {
    sqlx::query("UPDATE usdt_proofs SET next_check_at = NOW() WHERE next_check_at IS NOT NULL")
        .execute(world.database.pool())
        .await
        .unwrap();
    let (orders, verifier) = (shop(world), arbitrum.verifier());
    orders.check_usdt_proofs(&verifier, 100).await.unwrap();
}

/// What the Shop sees of a payment in USDT. `None` while there is none.
#[derive(Debug, PartialEq, Eq)]
pub struct Seen {
    pub payment_state: String,
    pub paid: bool,
    pub usdt: Option<SeenTransfer>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SeenTransfer {
    pub units: String,
    pub confirmed: bool,
    pub amount_matched: bool,
    pub paid_on_time: bool,
    pub finalized: bool,
    /// Why it doesn't pay the order, although it is large enough.
    pub not_credited: Option<String>,
}

pub async fn seen(world: &World, creator: &CreatorPubky, id: Uuid) -> Seen {
    let (status, answer) = ask(world, creator, id, "status").await;
    assert!(status.is_success(), "{answer}");
    let usdt = &answer["usdt_arbitrum"];
    let flag = |name: &str| usdt[name].as_bool().unwrap();
    Seen {
        payment_state: answer["payment_state"].as_str().unwrap().to_owned(),
        paid: answer["paid_asset"] == "USDT",
        usdt: (!usdt.is_null()).then(|| SeenTransfer {
            units: usdt["observed_amount"].as_str().unwrap().to_owned(),
            confirmed: usdt["confirmations"].as_u64().unwrap() > 0,
            amount_matched: flag("amount_matched"),
            paid_on_time: flag("paid_on_time"),
            finalized: flag("finalized"),
            not_credited: usdt["not_credited"].as_str().map(str::to_owned),
        }),
    }
}
