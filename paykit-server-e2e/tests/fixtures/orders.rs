//! Orders of the Shop and of Locks for tests, and payments to them on a scripted chain.
#![allow(dead_code)]

use std::{ops::Deref, sync::Arc, time::Duration};

use axum::{Extension, http::StatusCode};
use bitcoin::{Address, Network, OutPoint, ScriptBuf, Txid, WPubkeyHash, hashes::Hash};
use ed25519_dalek::SigningKey;
use paykit_lib::{ConversionRate, PaymentConversion, PaymentRequestTerms};
use paykit_lib_v02::{Label, bodies::PaymentProof};
use paykit_sdk_v02::{
    AttemptId, Paykit, PaykitError, PaymentEndpointIdentifier, RequestDestination, RequestView,
};
use paykit_server::{
    application::{
        marketplace_lifecycle::MarketplaceLifecycleService,
        marketplace_status::MarketplaceStatusService, semantic_intent::DeliveryIntentV1,
    },
    bitcoin::ObservedOutput,
    config::BitcoinNetwork,
    domain::{
        invoice::CriterionAsset,
        locks::{CreatorPubky, PubkyLockResource, ReaderPubky, parse_addressed_lock_resource},
        receiving::{USDT_ENDPOINT, UsdtAddress},
    },
    http::{
        marketplace_lifecycle::marketplace_lifecycle_router,
        marketplace_status::marketplace_status_router,
    },
    persistence::{
        AtomicInvoiceInput, InvoicePayloadFactory, InvoicePayloads, InvoiceStore,
        MarketplaceActivationInput, MarketplacePreparationInput,
        MarketplacePreparationPayloadFactory, MarketplacePreparationPayloads,
        MarketplacePreparationStore, PersistenceError, ProviderV2AtomicInvoiceInput,
        UndeliveredRequest, identity_key,
    },
    seller_app::SellerAppError,
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_orders::SellerOrders,
    workers::observer::{observe_marketplace_once_at, observe_once_at},
};
use pubky_dispatch::limits::Limits;
use pubky_dispatch_client::app::{OpBatch, OutgoingMessage};
use serde_json::{Map, Value};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{
    common::{
        self,
        marketplace_rig::{Batch, USDT_ADDRESS, post, signed_auth},
    },
    sellers::{Buyer, SellerWallet, World, soon, until_held_back},
};

pub const BITCOIN: &str = "btc-regtest-p2wpkh";
pub const HOUR: Duration = Duration::from_secs(60 * 60);
pub const AMOUNT: u64 = 100;

/// An order over 100 sats. Its reference names the test's order, not a real one.
struct Order<'a>(&'a ReaderPubky, &'a str);

impl MarketplacePreparationPayloadFactory for Order<'_> {
    fn for_child_index(
        &self,
        index: i64,
        _: &str,
    ) -> Result<MarketplacePreparationPayloads, PersistenceError> {
        InvoicePayloadFactory::for_child_index(self, index, "").map(|order| {
            MarketplacePreparationPayloads {
                payment_request_intent: order.payment_request_intent,
            }
        })
    }
}

impl InvoicePayloadFactory for Order<'_> {
    fn for_child_index(&self, _: i64, _: &str) -> Result<InvoicePayloads, PersistenceError> {
        Ok(InvoicePayloads {
            payment_request_intent: common::payment_intent_with_reference(
                self.0,
                address(self.1),
                self.1.to_owned(),
            ),
        })
    }
}

/// An order over 100 sats with the reference of another one, and an address of its own.
struct RepeatedOrder<'a>(&'a ReaderPubky, &'a str, &'a str);

impl MarketplacePreparationPayloadFactory for RepeatedOrder<'_> {
    fn for_child_index(
        &self,
        _: i64,
        _: &str,
    ) -> Result<MarketplacePreparationPayloads, PersistenceError> {
        Ok(MarketplacePreparationPayloads {
            payment_request_intent: common::payment_intent_with_reference(
                self.0,
                address(self.2),
                self.1.to_owned(),
            ),
        })
    }
}

/// The same order over 5 USDT, which can be paid with 100 sats too, or in USDT alone.
struct UsdtOrder<'a> {
    buyer: &'a ReaderPubky,
    reference: &'a str,
    bitcoin: bool,
}

impl MarketplacePreparationPayloadFactory for UsdtOrder<'_> {
    fn for_child_index(
        &self,
        _: i64,
        _: &str,
    ) -> Result<MarketplacePreparationPayloads, PersistenceError> {
        let usdt = UsdtAddress::try_from(USDT_ADDRESS.to_owned()).unwrap();
        let bitcoin = serde_json::json!({"value": address(self.reference)});
        let bitcoin = self.bitcoin.then_some((BITCOIN, bitcoin));
        let endpoints = bitcoin
            .into_iter()
            .chain([(USDT_ENDPOINT, usdt.endpoint())]);
        let endpoints: Vec<_> = endpoints
            .map(|(identifier, payload)| {
                (
                    paykit_lib::PaymentEndpointIdentifier::new(identifier).unwrap(),
                    paykit_lib::PaymentEndpointPayload::new(payload.to_string()),
                )
            })
            .collect();
        let terms = PaymentRequestTerms::builder(
            paykit_lib::PaymentAmount::new("5.000000", "usdt").unwrap(),
            paykit_lib::PaymentReference::new(self.reference).unwrap(),
            endpoints
                .iter()
                .map(|(identifier, _)| identifier.clone())
                .collect(),
        )
        .required_app_id(Some(common::app_id()))
        .payment_endpoints(Some(endpoints.into_iter().collect()))
        .conversion(self.bitcoin.then(|| PaymentConversion::Fixed {
            rates: vec![ConversionRate {
                asset: "btc".into(),
                value: "0.0000002".into(),
            }],
        }))
        .build()
        .unwrap();
        let buyer = self.buyer.to_string();
        Ok(MarketplacePreparationPayloads {
            payment_request_intent: DeliveryIntentV1::payment_request(
                buyer,
                common::app_id(),
                &terms,
            )
            .unwrap(),
        })
    }
}

impl InvoicePayloadFactory for UsdtOrder<'_> {
    fn for_child_index(&self, index: i64, _: &str) -> Result<InvoicePayloads, PersistenceError> {
        MarketplacePreparationPayloadFactory::for_child_index(self, index, "").map(|order| {
            InvoicePayloads {
                payment_request_intent: order.payment_request_intent,
            }
        })
    }
}

/// The server's records of the Shop's orders.
pub fn shop(world: &World) -> MarketplacePreparationStore {
    MarketplacePreparationStore::new(world.database.pool(), Arc::clone(&world.crypto))
}

/// What an order costs, in the smallest unit of its currency.
type Price = (u64, CriterionAsset);
const SATS: Price = (AMOUNT, CriterionAsset::Btc);
const DOLLARS: Price = (5_000_000, CriterionAsset::Usdt);

/// Prepares a Shop order.
pub async fn prepared_order(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    reference: &str,
) -> Uuid {
    let order = Order(&buyer.reader, reference);
    prepare(
        world, creator, buyer, reference, reference, SATS, HOUR, &order,
    )
    .await
}

/// Activates a Shop order with the reference of an earlier one, as from before every order had to
/// have its own. `name` tells the two apart.
pub async fn repeated_order(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    reference: &str,
    name: &str,
) -> Uuid {
    let order = RepeatedOrder(&buyer.reader, reference, name);
    let id = prepare(world, creator, buyer, reference, name, SATS, HOUR, &order).await;
    let reference = world
        .crypto
        .payment_request_proposal_lookup_hash(reference.as_bytes());
    let earlier: Vec<Uuid> = sqlx::query_scalar(
        "UPDATE outbox SET proposal_lookup_hash = SHA256(proposal_lookup_hash)
         WHERE proposal_lookup_hash = $1 RETURNING id",
    )
    .bind(reference.as_bytes().as_slice())
    .fetch_all(world.database.pool())
    .await
    .unwrap();
    activate(world, creator, id, SATS).await;
    sqlx::query("UPDATE outbox SET proposal_lookup_hash = $1 WHERE id = ANY($2)")
        .bind(reference.as_bytes().as_slice())
        .bind(earlier)
        .execute(world.database.pool())
        .await
        .unwrap();
    id
}

/// Activates a Shop order that has `window` to be paid.
pub async fn shop_order(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    reference: &str,
    window: Duration,
) -> Uuid {
    let order = Order(&buyer.reader, reference);
    let id = prepare(
        world, creator, buyer, reference, reference, SATS, window, &order,
    )
    .await;
    activate(world, creator, id, SATS).await
}

/// Activates a Shop order over 5 USDT, which [`AMOUNT`] sats pay as well.
pub async fn usdt_order(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    reference: &str,
) -> Uuid {
    order_in_usdt(world, creator, buyer, reference, true).await
}

/// Activates a Shop order over 5 USDT that can't be paid in Bitcoin.
pub async fn usdt_only_order(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    reference: &str,
) -> Uuid {
    order_in_usdt(world, creator, buyer, reference, false).await
}

async fn order_in_usdt(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    reference: &str,
    bitcoin: bool,
) -> Uuid {
    let order = UsdtOrder {
        buyer: &buyer.reader,
        reference,
        bitcoin,
    };
    let id = prepare(
        world, creator, buyer, reference, reference, DOLLARS, HOUR, &order,
    )
    .await;
    activate(world, creator, id, DOLLARS).await
}

#[allow(clippy::too_many_arguments)]
async fn prepare(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    reference: &str,
    operation_id: &str,
    (amount, asset): Price,
    window: Duration,
    payloads: &dyn MarketplacePreparationPayloadFactory,
) -> Uuid {
    let prepared = shop(world)
        .prepare(MarketplacePreparationInput {
            creator,
            reader: &buyer.reader,
            reference,
            operation_id,
            request_binding: operation_id.as_bytes(),
            amount,
            asset,
            payment_window_seconds: window.as_secs(),
            prepare_ttl_seconds: 60,
            prepare_deadline: common::deadline_after(60),
            payloads,
        })
        .await
        .unwrap();
    prepared.invoice_id()
}

async fn activate(
    world: &World,
    creator: &CreatorPubky,
    invoice_id: Uuid,
    (amount, asset): Price,
) -> Uuid {
    let activated = shop(world)
        .activate(MarketplaceActivationInput {
            creator,
            invoice_id,
            amount,
            asset,
        })
        .await
        .unwrap();
    activated.unwrap().invoice_id()
}

/// The answer to a request that the Shop's server makes about an order, such as `cancel`.
pub async fn ask(
    world: &World,
    creator: &CreatorPubky,
    id: Uuid,
    request: &str,
) -> (StatusCode, Value) {
    let key = SigningKey::from_bytes(&[11; 32]);
    let store = Arc::new(shop(world));
    let lifecycle = MarketplaceLifecycleService::new(Arc::clone(&store) as _);
    let router = marketplace_lifecycle_router(Arc::new(lifecycle))
        .merge(marketplace_status_router(Arc::new(
            MarketplaceStatusService::new(store),
        )))
        .layer(Extension(signed_auth(&key)));
    let path = format!("/marketplace/payment-requests/{request}");
    let mut body = serde_json::json!({"creator": creator.to_string(), "invoice_id": id});
    if request == "resolve" {
        body["outcome"] = "abandoned".into();
    }
    let (status, answer) = post(&router, &key, &path, body).await;
    (status, serde_json::from_slice(&answer).unwrap())
}

/// Resolves a Marketplace order with an explicit business outcome.
pub async fn resolve_with(
    world: &World,
    creator: &CreatorPubky,
    id: Uuid,
    outcome: &str,
) -> (StatusCode, Value) {
    let key = SigningKey::from_bytes(&[11; 32]);
    let store = Arc::new(shop(world));
    let lifecycle = MarketplaceLifecycleService::new(Arc::clone(&store) as _);
    let router = marketplace_lifecycle_router(Arc::new(lifecycle))
        .merge(marketplace_status_router(Arc::new(
            MarketplaceStatusService::new(store),
        )))
        .layer(Extension(signed_auth(&key)));
    let path = "/marketplace/payment-requests/resolve";
    let body = serde_json::json!({
        "creator": creator.to_string(),
        "invoice_id": id,
        "outcome": outcome,
    });
    let (status, answer) = post(&router, &key, path, body).await;
    (status, serde_json::from_slice(&answer).unwrap())
}

/// The states of an order's request and payment, as the Shop sees them.
pub async fn shop_status(world: &World, creator: &CreatorPubky, id: Uuid) -> [Value; 2] {
    let (status, answer) = ask(world, creator, id, "status").await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    ["request_state", "payment_state"].map(|field| answer[field].clone())
}

pub fn lock(creator: &CreatorPubky, last: char) -> PubkyLockResource {
    parse_addressed_lock_resource(&format!(
        "{creator}/pub/app.locks/000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RF{last}.json"
    ))
    .unwrap()
}

/// The server's records of the invoices of Locks.
pub fn invoices(world: &World) -> InvoiceStore {
    InvoiceStore::new(world.database.pool(), Arc::clone(&world.crypto))
}

pub async fn locks_order(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    lock: &PubkyLockResource,
    reference: &str,
) -> Uuid {
    let order = Order(&buyer.reader, reference);
    locks_invoice(world, creator, buyer, lock, reference, &order).await
}

/// As [`locks_order`], over 5 USDT, which [`AMOUNT`] sats pay as well.
pub async fn locks_usdt_order(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    lock: &PubkyLockResource,
    reference: &str,
) -> Uuid {
    let order = UsdtOrder {
        buyer: &buyer.reader,
        reference,
        bitcoin: true,
    };
    locks_invoice(world, creator, buyer, lock, reference, &order).await
}

async fn locks_invoice(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    lock: &PubkyLockResource,
    reference: &str,
    payloads: &dyn InvoicePayloadFactory,
) -> Uuid {
    invoices(world)
        .create_atomic(AtomicInvoiceInput {
            creator,
            reader: &buyer.reader,
            bundle_binding: reference.as_bytes(),
            lock_resource_binding: lock.to_string().as_bytes(),
            payment_request_binding: reference.as_bytes(),
            invoice_payloads: payloads,
            proposal_acceptance_seconds: 30 * 60,
            payment_window_seconds: 60 * 60,
        })
        .await
        .unwrap()
        .invoice_id()
}

/// As [`locks_order`], with a deadline and a number of confirmations that Locks sets.
pub async fn locks_order_v2(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    lock: &PubkyLockResource,
    reference: &str,
    minimum_confirmations: u8,
) -> Uuid {
    let order = Order(&buyer.reader, reference);
    let minimum = minimum_confirmations;
    locks_invoice_v2(world, creator, buyer, lock, reference, minimum, &order).await
}

/// As [`locks_usdt_order`], with a deadline that Locks sets.
pub async fn locks_usdt_order_v2(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    lock: &PubkyLockResource,
    reference: &str,
) -> Uuid {
    let order = UsdtOrder {
        buyer: &buyer.reader,
        reference,
        bitcoin: true,
    };
    locks_invoice_v2(world, creator, buyer, lock, reference, 1, &order).await
}

async fn locks_invoice_v2(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    lock: &PubkyLockResource,
    reference: &str,
    minimum_confirmations: u8,
    payloads: &dyn InvoicePayloadFactory,
) -> Uuid {
    let request = world.crypto.lookup_hash(reference.as_bytes());
    invoices(world)
        .create_provider_v2_atomic(ProviderV2AtomicInvoiceInput {
            creator,
            reader: &buyer.reader,
            bundle_binding: reference.as_bytes(),
            lock_resource_binding: lock.to_string().as_bytes(),
            request_hash: *request.as_bytes(),
            deadline: (now() + HOUR).replace_nanosecond(0).unwrap(),
            minimum_confirmations,
            invoice_payloads: payloads,
        })
        .await
        .unwrap()
        .invoice_id()
}

/// The state of an order's request, and what the buyer has answered.
pub async fn order(world: &World, id: Uuid) -> (String, Option<String>) {
    sqlx::query_as(
        "SELECT outbox.status, lifecycle.request_state
         FROM outbox LEFT JOIN payment_request_lifecycles lifecycle
           ON lifecycle.sdk_payment_request_id = ENCODE(outbox.request_hash, 'hex')
         WHERE COALESCE(outbox.marketplace_preparation_id, outbox.invoice_id) = $1",
    )
    .bind(id)
    .fetch_one(world.database.pool())
    .await
    .unwrap()
}

pub async fn assert_order(world: &World, id: Uuid, status: &str, answer: Option<&str>) {
    let expected = (status.to_owned(), answer.map(str::to_owned));
    assert_eq!(order(world, id).await, expected);
}

/// Waits until a served order gets there.
pub async fn wait_for(world: &World, id: Uuid, status: &str, answer: Option<&str>) {
    let expected = (status.to_owned(), answer.map(str::to_owned));
    let wait = async {
        while order(world, id).await != expected {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(30), wait).await;
    if waited.is_err() {
        panic!("{:?}, not {expected:?}", order(world, id).await);
    }
}

pub fn references(requests: &[RequestView]) -> Vec<&str> {
    let mut references: Vec<_> = requests
        .iter()
        .map(|request| request.payment_reference.as_str())
        .collect();
    references.sort_unstable();
    references
}

/// Lets the buyers pay with this kind of payment.
pub fn pay_with(world: &World, endpoint: &str) {
    let endpoint = PaymentEndpointIdentifier::new(endpoint).unwrap();
    world.rail.set_endpoint_identifiers(vec![endpoint]);
}

/// The server's sender. What a call leaves to the buyers' tasks is done as well once it returns.
#[derive(Clone)]
pub struct Orders(Arc<SellerOrders>);

impl Orders {
    pub fn new(feeds: Arc<SellerFeeds>) -> Self {
        Self(Arc::new(SellerOrders::new(feeds)))
    }

    /// Reads the seller's feed, and then what has waited there until its sender was looked up. Returns
    /// whether that was all of it.
    pub async fn read(&self, creator: &CreatorPubky) -> bool {
        self.feeds().read(creator).await.unwrap();
        self.feeds().wait_until_sent().await;
        self.feeds().read(creator).await.unwrap().0
    }

    pub async fn send(&self, creator: &CreatorPubky) -> Result<(), SellerFeedError> {
        let sent = self.0.send(creator).await;
        self.feeds().wait_until_sent().await;
        sent
    }

    pub async fn send_again(
        &self,
        creator: &CreatorPubky,
        waiting: Vec<UndeliveredRequest>,
    ) -> Result<(), SellerFeedError> {
        let sent = self.0.send_again(creator, waiting).await;
        self.feeds().wait_until_sent().await;
        sent
    }

    pub async fn give(&self, creator: &CreatorPubky) -> Result<(), SellerFeedError> {
        let given = self.0.give(creator).await;
        self.feeds().wait_until_sent().await;
        given
    }
}

impl Deref for Orders {
    type Target = Arc<SellerOrders>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// A connected seller, a buyer who has allowed them, and the server's sender. The seller has let the
/// buyer in too, so an order's first message is its request.
pub async fn market(world: &World) -> (SellerWallet, Buyer, Orders) {
    market_with(world, Limits::default()).await
}

/// The same with a seller whose Dispatch has these limits.
pub async fn market_with(world: &World, limits: Limits) -> (SellerWallet, Buyer, Orders) {
    pay_with(world, BITCOIN);
    let mut seller = world.seller_on("seller", 0, limits).await;
    world.connect(&mut seller).await;
    let mut buyer = world.buyer("buyer").await;
    buyer.allow(&seller).await;
    let key = identity_key(&buyer.reader).unwrap();
    let let_in = world.setups.feeds.with(&seller.creator, move |paykit| {
        let let_in = async move { paykit.app_mut().invite(&key).await };
        Box::pin(async move { Ok(let_in.await.map_err(PaykitError::from)?) })
    });
    let_in.await.unwrap();
    (seller, buyer, orders(world))
}

/// Whether the seller's Dispatch lets a buyer write to them.
pub async fn is_let_in(feeds: &Arc<SellerFeeds>, creator: &CreatorPubky, buyer: &Buyer) -> bool {
    let list = feeds.with(creator, |paykit| {
        let list = async move { paykit.app_mut().allow_list().await };
        Box::pin(async move { Ok(list.await.map_err(PaykitError::from)?) })
    });
    let key = identity_key(&buyer.reader).unwrap();
    let peers = list.await.unwrap().peers;
    peers
        .iter()
        .any(|peer| peer.pubky == key && peer.reply.is_some())
}

pub fn orders(world: &World) -> Orders {
    Orders::new(Arc::clone(&world.setups.feeds))
}

/// Lets two hours pass for every Shop order, more than any of them has to be paid.
pub async fn pass_payment_deadlines(world: &World) {
    sqlx::query(
        "UPDATE marketplace_payment_preparations
         SET prepared_at = prepared_at - INTERVAL '2 hours',
             prepare_expires_at = prepare_expires_at - INTERVAL '2 hours',
             activated_at = activated_at - INTERVAL '2 hours',
             payment_deadline = payment_deadline - INTERVAL '2 hours'",
    )
    .execute(world.database.pool())
    .await
    .unwrap();
}

/// The payment window of every invoice so far ends at this time, however long it was.
pub async fn end_payment_at(world: &World, end: OffsetDateTime) {
    let mut change = world.database.pool().begin().await.unwrap();
    sqlx::query("CREATE TEMPORARY TABLE sooner (id UUID, time_left INTERVAL) ON COMMIT DROP")
        .execute(&mut *change)
        .await
        .unwrap();
    sqlx::query("INSERT INTO sooner SELECT id, payment_deadline - $1 FROM invoices")
        .bind(end)
        .execute(&mut *change)
        .await
        .unwrap();
    for statement in [
        "UPDATE invoices
         SET invoice_created_at = invoice_created_at - time_left,
             proposal_expires_at = proposal_expires_at - time_left,
             payment_deadline = payment_deadline - time_left,
             first_amount_matched_observed_at = first_amount_matched_observed_at - time_left,
             payment_expired_at = payment_expired_at - time_left
         FROM sooner WHERE sooner.id = invoices.id",
        "UPDATE invoice_provider_v2
         SET proposal_expires_at = proposal_expires_at - time_left, deadline = deadline - time_left
         FROM sooner WHERE sooner.id = invoice_id",
        "UPDATE outbox SET usdt_proof_until = usdt_proof_until - time_left
         FROM sooner WHERE sooner.id = invoice_id",
    ] {
        sqlx::query(statement).execute(&mut *change).await.unwrap();
    }
    change.commit().await.unwrap();
}

/// Makes it this time in the buyers' apps. For the server, whose clock can't be set, the deadline
/// of every Shop order comes nearer instead.
pub async fn make_it(world: &World, time: OffsetDateTime) {
    sqlx::query(
        "UPDATE marketplace_payment_preparations
         SET payment_deadline = payment_deadline - MAKE_INTERVAL(secs => $1)",
    )
    .bind((time - now()).as_seconds_f64())
    .execute(world.database.pool())
    .await
    .unwrap();
    let ms = u64::try_from(time.unix_timestamp_nanos() / 1_000_000).unwrap();
    world.dispatch.advance_ms(ms - world.dispatch.now_ms());
}

/// Lets the time pass in which a buyer can accept a request.
pub async fn pass_proposal_expiry(world: &World) {
    sqlx::query(
        "UPDATE payment_request_lifecycles
         SET proposal_expires_at = NOW() - INTERVAL '1 second'",
    )
    .execute(world.database.pool())
    .await
    .unwrap();
}

fn script(reference: &str) -> ScriptBuf {
    ScriptBuf::new_p2wpkh(&WPubkeyHash::hash(reference.as_bytes()))
}

/// The address of the order with this reference.
pub fn address(reference: &str) -> String {
    let address = Address::from_script(&script(reference), Network::Regtest);
    address.unwrap().to_string()
}

/// A buyer's proof that they paid the order with this reference.
pub fn proof(reference: &str) -> Map<String, Value> {
    proof_of(&script(reference))
}

fn proof_of(script: &ScriptBuf) -> Map<String, Value> {
    let script = script.to_hex_string();
    let proof = serde_json::json!({"type": "bitcoin-onchain-script", "script": script});
    proof.as_object().unwrap().clone()
}

/// The script of the address that a buyer's app reads from an endpoint: the payload is the
/// address alone, of the network and the type that the identifier names. `None` if the app can't
/// pay there.
pub fn payable_script(endpoint: &str, payload: &str) -> Option<ScriptBuf> {
    let (network, address_type) = endpoint.strip_prefix("btc-")?.split_once('-')?;
    let network = match network {
        "bitcoin" => Network::Bitcoin,
        "testnet" => Network::Testnet,
        "signet" => Network::Signet,
        "regtest" => Network::Regtest,
        _ => return None,
    };
    let address = payload.parse::<Address<_>>().ok()?;
    let address = address.require_network(network).ok()?;
    (address.address_type()?.to_string() == address_type).then(|| address.script_pubkey())
}

/// The buyer's app is about to pay this request by Bitcoin: its proof will name the address that
/// the request names. Returns that address.
pub fn prove_payment_of(world: &World, request: &RequestView) -> String {
    let RequestDestination::Endpoints(endpoints) = &request.destination else {
        panic!("a request without endpoints");
    };
    let mut payable = endpoints
        .iter()
        .filter_map(|(endpoint, payload)| payable_script(endpoint.as_str(), payload.as_str()));
    let script = payable.next().expect("an address that an app can pay");
    world.rail.set_next_proof(proof_of(&script));
    let address = Address::from_script(&script, Network::Regtest);
    address.unwrap().to_string()
}

/// The buyer pays their only open request in Bitkit. Returns the address they paid.
pub async fn pay_request(world: &World, buyer: &mut Buyer) -> String {
    let address = prove_payment_of(world, &buyer.open_request().await);
    buyer.pay().await;
    address
}

/// A transaction that pays the orders with these references this many sats each.
pub struct Payment<'a>(pub u8, pub &'a [(&'a str, u64)]);

impl Payment<'_> {
    /// The server looks at the chain `at` a time and finds the transaction with this many
    /// confirmations, or `None` once the chain no longer has it. A block has the time of the look.
    pub async fn seen(&self, world: &World, confirmations: Option<u32>, at: OffsetDateTime) {
        let outputs = |targets: &[paykit_server::bitcoin::ObservationTarget]| {
            let mut outputs = Vec::new();
            for (index, (reference, sats)) in (0..).zip(self.1) {
                let address = address(reference);
                if targets.iter().any(|target| target.address() == address) {
                    outputs.push(ObservedOutput {
                        network: BitcoinNetwork::Regtest,
                        address,
                        outpoint: OutPoint::new(Txid::from_byte_array([self.0; 32]), index),
                        sats: *sats,
                        confirmations: confirmations.unwrap_or(0),
                        block_time: confirmations.filter(|&blocks| blocks > 0).map(|_| at),
                        present: confirmations.is_some(),
                    });
                }
            }
            Batch(outputs)
        };
        let network = &BitcoinNetwork::Regtest;
        let shop = shop(world);
        let targets = shop.observation_targets_at(at).await.unwrap();
        observe_marketplace_once_at(&outputs(&targets), &shop, network, &targets, at)
            .await
            .unwrap();
        let locks = invoices(world);
        let targets = locks.observation_targets_at(at).await.unwrap();
        observe_once_at(&outputs(&targets), &locks, network, &targets, at)
            .await
            .unwrap();
    }
}

pub fn now() -> OffsetDateTime {
    OffsetDateTime::now_utc()
}

/// The buyer pays their only open request in their app and proves it. It is the one of the order
/// with this reference.
pub async fn pay(world: &World, buyer: &mut Buyer, reference: &str) {
    let paid = prove_payment_of(world, &buyer.open_request().await);
    assert_eq!(paid, address(reference));
    buyer.pay().await;
}

/// The buyer reports a payment of the order with this reference by a proof that they have changed,
/// as Paykit in their app wouldn't.
pub async fn report_changed(
    seller: &SellerWallet,
    buyer: &mut Buyer,
    reference: &str,
    (endpoint, proof): (&str, Map<String, Value>),
    change: impl FnOnce(&mut PaymentProof),
) {
    let requests = buyer.requests().await;
    let mut requests = requests.into_iter();
    let request = requests.find(|request| request.payment_reference == reference);
    let request = request.expect("a request of this order");
    let label = request.label.expect("a request of a shop");
    let mut proof = PaymentProof {
        attempt_id: AttemptId::from_bytes([1; 16]),
        billing_period: None,
        payment_endpoint_identifier: PaymentEndpointIdentifier::new(endpoint).unwrap(),
        payment_app_id: seller.app_that_sells(&label),
        list_version: None,
        amount: None,
        allowance_id: None,
        label: Some(Label::parse(&label).unwrap()),
        payment_reference: None,
        proof,
    };
    change(&mut proof);
    let body = proof.to_body(1).unwrap();
    let payee = seller.identity.public();
    let mut message = OutgoingMessage::new(payee, "paykit.payment_proof", body);
    message.refs.push(request.request.request_hash);
    buyer.app.app_mut().send(message).await.unwrap();
}

/// The message IDs of the buyer's receipts, by the references of their orders.
pub async fn receipts(buyer: &mut Buyer) -> Vec<(String, String)> {
    let requests = buyer.requests().await;
    let mut receipts: Vec<_> = requests
        .into_iter()
        .filter_map(|request| Some((request.payment_reference, request.receipt?.msg_id)))
        .collect();
    receipts.sort();
    receipts
}

pub async fn receipted(buyer: &mut Buyer) -> Vec<String> {
    let receipts = receipts(buyer).await;
    receipts.into_iter().map(|(order, _)| order).collect()
}

pub async fn owed(world: &World, id: Uuid) -> Option<String> {
    sqlx::query_scalar(
        "SELECT owed FROM outbox WHERE COALESCE(marketplace_preparation_id, invoice_id) = $1",
    )
    .bind(id)
    .fetch_one(world.database.pool())
    .await
    .unwrap()
}

/// The order's receipt didn't get through at first. Now it is on its way again, and the buyer's Dispatch
/// hasn't answered yet.
pub async fn hold_up_receipt(world: &World, orders: &Orders, creator: &CreatorPubky, id: Uuid) {
    world.dispatch.unreachable("POST", "/inbox");
    orders.give(creator).await.unwrap();
    assert_eq!(world.dispatch.faults_left(), 0);
    pass_pause(world).await;
    world.dispatch.hold_back("POST", "/inbox");
    let given = soon("a try", SellerOrders::give(orders, creator)).await;
    given.unwrap();
    until_held_back(world).await;
    assert!(!is_due(world, id).await);
}

/// The server tries the order again before the buyer's Dispatch answers, and they get one receipt.
pub async fn assert_one_receipt(
    world: &World,
    orders: &Orders,
    creator: &CreatorPubky,
    buyer: &mut Buyer,
    id: Uuid,
) {
    assert!(is_due(world, id).await);
    let given = soon("another try", SellerOrders::give(orders, creator)).await;
    given.unwrap();
    assert_eq!(owed(world, id).await.as_deref(), Some("receipt"));
    assert!(!is_due(world, id).await);
    assert!(arrivals(buyer).await.is_empty());

    world.dispatch.let_go();
    soon("sending", orders.feeds().wait_until_sent()).await;
    let mut arrived = arrivals(buyer).await;
    pass_pause(world).await;
    orders.give(creator).await.unwrap();
    assert_eq!(owed(world, id).await, None);
    arrived.extend(arrivals(buyer).await);
    let receipts = receipts(buyer).await;
    let receipts: Vec<_> = receipts.into_iter().map(|(_, message)| message).collect();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts, arrived);
}

/// The message IDs of what the buyer's app hasn't read before.
async fn arrivals(buyer: &mut Buyer) -> Vec<String> {
    let mut arrived = Vec::new();
    loop {
        let read = Box::pin(buyer.app.receive(None)).await.unwrap();
        arrived.extend(read.applied);
        if !read.report.more {
            return arrived;
        }
    }
}

/// Whether the server tries now to give the buyer what they are owed.
async fn is_due(world: &World, id: Uuid) -> bool {
    sqlx::query_scalar(
        "SELECT next_attempt_at <= NOW() FROM outbox
         WHERE COALESCE(marketplace_preparation_id, invoice_id) = $1",
    )
    .bind(id)
    .fetch_one(world.database.pool())
    .await
    .unwrap()
}

/// The server as after a restart.
pub fn restarted(world: &World) -> Orders {
    Orders::new(Arc::new(SellerFeeds::new(world.host())))
}

/// Lets the time pass after which the server tries again to give the buyers what they are owed, in
/// the order in which it tried before.
pub async fn pass_pause(world: &World) {
    sqlx::query("UPDATE outbox SET next_attempt_at = next_attempt_at - INTERVAL '1 hour'")
        .execute(world.database.pool())
        .await
        .unwrap();
}

/// The app can't open its record of the seller's only request any more, and doesn't list it. Returns
/// the record's key and what it held.
pub async fn damage_record(world: &World, creator: &CreatorPubky) -> ([u8; 32], Vec<u8>) {
    world.setups.feeds.close_idle(Duration::ZERO);
    let damaged = world.setups.feeds.with(creator, |paykit| {
        Box::pin(async move {
            Box::pin(paykit.receive(None)).await?;
            let record = paykit.payee_activity().await?.entries.remove(0).record;
            let held = paykit.app().shared_record(&record).await?.unwrap();
            write_record(paykit, &record, br#"{"v":99}"#).await?;
            assert_eq!(paykit.payee_activity().await?.len(), 0);
            Ok((record, held.content.value().unwrap().to_vec()))
        })
    });
    damaged.await.unwrap()
}

/// The seller's app can open the `damaged` record again.
pub async fn repair_record(world: &World, creator: &CreatorPubky, damaged: ([u8; 32], Vec<u8>)) {
    let repaired = world.setups.feeds.with(creator, move |paykit| {
        Box::pin(async move { write_record(paykit, &damaged.0, &damaged.1).await })
    });
    repaired.await.unwrap();
}

/// Writes this value into a record that the app holds, as another app of the seller could.
pub async fn write_record(
    paykit: &mut Paykit,
    record: &[u8; 32],
    value: &[u8],
) -> Result<(), SellerAppError> {
    let app = paykit.app_mut();
    let write = app.held_record_op(record, Some(value), Vec::new()).await?;
    app.submit_batch(OpBatch::for_protocol("paykit").entry(write))
        .await?;
    Ok(())
}

/// Waits until this many of the server's statements wait for a lock.
pub async fn waiting(world: &World, statements: i64) {
    let wait = async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_stat_activity
                 WHERE datname = CURRENT_DATABASE() AND wait_event_type = 'Lock'",
            )
            .fetch_one(world.database.pool())
            .await
            .unwrap();
            if waiting >= statements {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(30), wait).await;
    waited.expect("they wait");
}
