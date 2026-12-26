//! A payer's Bitcoin proof for Paykit v0.2 holds exactly while the order's status says paid, and
//! only from its buyer and for its seller.

use std::str::FromStr;

use bitcoin::Address;
use common::marketplace_rig::{
    BOTH_RAILS, Batch, PREPARE, REFERENCE, Rig, crypto, invoice_id, json, outpoint, rig,
};
use paykit_sdk_v02::{PaymentEndpointIdentifier, PaymentEndpointPayload, rail::RailError};
use paykit_server::{
    application::payment_request_status::PaymentRequestStatusOperations,
    bitcoin::ObservedOutput,
    bitcoin_proof::BitcoinProofs,
    config::BitcoinNetwork,
    domain::{
        locks::{BundleId, CreatorPubky, parse_bundle_id, parse_creator, parse_reader},
        receiving::BitcoinAccount,
    },
    persistence::{
        AtomicInvoiceInput, InvoicePayloadFactory, InvoicePayloads, InvoiceStore, PersistenceError,
        SellerApps, identity_key, run_migrations,
    },
    workers::observer::{observe_marketplace_once_at, observe_once_at},
};
use paykit_server_e2e::postgres::TestDatabase;
use serde_json::{Map, Value};
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};

mod common;

const CREATOR: &str = common::marketplace_rig::CREATOR;
const BUYER: &str = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
const BUNDLE: &str = "000G40R40M30E209185GR38E1W";
const LOCKS_ADDRESS: &str = "bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4";
/// An address that no order has.
const UNKNOWN_ADDRESS: &str = "bc1qar0srrr7xfkvy5l643lydnw9re59gtzzwf5mdq";

/// An active order, of the Shop or of Locks.
trait Order {
    /// Whether a payment that the server has first seen after the deadline counts by the time of its
    /// block.
    const COUNTS_BY_ITS_BLOCK: bool;

    fn address(&self) -> &str;
    /// The exact amount in satoshis.
    fn amount(&self) -> u64;
    fn payment_deadline(&self) -> OffsetDateTime;
    fn proofs(&self) -> BitcoinProofs;
    async fn observe(&self, output: ObservedOutput, at: OffsetDateTime);
    /// What the status answer says to the Shop or to Locks.
    async fn is_paid(&self) -> bool;

    /// Asks about the proof of a payment to the order's address, from its buyer.
    async fn check(&self) -> Result<Option<u64>, RailError> {
        self.check_between(&buyer(), &seller()).await
    }

    async fn check_between(
        &self,
        payer: &[u8; 32],
        payee: &[u8; 32],
    ) -> Result<Option<u64>, RailError> {
        let (endpoint, payload, proof) = proof_of(self.address());
        let proofs = self.proofs();
        proofs
            .verify(&endpoint, Some(&payload), &proof, payer, payee)
            .await
    }
}

/// The identity key of the seller of every order here.
fn seller() -> [u8; 32] {
    identity_key(&parse_creator(CREATOR).unwrap()).unwrap()
}

/// The identity key of the buyer of every order here.
fn buyer() -> [u8; 32] {
    identity_key(&parse_reader(BUYER).unwrap()).unwrap()
}

/// The endpoint a request offers at `address`, and a payer's proof for it.
fn proof_of(
    address: &str,
) -> (
    PaymentEndpointIdentifier,
    PaymentEndpointPayload,
    Map<String, Value>,
) {
    let script = Address::from_str(address).unwrap().assume_checked();
    let script = script.script_pubkey().to_hex_string();
    let proof = serde_json::json!({"type": "bitcoin-onchain-script", "script": script});
    (
        PaymentEndpointIdentifier::new("btc-bitcoin-p2wpkh").unwrap(),
        PaymentEndpointPayload::new(address).unwrap(),
        proof.as_object().unwrap().clone(),
    )
}

fn is_unsure(answer: &Result<Option<u64>, RailError>) -> bool {
    matches!(answer, Err(RailError::Unavailable(_)))
}

fn unix_ms(at: OffsetDateTime) -> u64 {
    u64::try_from(at.unix_timestamp_nanos() / 1_000_000).unwrap()
}

struct ShopOrder {
    rig: Rig,
    invoice: String,
    address: String,
    payment_deadline: OffsetDateTime,
}

impl ShopOrder {
    async fn create() -> Self {
        let rig = rig(BOTH_RAILS, true).await;
        let order = serde_json::json!({
            "creator": CREATOR,
            "reader": BUYER,
            "reference": REFERENCE,
            "operation_id": "order",
            "amount": "500",
            "asset": "USD",
            "accepted_assets": ["BTC", "USDT"],
            "payment_window_seconds": 1_800,
        });
        let (_, prepared) = rig.post(PREPARE, order).await;
        let invoice = invoice_id(&prepared);
        let (_, activated) = rig.activate(&invoice, "500", "USD").await;
        let deadline = json(&activated)["payment_deadline"].clone();
        let targets = rig.store.observation_targets().await.unwrap();
        Self {
            address: targets[0].address().to_owned(),
            payment_deadline: OffsetDateTime::parse(deadline.as_str().unwrap(), &Rfc3339).unwrap(),
            invoice,
            rig,
        }
    }
}

impl Order for ShopOrder {
    const COUNTS_BY_ITS_BLOCK: bool = false;

    fn address(&self) -> &str {
        &self.address
    }

    fn amount(&self) -> u64 {
        6_173
    }

    fn payment_deadline(&self) -> OffsetDateTime {
        self.payment_deadline
    }

    fn proofs(&self) -> BitcoinProofs {
        BitcoinProofs::new(self.rig.database.pool(), crypto())
    }

    async fn observe(&self, output: ObservedOutput, at: OffsetDateTime) {
        let targets = self.rig.store.observation_targets_at(at).await.unwrap();
        observe_marketplace_once_at(
            &Batch(vec![output]),
            &self.rig.store,
            &BitcoinNetwork::Mainnet,
            &targets,
            at,
        )
        .await
        .unwrap();
    }

    async fn is_paid(&self) -> bool {
        let status = self.rig.status(&self.invoice).await;
        let bitcoin = &status["bitcoin"];
        bitcoin["paid_on_time"] == true && bitcoin["confirmations"] != 0
    }
}

struct LocksOrder {
    database: TestDatabase,
    store: InvoiceStore,
    creator: CreatorPubky,
    bundle: BundleId,
    payment_deadline: OffsetDateTime,
}

struct LocksPayloads;

impl InvoicePayloadFactory for LocksPayloads {
    fn for_child_index(
        &self,
        _child_index: i64,
        _: &str,
    ) -> Result<InvoicePayloads, PersistenceError> {
        let reader = parse_reader(BUYER).unwrap();
        Ok(InvoicePayloads {
            payment_request_intent: common::payment_intent(&reader, LOCKS_ADDRESS.to_owned()),
        })
    }
}

impl LocksOrder {
    async fn create() -> Self {
        let database = TestDatabase::create().await;
        run_migrations(database.pool()).await.unwrap();
        let creator = parse_creator(CREATOR).unwrap();
        SellerApps::new(database.pool(), crypto())
            .add_seller(
                &creator,
                Some(BitcoinAccount {
                    xpub: "xpub".to_owned().into(),
                    account_index: 0,
                }),
                None,
            )
            .await
            .unwrap();
        let store = InvoiceStore::new(database.pool(), crypto());
        let created = store
            .create_atomic(AtomicInvoiceInput {
                creator: &creator,
                reader: &parse_reader(BUYER).unwrap(),
                bundle_binding: BUNDLE.as_bytes(),
                lock_resource_binding: b"lock",
                payment_request_binding: b"request",
                invoice_payloads: &LocksPayloads,
                proposal_acceptance_seconds: 60,
                payment_window_seconds: 1_800,
            })
            .await
            .unwrap();
        // The status says nothing about an order whose request has no state yet.
        sqlx::query(
            "INSERT INTO payment_request_lifecycles (
                 invoice_id, sdk_payment_request_id, request_state, state_event_id,
                 last_stream_item_id, last_outbound_message_id, last_event_at
             ) VALUES ($1, $2, 'accepted', $3, 1, 1, clock_timestamp())",
        )
        .bind(created.invoice_id())
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(uuid::Uuid::new_v4().to_string())
        .execute(database.pool())
        .await
        .unwrap();
        let bundle = parse_bundle_id(BUNDLE).unwrap();
        let status = PaymentRequestStatusOperations::lookup(&store, &creator, &bundle).await;
        Self {
            payment_deadline: status.unwrap().unwrap().payment_deadline(),
            database,
            store,
            creator,
            bundle,
        }
    }
}

impl Order for LocksOrder {
    const COUNTS_BY_ITS_BLOCK: bool = true;

    fn address(&self) -> &str {
        LOCKS_ADDRESS
    }

    fn amount(&self) -> u64 {
        100
    }

    fn payment_deadline(&self) -> OffsetDateTime {
        self.payment_deadline
    }

    fn proofs(&self) -> BitcoinProofs {
        BitcoinProofs::new(self.database.pool(), crypto())
    }

    async fn observe(&self, output: ObservedOutput, at: OffsetDateTime) {
        let targets = self.store.observation_targets_at(at).await.unwrap();
        observe_once_at(
            &Batch(vec![output]),
            &self.store,
            &BitcoinNetwork::Mainnet,
            &targets,
            at,
        )
        .await
        .unwrap();
    }

    async fn is_paid(&self) -> bool {
        let status =
            PaymentRequestStatusOperations::lookup(&self.store, &self.creator, &self.bundle).await;
        let bitcoin = status.unwrap().unwrap().bitcoin();
        bitcoin.is_some_and(|bitcoin| bitcoin.paid_on_time && bitcoin.confirmations > 0)
    }
}

/// Each thing that can happen to an order's payment, one after the other.
async fn assert_proof_follows_the_status<O: Order>(order: &O) {
    let deadline = order.payment_deadline();
    let in_time = deadline - Duration::minutes(10);
    let late = deadline + Duration::minutes(10);
    let required = order.amount();
    let nothing = is_unsure(&order.check().await) && !order.is_paid().await;
    assert!(nothing, "nothing arrived yet");

    // The output, its amount and the time of its block, or none once the chain no longer has it.
    // Then when the server looks, and whether the order is paid.
    let no_block = Some(None);
    let block = late - Duration::minutes(1);
    let next_block = late + Duration::minutes(5);
    for (what, output, sats, found, at, paid) in [
        (
            "too little",
            1,
            required - 1,
            Some(Some(in_time)),
            in_time,
            false,
        ),
        ("no block yet", 2, required, no_block, in_time, false),
        ("late block", 2, required, Some(Some(block)), late, true),
        ("block undone", 2, required, None, late, false),
        (
            "next block",
            2,
            required,
            Some(Some(next_block)),
            late,
            true,
        ),
        (
            "another next block",
            2,
            required,
            Some(Some(block)),
            late,
            true,
        ),
        ("back in no block", 2, required, no_block, late, false),
        ("undone for good", 2, required, None, late, false),
        (
            "another one late",
            3,
            required,
            Some(Some(block)),
            late,
            false,
        ),
        (
            "a last one from before",
            4,
            required,
            Some(Some(in_time)),
            late,
            O::COUNTS_BY_ITS_BLOCK,
        ),
    ] {
        let block_time = found.flatten();
        let output = ObservedOutput {
            network: BitcoinNetwork::Mainnet,
            address: order.address().to_owned(),
            outpoint: outpoint(output),
            sats,
            confirmations: block_time.is_some().into(),
            block_time,
            present: found.is_some(),
        };
        order.observe(output, at).await;
        // Nobody sent a proof for this answer.
        assert_eq!(order.is_paid().await, paid, "{what}");
        let answer = order.check().await;
        if paid {
            assert_eq!(answer, Ok(block_time.map(unix_ms)), "{what}");
            let (buyer, seller, another) = (&buyer(), &seller(), &[7; 32]);
            for (payer, payee) in [(another, seller), (buyer, another), (seller, buyer)] {
                let answer = order.check_between(payer, payee).await;
                assert_eq!(answer, Ok(None), "{what}");
            }
        } else {
            assert!(is_unsure(&answer), "{what}: {answer:?}");
        }
    }

    // The books were read, and nothing was ever to be paid there.
    let (endpoint, payload, proof) = proof_of(UNKNOWN_ADDRESS);
    let proofs = order.proofs();
    let answer = proofs
        .verify(&endpoint, Some(&payload), &proof, &buyer(), &seller())
        .await;
    assert_eq!(answer, Ok(None));
}

#[tokio::test]
async fn a_proof_of_a_shop_order_holds_while_its_status_says_paid() {
    let order = ShopOrder::create().await;
    assert_proof_follows_the_status(&order).await;
    order.rig.cleanup().await;
}

#[tokio::test]
async fn a_proof_of_a_locks_order_holds_while_its_status_says_paid() {
    let order = LocksOrder::create().await;
    assert_proof_follows_the_status(&order).await;
    order.database.cleanup().await;
}

#[tokio::test]
async fn a_proof_of_one_order_is_refused_for_another() {
    let order = ShopOrder::create().await;
    let paid_at = order.payment_deadline() - Duration::minutes(10);
    let block_time = paid_at - Duration::minutes(1);
    let output = ObservedOutput {
        network: BitcoinNetwork::Mainnet,
        address: order.address().to_owned(),
        outpoint: outpoint(1),
        sats: order.amount(),
        confirmations: 1,
        block_time: Some(block_time),
        present: true,
    };
    order.observe(output, paid_at).await;
    assert_eq!(order.check().await, Ok(Some(unix_ms(block_time))));

    let (endpoint, _, proof) = proof_of(order.address());
    let (_, another, _) = proof_of(LOCKS_ADDRESS);
    let proofs = order.proofs();
    let answer = proofs
        .verify(&endpoint, Some(&another), &proof, &buyer(), &seller())
        .await;
    assert_eq!(answer, Ok(None));
    order.rig.cleanup().await;
}
