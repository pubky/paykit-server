//! The payee's check of a Bitcoin payment proof for Paykit v0.2.
//!
//! A proof names the script of the address that was paid. A request's address belongs to its order
//! alone, so the proof holds once that order is paid by the server's own records, as its status
//! says. It holds only from the order's buyer and for its seller. The address doesn't show who
//! paid, so a payment without a request, which needs that, never gets a receipt.

use std::sync::Arc;

use bitcoin::{Address, AddressType, Network, ScriptBuf};
use paykit_sdk_v02::{PaymentEndpointIdentifier, PaymentEndpointPayload, rail::RailError};
use serde_json::{Map, Value};
use sqlx::PgPool;

use crate::{
    crypto::Crypto,
    persistence::{BitcoinOrder, BitcoinOrders},
};

const PROOF_TYPE: &str = "bitcoin-onchain-script";
/// Separates an on-chain settlement from a Lightning one, which is a payment hash alone.
const ONCHAIN_SETTLEMENT: u8 = 1;

/// Checks payers' proofs against the orders.
pub struct BitcoinProofs {
    orders: BitcoinOrders,
}

impl BitcoinProofs {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>) -> Self {
        Self {
            orders: BitcoinOrders::new(pool, crypto),
        }
    }

    /// The time of the block with the payment of the order, in Unix milliseconds. `None` refuses
    /// the proof. `payload` is what the request offered under the identifier that the proof names,
    /// `payer` the identity that sent the proof, and `payee` the seller's.
    ///
    /// # Errors
    ///
    /// [`RailError::Unavailable`] while the order isn't paid, its records can't be read, or they
    /// don't say when the block was.
    pub async fn verify(
        &self,
        endpoint: &PaymentEndpointIdentifier,
        payload: Option<&PaymentEndpointPayload>,
        proof: &Map<String, Value>,
        payer: &[u8; 32],
        payee: &[u8; 32],
    ) -> Result<Option<u64>, RailError> {
        let Some(address) = payload.and_then(|payload| requested_address(endpoint, payload)) else {
            return Ok(None);
        };
        if paid_script(endpoint, proof) != Some(address.script_pubkey()) {
            return Ok(None);
        }
        let unavailable = |reason: &str| RailError::Unavailable(reason.to_owned());
        let address = address.to_string();
        let order = self.orders.at_address(&address, payer, payee).await;
        let unreadable = "the order can't be read";
        match order.map_err(|_| unavailable(unreadable))? {
            None => Ok(None),
            Some(BitcoinOrder::Unpaid) => Err(unavailable("the order isn't paid yet")),
            Some(BitcoinOrder::Paid { block_time }) => {
                let at = block_time.ok_or_else(|| unavailable("the block's time isn't known"))?;
                let at_ms = at.unix_timestamp_nanos() / 1_000_000;
                let at_ms = u64::try_from(at_ms).map_err(|_| unavailable(unreadable))?;
                Ok(Some(at_ms))
            }
        }
    }
}

/// Whether a proof names the address in `payload`, which the request offered under `endpoint`.
pub fn fits(
    endpoint: &PaymentEndpointIdentifier,
    payload: &PaymentEndpointPayload,
    proof: &Map<String, Value>,
) -> bool {
    requested_address(endpoint, payload)
        .is_some_and(|address| paid_script(endpoint, proof) == Some(address.script_pubkey()))
}

/// The settlement a proof names: the address, whatever payment reached it.
pub fn settlement_id(
    endpoint: &PaymentEndpointIdentifier,
    proof: &Map<String, Value>,
) -> Option<Vec<u8>> {
    let script = paid_script(endpoint, proof)?;
    Some([&[ONCHAIN_SETTLEMENT], script.as_bytes()].concat())
}

/// Whether an endpoint is a Bitcoin address, on any of its networks.
pub fn is_bitcoin(endpoint: &PaymentEndpointIdentifier) -> bool {
    named_address(endpoint).is_some()
}

/// The network and the type of the addresses that an identifier such as `btc-bitcoin-p2wpkh`
/// stands for.
fn named_address(endpoint: &PaymentEndpointIdentifier) -> Option<(Network, AddressType)> {
    let (network, address_type) = endpoint.as_str().strip_prefix("btc-")?.split_once('-')?;
    let network = match network {
        "bitcoin" => Network::Bitcoin,
        "testnet" => Network::Testnet,
        "signet" => Network::Signet,
        "regtest" => Network::Regtest,
        _ => return None,
    };
    let address_type = match address_type {
        "p2wpkh" => AddressType::P2wpkh,
        "p2tr" => AddressType::P2tr,
        "p2sh" => AddressType::P2sh,
        "p2pkh" => AddressType::P2pkh,
        _ => return None,
    };
    Some((network, address_type))
}

/// The address that a request offers. The payload is the address alone.
fn requested_address(
    endpoint: &PaymentEndpointIdentifier,
    payload: &PaymentEndpointPayload,
) -> Option<Address> {
    let (network, address_type) = named_address(endpoint)?;
    let address = payload.as_str().parse::<Address<_>>().ok()?;
    let address = address.require_network(network).ok()?;
    (address.address_type() == Some(address_type)).then_some(address)
}

/// The script a proof names; `None` for a proof that isn't spelled as Paykit defines it. Other
/// members, such as the transaction, are only hints, so nothing reads them.
fn paid_script(
    endpoint: &PaymentEndpointIdentifier,
    proof: &Map<String, Value>,
) -> Option<ScriptBuf> {
    let (network, address_type) = named_address(endpoint)?;
    if proof.get("type")?.as_str()? != PROOF_TYPE {
        return None;
    }
    let script = proof.get("script")?.as_str()?;
    let lower_hex = |digit| matches!(digit, b'0'..=b'9' | b'a'..=b'f');
    if !script.bytes().all(lower_hex) {
        return None;
    }
    let script = ScriptBuf::from_hex(script).ok()?;
    let address = Address::from_script(&script, network).ok()?;
    (address.address_type() == Some(address_type)).then_some(script)
}
