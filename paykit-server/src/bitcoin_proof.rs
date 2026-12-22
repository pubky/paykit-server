//! The payee's check of a Bitcoin payment proof for Paykit v0.2.
//!
//! A proof names the script of the address that was paid. A request's address belongs to its order
//! alone, so the proof holds once that order is paid by the server's own records, as its status
//! says. It holds only from the order's buyer and for its seller. The address doesn't show who
//! paid, so a payment without a request, which needs that, never gets a receipt.

use std::{str::FromStr, sync::Arc};

use bitcoin::{Address, ScriptBuf};
use paykit_sdk_v02::{PaymentEndpointPayload, rail::RailError};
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
    /// the proof. `payload` is the endpoint that the request offered, `payer` the identity that
    /// sent the proof, and `payee` the seller's.
    ///
    /// # Errors
    ///
    /// [`RailError::Unavailable`] while the order isn't paid, its records can't be read, or they
    /// don't say when the block was.
    pub async fn verify(
        &self,
        payload: Option<&PaymentEndpointPayload>,
        proof: &Map<String, Value>,
        payer: &[u8; 32],
        payee: &[u8; 32],
    ) -> Result<Option<u64>, RailError> {
        let Some((address, requested)) = payload.and_then(requested_address) else {
            return Ok(None);
        };
        if paid_script(proof) != Some(requested) {
            return Ok(None);
        }
        let unavailable = |reason: &str| RailError::Unavailable(reason.to_owned());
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

/// Whether a proof names the address in `payload`, the endpoint that the request offered.
pub fn fits(payload: &PaymentEndpointPayload, proof: &Map<String, Value>) -> bool {
    requested_address(payload).is_some_and(|(_, script)| paid_script(proof) == Some(script))
}

/// The settlement a proof names: the address, whatever payment reached it.
pub fn settlement_id(proof: &Map<String, Value>) -> Option<Vec<u8>> {
    let script = paid_script(proof)?;
    Some([&[ONCHAIN_SETTLEMENT], script.as_bytes()].concat())
}

/// The address in an endpoint of a request, as the order stores it, and its script.
fn requested_address(payload: &PaymentEndpointPayload) -> Option<(String, ScriptBuf)> {
    let payload: Value = serde_json::from_str(payload.as_str()).ok()?;
    let address = payload.get("value")?.as_str()?;
    let script = Address::from_str(address).ok()?.assume_checked();
    Some((address.to_owned(), script.script_pubkey()))
}

/// The script a proof names; `None` for a proof that isn't spelled as Paykit defines it.
fn paid_script(proof: &Map<String, Value>) -> Option<ScriptBuf> {
    let lower_hex = |value: &Value| {
        let text = value.as_str()?;
        let valid = text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        valid.then(|| text.to_owned())
    };
    if proof.get("type")?.as_str()? != PROOF_TYPE {
        return None;
    }
    let script = ScriptBuf::from_hex(&lower_hex(proof.get("script")?)?).ok()?;
    // Only a hint, so nothing reads it.
    let hint = proof.get("txid");
    if let Some(txid) = hint
        && lower_hex(txid)?.len() != 64
    {
        return None;
    }
    if proof.len() != 2 + usize::from(hint.is_some()) {
        return None;
    }
    let known = script.is_p2wpkh()
        || script.is_p2wsh()
        || script.is_p2tr()
        || script.is_p2pkh()
        || script.is_p2sh();
    known.then_some(script)
}
