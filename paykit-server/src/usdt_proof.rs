//! The payee's check of a USDT payment proof for Paykit v0.2.
//!
//! All orders of a seller share one address, so only the buyer's proof says which transfer paid
//! which order. The server reads that transfer from the chain once the proof has arrived, and
//! records it for the order. The proof holds if the transfer can pay that order. The order is paid
//! once Paykit has credited the transfer, because other apps of the seller take payments to the
//! same address.

use std::sync::Arc;

use paykit_sdk_v02::{
    PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload, rail::RailError,
};
use pubky_dispatch_core::enc::pubky_id;
use serde_json::{Map, Value};
use sqlx::PgPool;

use crate::{
    crypto::Crypto,
    domain::receiving::USDT_ENDPOINT,
    persistence::UsdtOrders,
    usdt::{RequestBinding, SignedTransfer, named_identity, signed_transfer},
};

/// What a payer signs in place of v0.1's names of the app and the request. The payer's Paykit
/// message names the request.
const SIGNED_NAME: &str = "paykit-v0.2";

/// Checks buyers' proofs against the orders.
pub struct UsdtProofs {
    orders: UsdtOrders,
}

impl UsdtProofs {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>) -> Self {
        Self {
            orders: UsdtOrders::new(pool, crypto),
        }
    }

    /// The time of the block with the transfer, in Unix milliseconds. `None` refuses the proof.
    /// `payload` is what the request offered under the identifier that the proof names: a payment
    /// without a request has none, and the server takes no such payment. `amount` is what the
    /// request asks for there. `payer` is the identity that sent the proof, and `payee` the
    /// seller's.
    ///
    /// # Errors
    ///
    /// [`RailError::Unavailable`] while the transfer can't pay an order of these two, or the records
    /// can't be read.
    pub async fn verify(
        &self,
        endpoint: &PaymentEndpointIdentifier,
        payload: Option<&PaymentEndpointPayload>,
        amount: &PaymentAmount,
        proof: &Map<String, Value>,
        payer: &[u8; 32],
        payee: &[u8; 32],
    ) -> Result<Option<u64>, RailError> {
        let transfer = signed_by(endpoint, proof, payer, payee);
        let (Some(payload), Some(transfer)) = (payload, transfer) else {
            return Ok(None);
        };
        let unavailable = |reason: &str| RailError::Unavailable(reason.to_owned());
        let unreadable = "the order can't be read";
        let orders = &self.orders;
        let paid_at = orders.paid_at(&transfer, payload, amount, payer, payee);
        let paid_at = paid_at
            .await
            .map_err(|_| unavailable(unreadable))?
            .ok_or_else(|| unavailable("no order can take the transfer now"))?;
        let at_ms = paid_at.unix_timestamp_nanos() / 1_000_000;
        let at_ms = u64::try_from(at_ms).map_err(|_| unavailable(unreadable))?;
        Ok(Some(at_ms))
    }
}

/// Whether an endpoint is a USDT address on Arbitrum One.
pub fn is_usdt(endpoint: &PaymentEndpointIdentifier) -> bool {
    endpoint.as_str() == USDT_ENDPOINT
}

/// The transfer that a proof names, with the account that signed the proof. `None` for a proof
/// that isn't spelled as Paykit defines it, or that no account signed for this payer and this
/// payee. Neither of the two comes from the proof itself.
pub fn signed_by(
    endpoint: &PaymentEndpointIdentifier,
    proof: &Map<String, Value>,
    payer: &[u8; 32],
    payee: &[u8; 32],
) -> Option<SignedTransfer> {
    if !is_usdt(endpoint) {
        return None;
    }
    let request = RequestBinding {
        payer: pubky_id(payer),
        payee: pubky_id(payee),
        paymentAppId: SIGNED_NAME.into(),
        paymentRequestId: SIGNED_NAME.into(),
        paymentReference: SIGNED_NAME.into(),
        paymentEndpointIdentifier: USDT_ENDPOINT.into(),
        periodStartsAt: String::new(),
        periodEndsAt: String::new(),
        conversionQuoteId: String::new(),
    };
    signed_transfer(proof, request).ok()
}

/// The settlement a proof names: `42161:<transaction hash>:<log index in its receipt>`. This
/// checks neither the signature nor the chain.
pub fn settlement_id(
    endpoint: &PaymentEndpointIdentifier,
    proof: &Map<String, Value>,
) -> Option<Vec<u8>> {
    let transfer = is_usdt(endpoint).then(|| named_identity(proof))?;
    transfer.ok().map(String::into_bytes)
}
