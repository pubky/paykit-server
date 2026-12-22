//! What Paykit asks the server about payments.
//!
//! The server only receives, so it answers just what a payee is asked.

use std::sync::Arc;

use paykit_lib_v02::{
    bodies::Body,
    records::{ActivityRecord, StoredMessage},
};
use paykit_sdk_v02::{
    AttemptId, PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload,
    RequestDestination,
    rail::{
        EndpointSelection, PaymentEndpointCandidate, ProofCheck, Rail, RailDeclaration, RailError,
        RailOutcome, RailPayment, SettlementAnswer, Transfer,
    },
};
use pubky_dispatch_client::transport::BoxFuture;
use serde_json::{Map, Value};
use sqlx::PgPool;

use crate::{
    bitcoin_proof::{BitcoinProofs, fits, settlement_id},
    crypto::Crypto,
};

const HOUR_MS: u64 = 3_600_000;
/// A satoshi has this many digits after the point.
const BITCOIN_DIGITS: u32 = 8;

pub struct SellerPayments {
    bitcoin: BitcoinProofs,
}

impl SellerPayments {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>) -> Self {
        Self {
            bitcoin: BitcoinProofs::new(pool, crypto),
        }
    }
}

/// Whether the proof in the record of a request can never hold. Paykit confirms no payment then,
/// but neither does it by a proof that the server can't check yet, or while its own records
/// aren't complete.
pub(crate) fn is_refused(record: &ActivityRecord) -> bool {
    let request = record.request.as_ref().map(StoredMessage::body);
    let proof = record.proof.as_ref().map(StoredMessage::body);
    let (Some(Body::PaymentRequest(request)), Some(Body::PaymentProof(proof))) = (request, proof)
    else {
        return false;
    };
    let RequestDestination::Endpoints(offered) = &request.destination else {
        return true;
    };
    let endpoint = &proof.payment_endpoint_identifier;
    match offered.get(endpoint) {
        Some(payload) => is_bitcoin(endpoint) && !fits(payload, &proof.proof),
        None => true,
    }
}

/// Whether an endpoint is a Bitcoin address, on any of its networks.
fn is_bitcoin(endpoint: &PaymentEndpointIdentifier) -> bool {
    [
        "btc-bitcoin-",
        "btc-testnet-",
        "btc-signet-",
        "btc-regtest-",
    ]
    .iter()
    .any(|network| endpoint.as_str().starts_with(network))
}

impl Rail for SellerPayments {
    fn declaration(&self) -> RailDeclaration {
        // A block's time can lie two hours before the request that it pays.
        RailDeclaration::new(0, 2 * HOUR_MS)
    }

    fn select_endpoints(
        &self,
        _: &[PaymentEndpointCandidate],
        _: Option<&PaymentAmount>,
    ) -> Result<EndpointSelection, RailError> {
        Ok(EndpointSelection::default())
    }

    fn endpoint_identifiers(&self) -> Vec<PaymentEndpointIdentifier> {
        Vec::new()
    }

    fn transfer(
        &self,
        _: &PaymentEndpointIdentifier,
        _: &PaymentEndpointPayload,
        _: &PaymentAmount,
    ) -> Transfer {
        Transfer::new(None)
    }

    fn fraction_digits(&self, endpoint: &PaymentEndpointIdentifier) -> Option<u32> {
        is_bitcoin(endpoint).then_some(BITCOIN_DIGITS)
    }

    fn pay(&self, _: RailPayment) -> BoxFuture<'_, Result<RailOutcome, RailError>> {
        Box::pin(async { Err(RailError::Refused("the server never pays".into())) })
    }

    fn payment(&self, _: AttemptId) -> BoxFuture<'_, Result<Option<RailOutcome>, RailError>> {
        Box::pin(async { Ok(None) })
    }

    // The server checks no USDT proofs yet. Paykit keeps each one and asks again later.

    fn verify(&self, check: ProofCheck) -> BoxFuture<'_, Result<Option<u64>, RailError>> {
        Box::pin(async move {
            if is_bitcoin(&check.endpoint_id) {
                let payload = check.payload.as_ref();
                let (payer, payee) = (&check.payer, &check.payee);
                self.bitcoin
                    .verify(payload, &check.proof, payer, payee)
                    .await
            } else {
                Err(RailError::Unavailable(
                    "only Bitcoin proofs are checked yet".into(),
                ))
            }
        })
    }

    fn settlement_id(
        &self,
        endpoint: &PaymentEndpointIdentifier,
        proof: &Map<String, Value>,
    ) -> Option<Vec<u8>> {
        settlement_id(proof).filter(|_| is_bitcoin(endpoint))
    }

    fn settlement_answer(
        &self,
        endpoint: &PaymentEndpointIdentifier,
        proof: &Map<String, Value>,
    ) -> SettlementAnswer {
        if is_bitcoin(endpoint) {
            settlement_id(proof).map_or(SettlementAnswer::NoSettlement, SettlementAnswer::Named)
        } else {
            SettlementAnswer::NotNow
        }
    }
}
