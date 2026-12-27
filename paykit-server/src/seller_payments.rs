//! What Paykit asks the server about payments.
//!
//! The server only receives, so it answers just what a payee is asked.

use std::sync::Arc;

use paykit_lib_v02::{
    bodies::{Body, PaymentProof},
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
    bitcoin_proof::{self, BitcoinProofs, fits, is_bitcoin},
    crypto::Crypto,
    seller_lookup::time,
    usdt::{EARLY_BLOCK, ProvenTransfer},
    usdt_proof::{self, UsdtProofs, is_usdt, signed_by},
};

/// A satoshi has this many digits after the point.
const BITCOIN_DIGITS: u32 = 8;
/// The smallest amount of USDT has this many.
const USDT_DIGITS: u32 = 6;

pub struct SellerPayments {
    bitcoin: BitcoinProofs,
    usdt: UsdtProofs,
}

impl SellerPayments {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>) -> Self {
        Self {
            bitcoin: BitcoinProofs::new(pool, Arc::clone(&crypto)),
            usdt: UsdtProofs::new(pool, crypto),
        }
    }
}

/// Whether the proof in the record of a request can never hold. Paykit confirms no payment then,
/// but neither does it by a proof that the server can't check yet, or while its own records
/// aren't complete.
pub(crate) fn is_refused(record: &ActivityRecord) -> bool {
    let (Some(request), Some(proof)) = (&record.request, &record.proof) else {
        return false;
    };
    let Some((proof, payload)) = paid_as_asked(request, proof) else {
        return true;
    };
    let endpoint = &proof.payment_endpoint_identifier;
    if is_bitcoin(endpoint) {
        !fits(endpoint, payload, &proof.proof)
    } else {
        is_usdt(endpoint) && usdt_transfer(record).is_none()
    }
}

/// A proof of a payment to an address that the request names, with that address. Paykit takes no
/// other: not one to another app of the seller, or by a list of endpoints, which the server never
/// sends.
fn paid_as_asked<'a>(
    request: &'a StoredMessage,
    proof: &'a StoredMessage,
) -> Option<(&'a PaymentProof, &'a PaymentEndpointPayload)> {
    let (Body::PaymentRequest(asked), Body::PaymentProof(paid)) = (request.body(), proof.body())
    else {
        return None;
    };
    let RequestDestination::Endpoints(offered) = &asked.destination else {
        return None;
    };
    let payload = offered.get(&paid.payment_endpoint_identifier)?;
    let to_the_server = paid.payment_app_id == request.message().from.app_id;
    (to_the_server && paid.list_version.is_none()).then_some((paid, payload))
}

/// The USDT transfer that the proof in the record of a request names. `None` if the buyer didn't
/// sign the proof for this seller, or it isn't for what the request asks for.
pub(crate) fn usdt_transfer(record: &ActivityRecord) -> Option<ProvenTransfer> {
    let (request, message) = (record.request.as_ref()?, record.proof.as_ref()?);
    let (proof, _) = paid_as_asked(request, message)?;
    let endpoint = &proof.payment_endpoint_identifier;
    let signed = signed_by(endpoint, &proof.proof, &message.sender(), &request.sender())?;
    Some(ProvenTransfer {
        signed,
        requested_at: time(request.message().created_at_ms)?,
        credited: record.receipt.is_some(),
    })
}

fn settlement_id(
    endpoint: &PaymentEndpointIdentifier,
    proof: &Map<String, Value>,
) -> Option<Vec<u8>> {
    if is_usdt(endpoint) {
        usdt_proof::settlement_id(endpoint, proof)
    } else {
        bitcoin_proof::settlement_id(endpoint, proof)
    }
}

impl Rail for SellerPayments {
    fn declaration(&self) -> RailDeclaration {
        RailDeclaration::new(0, EARLY_BLOCK.whole_milliseconds() as u64)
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
        if is_usdt(endpoint) {
            Some(USDT_DIGITS)
        } else {
            is_bitcoin(endpoint).then_some(BITCOIN_DIGITS)
        }
    }

    fn pay(&self, _: RailPayment) -> BoxFuture<'_, Result<RailOutcome, RailError>> {
        Box::pin(async { Err(RailError::Refused("the server never pays".into())) })
    }

    fn payment(&self, _: AttemptId) -> BoxFuture<'_, Result<Option<RailOutcome>, RailError>> {
        Box::pin(async { Ok(None) })
    }

    fn verify(&self, check: ProofCheck) -> BoxFuture<'_, Result<Option<u64>, RailError>> {
        Box::pin(async move {
            let payload = check.payload.as_ref();
            let (payer, payee) = (&check.payer, &check.payee);
            if is_bitcoin(&check.endpoint_id) {
                self.bitcoin
                    .verify(&check.endpoint_id, payload, &check.proof, payer, payee)
                    .await
            } else {
                self.usdt
                    .verify(
                        &check.endpoint_id,
                        payload,
                        &check.amount,
                        &check.proof,
                        payer,
                        payee,
                    )
                    .await
            }
        })
    }

    fn settlement_id(
        &self,
        endpoint: &PaymentEndpointIdentifier,
        proof: &Map<String, Value>,
    ) -> Option<Vec<u8>> {
        settlement_id(endpoint, proof)
    }

    fn settlement_answer(
        &self,
        endpoint: &PaymentEndpointIdentifier,
        proof: &Map<String, Value>,
    ) -> SettlementAnswer {
        settlement_id(endpoint, proof)
            .map_or(SettlementAnswer::NoSettlement, SettlementAnswer::Named)
    }
}
