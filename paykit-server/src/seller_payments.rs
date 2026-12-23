//! What Paykit asks the server about payments.
//!
//! The server only receives, so it answers just what a payee is asked.

use paykit_sdk_v02::{
    AttemptId, PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload,
    rail::{
        EndpointSelection, PaymentEndpointCandidate, ProofCheck, Rail, RailDeclaration, RailError,
        RailOutcome, RailPayment, SettlementAnswer, Transfer,
    },
};
use pubky_dispatch_client::transport::BoxFuture;
use serde_json::{Map, Value};

const HOUR_MS: u64 = 3_600_000;

pub struct SellerPayments;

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

    fn fraction_digits(&self, _: &PaymentEndpointIdentifier) -> Option<u32> {
        None
    }

    fn pay(&self, _: RailPayment) -> BoxFuture<'_, Result<RailOutcome, RailError>> {
        Box::pin(async { Err(RailError::Refused("the server never pays".into())) })
    }

    fn payment(&self, _: AttemptId) -> BoxFuture<'_, Result<Option<RailOutcome>, RailError>> {
        Box::pin(async { Ok(None) })
    }

    // Until the server checks proofs, Paykit keeps each one and asks again later.

    fn verify(&self, _: ProofCheck) -> BoxFuture<'_, Result<Option<u64>, RailError>> {
        Box::pin(async { Err(RailError::Unavailable("proofs aren't checked yet".into())) })
    }

    fn settlement_id(
        &self,
        _: &PaymentEndpointIdentifier,
        _: &Map<String, Value>,
    ) -> Option<Vec<u8>> {
        None
    }

    fn settlement_answer(
        &self,
        _: &PaymentEndpointIdentifier,
        _: &Map<String, Value>,
    ) -> SettlementAnswer {
        SettlementAnswer::NotNow
    }
}
