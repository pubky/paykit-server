use std::sync::Arc;

use paykit_sdk_v02::{
    PaymentEndpointIdentifier,
    rail::{Rail, SettlementAnswer},
};
use paykit_server::{crypto::Crypto, seller_payments::SellerPayments};
use serde_json::{Value, json};
use sqlx::PgPool;

/// Paykit's own examples, see the file.
fn vectors(member: &str) -> Vec<Value> {
    let vectors = include_str!("fixtures/usdt-payment-proofs.json");
    let vectors: Value = serde_json::from_str(vectors).unwrap();
    vectors[member].as_array().unwrap().clone()
}

/// The settlement that a proof message names, as the server tells Paykit in both of its questions.
fn settlement(message: &Value) -> Option<Vec<u8>> {
    let endpoint = message["payment_endpoint_identifier"].as_str().unwrap();
    let endpoint = PaymentEndpointIdentifier::new(endpoint).unwrap();
    let proof = message["proof"].as_object().unwrap();
    let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();
    let crypto = Arc::new(Crypto::from_master_key(&[7; 32]).unwrap());
    let payments = SellerPayments::new(&pool, crypto);
    let id = payments.settlement_id(&endpoint, proof);
    let answer = payments.settlement_answer(&endpoint, proof);
    let named = id
        .clone()
        .map_or(SettlementAnswer::NoSettlement, SettlementAnswer::Named);
    assert_eq!(answer, named, "{message}");
    id
}

/// Every app of the seller has to name a transfer the same way: Paykit credits it once by this ID.
#[tokio::test]
async fn a_proof_names_the_settlement_that_every_app_of_the_seller_names() {
    let mut unnamed = 0;
    for vector in vectors("cases") {
        let id = settlement(&vector);
        let expected = vector["settlement_id"].as_str();
        assert_eq!(id.as_deref(), expected.map(str::as_bytes), "{vector}");
        unnamed += usize::from(expected.is_none());
    }
    assert!(unnamed > 0);
    for vector in vectors("signed") {
        let id = settlement(&vector["payment_proof"]["body"]).unwrap();
        let hex: String = id.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(json!(hex), vector["settlement_id_hex"]);
    }
}
