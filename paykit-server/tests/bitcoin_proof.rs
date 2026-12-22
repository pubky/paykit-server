use std::sync::Arc;

use paykit_sdk_v02::{PaymentEndpointIdentifier, PaymentEndpointPayload};
use paykit_server::{
    bitcoin_proof::{BitcoinProofs, fits, is_bitcoin, settlement_id},
    crypto::Crypto,
};
use serde_json::{Map, Value, json};
use sqlx::PgPool;

/// Paykit's own examples, see the file.
fn vectors(member: &str) -> Vec<Value> {
    let vectors = include_str!("fixtures/bitcoin-payment-proofs.json");
    let vectors: Value = serde_json::from_str(vectors).unwrap();
    vectors[member].as_array().unwrap().clone()
}

fn endpoint(vector: &Value) -> PaymentEndpointIdentifier {
    let endpoint = vector["payment_endpoint_identifier"].as_str().unwrap();
    PaymentEndpointIdentifier::new(endpoint).unwrap()
}

fn payload(vector: &Value) -> PaymentEndpointPayload {
    PaymentEndpointPayload::new(vector["payload"].as_str().unwrap()).unwrap()
}

fn proof(vector: &Value) -> Map<String, Value> {
    vector["proof"].as_object().unwrap().clone()
}

/// Proofs over a database that can't be read, so only a refusal gets an answer.
async fn proofs() -> BitcoinProofs {
    let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();
    pool.close().await;
    BitcoinProofs::new(&pool, Arc::new(Crypto::from_master_key(&[7; 32]).unwrap()))
}

#[test]
fn an_endpoint_is_the_address_alone_of_the_network_and_type_it_names() {
    let vectors = vectors("payloads");
    let scripts: Vec<_> = vectors.iter().map(|vector| &vector["script"]).collect();
    for vector in &vectors {
        for script in scripts.iter().filter(|script| script.is_string()) {
            let proof = json!({"type": "bitcoin-onchain-script", "script": script});
            let proof = proof.as_object().unwrap();
            let fits = fits(&endpoint(vector), &payload(vector), proof);
            assert_eq!(fits, vector["script"] == **script, "{vector} {script}");
        }
    }
}

#[test]
fn a_proof_names_its_settlement() {
    for vector in vectors("settlement_ids") {
        let id = settlement_id(&endpoint(&vector), &proof(&vector));
        let id = id.map(|id| {
            id.iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        });
        assert_eq!(id.as_deref(), vector["settlement_id"].as_str(), "{vector}");
    }
}

#[tokio::test]
async fn a_proof_is_refused_if_no_address_was_offered() {
    let vector = &vectors("cases")[0];
    let answer = proofs().await;
    let answer = answer.verify(&endpoint(vector), None, &proof(vector)).await;
    assert_eq!(answer, Ok(None));
}

#[test]
fn only_paykits_address_types_are_bitcoin_endpoints() {
    for (identifier, expected) in [
        ("btc-bitcoin-p2wpkh", true),
        ("btc-regtest-p2tr", true),
        ("btc-bitcoin-p2wsh", false),
        ("btc-testnet4-p2wpkh", false),
        ("btc-lightning-bolt11", false),
        ("usdt-arbitrum-address", false),
    ] {
        let endpoint = PaymentEndpointIdentifier::new(identifier).unwrap();
        assert_eq!(is_bitcoin(&endpoint), expected, "{identifier}");
    }
}
