use std::sync::Arc;

use bitcoin::ScriptBuf;
use paykit_sdk_v02::{PaymentEndpointPayload, rail::RailError};
use paykit_server::{
    bitcoin_proof::{BitcoinProofs, settlement_id},
    crypto::Crypto,
};
use serde_json::{Map, Value, json};
use sqlx::PgPool;

const ADDRESS: &str = "bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4";
const SCRIPT: &str = "0014751e76e8199196d454941c45d1b3a323f1433bd6";
const OTHER_ADDRESS: &str = "bc1qar0srrr7xfkvy5l643lydnw9re59gtzzwf5mdq";

/// Checks a proof over a database that can't be read, so only a refusal gets an answer.
async fn verify(
    payload: Option<&PaymentEndpointPayload>,
    proof: &Map<String, Value>,
) -> Result<Option<u64>, RailError> {
    let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();
    pool.close().await;
    let crypto = Arc::new(Crypto::from_master_key(&[7; 32]).unwrap());
    let proofs = BitcoinProofs::new(&pool, crypto);
    proofs.verify(payload, proof, &[1; 32], &[2; 32]).await
}

fn payload(address: &str) -> PaymentEndpointPayload {
    PaymentEndpointPayload::new(&json!({"value": address}).to_string()).unwrap()
}

fn proof() -> Map<String, Value> {
    let proof = json!({"type": "bitcoin-onchain-script", "script": SCRIPT});
    proof.as_object().unwrap().clone()
}

#[tokio::test]
async fn records_that_cannot_be_read_refuse_nothing() {
    let answer = verify(Some(&payload(ADDRESS)), &proof()).await;
    assert!(
        matches!(answer, Err(RailError::Unavailable(_))),
        "{answer:?}"
    );
}

#[tokio::test]
async fn a_proof_for_another_address_is_refused() {
    let another = payload(OTHER_ADDRESS);
    assert_eq!(verify(Some(&another), &proof()).await, Ok(None));
    // Nor does a proof count for a payment that no address was offered for.
    assert_eq!(verify(None, &proof()).await, Ok(None));
    let another = payload("0x2222222222222222222222222222222222222222");
    assert_eq!(verify(Some(&another), &proof()).await, Ok(None));
}

#[tokio::test]
async fn a_proof_spelled_differently_is_refused() {
    let requested = payload(ADDRESS);
    let mut misspelled = Vec::new();
    for (field, value) in [
        ("type", json!("bitcoin-onchain-txid")),
        ("type", json!("bitcoin-onchain-txout")),
        ("type", Value::Null),
        ("script", json!(SCRIPT.to_uppercase())),
        ("script", json!(format!("{SCRIPT}0"))),
        ("script", json!("")),
        ("script", json!(ADDRESS)),
        ("script", Value::Null),
        // A script that Paykit has no address type for.
        ("script", json!("6a0401020304")),
        ("txid", json!("AB".repeat(32))),
        ("txid", json!("ab".repeat(31))),
        ("txid", Value::Null),
        ("vout", json!(0)),
    ] {
        let mut proof = proof();
        proof.insert(field.to_owned(), value);
        misspelled.push(proof);
    }
    for field in ["type", "script"] {
        let mut proof = proof();
        proof.remove(field);
        misspelled.push(proof);
    }
    for proof in misspelled {
        let answer = verify(Some(&requested), &proof).await;
        assert_eq!(answer, Ok(None), "{proof:?}");
        assert_eq!(settlement_id(&proof), None, "{proof:?}");
    }
}

#[test]
fn every_address_type_names_a_settlement() {
    for script in [
        SCRIPT.to_owned(),
        format!("0020{}", "11".repeat(32)),
        format!("5120{}", "11".repeat(32)),
        format!("76a914{}88ac", "11".repeat(20)),
        format!("a914{}87", "11".repeat(20)),
    ] {
        let mut proof = proof();
        proof.insert("script".to_owned(), json!(script));
        let id = settlement_id(&proof).unwrap();
        assert_eq!(id[0], 1);
        assert_eq!(ScriptBuf::from(id[1..].to_vec()).to_hex_string(), script);

        // The transaction is a hint that may be out of date.
        proof.insert("txid".to_owned(), json!("ab".repeat(32)));
        assert_eq!(settlement_id(&proof), Some(id));
    }
}
