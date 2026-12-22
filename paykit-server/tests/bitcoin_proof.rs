use std::sync::Arc;

use paykit_sdk_v02::{PaymentEndpointIdentifier, PaymentEndpointPayload, rail::RailError};
use paykit_server::{
    bitcoin_proof::{BitcoinProofs, fits, is_bitcoin, settlement_id},
    crypto::Crypto,
};
use serde_json::{Map, Value, json};
use sqlx::PgPool;

/// The payer and the payee. The records that say who they are can't be read here.
const PARTIES: [[u8; 32]; 2] = [[1; 32], [2; 32]];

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

#[test]
fn a_payment_is_one_settlement_however_its_transaction_is_spelled() {
    let vector = &vectors("settlement_ids")[0];
    let endpoint = endpoint(vector);
    let mut proof = proof(vector);
    let transaction = "ab".repeat(32);
    for txid in [
        json!(transaction),
        json!(transaction.to_uppercase()),
        json!(format!("0x{transaction}")),
        json!("no transaction"),
        Value::Null,
    ] {
        proof.insert("txid".to_owned(), txid);
        let id = settlement_id(&endpoint, &proof).unwrap();
        proof.remove("txid");
        assert_eq!(settlement_id(&endpoint, &proof), Some(id));
    }
}

/// Paykit's checks 1 and 2 are on the proof alone. The others need the order's payment.
#[tokio::test]
async fn a_proof_is_refused_only_if_it_does_not_name_the_requested_address() {
    let proofs = proofs().await;
    let [payer, payee] = &PARTIES;
    let mut refused = 0;
    for vector in vectors("cases") {
        let (endpoint, payload, proof) = (endpoint(&vector), payload(&vector), proof(&vector));
        let answer = proofs
            .verify(&endpoint, Some(&payload), &proof, payer, payee)
            .await;
        if vector["result"] == "refused" && matches!(vector["check"].as_u64(), Some(1 | 2)) {
            assert_eq!(answer, Ok(None), "{vector}");
            refused += 1;
        } else {
            // It isn't refused because the records can't be read either.
            let unsure = matches!(answer, Err(RailError::Unavailable(_)));
            assert!(unsure, "{vector}: {answer:?}");
        }
    }
    assert!(refused > 0);
}

#[tokio::test]
async fn a_proof_is_refused_if_no_address_was_offered() {
    let vector = &vectors("cases")[0];
    let [payer, payee] = &PARTIES;
    let proofs = proofs().await;
    let answer = proofs
        .verify(&endpoint(vector), None, &proof(vector), payer, payee)
        .await;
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
