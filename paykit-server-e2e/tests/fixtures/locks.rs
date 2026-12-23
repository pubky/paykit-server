//! Locks of creators for tests, and what a Locks server asks about them.
#![allow(dead_code)]

use std::{collections::BTreeMap, time::Duration};

use axum::http::StatusCode;
use locks_core::lock_policy::{
    AccessPolicy, CONTENT_LOCK_VERSION, ContentLock, Criterion, LockLogic, LockServerConfig,
    VerifierType,
};
use paykit_server::{domain::locks::ReaderPubky, workers::observer::ElectrumPort};
use serde_json::{Value, json};
use time::OffsetDateTime;

use crate::{
    running::Running,
    sellers::{Buyer, SellerWallet, World},
};

pub const BUNDLE: &str = "000G40R40M30E209185GR38E1W";
pub const PRICE: u64 = 50_000;
/// Long enough for a few rounds of the server's workers.
const SOON: Duration = Duration::from_secs(45);

/// The creator publishes a lock that opens for [`PRICE`] sats. Returns its address.
pub fn publish_lock(world: &World, creator: &SellerWallet) -> String {
    publish_lock_for(world, creator, "BTC", PRICE)
}

/// As [`publish_lock`], for a price in the smallest unit of `asset`.
pub fn publish_lock_for(world: &World, creator: &SellerWallet, asset: &str, amount: u64) -> String {
    let pubky = creator.creator.to_string();
    let lock = ContentLock {
        version: CONTENT_LOCK_VERSION,
        creator: pubky.parse().unwrap(),
        primary_resource: None,
        secondary_resources: BTreeMap::new(),
        criteria: vec![Criterion {
            criterion_id: "payment".into(),
            verifier_type: VerifierType::PaykitPayment,
            params: json!({
                "recipient_pubky": pubky,
                "amount": amount.to_string(),
                "asset": asset,
                "payment_in": 24,
            }),
        }],
        lock_logic: LockLogic::All {
            criteria: vec!["payment".into()],
        },
        access_policy: AccessPolicy {
            requested_credential_ttl_seconds: 900,
        },
        lock_server: LockServerConfig { override_: None },
        created_at: OffsetDateTime::UNIX_EPOCH,
    };
    let path = lock.content_lock_path().unwrap().to_string();
    let file = lock.canonical_json_bytes().unwrap();
    world
        .dispatch
        .files()
        .put(creator.identity.public(), &path, file);
    format!("{pubky}{path}")
}

pub fn invoice(lock: &str, reader: &ReaderPubky) -> Value {
    json!({"bundle_id": BUNDLE, "lock_resource": lock, "reader": reader.to_string()})
}

impl<C: ElectrumPort + 'static> Running<C> {
    /// Asks about the invoice until the answer has these values.
    pub async fn wait_for(&self, path: &str, creator: &SellerWallet, expected: Value) -> Value {
        let creator = creator.creator.to_string();
        let body = json!({"creator": creator, "bundle_id": BUNDLE});
        self.wait_for_answer(path, body, expected).await
    }

    pub async fn wait_for_answer(&self, path: &str, body: Value, expected: Value) -> Value {
        let expected = expected.as_object().unwrap();
        let mut last = Value::Null;
        let there = async {
            loop {
                let (status, answer) = self.ask(path, body.clone()).await;
                last = json!([status.as_u16(), answer]);
                let as_expected = |(field, value): (&String, &Value)| answer[field] == *value;
                if status == StatusCode::OK && expected.iter().all(as_expected) {
                    return answer;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        match tokio::time::timeout(SOON, there).await {
            Ok(answer) => answer,
            Err(_) => panic!("{last}, not {expected:?}"),
        }
    }
}

/// Waits for the request of an invoice in the reader's Bitkit.
pub async fn requested(reader: &mut Buyer) {
    let request = async {
        while reader.requests().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    tokio::time::timeout(SOON, request)
        .await
        .expect("a request");
}
