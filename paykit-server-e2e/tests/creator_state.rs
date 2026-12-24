use std::sync::Arc;

use paykit_server::{
    config::{Config, ConfigEnvironment},
    crypto::Crypto,
    domain::{
        locks::{CreatorPubky, parse_creator},
        receiving::BitcoinAccount,
    },
    persistence::{DeploymentStore, SellerApps, run_migrations},
    startup::initialize_database,
};
use paykit_server_e2e::postgres::TestDatabase;
use sqlx::Row;
use url::Url;

const KEY: &str = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
const MASTER_KEY: &str = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";
const WRONG_MASTER_KEY: &str = "AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI";
const CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
const OTHER_CREATOR: &str = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
const XPUB: &str = "xpub-sentinel";
const OTHER_XPUB: &str = "other-xpub";

fn config_with_secrets(network: &str, database_url: &str, master_key: &str) -> Config {
    config_with_keys_and_secrets(network, database_url, master_key, &format!("\"{KEY}\""))
}

fn config_with_keys_and_secrets(
    network: &str,
    database_url: &str,
    master_key: &str,
    trusted_public_keys: &str,
) -> Config {
    Config::from_toml_and_environment(
        &format!(
            r#"
[http]
listen_addr = "127.0.0.1:8080"
[signed_services]
trusted_public_keys = [{trusted_public_keys}]
[setup]
allowed_origins = ["https://app.example"]
[paykit]
client_id = "app.paykit.server"
app_id = "paykit-server"
network = "testnet"
[bitcoin]
network = "{network}"
[electrum]
endpoint = "ssl://electrum.example:50002"
[outbox]
poll_interval = "5s"
"#
        ),
        ConfigEnvironment {
            database_url: Some(database_url.to_owned()),
            master_key: Some(master_key.to_owned()),
        },
    )
    .expect("valid config fixture")
}

fn config(network: &str) -> Config {
    config_with_secrets(
        network,
        "postgres://paykit:secret@localhost/paykit",
        MASTER_KEY,
    )
}

fn crypto() -> Arc<Crypto> {
    Arc::new(Crypto::from_master_key([1; 32].as_slice()).unwrap())
}
fn creator() -> CreatorPubky {
    parse_creator(CREATOR).unwrap()
}
fn other_creator() -> CreatorPubky {
    parse_creator(OTHER_CREATOR).unwrap()
}

/// Adds a seller and returns the ID of their row.
async fn add(sellers: &SellerApps, seller: CreatorPubky, xpub: &str, index: u32) -> uuid::Uuid {
    let account = BitcoinAccount {
        xpub: xpub.to_owned().into(),
        account_index: index,
    };
    sellers
        .add_seller(&seller, Some(account), None)
        .await
        .unwrap()
}

async fn stores(database: &TestDatabase) -> SellerApps {
    run_migrations(database.pool()).await.unwrap();
    SellerApps::new(database.pool(), crypto())
}

fn assert_startup_error_is_redacted(
    error: &(impl std::fmt::Display + std::fmt::Debug),
    database_url: &str,
) {
    let parsed_database_url = Url::parse(database_url).unwrap();
    let mut sensitive = vec![
        CREATOR,
        OTHER_CREATOR,
        XPUB,
        OTHER_XPUB,
        MASTER_KEY,
        WRONG_MASTER_KEY,
        database_url,
        "corrupt-creator-envelope",
        "corrupt-sdk-state",
    ];
    if !parsed_database_url.username().is_empty() {
        sensitive.push(parsed_database_url.username());
    }
    if let Some(password) = parsed_database_url.password() {
        sensitive.push(password);
    }

    for message in [error.to_string(), format!("{error:?}")] {
        for sensitive in &sensitive {
            assert!(
                !message.contains(sensitive),
                "startup error exposed sensitive state"
            );
        }
    }
}

#[tokio::test]
async fn startup_authenticates_two_independent_creators_before_returning_ready_database() {
    let database = TestDatabase::create().await;
    let creators = stores(&database).await;
    add(&creators, creator(), XPUB, 7).await;
    add(&creators, other_creator(), OTHER_XPUB, 19).await;

    let config = config_with_secrets("testnet", database.database_url(), MASTER_KEY);
    let ready_pool = initialize_database(&config).await.unwrap();
    let ready_crypto = Arc::new(Crypto::from_master_key(config.master_key().as_bytes()).unwrap());
    let ready_creators = SellerApps::new(&ready_pool, ready_crypto.clone());
    for (seller, xpub, index) in [(creator(), XPUB, 7), (other_creator(), OTHER_XPUB, 19)] {
        let stored = ready_creators.seller(&seller).await.unwrap().unwrap();
        let account = stored.bitcoin_account.unwrap();
        assert_eq!(
            (account.xpub.as_str(), account.account_index),
            (xpub, index)
        );
    }
    ready_pool.close().await;
    database.cleanup().await;
}

#[tokio::test]
async fn startup_rejects_a_correctly_shaped_wrong_master_key_without_exposing_state() {
    let database = TestDatabase::create().await;
    let creators = stores(&database).await;
    add(&creators, creator(), XPUB, 7).await;

    let config = config_with_secrets("testnet", database.database_url(), WRONG_MASTER_KEY);
    let error = initialize_database(&config).await.unwrap_err();
    assert_eq!(error.to_string(), "creator integrity check failed");
    assert_startup_error_is_redacted(&error, database.database_url());
    database.cleanup().await;
}

#[tokio::test]
async fn startup_rejects_corrupt_encrypted_payment_records_before_readiness() {
    let database = TestDatabase::create().await;
    let creators = stores(&database).await;
    add(&creators, creator(), XPUB, 7).await;
    let creator_id: uuid::Uuid = sqlx::query_scalar("SELECT id FROM creators")
        .fetch_one(database.pool())
        .await
        .unwrap();
    let invoice_id = uuid::Uuid::new_v4();
    sqlx::query(
        "INSERT INTO invoices
         (id, creator_id, reader_lookup_hash, bundle_lookup_hash,
          lock_resource_lookup_hash, payment_request_lookup_hash,
          invoice_envelope, payment_status,
          payment_record_envelope, bitcoin_address_lookup_hash,
           derivation_index_lookup_hash, invoice_created_at, proposal_expires_at,
           payment_deadline, proposal_acceptance_seconds, payment_window_seconds)
          VALUES ($1, $2, $3, $4, $5, $6, $7, 'undetected', $8, $9, $10,
                  NOW(), NOW() + INTERVAL '30 minutes', NOW() + INTERVAL '1 hour',
                  1800, 3600)",
    )
    .bind(invoice_id)
    .bind(creator_id)
    .bind(b"reader".as_slice())
    .bind(b"bundle".as_slice())
    .bind(b"lock-resource".as_slice())
    .bind(b"request".as_slice())
    .bind(b"delivery-intent-envelope".as_slice())
    .bind(b"corrupt-payment-envelope".as_slice())
    .bind(b"payment-address-hash".as_slice())
    .bind(b"derivation-index-hash".as_slice())
    .execute(database.pool())
    .await
    .unwrap();

    let config = config_with_secrets("testnet", database.database_url(), MASTER_KEY);
    let error = initialize_database(&config).await.unwrap_err();
    assert_eq!(error.to_string(), "payment record integrity check failed");
    assert_startup_error_is_redacted(&error, database.database_url());
    database.cleanup().await;
}

#[tokio::test]
async fn startup_rejects_one_corrupt_creator_before_returning_ready_database() {
    let database = TestDatabase::create().await;
    let creators = stores(&database).await;
    add(&creators, creator(), XPUB, 7).await;
    let invalid = add(&creators, other_creator(), OTHER_XPUB, 19).await;
    sqlx::query("UPDATE creators SET credential_envelope = $1 WHERE id = $2")
        .bind(b"corrupt-creator-envelope".as_slice())
        .bind(invalid)
        .execute(database.pool())
        .await
        .unwrap();

    let config = config_with_secrets("testnet", database.database_url(), MASTER_KEY);
    let error = initialize_database(&config).await.unwrap_err();
    assert_eq!(error.to_string(), "creator integrity check failed");
    assert_startup_error_is_redacted(&error, database.database_url());
    database.cleanup().await;
}

#[tokio::test]
async fn startup_rejects_creator_envelopes_swapped_between_rows() {
    let database = TestDatabase::create().await;
    let creators = stores(&database).await;
    let first = add(&creators, creator(), XPUB, 7).await;
    let second = add(&creators, other_creator(), OTHER_XPUB, 19).await;
    let first_envelope: Vec<u8> =
        sqlx::query_scalar("SELECT credential_envelope FROM creators WHERE id = $1")
            .bind(first)
            .fetch_one(database.pool())
            .await
            .unwrap();
    let second_envelope: Vec<u8> =
        sqlx::query_scalar("SELECT credential_envelope FROM creators WHERE id = $1")
            .bind(second)
            .fetch_one(database.pool())
            .await
            .unwrap();
    sqlx::query("UPDATE creators SET credential_envelope = $1 WHERE id = $2")
        .bind(second_envelope)
        .bind(first)
        .execute(database.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE creators SET credential_envelope = $1 WHERE id = $2")
        .bind(first_envelope)
        .bind(second)
        .execute(database.pool())
        .await
        .unwrap();

    let config = config_with_secrets("testnet", database.database_url(), MASTER_KEY);
    let error = initialize_database(&config).await.unwrap_err();
    assert_eq!(error.to_string(), "creator integrity check failed");
    assert_startup_error_is_redacted(&error, database.database_url());
    database.cleanup().await;
}

#[tokio::test]
async fn deployment_initialization_is_restart_safe_and_rejects_mismatches() {
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let store = DeploymentStore::new(database.pool());
    store
        .initialize(config("testnet").deployment_invariants())
        .await
        .unwrap();
    store
        .initialize(config("testnet").deployment_invariants())
        .await
        .unwrap();
    let mismatch = store
        .initialize(config("regtest").deployment_invariants())
        .await
        .unwrap_err();
    assert_eq!(
        mismatch.to_string(),
        "deployment metadata does not match configuration"
    );
    sqlx::query("UPDATE deployment_metadata SET paykit_client_id = 'other.paykit.server'")
        .execute(database.pool())
        .await
        .unwrap();
    let client_mismatch = store
        .initialize(config("testnet").deployment_invariants())
        .await
        .unwrap_err();
    assert_eq!(
        client_mismatch.to_string(),
        "deployment metadata does not match configuration"
    );
    sqlx::query("UPDATE deployment_metadata SET paykit_client_id = 'app.paykit.server'")
        .execute(database.pool())
        .await
        .unwrap();
    store
        .initialize(config("testnet").deployment_invariants())
        .await
        .unwrap();
    database.cleanup().await;
}

#[tokio::test]
async fn trusted_service_key_rotation_preserves_persisted_deployment_startup() {
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let store = DeploymentStore::new(database.pool());
    let original = config_with_keys_and_secrets(
        "testnet",
        database.database_url(),
        MASTER_KEY,
        &format!("\"{KEY}\""),
    );
    store
        .initialize(original.deployment_invariants())
        .await
        .unwrap();
    sqlx::query("UPDATE deployment_metadata SET locks_key_fingerprint = $1")
        .bind(vec![7_u8; 32])
        .execute(database.pool())
        .await
        .unwrap();

    let signing_key = ed25519_dalek::SigningKey::from_bytes(&[4; 32]);
    let rotated_key = pubky::PublicKey::from(
        pubky::pkarr::PublicKey::try_from(signing_key.verifying_key().as_bytes()).unwrap(),
    )
    .to_string();
    let rotated = config_with_keys_and_secrets(
        "testnet",
        database.database_url(),
        MASTER_KEY,
        &format!("\"{rotated_key}\""),
    );

    store
        .initialize(rotated.deployment_invariants())
        .await
        .unwrap();

    database.cleanup().await;
}

#[tokio::test]
async fn where_a_sellers_money_goes_is_stored_only_as_ciphertext() {
    let database = TestDatabase::create().await;
    let creators = stores(&database).await;
    add(&creators, creator(), XPUB, 7).await;
    let stored = creators.seller(&creator()).await.unwrap().unwrap();
    let account = stored.bitcoin_account.unwrap();
    assert_eq!((account.xpub.as_str(), account.account_index), (XPUB, 7));
    let row = sqlx::query("SELECT credential_envelope FROM creators")
        .fetch_one(database.pool())
        .await
        .unwrap();
    let raw: Vec<u8> = row.get("credential_envelope");
    for secret in [XPUB.as_bytes(), CREATOR.as_bytes()] {
        assert!(!raw.windows(secret.len()).any(|window| window == secret));
    }
    database.cleanup().await;
}

#[tokio::test]
async fn credential_scan_rejects_corruption_without_reading_business_history() {
    let database = TestDatabase::create().await;
    let creators = stores(&database).await;
    let seller = add(&creators, creator(), XPUB, 7).await;
    sqlx::query("INSERT INTO invoices (creator_id, reader_lookup_hash, bundle_lookup_hash, lock_resource_lookup_hash, payment_request_lookup_hash, invoice_envelope, payment_record_envelope, bitcoin_address_lookup_hash, derivation_index_lookup_hash, payment_status, invoice_created_at, proposal_expires_at, payment_deadline, proposal_acceptance_seconds, payment_window_seconds) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW(), NOW() + INTERVAL '30 minutes', NOW() + INTERVAL '1 hour', 1800, 3600)")
        .bind(seller).bind(b"poison-reader".as_slice()).bind(b"poison-bundle".as_slice()).bind(b"poison-lock-resource".as_slice()).bind(b"poison-request".as_slice()).bind(b"poison-invoice".as_slice()).bind(b"poison-payment-record".as_slice()).bind(b"poison-address-hash".as_slice()).bind(b"poison-index-hash".as_slice()).bind("undetected").execute(database.pool()).await.unwrap();
    sqlx::query("INSERT INTO outbox (creator_id, intent_envelope, intent_kind, status) VALUES ($1, $2, 'endpoint_publication', $3)")
        .bind(seller)
        .bind(b"poison-outbox".as_slice())
        .bind("queued")
        .execute(database.pool())
        .await
        .unwrap();
    creators.scan_integrity().await.unwrap();
    sqlx::query("UPDATE creators SET credential_envelope = $1")
        .bind(b"corrupt".as_slice())
        .execute(database.pool())
        .await
        .unwrap();
    assert!(creators.scan_integrity().await.is_err());
    database.cleanup().await;
}
