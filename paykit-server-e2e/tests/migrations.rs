use std::{str::FromStr, sync::OnceLock, time::Duration};

use paykit_server::persistence::{MIGRATION_ADVISORY_LOCK_KEY, run_migrations};
use paykit_server_e2e::postgres::TestDatabase;
use sqlx::{Connection, PgConnection, PgPool, Row, postgres::PgConnectOptions};
use uuid::Uuid;

const REQUIRED_TABLES: [&str; 19] = [
    "deployment_metadata",
    "creators",
    "reader_assignments",
    "invoices",
    "outbox",
    "bitcoin_observations",
    "usdt_observations",
    "marketplace_payment_preparations",
    "marketplace_settlements",
    "bitcoin_address_owners",
    "invoice_provider_v2",
    "invoice_provider_v2_current_sample",
    "invoice_provider_v2_first_threshold_evidence",
    "invoice_timely_spent_coins",
    "marketplace_seller_receipts",
    "process_ownership",
    "seller_apps",
    "seller_app_state",
    "usdt_resolved_claims",
];

const PRE_SETTLEMENT_MIGRATIONS: [&str; 13] = [
    include_str!("../../paykit-server/migrations/0001_initial.sql"),
    include_str!("../../paykit-server/migrations/0002_invoice_deadlines.sql"),
    include_str!("../../paykit-server/migrations/0003_invoice_observation_deadlines.sql"),
    include_str!("../../paykit-server/migrations/0004_payment_request_lifecycles.sql"),
    include_str!("../../paykit-server/migrations/0005_payment_drains.sql"),
    include_str!("../../paykit-server/migrations/0006_payment_drain_cleanup_receipts.sql"),
    include_str!("../../paykit-server/migrations/0007_payment_request_deadline_terms.sql"),
    include_str!("../../paykit-server/migrations/0008_outbox_invoice_cardinality.sql"),
    include_str!("../../paykit-server/migrations/0009_usdt_observations.sql"),
    include_str!("../../paykit-server/migrations/0010_buyer_contacts.sql"),
    include_str!("../../paykit-server/migrations/0011_outbox_failure_count.sql"),
    include_str!("../../paykit-server/migrations/0012_marketplace_payment_preparations.sql"),
    include_str!("../../paykit-server/migrations/0013_marketplace_activation_void.sql"),
];
const SETTLEMENT_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0014_marketplace_settlements.sql");
const MARKETPLACE_OBSERVATION_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0015_marketplace_bitcoin_observations.sql");
const RESOLUTION_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0016_marketplace_resolution_immutability.sql");
const OPTIONAL_RAIL_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0017_marketplace_optional_bitcoin_rail.sql");
const USDT_OBSERVATION_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0018_marketplace_usdt_observations.sql");
const USDT_VALIDATION_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0019_validate_marketplace_usdt_constraints.sql");
const USDT_INDEX_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0020_marketplace_usdt_observation_index.sql");
const CREATOR_ROTATION_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0021_creator_bitcoin_account_rotation.sql");
const DRAIN_CANCELLATION_OWNERSHIP_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0022_payment_drain_cancellation_ownership.sql");
const PROVIDER_V2_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0024_provider_v2_contract.sql");
const PROVIDER_V2_DRAIN_FENCE_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0025_provider_v2_drain_fence.sql");
const PROVIDER_V2_USDT_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0028_provider_v2_usdt.sql");
const MAYBE_SENT_MIGRATION: &str =
    include_str!("../../paykit-server/migrations/0039_requests_maybe_sent.sql");

/// These migration tests deliberately use the production migration lock key
/// and run one at a time. PostgreSQL scopes advisory locks to one database
/// (see `process_lock.rs`, `the_lock_is_scoped_to_one_database`), so their
/// independently-created databases would not contend for it; the
/// serialization is kept as a precaution.
fn migration_test_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

#[tokio::test]
async fn provider_v2_migration_preserves_v1_rows_and_closes_binding_constraints() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    apply_migrations_through_creator_rotation(pool).await;
    sqlx::raw_sql(DRAIN_CANCELLATION_OWNERSHIP_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    let creator_id = insert_creator(pool).await;
    insert_invoice(pool, creator_id, b"legacy-bundle-a", b"legacy-request-a").await;
    insert_invoice(pool, creator_id, b"legacy-bundle-b", b"legacy-request-b").await;

    sqlx::raw_sql(PROVIDER_V2_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    let legacy_bindings: i64 = sqlx::query_scalar("SELECT count(*) FROM invoice_provider_v2")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(legacy_bindings, 0);
    let rows: Vec<(Uuid, time::OffsetDateTime, time::OffsetDateTime)> = sqlx::query_as(
        "SELECT id, payment_deadline, proposal_expires_at FROM invoices ORDER BY payment_request_lookup_hash",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);

    for invalid_threshold in [-1_i16, 7_i16] {
        assert_check_violation(
            sqlx::query(
                "INSERT INTO invoice_provider_v2
                 (invoice_id, request_hash, deadline, minimum_confirmations, proposal_expires_at)
                 VALUES ($1,$2,$3,$4,$5)",
            )
            .bind(rows[0].0)
            .bind([invalid_threshold as u8; 32].as_slice())
            .bind(rows[0].1)
            .bind(invalid_threshold)
            .bind(rows[0].2)
            .execute(pool)
            .await,
        );
    }
    let request_hash = [101_u8; 32];
    sqlx::query(
        "INSERT INTO invoice_provider_v2
         (invoice_id, request_hash, deadline, minimum_confirmations, proposal_expires_at)
         VALUES ($1,$2,$3,1,$4)",
    )
    .bind(rows[0].0)
    .bind(request_hash.as_slice())
    .bind(rows[0].1)
    .bind(rows[0].2)
    .execute(pool)
    .await
    .unwrap();
    assert_unique_violation(
        sqlx::query(
            "INSERT INTO invoice_provider_v2
             (invoice_id, request_hash, deadline, minimum_confirmations, proposal_expires_at)
             VALUES ($1,$2,$3,1,$4)",
        )
        .bind(rows[1].0)
        .bind(request_hash.as_slice())
        .bind(rows[1].1)
        .bind(rows[1].2)
        .execute(pool)
        .await,
    );
    database.cleanup().await;
}

#[tokio::test]
async fn provider_v2_usdt_migration_preserves_btc_rows_and_keeps_assets_closed() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    apply_migrations_through_creator_rotation(pool).await;
    sqlx::raw_sql(DRAIN_CANCELLATION_OWNERSHIP_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::raw_sql(PROVIDER_V2_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    let creator_id = insert_creator(pool).await;
    insert_invoice(
        pool,
        creator_id,
        b"provider-usdt-a",
        b"provider-usdt-request-a",
    )
    .await;
    insert_invoice(
        pool,
        creator_id,
        b"provider-usdt-b",
        b"provider-usdt-request-b",
    )
    .await;
    let invoices: Vec<(Uuid, time::OffsetDateTime, time::OffsetDateTime)> = sqlx::query_as(
        "SELECT id, payment_deadline, proposal_expires_at FROM invoices ORDER BY payment_request_lookup_hash",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO invoice_provider_v2
         (invoice_id, request_hash, deadline, minimum_confirmations, proposal_expires_at)
         VALUES ($1,$2,$3,1,$4)",
    )
    .bind(invoices[0].0)
    .bind([91_u8; 32].as_slice())
    .bind(invoices[0].1)
    .bind(invoices[0].2)
    .execute(pool)
    .await
    .unwrap();

    sqlx::raw_sql(PROVIDER_V2_USDT_MIGRATION)
        .execute(pool)
        .await
        .unwrap();

    let existing_asset: String =
        sqlx::query_scalar("SELECT asset FROM invoice_provider_v2 WHERE invoice_id = $1")
            .bind(invoices[0].0)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(existing_asset, "BTC");
    sqlx::query(
        "INSERT INTO invoice_provider_v2
         (invoice_id, request_hash, deadline, asset, minimum_confirmations, proposal_expires_at)
         VALUES ($1,$2,$3,'USDT',1,$4)",
    )
    .bind(invoices[1].0)
    .bind([92_u8; 32].as_slice())
    .bind(invoices[1].1)
    .bind(invoices[1].2)
    .execute(pool)
    .await
    .unwrap();
    assert_check_violation(
        sqlx::query("UPDATE invoice_provider_v2 SET asset = 'usdt' WHERE invoice_id = $1")
            .bind(invoices[1].0)
            .execute(pool)
            .await,
    );
    assert_check_violation(
        sqlx::query("UPDATE invoice_provider_v2 SET asset = 'USD' WHERE invoice_id = $1")
            .bind(invoices[1].0)
            .execute(pool)
            .await,
    );
    database.cleanup().await;
}

#[tokio::test]
async fn provider_v2_drain_fence_migration_backfills_cleanup_tombstones_and_is_monotonic() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    apply_migrations_through_creator_rotation(pool).await;
    sqlx::raw_sql(DRAIN_CANCELLATION_OWNERSHIP_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    sqlx::raw_sql(PROVIDER_V2_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    let creator_id = insert_creator(pool).await;
    let cleanup_hash = [81_u8; 32];
    sqlx::query(
        "INSERT INTO lock_payment_generations
             (creator_id, lock_resource_lookup_hash, last_cleanup_token)
         VALUES ($1, $2, $3)",
    )
    .bind(creator_id)
    .bind(cleanup_hash.as_slice())
    .bind([82_u8; 32].as_slice())
    .execute(pool)
    .await
    .unwrap();
    let active_hash = [83_u8; 32];
    let active_drain_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO payment_drains (
             id, creator_id, lock_resource_lookup_hash, lock_resource_generation,
             lock_resource_envelope, status, accepted_count, terminal_count,
             cancellation_enqueued_count, cancellation_set_hash, item_set_hash,
             completed_at
         ) VALUES ($1, $2, $3, 0, $4, 'completed', 0, 0, 0, $5, $6,
                   transaction_timestamp())",
    )
    .bind(active_drain_id)
    .bind(creator_id)
    .bind(active_hash.as_slice())
    .bind(b"active-drain-resource".as_slice())
    .bind([84_u8; 32].as_slice())
    .bind([85_u8; 32].as_slice())
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO lock_payment_generations
             (creator_id, lock_resource_lookup_hash, active_drain_id)
         VALUES ($1, $2, $3)",
    )
    .bind(creator_id)
    .bind(active_hash.as_slice())
    .bind(active_drain_id)
    .execute(pool)
    .await
    .unwrap();

    sqlx::raw_sql(PROVIDER_V2_DRAIN_FENCE_MIGRATION)
        .execute(pool)
        .await
        .unwrap();

    let fenced_rows: Vec<(Vec<u8>, bool)> = sqlx::query_as(
        "SELECT lock_resource_lookup_hash, provider_v2_drain_fenced
         FROM lock_payment_generations WHERE creator_id = $1
         ORDER BY lock_resource_lookup_hash",
    )
    .bind(creator_id)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(
        fenced_rows,
        vec![(cleanup_hash.to_vec(), true), (active_hash.to_vec(), true)]
    );
    assert!(
        sqlx::query(
            "UPDATE lock_payment_generations SET provider_v2_drain_fenced = FALSE
             WHERE creator_id = $1 AND lock_resource_lookup_hash = $2",
        )
        .bind(creator_id)
        .bind([81_u8; 32].as_slice())
        .execute(pool)
        .await
        .is_err()
    );
    database.cleanup().await;
}

#[tokio::test]
async fn migrations_create_the_required_schema_and_are_restart_safe() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();

    run_migrations(pool).await.unwrap();
    run_migrations(pool).await.unwrap();

    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename",
    )
    .fetch_all(pool)
    .await
    .unwrap();

    for table in REQUIRED_TABLES {
        assert!(tables.iter().any(|name| name == table), "missing {table}");
    }
    for retired_table in ["inbox_events", "peer_work_leases", "sdk_states"] {
        assert!(
            !tables.iter().any(|name| name == retired_table),
            "retired table remains: {retired_table}"
        );
    }

    let applied_versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(pool)
            .await
            .unwrap();
    // Each new migration is named here, so that a forgotten or doubled number fails.
    let expected: Vec<i64> = (1..=52).collect();
    assert_eq!(applied_versions, expected);

    // Deleted state is private, so vacuum must not wait for a share of the table.
    let vacuum_settings: Vec<String> = sqlx::query_scalar(
        "SELECT unnest(reloptions) FROM pg_class
         WHERE oid = 'seller_app_state'::regclass
            OR oid = (SELECT reltoastrelid FROM pg_class
                      WHERE oid = 'seller_app_state'::regclass)
         ORDER BY relkind DESC, 1",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(
        vacuum_settings,
        [
            "autovacuum_vacuum_scale_factor=0",
            "autovacuum_vacuum_threshold=100",
        ]
        .repeat(2)
    );

    let proposal_recorded_at: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.columns
         WHERE table_schema = 'public'
           AND table_name = 'payment_request_lifecycles'
           AND column_name = 'proposal_recorded_at'
           AND is_nullable = 'YES'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(proposal_recorded_at, 1);

    let rotation_columns: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.columns
         WHERE table_schema = 'public'
           AND (table_name, column_name) IN
               (('creators', 'bitcoin_account_generation'),
                ('invoices', 'bitcoin_account_generation'),
                ('marketplace_payment_preparations', 'bitcoin_account_generation'))",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(rotation_columns, 3);

    let settlement_address_nullable: String = sqlx::query_scalar(
        "SELECT is_nullable FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'marketplace_settlements'
           AND column_name = 'bitcoin_address_lookup_hash'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(settlement_address_nullable, "YES");
    let usdt_owner_nullable: String = sqlx::query_scalar(
        "SELECT is_nullable FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'usdt_observations'
           AND column_name = 'invoice_id'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(usdt_owner_nullable, "YES");
    let usdt_owner_guards: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM pg_constraint
                 WHERE conname = 'usdt_observation_exactly_one_owner')
              + (SELECT count(*) FROM pg_trigger
                 WHERE tgname = 'usdt_observation_owner_immutable')",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(usdt_owner_guards, 2);
    assert_usdt_constraints_validated(pool, true).await;
    let index_valid: bool = sqlx::query_scalar(
        "SELECT indisvalid FROM pg_index
         WHERE indexrelid = 'usdt_observations_marketplace_settlement_index'::regclass",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(index_valid);
    let claim_trigger: String = sqlx::query_scalar(
        "SELECT pg_get_triggerdef(oid) FROM pg_trigger
         WHERE tgname = 'marketplace_settlements_claim_global_bitcoin_address'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(
        claim_trigger.contains("WHEN ((new.bitcoin_address_lookup_hash IS NOT NULL))"),
        "{claim_trigger}"
    );

    let plaintext_creator_pubky_columns: Vec<String> = sqlx::query_scalar(
        "SELECT table_name \
         FROM information_schema.columns \
         WHERE table_schema = 'public' AND column_name = 'creator_pubky' \
         ORDER BY table_name",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert!(
        plaintext_creator_pubky_columns.is_empty(),
        "raw creator Pubky columns must not be persisted: {plaintext_creator_pubky_columns:?}"
    );
    let forbidden_bitcoin_columns: Vec<String> = sqlx::query_scalar(
        "SELECT table_name || '.' || column_name
         FROM information_schema.columns
         WHERE table_schema = 'public'
           AND column_name IN
               ('derivation_index', 'bitcoin_address', 'required_amount', 'outpoint',
                'observed_sats', 'bound_outpoint_lookup_hash')
         ORDER BY table_name, column_name",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert!(
        forbidden_bitcoin_columns.is_empty(),
        "plaintext Bitcoin columns remain: {forbidden_bitcoin_columns:?}"
    );
    let nullable_current_columns: Vec<String> = sqlx::query_scalar(
        "SELECT table_name || '.' || column_name
         FROM information_schema.columns
         WHERE table_schema = 'public'
           AND column_name IN
               ('payment_record_envelope',
                'derivation_index_lookup_hash',
                'observation_envelope', 'outpoint_lookup_hash',
                'reader_lookup_hash', 'bundle_lookup_hash')
           AND is_nullable <> 'NO'",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert!(nullable_current_columns.is_empty());

    let creator_id: Uuid = sqlx::query_scalar(
        "INSERT INTO creators (creator_lookup_hash, credential_envelope) VALUES ($1, $2) RETURNING id",
    )
    .bind(b"creator-lookup".as_slice())
    .bind(b"encrypted-creator".as_slice())
    .fetch_one(pool)
    .await
    .unwrap();
    assert_ne!(creator_id, Uuid::nil());

    database.cleanup().await;
}

#[tokio::test]
async fn a_database_takes_a_migration_that_comes_after_later_ones() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    run_migrations(pool).await.unwrap();
    // The database of a server that had the ones after it, but not this one.
    sqlx::raw_sql(
        "ALTER TABLE seller_apps DROP COLUMN homeserver_grant_envelope;
         DELETE FROM _sqlx_migrations WHERE version = 49;",
    )
    .execute(pool)
    .await
    .unwrap();

    run_migrations(pool).await.unwrap();

    let applied: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(pool)
            .await
            .unwrap();
    assert_eq!(applied, (1..=52).collect::<Vec<i64>>());
    let grants: i64 =
        sqlx::query_scalar("SELECT count(homeserver_grant_envelope) FROM seller_apps")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(grants, 0);
    database.cleanup().await;
}

#[tokio::test]
async fn drain_ownership_migration_preserves_cleaned_cancellation() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    apply_migrations_through_creator_rotation(pool).await;
    let (cancellation_id, _, _) = seed_cleaned_drain_cancellation(pool).await;

    sqlx::raw_sql(DRAIN_CANCELLATION_OWNERSHIP_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    let drain_required: bool =
        sqlx::query_scalar("SELECT cancellation_drain_required FROM outbox WHERE id = $1")
            .bind(cancellation_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(drain_required);

    database.cleanup().await;
}

#[tokio::test]
async fn drain_ownership_migration_preserves_cleaned_cancellation_adopted_by_rotation() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    apply_migrations_through_creator_rotation(pool).await;
    let (cancellation_id, creator_id, invoice_id) = seed_cleaned_drain_cancellation(pool).await;

    let rotation_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO creator_bitcoin_account_rotations (
             id, creator_id, from_generation, to_generation, cancellation_count
         ) VALUES ($1, $2, 0, 1, 1)",
    )
    .bind(rotation_id)
    .bind(creator_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO creator_bitcoin_account_rotation_items (
             rotation_id, invoice_id, sdk_payment_request_id, classification,
             cancellation_outbox_id, created_at
         ) SELECT $1, $2, cancellation_target_payment_request_id,
                  'cancellation_pending', id, created_at + INTERVAL '1 second'
           FROM outbox WHERE id = $3",
    )
    .bind(rotation_id)
    .bind(invoice_id)
    .bind(cancellation_id)
    .execute(pool)
    .await
    .unwrap();

    sqlx::raw_sql(DRAIN_CANCELLATION_OWNERSHIP_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    let drain_required: bool =
        sqlx::query_scalar("SELECT cancellation_drain_required FROM outbox WHERE id = $1")
            .bind(cancellation_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(drain_required);

    database.cleanup().await;
}

#[tokio::test]
async fn drain_ownership_migration_rejects_ambiguous_cleaned_rotation_cancellation() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    apply_migrations_through_creator_rotation(pool).await;
    let (cancellation_id, creator_id, invoice_id) = seed_cleaned_drain_cancellation(pool).await;

    let rotation_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO creator_bitcoin_account_rotations (
             id, creator_id, from_generation, to_generation, cancellation_count
         ) VALUES ($1, $2, 0, 1, 1)",
    )
    .bind(rotation_id)
    .bind(creator_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO creator_bitcoin_account_rotation_items (
             rotation_id, invoice_id, sdk_payment_request_id, classification,
             cancellation_outbox_id, created_at
         ) SELECT $1, $2, cancellation_target_payment_request_id,
                  'cancellation_pending', id, created_at
           FROM outbox WHERE id = $3",
    )
    .bind(rotation_id)
    .bind(invoice_id)
    .bind(cancellation_id)
    .execute(pool)
    .await
    .unwrap();

    let error = sqlx::raw_sql(DRAIN_CANCELLATION_OWNERSHIP_MIGRATION)
        .execute(pool)
        .await
        .expect_err("ambiguous cleaned cancellation must block the upgrade");
    assert!(
        error
            .to_string()
            .contains("ambiguous cleaned cancellation ownership"),
        "unexpected migration error: {error}"
    );

    database.cleanup().await;
}

#[tokio::test]
async fn drain_ownership_migration_keeps_post_cleanup_rotation_cancellation_rotation_only() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    apply_migrations_through_creator_rotation(pool).await;

    let creator_id = insert_creator(pool).await;
    insert_invoice(
        pool,
        creator_id,
        b"rotation-only-bundle",
        b"rotation-only-request",
    )
    .await;
    let (invoice_id, lock_hash): (Uuid, Vec<u8>) =
        sqlx::query_as("SELECT id, lock_resource_lookup_hash FROM invoices WHERE creator_id = $1")
            .bind(creator_id)
            .fetch_one(pool)
            .await
            .unwrap();
    sqlx::query(
        "INSERT INTO lock_payment_generations (
             creator_id, lock_resource_lookup_hash, current_generation,
             last_cleanup_token, updated_at
         ) VALUES ($1, $2, 1, $3, clock_timestamp())",
    )
    .bind(creator_id)
    .bind(&lock_hash)
    .bind(vec![7_u8; 32])
    .execute(pool)
    .await
    .unwrap();
    let rotation_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO creator_bitcoin_account_rotations (
             id, creator_id, from_generation, to_generation, cancellation_count
         ) VALUES ($1, $2, 0, 1, 1)",
    )
    .bind(rotation_id)
    .bind(creator_id)
    .execute(pool)
    .await
    .unwrap();
    let cancellation_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO outbox (
             id, creator_id, invoice_id, intent_envelope, status, intent_kind,
             cancellation_target_payment_request_id, created_at
         ) SELECT $1, $2, $3, $4, 'queued', 'payment_request_cancellation', $5,
                  updated_at + INTERVAL '1 second'
           FROM lock_payment_generations
           WHERE creator_id = $2 AND lock_resource_lookup_hash = $6",
    )
    .bind(cancellation_id)
    .bind(creator_id)
    .bind(invoice_id)
    .bind(b"encrypted-rotation-cancellation".as_slice())
    .bind("rotation-only-payment-request")
    .bind(&lock_hash)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO creator_bitcoin_account_rotation_items (
             rotation_id, invoice_id, sdk_payment_request_id, classification,
             cancellation_outbox_id, created_at
         ) SELECT $1, $2, cancellation_target_payment_request_id,
                  'cancellation_pending', id, created_at
           FROM outbox WHERE id = $3",
    )
    .bind(rotation_id)
    .bind(invoice_id)
    .bind(cancellation_id)
    .execute(pool)
    .await
    .unwrap();

    sqlx::raw_sql(DRAIN_CANCELLATION_OWNERSHIP_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    let drain_required: bool =
        sqlx::query_scalar("SELECT cancellation_drain_required FROM outbox WHERE id = $1")
            .bind(cancellation_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(!drain_required);

    database.cleanup().await;
}

#[tokio::test]
async fn settlement_migration_backfills_invoice_owners_and_rejects_unbackfillable_active_rows() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    apply_pre_settlement_migrations(database.pool()).await;
    let creator_id = insert_creator(database.pool()).await;
    insert_invoice(
        database.pool(),
        creator_id,
        b"upgrade-bundle",
        b"upgrade-request",
    )
    .await;
    let expected_owner: (Vec<u8>, Uuid) = sqlx::query_as(
        "SELECT bitcoin_address_lookup_hash, id FROM invoices WHERE creator_id = $1",
    )
    .bind(creator_id)
    .fetch_one(database.pool())
    .await
    .unwrap();

    let mut migration = database.pool().begin().await.unwrap();
    sqlx::raw_sql(SETTLEMENT_MIGRATION)
        .execute(&mut *migration)
        .await
        .unwrap();
    migration.commit().await.unwrap();
    let actual_owner: (Vec<u8>, Uuid) = sqlx::query_as(
        "SELECT bitcoin_address_lookup_hash, invoice_id
         FROM bitcoin_address_owners WHERE invoice_id = $1",
    )
    .bind(expected_owner.1)
    .fetch_one(database.pool())
    .await
    .unwrap();
    assert_eq!(actual_owner, expected_owner);
    database.cleanup().await;

    let database = TestDatabase::create().await;
    apply_pre_settlement_migrations(database.pool()).await;
    let creator_id = insert_creator(database.pool()).await;
    sqlx::query(
        "INSERT INTO marketplace_payment_preparations (
             id, creator_id, operation_lookup_hash, request_lookup_hash,
             reader_lookup_hash, preparation_envelope, state, prepared_at,
             prepare_expires_at, activated_at, payment_deadline
         ) VALUES ($1, $2, $3, $4, $5, $6, 'active', NOW(),
                   NOW() + INTERVAL '1 hour', NOW(), NOW() + INTERVAL '24 hours')",
    )
    .bind(Uuid::new_v4())
    .bind(creator_id)
    .bind(vec![1_u8; 32])
    .bind(vec![2_u8; 32])
    .bind(vec![3_u8; 32])
    .bind(b"encrypted-preparation".as_slice())
    .execute(database.pool())
    .await
    .unwrap();
    let mut migration = database.pool().begin().await.unwrap();
    let error = sqlx::raw_sql(SETTLEMENT_MIGRATION)
        .execute(&mut *migration)
        .await
        .expect_err("active preparation without an application-owned record must block upgrade");
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("P0001")
    );
    migration.rollback().await.unwrap();
    database.cleanup().await;
}

#[tokio::test]
async fn resolution_migration_upgrades_settlement_schema_and_enforces_immutability() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    apply_pre_settlement_migrations(pool).await;
    let creator_id = insert_creator(pool).await;

    let mut settlement = pool.begin().await.unwrap();
    sqlx::raw_sql(SETTLEMENT_MIGRATION)
        .execute(&mut *settlement)
        .await
        .unwrap();
    settlement.commit().await.unwrap();

    sqlx::raw_sql(MARKETPLACE_OBSERVATION_MIGRATION)
        .execute(pool)
        .await
        .unwrap();

    let preparation_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO marketplace_payment_preparations (
             id, creator_id, operation_lookup_hash, request_lookup_hash,
             reader_lookup_hash, preparation_envelope, state, prepared_at,
             prepare_expires_at
         ) VALUES ($1, $2, $3, $4, $5, $6, 'prepared', NOW(), NOW() + INTERVAL '1 hour')",
    )
    .bind(preparation_id)
    .bind(creator_id)
    .bind(vec![1_u8; 32])
    .bind(vec![2_u8; 32])
    .bind(vec![3_u8; 32])
    .bind(b"encrypted-preparation".as_slice())
    .execute(pool)
    .await
    .unwrap();

    let mut resolution = pool.begin().await.unwrap();
    sqlx::raw_sql(RESOLUTION_MIGRATION)
        .execute(&mut *resolution)
        .await
        .unwrap();
    resolution.commit().await.unwrap();

    sqlx::query(
        "UPDATE marketplace_payment_preparations
         SET business_outcome = 'refunded', resolved_at = clock_timestamp()
         WHERE id = $1",
    )
    .bind(preparation_id)
    .execute(pool)
    .await
    .unwrap();
    assert_check_violation(
        sqlx::query(
            "UPDATE marketplace_payment_preparations
             SET business_outcome = 'abandoned', resolved_at = clock_timestamp()
             WHERE id = $1",
        )
        .bind(preparation_id)
        .execute(pool)
        .await,
    );

    let settlement_indexes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_indexes
         WHERE schemaname = 'public'
           AND indexname IN (
               'marketplace_settlements_pkey',
               'marketplace_settlements_bitcoin_address_lookup_hash_key',
               'payment_request_lifecycles_marketplace_index'
           )",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(settlement_indexes, 3);
    database.cleanup().await;
}

#[tokio::test]
async fn migrations_wait_for_the_postgresql_advisory_lock_without_cancelling_the_waiter() {
    let _migration_test_guard = migration_test_lock().lock().await;
    tokio::task::LocalSet::new()
        .run_until(async {
            let database = TestDatabase::create().await;
            let pool = database.pool().clone();
            let mut lock_connection = database.acquire_connection().await;

            sqlx::query("SELECT pg_advisory_lock($1)")
                .bind(MIGRATION_ADVISORY_LOCK_KEY)
                .execute(&mut *lock_connection)
                .await
                .unwrap();

            let migration_pool = pool.clone();
            let blocked_migration =
                tokio::task::spawn_local(async move { run_migrations(&migration_pool).await });
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(
                !blocked_migration.is_finished(),
                "migration unexpectedly completed while its advisory lock was held"
            );

            sqlx::query("SELECT pg_advisory_unlock($1)")
                .bind(MIGRATION_ADVISORY_LOCK_KEY)
                .execute(&mut *lock_connection)
                .await
                .unwrap();

            blocked_migration.await.unwrap().unwrap();
            run_migrations(&pool).await.unwrap();
            drop(lock_connection);
            database.cleanup().await;
        })
        .await;
}

#[tokio::test]
async fn cancelling_a_migration_after_it_acquires_the_advisory_lock_releases_the_session_lock() {
    let _migration_test_guard = migration_test_lock().lock().await;
    tokio::task::LocalSet::new()
        .run_until(async {
            let database = TestDatabase::create().await;
            let pool = database.pool().clone();
            let independent_options = PgConnectOptions::from_str(
                &std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL must be set"),
            )
            .unwrap()
            .database(database.database_name());
            let mut independent_connection = PgConnection::connect_with(&independent_options)
                .await
                .unwrap();

            run_migrations(&pool).await.unwrap();
            sqlx::query("BEGIN")
                .execute(&mut independent_connection)
                .await
                .unwrap();
            sqlx::query("LOCK TABLE _sqlx_migrations IN ACCESS EXCLUSIVE MODE")
                .execute(&mut independent_connection)
                .await
                .unwrap();

            let migration_pool = pool.clone();
            let migration =
                tokio::task::spawn_local(async move { run_migrations(&migration_pool).await });

            wait_until_advisory_lock_is_held(&mut independent_connection).await;
            migration.abort();
            assert!(migration.await.unwrap_err().is_cancelled());

            sqlx::query("ROLLBACK")
                .execute(&mut independent_connection)
                .await
                .unwrap();
            acquire_and_release_advisory_lock(&mut independent_connection).await;
            run_migrations(&pool).await.unwrap();

            independent_connection.close().await.unwrap();
            database.cleanup().await;
        })
        .await;
}

#[tokio::test]
async fn dropping_test_database_without_cleanup_drops_its_temporary_database() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let database_name = database.database_name().to_owned();
    drop(database);

    let admin_options = PgConnectOptions::from_str(
        &std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL must be set"),
    )
    .unwrap();
    let mut admin_connection = PgConnection::connect_with(&admin_options).await.unwrap();
    let database_exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(&database_name)
            .fetch_one(&mut admin_connection)
            .await
            .unwrap();

    if database_exists {
        sqlx::query(&format!("DROP DATABASE {database_name}"))
            .execute(&mut admin_connection)
            .await
            .unwrap();
    }
    admin_connection.close().await.unwrap();
    assert!(
        !database_exists,
        "dropping TestDatabase without cleanup leaked {database_name}"
    );
}

#[tokio::test]
async fn failed_migrations_release_the_postgresql_advisory_lock() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    run_migrations(pool).await.unwrap();

    let mut lock_connection = database.acquire_connection().await;
    sqlx::query("UPDATE _sqlx_migrations SET checksum = $1 WHERE version = 1")
        .bind(vec![0_u8; 32])
        .execute(pool)
        .await
        .unwrap();

    assert!(
        run_migrations(pool).await.is_err(),
        "corrupted migration unexpectedly succeeded"
    );

    let acquired_after_failure: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(MIGRATION_ADVISORY_LOCK_KEY)
        .fetch_one(&mut *lock_connection)
        .await
        .unwrap();
    assert!(
        acquired_after_failure,
        "failed migrations must release their advisory lock"
    );
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(MIGRATION_ADVISORY_LOCK_KEY)
        .execute(&mut *lock_connection)
        .await
        .unwrap();

    drop(lock_connection);
    database.cleanup().await;
}

#[tokio::test]
async fn schema_uniqueness_constraints_reject_duplicate_lookup_keys() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    run_migrations(pool).await.unwrap();
    let creator_id = insert_creator(pool).await;

    sqlx::query(
        "INSERT INTO reader_assignments \
         (creator_id, reader_lookup_hash, bundle_lookup_hash, assignment_envelope) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(creator_id)
    .bind(b"reader".as_slice())
    .bind(b"bundle".as_slice())
    .bind(b"encrypted-assignment".as_slice())
    .execute(pool)
    .await
    .unwrap();
    assert_unique_violation(
        sqlx::query(
            "INSERT INTO reader_assignments \
             (creator_id, reader_lookup_hash, bundle_lookup_hash, assignment_envelope) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(creator_id)
        .bind(b"reader".as_slice())
        .bind(b"bundle".as_slice())
        .bind(b"another-encrypted-assignment".as_slice())
        .execute(pool)
        .await,
    );

    insert_invoice(pool, creator_id, b"bundle-a", b"request-a").await;
    assert_unique_violation(
        insert_invoice_result(pool, creator_id, b"bundle-a", b"request-b").await,
    );
    assert_unique_violation(
        insert_invoice_result(pool, creator_id, b"bundle-b", b"request-a").await,
    );
    insert_invoice(pool, creator_id, b"bundle-identity", b"request-identity-a").await;
    assert_unique_violation(
        insert_invoice_result_with_reader(
            pool,
            creator_id,
            b"different-reader",
            b"bundle-identity",
            b"request-identity-b",
        )
        .await,
    );

    let first_derivation_hash: Vec<u8> = sqlx::query_scalar(
        "SELECT derivation_index_lookup_hash
         FROM invoices WHERE payment_request_lookup_hash = $1",
    )
    .bind(b"request-a".as_slice())
    .fetch_one(pool)
    .await
    .unwrap();
    insert_invoice(pool, creator_id, b"bundle-index", b"request-index").await;
    // Another account of the seller has an address with the same index, but not the same address.
    sqlx::query(
        "UPDATE invoices SET derivation_index_lookup_hash = $1
         WHERE payment_request_lookup_hash = $2",
    )
    .bind(first_derivation_hash)
    .bind(b"request-index".as_slice())
    .execute(pool)
    .await
    .unwrap();
    assert_unique_violation(
        sqlx::query(
            "UPDATE invoices SET bitcoin_address_lookup_hash = first.bitcoin_address_lookup_hash
             FROM invoices first
             WHERE invoices.payment_request_lookup_hash = $1
               AND first.payment_request_lookup_hash = $2",
        )
        .bind(b"request-index".as_slice())
        .bind(b"request-a".as_slice())
        .execute(pool)
        .await,
    );

    insert_invoice(pool, creator_id, b"bundle-c", b"request-c").await;
    insert_invoice(pool, creator_id, b"bundle-d", b"request-d").await;
    let first_invoice: Uuid =
        sqlx::query_scalar("SELECT id FROM invoices WHERE payment_request_lookup_hash = $1")
            .bind(b"request-c".as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    let second_invoice: Uuid =
        sqlx::query_scalar("SELECT id FROM invoices WHERE payment_request_lookup_hash = $1")
            .bind(b"request-d".as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    let outpoint_hash = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO bitcoin_observations
         (invoice_id, observation_envelope, outpoint_lookup_hash, active,
          confirmations, present, first_observed_at)
         VALUES ($1, $2, $3, TRUE, 0, TRUE, clock_timestamp())",
    )
    .bind(first_invoice)
    .bind(b"encrypted-observation-a".as_slice())
    .bind(outpoint_hash.as_bytes().as_slice())
    .execute(pool)
    .await
    .unwrap();
    assert_unique_violation(
        sqlx::query(
            "INSERT INTO bitcoin_observations
             (invoice_id, observation_envelope, outpoint_lookup_hash, active,
              confirmations, present, first_observed_at)
             VALUES ($1, $2, $3, TRUE, 0, TRUE, clock_timestamp())",
        )
        .bind(second_invoice)
        .bind(b"encrypted-observation-b".as_slice())
        .bind(outpoint_hash.as_bytes().as_slice())
        .execute(pool)
        .await,
    );

    let invoice_address_hash: Vec<u8> =
        sqlx::query_scalar("SELECT bitcoin_address_lookup_hash FROM invoices WHERE id = $1")
            .bind(first_invoice)
            .fetch_one(pool)
            .await
            .unwrap();
    let marketplace_preparation_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO marketplace_payment_preparations (
             id, creator_id, operation_lookup_hash, request_lookup_hash,
             reader_lookup_hash, preparation_envelope, state, prepared_at,
             prepare_expires_at, activated_at, payment_deadline
         ) VALUES ($1, $2, $3, $4, $5, $6, 'active', NOW(),
                   NOW() + INTERVAL '1 hour', NOW(), NOW() + INTERVAL '24 hours')",
    )
    .bind(marketplace_preparation_id)
    .bind(creator_id)
    .bind(vec![41_u8; 32])
    .bind(vec![42_u8; 32])
    .bind(vec![43_u8; 32])
    .bind(b"encrypted-preparation".as_slice())
    .execute(pool)
    .await
    .unwrap();
    assert_unique_violation(
        sqlx::query(
            "INSERT INTO marketplace_settlements (
                 preparation_id, creator_id, payment_record_envelope,
                 bitcoin_address_lookup_hash, derivation_index_lookup_hash
             ) VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(marketplace_preparation_id)
        .bind(creator_id)
        .bind(b"encrypted-marketplace-payment".as_slice())
        .bind(&invoice_address_hash)
        .bind(vec![44_u8; 32])
        .execute(pool)
        .await,
    );
    let marketplace_address_hash = vec![45_u8; 32];
    sqlx::query(
        "INSERT INTO marketplace_settlements (
             preparation_id, creator_id, payment_record_envelope,
             bitcoin_address_lookup_hash, derivation_index_lookup_hash
         ) VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(marketplace_preparation_id)
    .bind(creator_id)
    .bind(b"encrypted-marketplace-payment".as_slice())
    .bind(&marketplace_address_hash)
    .bind(vec![44_u8; 32])
    .execute(pool)
    .await
    .unwrap();
    assert_unique_violation(
        sqlx::query("UPDATE invoices SET bitcoin_address_lookup_hash = $1 WHERE id = $2")
            .bind(marketplace_address_hash)
            .bind(second_invoice)
            .execute(pool)
            .await,
    );

    database.cleanup().await;
}

#[tokio::test]
async fn outbox_sdk_identifier_constraints_reject_unattributable_terminal_rows() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    run_migrations(pool).await.unwrap();
    let creator_id = insert_creator(pool).await;

    assert_check_violation(
        sqlx::query(
            "INSERT INTO outbox (creator_id, intent_envelope, intent_kind, status)
             VALUES ($1, $2, 'endpoint_publication', 'sent')",
        )
        .bind(creator_id)
        .bind(b"encrypted-intent".as_slice())
        .execute(pool)
        .await,
    );
    assert_check_violation(
        sqlx::query(
            "INSERT INTO outbox
             (creator_id, intent_envelope, intent_kind, status, sdk_outbound_message_id)
             VALUES ($1, $2, 'endpoint_publication', 'delivered', '01')",
        )
        .bind(creator_id)
        .bind(b"encrypted-intent".as_slice())
        .execute(pool)
        .await,
    );
    assert_check_violation(
        sqlx::query(
            "INSERT INTO outbox
             (creator_id, intent_envelope, intent_kind, status, sdk_event_id)
             VALUES ($1, $2, 'endpoint_publication', 'queued', 'event-id')",
        )
        .bind(creator_id)
        .bind(b"encrypted-intent".as_slice())
        .execute(pool)
        .await,
    );

    // Nothing can be given to a buyer whose request is unknown.
    assert_check_violation(
        sqlx::query(
            "INSERT INTO outbox (creator_id, intent_envelope, intent_kind, status, owed)
             VALUES ($1, $2, 'endpoint_publication', 'queued', 'cancellation')",
        )
        .bind(creator_id)
        .bind(b"encrypted-intent".as_slice())
        .execute(pool)
        .await,
    );

    database.cleanup().await;
}

#[tokio::test]
async fn maybe_sent_migration_marks_requests_whose_earlier_tries_are_unknown() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    run_migrations(pool).await.unwrap();
    let creator_id = insert_creator(pool).await;
    let mut requests = Vec::new();
    for (status, tries, error, maybe_sent) in [
        ("queued", 0, None, false),
        ("retryable", 1, Some("registry_fetch"), false),
        ("retryable", 2, Some("registry_fetch"), true),
        ("retryable", 1, Some("payment_request_proposal"), true),
        ("retryable", 1, None, true),
        ("leased", 1, None, true),
        ("permanently_failed", 2, Some("permanent"), false),
    ] {
        let id: Uuid = sqlx::query_scalar(
            "INSERT INTO outbox
             (creator_id, intent_envelope, intent_kind, proposal_lookup_hash, status,
              attempt_count, error_class)
             VALUES ($1, $2, 'payment_request_proposal', $3, $4, $5, $6) RETURNING id",
        )
        .bind(creator_id)
        .bind(b"encrypted-intent".as_slice())
        .bind(b"proposal".as_slice())
        .bind(status)
        .bind(tries)
        .bind(error)
        .fetch_one(pool)
        .await
        .unwrap();
        requests.push((id, maybe_sent));
    }

    sqlx::raw_sql(MAYBE_SENT_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    for (index, (id, maybe_sent)) in requests.into_iter().enumerate() {
        let marked: bool = sqlx::query_scalar("SELECT maybe_sent FROM outbox WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(marked, maybe_sent, "request {index}");
    }
    database.cleanup().await;
}

#[tokio::test]
async fn enum_like_status_columns_allow_unexpected_text_for_read_time_validation() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    run_migrations(pool).await.unwrap();
    let creator_id = insert_creator(pool).await;
    insert_invoice(pool, creator_id, b"bundle-a", b"request-a").await;

    sqlx::query("UPDATE invoices SET payment_status = $1 WHERE creator_id = $2")
        .bind("unexpected_corrupt_status")
        .bind(creator_id)
        .execute(pool)
        .await
        .unwrap();

    let status: String = sqlx::query("SELECT payment_status FROM invoices WHERE creator_id = $1")
        .bind(creator_id)
        .fetch_one(pool)
        .await
        .unwrap()
        .get("payment_status");
    assert_eq!(status, "unexpected_corrupt_status");

    database.cleanup().await;
}

#[tokio::test]
async fn observation_migration_upgrades_existing_locks_evidence_without_rewriting_it() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    apply_pre_settlement_migrations(pool).await;
    sqlx::raw_sql(SETTLEMENT_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    let creator_id = insert_creator(pool).await;
    insert_invoice(pool, creator_id, b"upgrade-bundle", b"upgrade-request").await;
    let invoice_id: Uuid =
        sqlx::query_scalar("SELECT id FROM invoices WHERE payment_request_lookup_hash = $1")
            .bind(b"upgrade-request".as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    let outpoint_hash = vec![71_u8; 32];
    let created_at: time::OffsetDateTime = sqlx::query_scalar(
        "INSERT INTO bitcoin_observations
         (invoice_id, observation_envelope, outpoint_lookup_hash, active,
          confirmations, present)
         VALUES ($1, $2, $3, TRUE, 0, TRUE)
         RETURNING created_at",
    )
    .bind(invoice_id)
    .bind(b"encrypted-upgrade-observation".as_slice())
    .bind(&outpoint_hash)
    .fetch_one(pool)
    .await
    .unwrap();

    sqlx::raw_sql(MARKETPLACE_OBSERVATION_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    let upgraded: (Option<Uuid>, Option<Uuid>, time::OffsetDateTime, Vec<u8>) = sqlx::query_as(
        "SELECT invoice_id, marketplace_preparation_id, first_observed_at,
                observation_envelope
         FROM bitcoin_observations WHERE outpoint_lookup_hash = $1",
    )
    .bind(&outpoint_hash)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        upgraded,
        (
            Some(invoice_id),
            None,
            created_at,
            b"encrypted-upgrade-observation".to_vec(),
        )
    );
    assert_check_violation(
        sqlx::query(
            "UPDATE bitcoin_observations SET invoice_id = NULL
             WHERE outpoint_lookup_hash = $1",
        )
        .bind(&outpoint_hash)
        .execute(pool)
        .await,
    );
    assert_check_violation(
        sqlx::query(
            "UPDATE bitcoin_observations SET first_observed_at = first_observed_at + INTERVAL '1 second'
             WHERE outpoint_lookup_hash = $1",
        )
        .bind(&outpoint_hash)
        .execute(pool)
        .await,
    );
    assert_check_violation(
        sqlx::query("DELETE FROM bitcoin_observations WHERE outpoint_lookup_hash = $1")
            .bind(&outpoint_hash)
            .execute(pool)
            .await,
    );
    database.cleanup().await;
}

#[tokio::test]
async fn usdt_migration_keeps_locks_receipts_and_pins_one_immutable_owner() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    apply_pre_settlement_migrations(pool).await;
    for migration in [
        SETTLEMENT_MIGRATION,
        MARKETPLACE_OBSERVATION_MIGRATION,
        RESOLUTION_MIGRATION,
        OPTIONAL_RAIL_MIGRATION,
    ] {
        sqlx::raw_sql(migration).execute(pool).await.unwrap();
    }
    let creator_id = insert_creator(pool).await;
    insert_invoice(pool, creator_id, b"usdt-bundle", b"usdt-request").await;
    let invoice_id: Uuid =
        sqlx::query_scalar("SELECT id FROM invoices WHERE payment_request_lookup_hash = $1")
            .bind(b"usdt-request".as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    let transfer_hash = vec![81_u8; 32];
    sqlx::query(
        "INSERT INTO usdt_observations
         (id, invoice_id, transfer_lookup_hash, observation_envelope, confirmations,
          present, finalized)
         VALUES ($1, $2, $3, $4, 3, TRUE, FALSE)",
    )
    .bind(Uuid::new_v4())
    .bind(invoice_id)
    .bind(&transfer_hash)
    .bind(b"encrypted-usdt-observation".as_slice())
    .execute(pool)
    .await
    .unwrap();

    sqlx::raw_sql(USDT_OBSERVATION_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    // The live table is only touched briefly: constraints start NOT VALID but are
    // already enforced for every new or changed row.
    assert_usdt_constraints_validated(pool, false).await;
    let upgraded: (Option<Uuid>, Option<Uuid>, Vec<u8>, i32) = sqlx::query_as(
        "SELECT invoice_id, marketplace_preparation_id, observation_envelope, confirmations
         FROM usdt_observations WHERE transfer_lookup_hash = $1",
    )
    .bind(&transfer_hash)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        upgraded,
        (
            Some(invoice_id),
            None,
            b"encrypted-usdt-observation".to_vec(),
            3
        )
    );
    assert_check_violation(
        sqlx::query(
            "UPDATE usdt_observations SET invoice_id = NULL WHERE transfer_lookup_hash = $1",
        )
        .bind(&transfer_hash)
        .execute(pool)
        .await,
    );
    assert_check_violation(
        sqlx::query(
            "UPDATE usdt_observations SET transfer_lookup_hash = $2 WHERE transfer_lookup_hash = $1",
        )
        .bind(&transfer_hash)
        .bind(vec![82_u8; 32])
        .execute(pool)
        .await,
    );
    assert_check_violation(
        sqlx::query(
            "INSERT INTO usdt_observations
             (id, transfer_lookup_hash, observation_envelope, confirmations, present, finalized)
             VALUES ($1, $2, $3, 0, TRUE, FALSE)",
        )
        .bind(Uuid::new_v4())
        .bind(vec![83_u8; 32])
        .bind(b"ownerless".as_slice())
        .execute(pool)
        .await,
    );
    sqlx::query("UPDATE usdt_observations SET confirmations = 9 WHERE transfer_lookup_hash = $1")
        .bind(&transfer_hash)
        .execute(pool)
        .await
        .unwrap();

    sqlx::raw_sql(USDT_VALIDATION_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    assert_usdt_constraints_validated(pool, true).await;
    sqlx::raw_sql(USDT_INDEX_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    let index: (bool, String) = sqlx::query_as(
        "SELECT index.indisvalid, pg_get_indexdef(index.indexrelid)
         FROM pg_index index
         WHERE index.indexrelid = 'usdt_observations_marketplace_settlement_index'::regclass",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(index.0);
    assert!(
        index
            .1
            .contains("WHERE (marketplace_preparation_id IS NOT NULL)")
    );
    database.cleanup().await;
}

async fn assert_usdt_constraints_validated(pool: &PgPool, validated: bool) {
    let states: Vec<(String, bool)> = sqlx::query_as(
        "SELECT conname::text, convalidated FROM pg_constraint
         WHERE conrelid = 'usdt_observations'::regclass
           AND conname IN ('usdt_observations_marketplace_preparation_id_fkey',
                           'usdt_observation_exactly_one_owner')
         ORDER BY conname",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(
        states,
        vec![
            ("usdt_observation_exactly_one_owner".to_owned(), validated),
            (
                "usdt_observations_marketplace_preparation_id_fkey".to_owned(),
                validated
            ),
        ]
    );
}

async fn insert_usdt_receipt(
    executor: impl sqlx::PgExecutor<'_>,
    invoice_id: Uuid,
    transfer_byte: u8,
) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    sqlx::query(
        "INSERT INTO usdt_observations
         (id, invoice_id, transfer_lookup_hash, observation_envelope, confirmations,
          present, finalized)
         VALUES ($1, $2, $3, $4, 1, TRUE, FALSE)",
    )
    .bind(Uuid::new_v4())
    .bind(invoice_id)
    .bind(vec![transfer_byte; 32])
    .bind(b"encrypted-usdt-observation".as_slice())
    .execute(executor)
    .await
}

/// A live Locks table: everything through `0018` applied, one receipt present.
async fn live_usdt_table_through_0018(pool: &PgPool) -> Uuid {
    apply_pre_settlement_migrations(pool).await;
    for migration in [
        SETTLEMENT_MIGRATION,
        MARKETPLACE_OBSERVATION_MIGRATION,
        RESOLUTION_MIGRATION,
        OPTIONAL_RAIL_MIGRATION,
        USDT_OBSERVATION_MIGRATION,
    ] {
        sqlx::raw_sql(migration).execute(pool).await.unwrap();
    }
    let creator_id = insert_creator(pool).await;
    insert_invoice(pool, creator_id, b"live-bundle", b"live-request").await;
    let invoice_id: Uuid =
        sqlx::query_scalar("SELECT id FROM invoices WHERE payment_request_lookup_hash = $1")
            .bind(b"live-request".as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    insert_usdt_receipt(pool, invoice_id, 1).await.unwrap();
    invoice_id
}

/// The index build waits for older transactions but must never stall Locks, and the
/// validation must not wait for them at all.
#[tokio::test]
async fn usdt_validation_and_index_migrations_do_not_block_locks_writers() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    let invoice_id = live_usdt_table_through_0018(pool).await;

    // A Locks writer is mid-transaction while the migrations run.
    let mut open_writer = pool.begin().await.unwrap();
    insert_usdt_receipt(&mut *open_writer, invoice_id, 2)
        .await
        .unwrap();

    tokio::time::timeout(
        Duration::from_secs(5),
        sqlx::raw_sql(USDT_VALIDATION_MIGRATION).execute(pool),
    )
    .await
    .expect("validation must not wait for an open writer")
    .unwrap();
    assert_usdt_constraints_validated(pool, true).await;

    let index_pool = pool.clone();
    let index = tokio::spawn(async move {
        sqlx::raw_sql(USDT_INDEX_MIGRATION)
            .execute(&index_pool)
            .await
            .unwrap();
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !index.is_finished(),
        "a concurrent build waits for the older writer"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        insert_usdt_receipt(pool, invoice_id, 3).await.unwrap();
        sqlx::query(
            "UPDATE usdt_observations SET confirmations = 5 WHERE transfer_lookup_hash = $1",
        )
        .bind(vec![1_u8; 32])
        .execute(pool)
        .await
        .unwrap();
    })
    .await
    .expect("Locks writes must not be blocked by the index build");

    open_writer.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(20), index)
        .await
        .expect("index build finishes once the older writer commits")
        .unwrap();
    let valid: bool = sqlx::query_scalar(
        "SELECT indisvalid FROM pg_index
         WHERE indexrelid = 'usdt_observations_marketplace_settlement_index'::regclass",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(valid);
    database.cleanup().await;
}

async fn apply_pre_settlement_migrations(pool: &PgPool) {
    let mut transaction = pool.begin().await.unwrap();
    for migration in PRE_SETTLEMENT_MIGRATIONS {
        sqlx::raw_sql(migration)
            .execute(&mut *transaction)
            .await
            .unwrap();
    }
    transaction.commit().await.unwrap();
}

async fn apply_migrations_through_creator_rotation(pool: &PgPool) {
    apply_pre_settlement_migrations(pool).await;
    for migration in [
        SETTLEMENT_MIGRATION,
        MARKETPLACE_OBSERVATION_MIGRATION,
        RESOLUTION_MIGRATION,
        OPTIONAL_RAIL_MIGRATION,
        USDT_OBSERVATION_MIGRATION,
        USDT_VALIDATION_MIGRATION,
        USDT_INDEX_MIGRATION,
        CREATOR_ROTATION_MIGRATION,
    ] {
        sqlx::raw_sql(migration).execute(pool).await.unwrap();
    }
}

async fn seed_cleaned_drain_cancellation(pool: &PgPool) -> (Uuid, Uuid, Uuid) {
    let creator_id = insert_creator(pool).await;
    insert_invoice(
        pool,
        creator_id,
        b"cleaned-drain-bundle",
        b"cleaned-drain-request",
    )
    .await;
    let (invoice_id, lock_hash): (Uuid, Vec<u8>) =
        sqlx::query_as("SELECT id, lock_resource_lookup_hash FROM invoices WHERE creator_id = $1")
            .bind(creator_id)
            .fetch_one(pool)
            .await
            .unwrap();
    let request_id = "cleaned-drain-payment-request";
    sqlx::query(
        "INSERT INTO payment_request_lifecycles (
             sdk_payment_request_id, invoice_id, request_state,
             last_outbound_message_id, last_event_at
         ) VALUES ($1, $2, 'proposed', 1, clock_timestamp())",
    )
    .bind(request_id)
    .bind(invoice_id)
    .execute(pool)
    .await
    .unwrap();
    let cancellation_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO outbox (
             id, creator_id, invoice_id, intent_envelope, status, intent_kind,
             cancellation_target_payment_request_id
         ) VALUES ($1, $2, $3, $4, 'queued',
                   'payment_request_cancellation', $5)",
    )
    .bind(cancellation_id)
    .bind(creator_id)
    .bind(invoice_id)
    .bind(b"encrypted-cancellation".as_slice())
    .bind(request_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO lock_payment_generations (
             creator_id, lock_resource_lookup_hash, last_cleanup_token
         ) VALUES ($1, $2, $3)",
    )
    .bind(creator_id)
    .bind(&lock_hash)
    .bind(vec![7_u8; 32])
    .execute(pool)
    .await
    .unwrap();
    let drain_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO payment_drains (
             id, creator_id, lock_resource_lookup_hash, lock_resource_generation,
             lock_resource_envelope, status, accepted_count, terminal_count,
             cancellation_enqueued_count, cancellation_set_hash, item_set_hash,
             completed_at
         ) VALUES ($1, $2, $3, 0, $4, 'completed', 0, 0, 1, $5, $6,
                   clock_timestamp())",
    )
    .bind(drain_id)
    .bind(creator_id)
    .bind(&lock_hash)
    .bind(b"encrypted-lock".as_slice())
    .bind(vec![8_u8; 32])
    .bind(vec![9_u8; 32])
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE lock_payment_generations SET active_drain_id = $1
         WHERE creator_id = $2 AND lock_resource_lookup_hash = $3",
    )
    .bind(drain_id)
    .bind(creator_id)
    .bind(&lock_hash)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO payment_drain_items (drain_id, invoice_id, classification)
         VALUES ($1, $2, 'cancellation_enqueued')",
    )
    .bind(drain_id)
    .bind(invoice_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO payment_drain_cancellations (
             drain_id, invoice_id, sdk_payment_request_id, cancellation_outbox_id
         ) VALUES ($1, $2, $3, $4)",
    )
    .bind(drain_id)
    .bind(invoice_id)
    .bind(request_id)
    .bind(cancellation_id)
    .execute(pool)
    .await
    .unwrap();

    sqlx::query("DELETE FROM payment_drains WHERE id = $1")
        .bind(drain_id)
        .execute(pool)
        .await
        .unwrap();
    let retained_before_upgrade: (bool, i64) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM outbox WHERE id = $1),
                (SELECT count(*) FROM payment_drain_cancellations
                 WHERE cancellation_outbox_id = $1)",
    )
    .bind(cancellation_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(retained_before_upgrade, (true, 0));
    (cancellation_id, creator_id, invoice_id)
}

async fn insert_creator(pool: &PgPool) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO creators (creator_lookup_hash, credential_envelope) VALUES ($1, $2) RETURNING id",
    )
    .bind(b"creator-a".as_slice())
    .bind(b"encrypted-creator".as_slice())
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn insert_invoice(pool: &PgPool, creator_id: Uuid, bundle_hash: &[u8], request_hash: &[u8]) {
    insert_invoice_result(pool, creator_id, bundle_hash, request_hash)
        .await
        .unwrap();
}

async fn insert_invoice_result(
    pool: &PgPool,
    creator_id: Uuid,
    bundle_hash: &[u8],
    request_hash: &[u8],
) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    insert_invoice_result_with_reader(pool, creator_id, b"reader", bundle_hash, request_hash).await
}

async fn insert_invoice_result_with_reader(
    pool: &PgPool,
    creator_id: Uuid,
    reader_hash: &[u8],
    bundle_hash: &[u8],
    request_hash: &[u8],
) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    let mut address_hash = Uuid::new_v4().as_bytes().to_vec();
    address_hash.extend_from_slice(Uuid::new_v4().as_bytes());
    let mut derivation_index_hash = Uuid::new_v4().as_bytes().to_vec();
    derivation_index_hash.extend_from_slice(Uuid::new_v4().as_bytes());
    let lock_resource_hash = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO invoices \
         (creator_id, reader_lookup_hash, bundle_lookup_hash, payment_request_lookup_hash, \
          invoice_envelope, payment_record_envelope, bitcoin_address_lookup_hash,
          derivation_index_lookup_hash, payment_status, lock_resource_lookup_hash,
          invoice_created_at, proposal_expires_at, payment_deadline,
          proposal_acceptance_seconds, payment_window_seconds) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                 NOW(), NOW() + INTERVAL '1 hour', NOW() + INTERVAL '24 hours', 3600, 86400)",
    )
    .bind(creator_id)
    .bind(reader_hash)
    .bind(bundle_hash)
    .bind(request_hash)
    .bind(b"encrypted-invoice".as_slice())
    .bind(b"encrypted-payment-record".as_slice())
    .bind(address_hash)
    .bind(derivation_index_hash)
    .bind("undetected")
    .bind(lock_resource_hash.as_bytes().as_slice())
    .execute(pool)
    .await
}

fn assert_unique_violation(result: Result<sqlx::postgres::PgQueryResult, sqlx::Error>) {
    let error = result.expect_err("duplicate row unexpectedly succeeded");
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("23505")
    );
}

fn assert_check_violation(result: Result<sqlx::postgres::PgQueryResult, sqlx::Error>) {
    let error = result.expect_err("expected a check-constraint violation");
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
}

async fn wait_until_advisory_lock_is_held(connection: &mut PgConnection) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
                .bind(MIGRATION_ADVISORY_LOCK_KEY)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            if !acquired {
                return;
            }
            sqlx::query("SELECT pg_advisory_unlock($1)")
                .bind(MIGRATION_ADVISORY_LOCK_KEY)
                .execute(&mut *connection)
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("migration never acquired its advisory lock");
}

async fn acquire_and_release_advisory_lock(connection: &mut PgConnection) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
                .bind(MIGRATION_ADVISORY_LOCK_KEY)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            if acquired {
                sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(MIGRATION_ADVISORY_LOCK_KEY)
                    .execute(&mut *connection)
                    .await
                    .unwrap();
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("cancelled migration left the advisory lock held");
}

/// An interrupted concurrent build leaves the named index invalid. The rerun must fail
/// visibly rather than accept the unusable relation and record the migration.
#[tokio::test]
async fn interrupted_index_build_makes_the_rerun_fail_visibly() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    let invoice_id = live_usdt_table_through_0018(pool).await;
    sqlx::raw_sql(USDT_VALIDATION_MIGRATION)
        .execute(pool)
        .await
        .unwrap();

    // The build waits for the open writer, and is cancelled while it waits.
    let mut open_writer = pool.begin().await.unwrap();
    insert_usdt_receipt(&mut *open_writer, invoice_id, 2)
        .await
        .unwrap();
    let mut interrupted = database.acquire_connection().await;
    sqlx::query("SET statement_timeout = '500ms'")
        .execute(&mut *interrupted)
        .await
        .unwrap();
    sqlx::raw_sql(USDT_INDEX_MIGRATION)
        .execute(&mut *interrupted)
        .await
        .expect_err("the build is cancelled while it waits for the older writer");
    sqlx::query("RESET statement_timeout")
        .execute(&mut *interrupted)
        .await
        .unwrap();
    drop(interrupted);
    open_writer.commit().await.unwrap();

    let index_valid = || async {
        sqlx::query_scalar::<_, bool>(
            "SELECT indisvalid FROM pg_index
             WHERE indexrelid = 'usdt_observations_marketplace_settlement_index'::regclass",
        )
        .fetch_one(pool)
        .await
        .unwrap()
    };
    assert!(!index_valid().await, "the cancelled build left it invalid");

    let rerun = sqlx::raw_sql(USDT_INDEX_MIGRATION).execute(pool).await;
    let error = rerun.expect_err("the rerun must not accept the invalid index");
    assert!(
        error.to_string().contains("already exists"),
        "unexpected error: {error}"
    );
    assert!(!index_valid().await);

    // The documented recovery: drop it concurrently, then rerun.
    sqlx::raw_sql("DROP INDEX CONCURRENTLY usdt_observations_marketplace_settlement_index")
        .execute(pool)
        .await
        .unwrap();
    sqlx::raw_sql(USDT_INDEX_MIGRATION)
        .execute(pool)
        .await
        .unwrap();
    assert!(index_valid().await);
    database.cleanup().await;
}

#[tokio::test]
async fn process_ownership_migration_enforces_singleton_lease_and_monotonic_generation() {
    let _migration_test_guard = migration_test_lock().lock().await;
    let database = TestDatabase::create().await;
    let pool = database.pool();
    run_migrations(pool).await.unwrap();

    let owner_a = Uuid::new_v4();
    let owner_b = Uuid::new_v4();

    assert_check_violation(
        sqlx::query(
            "INSERT INTO process_ownership (id, generation, owner_id, fenced, lease_expires_at)
             VALUES (2, 1, $1, FALSE, clock_timestamp() + INTERVAL '10 seconds')",
        )
        .bind(owner_a)
        .execute(pool)
        .await,
    );
    assert_check_violation(
        sqlx::query(
            "INSERT INTO process_ownership (id, generation, owner_id, fenced, lease_expires_at)
             VALUES (1, 1, NULL, TRUE, NULL)",
        )
        .execute(pool)
        .await,
    );
    assert_check_violation(
        sqlx::query(
            "INSERT INTO process_ownership (id, generation, owner_id, fenced, lease_expires_at)
             VALUES (1, 1, $1, FALSE, NULL)",
        )
        .bind(owner_a)
        .execute(pool)
        .await,
    );

    sqlx::query(
        "INSERT INTO process_ownership (id, generation, owner_id, fenced, lease_expires_at)
         VALUES (1, 1, $1, FALSE, clock_timestamp() + INTERVAL '10 seconds')",
    )
    .bind(owner_a)
    .execute(pool)
    .await
    .unwrap();

    // Renewing and fencing the active owner at the same generation are allowed.
    sqlx::query(
        "UPDATE process_ownership
         SET lease_expires_at = clock_timestamp() + INTERVAL '20 seconds', fenced = TRUE
         WHERE id = 1",
    )
    .execute(pool)
    .await
    .unwrap();

    // Switching owners without advancing generation is rejected.
    let same_gen_takeover = sqlx::query(
        "UPDATE process_ownership
         SET owner_id = $1, fenced = FALSE,
             lease_expires_at = clock_timestamp() + INTERVAL '10 seconds'
         WHERE id = 1",
    )
    .bind(owner_b)
    .execute(pool)
    .await
    .expect_err("takeover without advancing generation must fail");
    assert_eq!(
        same_gen_takeover
            .as_database_error()
            .unwrap()
            .code()
            .as_deref(),
        Some("P0001")
    );

    // Decreasing generation is rejected.
    let rollback = sqlx::query("UPDATE process_ownership SET generation = 0 WHERE id = 1")
        .execute(pool)
        .await
        .expect_err("generation decrease must fail");
    assert_eq!(
        rollback.as_database_error().unwrap().code().as_deref(),
        Some("P0001")
    );

    // Advancing generation on takeover succeeds, and clean release clears lease state.
    sqlx::query(
        "UPDATE process_ownership
         SET generation = 2, owner_id = $1, fenced = FALSE,
             lease_expires_at = clock_timestamp() + INTERVAL '10 seconds'
         WHERE id = 1",
    )
    .bind(owner_b)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE process_ownership
         SET owner_id = NULL, fenced = FALSE, lease_expires_at = NULL
         WHERE id = 1",
    )
    .execute(pool)
    .await
    .unwrap();

    // Claiming from NULL without advancing generation is rejected.
    let stale_claim = sqlx::query(
        "UPDATE process_ownership
         SET owner_id = $1, fenced = FALSE,
             lease_expires_at = clock_timestamp() + INTERVAL '10 seconds'
         WHERE id = 1",
    )
    .bind(owner_a)
    .execute(pool)
    .await
    .expect_err("claiming from NULL without advancing generation must fail");
    assert_eq!(
        stale_claim.as_database_error().unwrap().code().as_deref(),
        Some("P0001")
    );

    database.cleanup().await;
}
