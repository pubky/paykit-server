use sqlx::{
    Connection, PgConnection, PgPool,
    migrate::{Migrate, MigrateError, Migrator},
};
use thiserror::Error;

use super::{PersistenceError, paykit_v01};
use crate::crypto::Crypto;

static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// PostgreSQL advisory-lock key serializing forward-only schema migrations.
pub const MIGRATION_ADVISORY_LOCK_KEY: i64 = 4_679_362_128_418_235_709;

/// The last migration of the servers on Paykit v0.1.
const LAST_ON_V01: i64 = 30;
/// The migration with which a database leaves Paykit v0.1.
const LEAVES_V01: i64 = 43;

/// Why the database couldn't be migrated.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum MigrationError {
    #[error("database migration failed")]
    Failed,
    /// Something stored can't be read, for instance because the master key is another one.
    #[error("persisted state is missing or corrupt")]
    Unreadable,
    /// More open orders can no longer be paid in USDT than the operator has confirmed.
    #[error("{open} open orders can no longer be paid in USDT")]
    OpenUsdtOrders { open: u64, confirmed: Option<u64> },
}

impl From<sqlx::Error> for MigrationError {
    fn from(_: sqlx::Error) -> Self {
        Self::Failed
    }
}

impl From<MigrateError> for MigrationError {
    fn from(_: MigrateError) -> Self {
        Self::Failed
    }
}

impl From<PersistenceError> for MigrationError {
    fn from(error: PersistenceError) -> Self {
        match error {
            PersistenceError::CorruptOrMissing => Self::Unreadable,
            _ => Self::Failed,
        }
    }
}

/// A detached PostgreSQL session holding the migration advisory lock.
///
/// Dropping this value closes the detached connection, so PostgreSQL releases the
/// session lock even when startup is cancelled or returns an error.
struct MigrationLock {
    connection: PgConnection,
}

impl MigrationLock {
    /// Acquires exclusive ownership of schema migration startup.
    async fn acquire(pool: &PgPool) -> Result<Self, sqlx::Error> {
        let mut connection = pool.acquire().await?.detach();
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(MIGRATION_ADVISORY_LOCK_KEY)
            .execute(&mut connection)
            .await?;
        Ok(Self { connection })
    }

    /// Takes a database from Paykit v0.1 to v0.2 in one step, so that the last server on v0.1 can
    /// go on with it if this fails. Does nothing with one that has left v0.1.
    async fn leave_paykit_v01(
        &mut self,
        crypto: &Crypto,
        confirmed: Option<&str>,
    ) -> Result<(), MigrationError> {
        self.connection.ensure_migrations_table().await?;
        let applied = self.connection.list_applied_migrations().await?;
        if applied.iter().any(|done| done.version == LEAVES_V01) {
            return Ok(());
        }
        migrate_to(LAST_ON_V01, &mut self.connection).await?;
        let mut tx = self.connection.begin().await?;
        let out_of_reach = paykit_v01::orders_out_of_reach(&mut tx).await?;
        migrate_to(LEAVES_V01, &mut tx).await?;
        paykit_v01::convert_sellers(&mut tx, crypto).await?;
        let open = paykit_v01::open_usdt_orders(&mut tx, crypto, &out_of_reach).await?;
        let confirmed = confirmed.and_then(|number| number.trim().parse().ok());
        if open > confirmed.unwrap_or(0) {
            return Err(MigrationError::OpenUsdtOrders { open, confirmed });
        }
        tx.commit().await.map_err(Into::into)
    }

    /// Applies all remaining embedded migrations while retaining the outer lock.
    async fn run_remaining(&mut self) -> Result<(), sqlx::Error> {
        let mut migrator = migrator();
        migrator.set_ignore_missing(false);
        migrator
            .run_direct(&mut self.connection)
            .await
            .map_err(Into::into)
    }

    /// Releases the advisory lock explicitly after successful startup migration.
    async fn release(mut self) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(MIGRATION_ADVISORY_LOCK_KEY)
            .execute(&mut self.connection)
            .await?;
        Ok(())
    }
}

/// The embedded migrations. The caller holds the lock.
fn migrator() -> Migrator {
    Migrator {
        migrations: MIGRATOR.migrations.clone(),
        ignore_missing: true,
        locking: false,
        no_tx: false,
    }
}

/// Applies the migrations up to this one that are missing.
async fn migrate_to(version: i64, database: &mut PgConnection) -> Result<(), MigrateError> {
    let mut migrator = migrator();
    let migrations = migrator.migrations.to_mut();
    migrations.retain(|migration| migration.version <= version);
    migrator.run_direct(database).await
}

/// Brings a database of any earlier server to the current schema. `confirmed` is how many open
/// orders for USDT the operator lets go at most when it leaves Paykit v0.1.
pub async fn migrate(
    pool: &PgPool,
    crypto: &Crypto,
    confirmed: Option<&str>,
) -> Result<(), MigrationError> {
    let mut lock = MigrationLock::acquire(pool).await?;
    lock.leave_paykit_v01(crypto, confirmed).await?;
    lock.run_remaining().await?;
    lock.release().await.map_err(Into::into)
}

/// Applies the SQL of all migrations, which is enough for a database without sellers.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub async fn run_migrations(pool: &PgPool) -> Result<(), sqlx::Error> {
    let mut lock = MigrationLock::acquire(pool).await?;
    lock.run_remaining().await?;
    lock.release().await
}
