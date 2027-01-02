//! The state of one seller's Paykit v0.2 app: the store the Paykit SDK writes through.
//!
//! **One writer.** The SDK expects its host to keep a second writer away from an app's
//! state. Opening a [`SellerAppStore`] puts a fresh mark on the app's row, and every commit
//! checks that mark in the statement that writes. So an earlier opening can write nothing
//! more, be it in a cancelled call or in a process that lost the database, and an opening
//! waits for a commit still under way before it reads. One that can't read the state shuts
//! nobody out.
//!
//! **Read from memory.** Applying one message takes the SDK dozens of reads, many of them
//! directly on its async task, where waiting for the database would hold up other sellers. So
//! the store decrypts the whole state once, when it opens, and only commits go to the
//! database.
//!
//! An earlier opening therefore still reads its own state, without what a later one has
//! written, until one of its commits is refused. The SDK commits before it sends a new
//! message, so such an app can't send one. Before anything else rests on what an app has
//! read, check that its opening is still the latest.

use std::{
    collections::BTreeMap,
    ops::Bound,
    sync::{Arc, Mutex, RwLock},
};

use pubky_dispatch_client::store::{
    AcquireOutcome, CommitOutcome, KeyValue, StateStore, StoreError, StoreOwner, Write, WriteBatch,
};
use sqlx::{
    PgPool, Postgres, Transaction,
    postgres::{PgDatabaseError, PgSeverity},
};
use tokio::runtime::Handle;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::PersistenceError;
use crate::{
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    domain::locks::CreatorPubky,
};

const DISK_FULL: &str = "53100";

/// The state by its keys.
type Rows = BTreeMap<Vec<u8>, Row>;

struct Row {
    id: Uuid,
    value: Zeroizing<Vec<u8>>,
}

/// The one open store of a seller's app.
///
/// A read never waits for the database, not even during a commit: until that is through, it
/// sees the state before. A commit waits, so it goes through `StoreHandle::blocking`, as the
/// SDK's do.
///
/// After [`StoreError::InUse`] or [`StoreError::Unknown`] the store stays closed: every call
/// fails. Drop the app with it, open a new store and load the app from that.
pub struct SellerAppStore {
    pool: PgPool,
    crypto: Arc<Crypto>,
    creator_lookup_hash: LookupHash,
    seller_app_id: Uuid,
    namespace: String,
    writer: Uuid,
    runtime: Handle,
    /// Or why the store is closed: a later opening has taken over, or a commit's outcome is
    /// unclear, so the rows are unknown.
    rows: RwLock<Result<Rows, StoreError>>,
    /// Held for a whole commit, so commits apply one after the other. A panic in one closes the
    /// store, since the rows may lack what it wrote.
    committing: Mutex<()>,
}

impl SellerAppStore {
    /// Opens the state of the seller's app `seller_app_id`, which the SDK keeps in
    /// `namespace`. A store opened before for the same app can't write any more.
    pub async fn open(
        pool: &PgPool,
        crypto: Arc<Crypto>,
        creator: &CreatorPubky,
        seller_app_id: Uuid,
        namespace: String,
    ) -> Result<Self, PersistenceError> {
        let creator_lookup_hash = creator_hash(&crypto, creator);
        let writer = Uuid::new_v4();
        let mut opening = pool
            .begin()
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        // Waits for a commit under way, which holds the row. The read below then sees it.
        let opened = sqlx::query(
            "UPDATE seller_apps SET writer = $1 FROM creators
             WHERE seller_apps.id = $2 AND creators.id = seller_apps.creator_id
               AND creators.creator_lookup_hash = $3",
        )
        .bind(writer)
        .bind(seller_app_id)
        .bind(creator_lookup_hash.as_bytes().as_slice())
        .execute(&mut *opening)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        if opened.rows_affected() == 0 {
            return Err(PersistenceError::CorruptOrMissing);
        }

        let stored: Vec<(Uuid, Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT id, key_envelope, value_envelope FROM seller_app_state
             WHERE seller_app_id = $1",
        )
        .bind(seller_app_id)
        .fetch_all(&mut *opening)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let mut rows = Rows::new();
        for (id, key, value) in stored {
            let open = |context, envelope| {
                crypto
                    .decrypt(&context, &EncryptedEnvelope::from_bytes(envelope))
                    .map_err(|_| PersistenceError::CorruptOrMissing)
            };
            let (creator, app) = (creator_lookup_hash, seller_app_id);
            let key = open(EnvelopeContext::seller_app_state_key(creator, id, app), key)?;
            let value = open(
                EnvelopeContext::seller_app_state_value(creator, id, app),
                value,
            )?;
            let value = Zeroizing::new(value);
            if rows.insert(key, Row { id, value }).is_some() {
                return Err(PersistenceError::CorruptOrMissing);
            }
        }
        opening
            .commit()
            .await
            .map_err(|_| PersistenceError::Unavailable)?;

        Ok(Self {
            pool: pool.clone(),
            crypto,
            creator_lookup_hash,
            seller_app_id,
            namespace,
            writer,
            runtime: Handle::current(),
            rows: RwLock::new(Ok(rows)),
            committing: Mutex::new(()),
        })
    }

    /// Reads the rows as the last commit left them.
    fn read<T>(&self, read: impl FnOnce(&Rows) -> T) -> Result<T, StoreError> {
        if self.committing.is_poisoned() {
            return Err(StoreError::Unavailable);
        }
        let rows = self.rows.read().map_err(|_| StoreError::Unavailable)?;
        rows.as_ref().map(read).map_err(StoreError::clone)
    }

    /// Whether the store hasn't closed.
    pub(crate) fn is_open(&self) -> bool {
        self.read(|_| ()).is_ok()
    }

    /// Which of the sellers' apps this is.
    pub(crate) const fn app(&self) -> Uuid {
        self.seller_app_id
    }

    /// The mark of this opening.
    pub(super) const fn writer(&self) -> Uuid {
        self.writer
    }

    /// Whether no later opening has taken over the app.
    pub async fn is_writer(&self) -> Result<bool, PersistenceError> {
        let writer: Option<bool> =
            sqlx::query_scalar("SELECT writer = $2 FROM seller_apps WHERE id = $1")
                .bind(self.seller_app_id)
                .bind(self.writer)
                .fetch_optional(&self.pool)
                .await
                .map_err(|_| PersistenceError::Unavailable)?;
        Ok(writer == Some(true))
    }

    /// Commits `changes` to the seller's orders that rest on what the app has read; `false`, and
    /// nothing changed, if a later opening has taken over the app.
    ///
    /// The app's row is locked last. An approval waits for it with the seller's row locked, and a
    /// payment waits for that one with the requests locked.
    pub(super) async fn commit_changes(
        &self,
        mut changes: Transaction<'_, Postgres>,
    ) -> Result<bool, PersistenceError> {
        let writer =
            sqlx::query("SELECT 1 FROM seller_apps WHERE id = $1 AND writer = $2 FOR UPDATE")
                .bind(self.seller_app_id)
                .bind(self.writer)
                .fetch_optional(&mut *changes)
                .await
                .map_err(|_| PersistenceError::Unavailable)?;
        if writer.is_none() {
            return Ok(false);
        }
        changes
            .commit()
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        Ok(true)
    }

    /// Records that the app's feed was read to its end; `false`, and nothing recorded, if a later
    /// opening has taken the app over or another one has taken its place.
    pub async fn mark_read(&self) -> Result<bool, PersistenceError> {
        sqlx::query(
            "UPDATE seller_apps SET read_at = CLOCK_TIMESTAMP() WHERE id = $1 AND writer = $2",
        )
        .bind(self.seller_app_id)
        .bind(self.writer)
        .execute(&self.pool)
        .await
        .map(|read| read.rows_affected() == 1)
        .map_err(|_| PersistenceError::Unavailable)
    }

    /// Records that the app can't go on, and deletes the grant for the seller's Homeserver; `false`,
    /// and nothing recorded, if a later opening has taken it over.
    pub async fn end(&self) -> Result<bool, PersistenceError> {
        sqlx::query(
            "UPDATE seller_apps SET stage = 'ended', homeserver_grant_envelope = NULL
             WHERE id = $1 AND writer = $2",
        )
        .bind(self.seller_app_id)
        .bind(self.writer)
        .execute(&self.pool)
        .await
        .map(|ended| ended.rows_affected() == 1)
        .map_err(|_| PersistenceError::Unavailable)
    }

    fn check_namespace(&self, namespace: &str) -> Result<(), StoreError> {
        if namespace == self.namespace {
            Ok(())
        } else {
            Err(StoreError::Other("another app's namespace".into()))
        }
    }

    fn seal(&self, context: &EnvelopeContext, plaintext: &[u8]) -> Result<Vec<u8>, StoreError> {
        self.crypto
            .encrypt(context, plaintext)
            .map(|envelope| envelope.as_bytes().to_vec())
            .map_err(|_| StoreError::Other("encryption failed".into()))
    }

    /// Writes `puts` and removes the rows `deletes` in one statement, if this store is still
    /// the app's writer.
    fn write(&self, puts: Puts, deletes: &[Uuid]) -> Result<bool, WriteFailure> {
        self.runtime.block_on(async {
            let mut connection = self
                .pool
                .acquire()
                .await
                .map_err(|_| WriteFailure::NotApplied(StoreError::Unavailable))?;
            sqlx::query_scalar(
                "WITH app AS (
                     SELECT id FROM seller_apps WHERE id = $1 AND writer = $2 FOR UPDATE
                 ), deleted AS (
                     DELETE FROM seller_app_state state USING app
                     WHERE state.seller_app_id = app.id AND state.id = ANY($3)
                 ), stored AS (
                     INSERT INTO seller_app_state (id, seller_app_id, key_envelope, value_envelope)
                     SELECT put.id, app.id, put.key_envelope, put.value_envelope
                     FROM app, UNNEST($4::uuid[], $5::bytea[], $6::bytea[])
                         AS put (id, key_envelope, value_envelope)
                     ON CONFLICT (id) DO UPDATE SET value_envelope = EXCLUDED.value_envelope
                 )
                 SELECT EXISTS (SELECT 1 FROM app)",
            )
            .bind(self.seller_app_id)
            .bind(self.writer)
            .bind(deletes)
            .bind(puts.ids)
            .bind(puts.keys)
            .bind(puts.values)
            .fetch_one(&mut *connection)
            .await
            .map_err(WriteFailure::from)
        })
    }
}

/// The columns of the rows a commit stores.
#[derive(Default)]
struct Puts {
    ids: Vec<Uuid>,
    keys: Vec<Vec<u8>>,
    values: Vec<Vec<u8>>,
}

enum WriteFailure {
    NotApplied(StoreError),
    Unclear,
}

impl From<sqlx::Error> for WriteFailure {
    /// Only an error that ended the statement says that nothing was written. After a lost or
    /// terminated connection the commit may have gone through.
    fn from(error: sqlx::Error) -> Self {
        let refused = error
            .as_database_error()
            .and_then(|error| error.try_downcast_ref::<PgDatabaseError>())
            .filter(|error| error.severity() == PgSeverity::Error);
        match refused {
            Some(error) if error.code() == DISK_FULL => Self::NotApplied(StoreError::Full),
            Some(_) => Self::NotApplied(StoreError::Unavailable),
            None => Self::Unclear,
        }
    }
}

impl StateStore for SellerAppStore {
    fn get(&self, ns: &str, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        self.check_namespace(ns)?;
        self.read(|rows| rows.get(key).map(|row| row.value.to_vec()))
    }

    fn scan(
        &self,
        ns: &str,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: u32,
    ) -> Result<Vec<KeyValue>, StoreError> {
        self.check_namespace(ns)?;
        let start = match after {
            Some(after) if after >= prefix => Bound::Excluded(after),
            _ => Bound::Included(prefix),
        };
        self.read(|rows| {
            rows.range::<[u8], _>((start, Bound::Unbounded))
                .take_while(|(key, _)| key.starts_with(prefix))
                .take(usize::try_from(limit).unwrap_or(usize::MAX))
                .map(|(key, row)| (key.clone(), row.value.to_vec()))
                .collect()
        })
    }

    fn commit(&self, batch: WriteBatch) -> Result<(), StoreError> {
        let _committing = self
            .committing
            .lock()
            .map_err(|_| StoreError::Unavailable)?;
        // A closed store says why, also for a batch that writes nothing.
        self.read(|_| ())?;

        // The writes apply in order, so the last one of a key decides: a value or none.
        let mut changes: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        for write in batch.into_writes() {
            self.check_namespace(write.ns())?;
            match write {
                Write::Put { key, value, .. } => {
                    changes.insert(key, Some(value));
                }
                Write::Delete { key, .. } => {
                    changes.insert(key, None);
                }
                Write::DeletePrefix { prefix, .. } => {
                    changes.retain(|key, _| !key.starts_with(&prefix));
                    self.read(|rows| {
                        let from = Bound::Included(prefix.as_slice());
                        let stored = rows
                            .range::<[u8], _>((from, Bound::Unbounded))
                            .take_while(|(key, _)| key.starts_with(&prefix));
                        changes.extend(stored.map(|(key, _)| (key.clone(), None)));
                    })?;
                }
            }
        }

        let mut puts = Puts::default();
        let mut deletes = Vec::new();
        let mut put_rows = Vec::new();
        let mut deleted_keys = Vec::new();
        for (key, change) in changes {
            let stored = self.read(|rows| rows.get(&key).map(|row| row.id))?;
            let Some(value) = change else {
                deletes.extend(stored);
                deleted_keys.push(key);
                continue;
            };
            let id = stored.unwrap_or_else(Uuid::new_v4);
            let (creator, app) = (self.creator_lookup_hash, self.seller_app_id);
            let key_context = EnvelopeContext::seller_app_state_key(creator, id, app);
            let value_context = EnvelopeContext::seller_app_state_value(creator, id, app);
            puts.ids.push(id);
            puts.keys.push(self.seal(&key_context, &key)?);
            puts.values.push(self.seal(&value_context, &value)?);
            let value = Zeroizing::new(value);
            put_rows.push((key, Row { id, value }));
        }

        let written = self.write(puts, &deletes);
        let mut state = self.rows.write().map_err(|_| StoreError::Unknown)?;
        match written {
            Ok(true) => {
                let rows = state.as_mut().map_err(|_| StoreError::Unknown)?;
                for key in deleted_keys {
                    rows.remove(&key);
                }
                rows.extend(put_rows);
                Ok(())
            }
            Ok(false) => {
                *state = Err(StoreError::InUse);
                Err(StoreError::InUse)
            }
            Err(WriteFailure::NotApplied(error)) => Err(error),
            Err(WriteFailure::Unclear) => {
                *state = Err(StoreError::Unavailable);
                Err(StoreError::Unknown)
            }
        }
    }

    /// Always refused: opening the store already made it the only writer.
    fn acquire(&self, _ns: &str, _owner: StoreOwner) -> Result<AcquireOutcome, StoreError> {
        Err(StoreError::Other(
            "the open store is the only writer".into(),
        ))
    }

    /// Never applied: [`Self::acquire`] gives no ownership.
    fn commit_if(
        &self,
        _ns: &str,
        _owner: StoreOwner,
        _batch: WriteBatch,
    ) -> Result<CommitOutcome, StoreError> {
        Ok(CommitOutcome::NotOwner)
    }
}

fn creator_hash(crypto: &Crypto, creator: &CreatorPubky) -> LookupHash {
    crypto.lookup_hash(creator.to_string().as_bytes())
}
