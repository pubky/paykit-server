//! The state of one seller's Paykit v0.2 app: the store the Paykit SDK writes through.
//!
//! **One writer.** The SDK expects its host to keep a second writer away from an app's
//! state. Opening a [`SellerAppStore`] puts a fresh mark on the app's row, and every commit
//! checks that mark in the statement that writes. So an earlier opening can write nothing
//! more, be it in a cancelled call or in a process that lost the database, and an opening
//! waits for a commit still under way before it reads.
//!
//! **Keys in memory.** One SDK call scans dozens of key prefixes, and most reads ask for a key
//! that isn't there. The store decrypts all keys once, when it opens, and reads only values
//! from the database.

use std::{
    collections::{BTreeMap, HashMap},
    ops::Bound,
    sync::{Arc, Mutex, MutexGuard},
};

use pubky_dispatch_client::store::{
    AcquireOutcome, CommitOutcome, KeyValue, StateStore, StoreError, StoreOwner, Write, WriteBatch,
};
use sqlx::{
    PgPool,
    postgres::{PgDatabaseError, PgSeverity},
};
use tokio::runtime::Handle;
use uuid::Uuid;

use super::PersistenceError;
use crate::{
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    domain::locks::CreatorPubky,
};

const DISK_FULL: &str = "53100";

/// The state's keys, each with its row.
type Rows = BTreeMap<Vec<u8>, Uuid>;

/// The one open store of a seller's app.
///
/// Its [`StateStore`] calls wait for the database, so they go through
/// `StoreHandle::blocking`, never directly from an async task.
pub struct SellerAppStore {
    pool: PgPool,
    crypto: Arc<Crypto>,
    creator_lookup_hash: LookupHash,
    seller_app_id: Uuid,
    namespace: String,
    writer: Uuid,
    runtime: Handle,
    /// `None` once a commit's outcome is unclear: the rows are then unknown, and the store
    /// has to be opened again.
    rows: Mutex<Option<Rows>>,
}

impl SellerAppStore {
    /// Adds an app without state for a known seller and returns its ID.
    pub async fn add_app(
        pool: &PgPool,
        crypto: &Crypto,
        creator: &CreatorPubky,
    ) -> Result<Uuid, PersistenceError> {
        let id = Uuid::new_v4();
        let added = sqlx::query(
            "INSERT INTO seller_apps (id, creator_id)
             SELECT $1, id FROM creators WHERE creator_lookup_hash = $2",
        )
        .bind(id)
        .bind(creator_hash(crypto, creator).as_bytes().as_slice())
        .execute(pool)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        if added.rows_affected() == 0 {
            return Err(PersistenceError::CorruptOrMissing);
        }
        Ok(id)
    }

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
        // Waits for a commit under way, which holds the row.
        let opened = sqlx::query(
            "UPDATE seller_apps SET writer = $1 FROM creators
             WHERE seller_apps.id = $2 AND creators.id = seller_apps.creator_id
               AND creators.creator_lookup_hash = $3",
        )
        .bind(writer)
        .bind(seller_app_id)
        .bind(creator_lookup_hash.as_bytes().as_slice())
        .execute(pool)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        if opened.rows_affected() == 0 {
            return Err(PersistenceError::CorruptOrMissing);
        }

        let stored: Vec<(Uuid, Vec<u8>)> = sqlx::query_as(
            "SELECT id, key_envelope FROM seller_app_state WHERE seller_app_id = $1",
        )
        .bind(seller_app_id)
        .fetch_all(pool)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let mut rows = Rows::new();
        for (id, envelope) in stored {
            let context =
                EnvelopeContext::seller_app_state_key(creator_lookup_hash, id, seller_app_id);
            let key = crypto
                .decrypt(&context, &EncryptedEnvelope::from_bytes(envelope))
                .map_err(|_| PersistenceError::CorruptOrMissing)?;
            if rows.insert(key, id).is_some() {
                return Err(PersistenceError::CorruptOrMissing);
            }
        }

        Ok(Self {
            pool: pool.clone(),
            crypto,
            creator_lookup_hash,
            seller_app_id,
            namespace,
            writer,
            runtime: Handle::current(),
            rows: Mutex::new(Some(rows)),
        })
    }

    /// The rows, held for a whole call, so that a read never sees part of a commit.
    fn lock(&self) -> Result<MutexGuard<'_, Option<Rows>>, StoreError> {
        self.rows.lock().map_err(|_| StoreError::Unavailable)
    }

    fn check_namespace(&self, namespace: &str) -> Result<(), StoreError> {
        if namespace == self.namespace {
            Ok(())
        } else {
            Err(StoreError::Other("another app's namespace".into()))
        }
    }

    /// The values of the rows `ids`, in their order.
    fn values(&self, ids: &[Uuid]) -> Result<Vec<Vec<u8>>, StoreError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let stored: Vec<(bool, Option<Uuid>, Option<Vec<u8>>)> = self
            .runtime
            .block_on(
                sqlx::query_as(
                    "SELECT app.writer = $2, state.id, state.value_envelope
                     FROM seller_apps app
                     LEFT JOIN seller_app_state state
                       ON state.seller_app_id = app.id AND state.id = ANY($3)
                     WHERE app.id = $1",
                )
                .bind(self.seller_app_id)
                .bind(self.writer)
                .bind(ids)
                .fetch_all(&self.pool),
            )
            .map_err(|_| StoreError::Unavailable)?;
        if !stored.first().is_some_and(|(is_writer, ..)| *is_writer) {
            return Err(StoreError::InUse);
        }
        let mut envelopes: HashMap<Uuid, Vec<u8>> = stored
            .into_iter()
            .filter_map(|(_, id, envelope)| Some((id?, envelope?)))
            .collect();
        ids.iter()
            .map(|id| {
                let envelope = envelopes.remove(id).ok_or(StoreError::Corrupt)?;
                let context = EnvelopeContext::seller_app_state_value(
                    self.creator_lookup_hash,
                    *id,
                    self.seller_app_id,
                );
                self.crypto
                    .decrypt(&context, &EncryptedEnvelope::from_bytes(envelope))
                    .map_err(|_| StoreError::Corrupt)
            })
            .collect()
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
        let rows = self.lock()?;
        let rows = rows.as_ref().ok_or(StoreError::Unavailable)?;
        let Some(id) = rows.get(key) else {
            return Ok(None);
        };
        Ok(self.values(&[*id])?.pop())
    }

    fn scan(
        &self,
        ns: &str,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: u32,
    ) -> Result<Vec<KeyValue>, StoreError> {
        self.check_namespace(ns)?;
        let rows = self.lock()?;
        let rows = rows.as_ref().ok_or(StoreError::Unavailable)?;
        let start = match after {
            Some(after) if after >= prefix => Bound::Excluded(after),
            _ => Bound::Included(prefix),
        };
        let (keys, ids): (Vec<_>, Vec<_>) = rows
            .range::<[u8], _>((start, Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix))
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|(key, id)| (key.clone(), *id))
            .unzip();
        Ok(keys.into_iter().zip(self.values(&ids)?).collect())
    }

    fn commit(&self, batch: WriteBatch) -> Result<(), StoreError> {
        let mut held = self.lock()?;
        let rows = held.as_mut().ok_or(StoreError::Unavailable)?;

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
                    let stored = rows
                        .range::<[u8], _>((Bound::Included(prefix.as_slice()), Bound::Unbounded))
                        .take_while(|(key, _)| key.starts_with(&prefix));
                    changes.extend(stored.map(|(key, _)| (key.clone(), None)));
                }
            }
        }

        let mut puts = Puts::default();
        let mut deletes = Vec::new();
        let mut put_keys = Vec::new();
        let mut deleted_keys = Vec::new();
        for (key, change) in changes {
            let stored = rows.get(&key).copied();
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
            put_keys.push((key, id));
        }

        match self.write(puts, &deletes) {
            Ok(true) => {
                for key in deleted_keys {
                    rows.remove(&key);
                }
                rows.extend(put_keys);
                Ok(())
            }
            Ok(false) => Err(StoreError::InUse),
            Err(WriteFailure::NotApplied(error)) => Err(error),
            Err(WriteFailure::Unclear) => {
                *held = None;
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
