//! The Paykit v0.2 apps of the sellers: what a seller approved, and which app is in use.

use std::{fmt::Display, sync::Arc};

use paykit_sdk_v02::JoinRequest;
use pubky_dispatch_core::{
    enc::{pubky_id, pubky_key},
    keys::AppKeys,
    records::AppRequest,
    sig::SignedDoc,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sqlx::{PgConnection, PgExecutor, PgPool, Postgres, Transaction};
use time::OffsetDateTime;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    PersistenceError,
    seller_app_state::SellerAppStore,
    seller_requests::{Reconnection, SellerRequests},
};
use crate::{
    application::create_invoice::ReceivingDetails,
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    domain::{
        locks::{CreatorPubky, parse_creator},
        receiving::{BitcoinAccount, UsdtAddress},
    },
};

/// The version before this one was written for Paykit v0.1.
pub(super) const SELLER_VERSION: u8 = 2;
const APP_VERSION: u8 = 1;

/// The rows of `seller_apps` whose app still has to be restored, see
/// [`SellerApps::database_restored`]: their last read counts for nothing.
const RESTORE_DUE: &str = "seller_apps.read_at = 'epoch'";

/// The sellers whose app was last read before `$1`, and isn't one of [`RESTORE_DUE`].
pub(super) const READ_BEFORE: &str =
    "SELECT creator_id FROM seller_apps WHERE read_at > 'epoch' AND read_at < $1";

/// What the server keeps about a seller: where their money goes, and under which label
/// their app sells.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seller {
    /// `None` for a seller who has never approved a Paykit v0.2 app.
    pub label: Option<String>,
    pub bitcoin_account: Option<BitcoinAccount>,
    pub usdt_address: Option<UsdtAddress>,
}

/// An approval that passed every check that needs no database.
pub struct ApprovedApp {
    pub id: Uuid,
    /// The app the seller had when the link was made: this one, if the approval renews it, or
    /// an earlier one that the seller has removed.
    pub earlier: Option<Uuid>,
    pub creator: CreatorPubky,
    pub label: String,
    /// `None` while a known seller has approved a new app and hasn't shared an account yet.
    pub bitcoin_account: Option<BitcoinAccount>,
    /// `None` if the seller doesn't share one now.
    pub usdt_address: Option<UsdtAddress>,
    pub join: JoinRequest,
    /// When the approved certificate was issued, in Unix milliseconds.
    pub certified_at: u64,
}

/// A stored app.
pub struct SellerApp {
    pub id: Uuid,
    pub creator: CreatorPubky,
    pub label: String,
    pub keys: AppKeys,
    /// What the app joins with, until it has joined.
    pub join: Option<JoinRequest>,
    /// When the certificate was issued that the seller approved last, in Unix milliseconds. The app
    /// may not have it yet.
    pub certified_at: u64,
    /// The database was put back to an earlier copy, so the app has done more than its state says.
    pub restore_due: bool,
}

/// What a seller lets the server do on their Homeserver.
#[derive(Serialize, Deserialize)]
pub struct HomeserverGrant {
    /// As the seller has signed it.
    pub grant: Zeroizing<String>,
    /// The secret of the key that the grant names. Without it the grant is of no use.
    pub client_key: Zeroizing<[u8; 32]>,
}

/// How far a seller's app is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SellerAppStage {
    /// The seller approved it, and it still has to join.
    Approved,
    Ready,
    /// It can't go on until the seller connects again. Also a new app of theirs while they haven't
    /// shared an account.
    Ended,
}

#[derive(sqlx::FromRow)]
pub(super) struct CreatorRow {
    pub(super) id: Uuid,
    pub(super) creator_lookup_hash: Vec<u8>,
    pub(super) credential_envelope: Vec<u8>,
}

impl CreatorRow {
    pub(super) fn lookup_hash(&self) -> Result<LookupHash, PersistenceError> {
        let hash = self.creator_lookup_hash.as_slice().try_into();
        hash.map(LookupHash::from_bytes).map_err(corrupt)
    }
}

/// The sellers' apps in the database.
#[derive(Clone, Debug)]
pub struct SellerApps {
    pool: PgPool,
    crypto: Arc<Crypto>,
}

impl SellerApps {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>) -> Self {
        Self {
            pool: pool.clone(),
            crypto,
        }
    }

    /// Opens what is stored about every seller, so that a wrong master key shows at the start.
    pub async fn scan_integrity(&self) -> Result<(), PersistenceError> {
        let sellers: Vec<CreatorRow> =
            sqlx::query_as("SELECT id, creator_lookup_hash, credential_envelope FROM creators")
                .fetch_all(&self.pool)
                .await
                .map_err(unavailable)?;
        sellers
            .iter()
            .try_for_each(|seller| self.open_seller(seller).map(|_| ()))
    }

    /// Adds a seller without an app, for tests of their orders alone. Returns the ID of their row.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn add_seller(
        &self,
        creator: &CreatorPubky,
        bitcoin_account: Option<BitcoinAccount>,
        usdt_address: Option<UsdtAddress>,
    ) -> Result<Uuid, PersistenceError> {
        let id = Uuid::new_v4();
        let hash = self.crypto.lookup_hash(creator.to_string().as_bytes());
        let seller = self.seal(
            &EnvelopeContext::creator_credentials(hash, id),
            &StoredSeller {
                version: SELLER_VERSION,
                creator: creator.to_string(),
                label: String::new(),
                bitcoin_account,
                usdt_address,
            },
        )?;
        sqlx::query(
            "INSERT INTO creators (id, creator_lookup_hash, credential_envelope)
             VALUES ($1, $2, $3)",
        )
        .bind(id)
        .bind(hash.as_bytes().as_slice())
        .bind(seller)
        .execute(&self.pool)
        .await
        .map_err(conflict)?;
        Ok(id)
    }

    /// What the server keeps about `creator`; `None` for a seller it doesn't know.
    pub async fn seller(&self, creator: &CreatorPubky) -> Result<Option<Seller>, PersistenceError> {
        let mut connection = self.pool.acquire().await.map_err(unavailable)?;
        let row = self.creator_row(&mut connection, creator, false).await?;
        row.map(|row| self.open_seller(&row)).transpose()
    }

    /// Where the money of a new order goes; `None` for a seller the server doesn't know.
    pub async fn receiving(
        &self,
        creator: &CreatorPubky,
    ) -> Result<Option<ReceivingDetails>, PersistenceError> {
        let hash = self.crypto.lookup_hash(creator.to_string().as_bytes());
        let row: Option<(Uuid, Vec<u8>, Vec<u8>, i64)> = sqlx::query_as(
            "SELECT id, creator_lookup_hash, credential_envelope, bitcoin_account_generation
             FROM creators WHERE creator_lookup_hash = $1",
        )
        .bind(hash.as_bytes().as_slice())
        .fetch_optional(&self.pool)
        .await
        .map_err(unavailable)?;
        row.map(
            |(id, creator_lookup_hash, credential_envelope, generation)| {
                let seller = self.open_seller(&CreatorRow {
                    id,
                    creator_lookup_hash,
                    credential_envelope,
                })?;
                Ok(ReceivingDetails {
                    bitcoin: seller.bitcoin_account,
                    usdt: seller.usdt_address,
                    bitcoin_account_generation: generation,
                })
            },
        )
        .transpose()
    }

    /// The seller's app and how far it is.
    pub async fn app_of(
        &self,
        creator: &CreatorPubky,
    ) -> Result<Option<(Uuid, SellerAppStage)>, PersistenceError> {
        let hash = self.crypto.lookup_hash(creator.to_string().as_bytes());
        let app: Option<(Uuid, String)> = sqlx::query_as(
            "SELECT seller_apps.id, seller_apps.stage FROM seller_apps
             JOIN creators ON creators.id = seller_apps.creator_id
             WHERE creators.creator_lookup_hash = $1",
        )
        .bind(hash.as_bytes().as_slice())
        .fetch_optional(&self.pool)
        .await
        .map_err(unavailable)?;
        app.map(|(id, stage)| {
            let stage = match stage.as_str() {
                "approved" => SellerAppStage::Approved,
                "ready" => SellerAppStage::Ready,
                "ended" => SellerAppStage::Ended,
                _ => return Err(PersistenceError::CorruptOrMissing),
            };
            Ok((id, stage))
        })
        .transpose()
    }

    /// Records that the database was put back to an earlier copy shortly before `at`. Every app that
    /// was last read before that has to be restored, and returns how many of them are in use or about
    /// to join. A repeat finds none: they have been read since, or still wait for it.
    ///
    /// The orders that were only prepared end, and no request goes out that hadn't by then. It may
    /// have gone out later, and the restored app tells.
    pub async fn database_restored(&self, at: OffsetDateTime) -> Result<usize, PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        SellerRequests::withhold(&mut tx, at).await?;
        sqlx::query(&format!(
            "UPDATE marketplace_payment_preparations
             SET state = 'voided', voided_at = CLOCK_TIMESTAMP(), updated_at = CLOCK_TIMESTAMP()
             WHERE state = 'prepared' AND creator_id IN ({READ_BEFORE})"
        ))
        .bind(at)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        let in_use: Vec<bool> = sqlx::query_scalar(&format!(
            "UPDATE seller_apps SET read_at = 'epoch'
             WHERE creator_id IN ({READ_BEFORE}) RETURNING stage <> 'ended'"
        ))
        .bind(at)
        .fetch_all(&mut *tx)
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(in_use.into_iter().filter(|in_use| *in_use).count())
    }

    /// How many apps in use, or about to join, still have to be restored.
    pub async fn restores_due(&self) -> Result<i64, PersistenceError> {
        sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM seller_apps WHERE stage <> 'ended' AND {RESTORE_DUE}"
        ))
        .fetch_one(&self.pool)
        .await
        .map_err(unavailable)
    }

    /// Where the sellers whose app still has to be restored take USDT. One who has removed the app
    /// isn't among them: nothing says that they come back.
    pub(super) async fn usdt_addresses_to_restore(
        &self,
    ) -> Result<Vec<UsdtAddress>, PersistenceError> {
        let sellers: Vec<CreatorRow> = sqlx::query_as(&format!(
            "SELECT id, creator_lookup_hash, credential_envelope FROM creators
             WHERE id IN (SELECT creator_id FROM seller_apps WHERE stage <> 'ended' AND {RESTORE_DUE})"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        let sellers = sellers.iter().map(|seller| self.open_seller(seller));
        sellers
            .filter_map(|seller| seller.map(|seller| seller.usdt_address).transpose())
            .collect()
    }

    /// The seller's account and the index of its next address; `None` without an account.
    pub async fn next_address(
        &self,
        creator: &CreatorPubky,
    ) -> Result<Option<(BitcoinAccount, i64)>, PersistenceError> {
        self.next_address_in(&self.pool, creator).await
    }

    async fn next_address_in(
        &self,
        executor: impl PgExecutor<'_>,
        creator: &CreatorPubky,
    ) -> Result<Option<(BitcoinAccount, i64)>, PersistenceError> {
        let hash = self.crypto.lookup_hash(creator.to_string().as_bytes());
        let row: Option<(Uuid, Vec<u8>, Vec<u8>, i64)> = sqlx::query_as(
            "SELECT id, creator_lookup_hash, credential_envelope, next_child_index
             FROM creators WHERE creator_lookup_hash = $1",
        )
        .bind(hash.as_bytes().as_slice())
        .fetch_optional(executor)
        .await
        .map_err(unavailable)?;
        let Some((id, creator_lookup_hash, credential_envelope, index)) = row else {
            return Ok(None);
        };
        let seller = self.open_seller(&CreatorRow {
            id,
            creator_lookup_hash,
            credential_envelope,
        })?;
        Ok(seller.bitcoin_account.map(|account| (account, index)))
    }

    /// Lets the seller's new orders go on with the address of this index, or a later one.
    pub async fn skip_addresses(
        &self,
        creator: &CreatorPubky,
        index: i64,
    ) -> Result<(), PersistenceError> {
        self.skip_addresses_in(&self.pool, creator, index).await
    }

    async fn skip_addresses_in(
        &self,
        executor: impl PgExecutor<'_>,
        creator: &CreatorPubky,
        index: i64,
    ) -> Result<(), PersistenceError> {
        let hash = self.crypto.lookup_hash(creator.to_string().as_bytes());
        sqlx::query(
            "UPDATE creators SET next_child_index = $2, updated_at = NOW()
             WHERE creator_lookup_hash = $1 AND next_child_index < $2",
        )
        .bind(hash.as_bytes().as_slice())
        .bind(index)
        .execute(executor)
        .await
        .map(|_| ())
        .map_err(unavailable)
    }

    /// The apps in use, the one that was read last first.
    pub async fn in_use(&self) -> Result<Vec<Uuid>, PersistenceError> {
        sqlx::query_scalar("SELECT id FROM seller_apps WHERE stage = 'ready' ORDER BY read_at DESC")
            .fetch_all(&self.pool)
            .await
            .map_err(unavailable)
    }

    /// The apps whose feed was last read a day ago or earlier, the longest first.
    pub async fn unread_for_a_day(&self) -> Result<Vec<Uuid>, PersistenceError> {
        sqlx::query_scalar(
            "SELECT id FROM seller_apps
             WHERE stage = 'ready' AND read_at <= clock_timestamp() - INTERVAL '1 day'
             ORDER BY read_at",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)
    }

    /// Those of these `apps` that have ended, or whose place another one has taken.
    pub async fn ended_of(&self, apps: &[Uuid]) -> Result<Vec<Uuid>, PersistenceError> {
        sqlx::query_scalar(
            "SELECT app FROM UNNEST($1::uuid[]) AS app
             WHERE NOT EXISTS (SELECT 1 FROM seller_apps WHERE id = app AND stage <> 'ended')",
        )
        .bind(apps)
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)
    }

    /// Records an approval. A renewal leaves the stored app as it is; a new one takes the place
    /// of an app that the seller has removed. If the seller's app is not the one the link was made
    /// for, or they have approved a later certificate for it, another link came first:
    /// [`PersistenceError::Conflict`].
    ///
    /// The seller's label never changes: an approval with another one is a
    /// [`PersistenceError::ReauthenticationMismatch`]. A first account or USDT address counts from
    /// here on, but one in the place of another only from [`Self::connected`] on. An approval
    /// without a USDT address leaves the seller's as it is.
    ///
    /// Without an account, only the new app is stored, and the seller isn't connected. Their wallet
    /// lists that app from the approval on and takes no second one under its label. So whatever
    /// comes of this setup, the next one has to renew the same app.
    pub async fn accept(&self, approved: &ApprovedApp) -> Result<(), PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let known = self.creator_row(&mut tx, &approved.creator, true).await?;
        let current = known
            .as_ref()
            .map(|row| self.open_seller(row))
            .transpose()?;
        let (label, account, usdt) = match current {
            Some(seller) => (seller.label, seller.bitcoin_account, seller.usdt_address),
            None => (None, None, None),
        };
        if label.is_some_and(|label| label != approved.label) {
            return Err(PersistenceError::ReauthenticationMismatch);
        }
        let account_due = approved.bitcoin_account.is_none();
        let next_account = approved.bitcoin_account.clone().or_else(|| account.clone());
        let next_usdt = approved.usdt_address.clone().or_else(|| usdt.clone());
        let switches = replaced(&account, &next_account) || replaced(&usdt, &next_usdt);
        let creator_id = known.as_ref().map_or_else(Uuid::new_v4, |row| row.id);
        let app: Option<(Uuid, i64)> =
            sqlx::query_as("SELECT id, certified_at FROM seller_apps WHERE creator_id = $1")
                .bind(creator_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(unavailable)?;
        let certified_at = i64::try_from(approved.certified_at).map_err(corrupt)?;
        // A renewal, or an approval that an earlier try stored without hearing of it.
        let stored = app.is_some_and(|(id, _)| id == approved.id);
        let is_late = match app {
            Some((_, newest)) if stored => certified_at < newest,
            _ => app.map(|(id, _)| id) != approved.earlier,
        };
        if is_late {
            return Err(PersistenceError::Conflict);
        }
        if stored && account_due {
            return Ok(());
        }
        // What replaces something waits with the app, and a stored app's seller has their label.
        let is_new = !stored || !switches && (account != next_account || usdt != next_usdt);
        let hash = self
            .crypto
            .lookup_hash(approved.creator.to_string().as_bytes());
        let details = |bitcoin_account, usdt_address| {
            self.seal(
                &EnvelopeContext::creator_credentials(hash, creator_id),
                &StoredSeller {
                    version: SELLER_VERSION,
                    creator: approved.creator.to_string(),
                    label: approved.label.clone(),
                    bitcoin_account,
                    usdt_address,
                },
            )
        };
        let next = details(next_account, next_usdt)?;
        let (seller, next) = if switches {
            (details(account, usdt)?, Some(next))
        } else {
            (next, None)
        };
        let statement = if known.is_some() {
            "UPDATE creators SET credential_envelope = $3, updated_at = NOW()
             WHERE id = $1 AND creator_lookup_hash = $2"
        } else {
            "INSERT INTO creators (id, creator_lookup_hash, credential_envelope)
             VALUES ($1, $2, $3)"
        };
        if is_new {
            sqlx::query(statement)
                .bind(creator_id)
                .bind(hash.as_bytes().as_slice())
                .bind(seller)
                .execute(&mut *tx)
                .await
                .map_err(conflict)?;
        }
        if stored {
            // This also forgets the details of an earlier approval that never came to its end.
            sqlx::query(
                "UPDATE seller_apps
                 SET next_credential_envelope = $2, account_due = FALSE, certified_at = $3,
                     stage = CASE WHEN account_due THEN 'approved' ELSE stage END
                 WHERE id = $1",
            )
            .bind(approved.id)
            .bind(next)
            .bind(certified_at)
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
            return tx.commit().await.map_err(unavailable);
        }

        // With which address the seller's new orders can go on is still open with a new app too.
        let restore_due: Option<bool> = sqlx::query_scalar(&format!(
            "DELETE FROM seller_apps WHERE creator_id = $1 RETURNING {RESTORE_DUE}"
        ))
        .bind(creator_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let join = &approved.join;
        let app = self.seal(
            &EnvelopeContext::seller_app(hash, approved.id),
            &StoredApp {
                version: APP_VERSION,
                keys: join.keys.clone(),
                approval: Some(StoredApproval {
                    request: join.request.signed().clone(),
                    approval: join.approval.clone(),
                }),
            },
        )?;
        sqlx::query(
            "INSERT INTO seller_apps
                 (id, creator_id, stage, app_envelope, next_credential_envelope, account_due,
                  certified_at, read_at)
             VALUES ($1, $2, CASE WHEN $5 THEN 'ended' ELSE 'approved' END, $3, $4, $5, $6,
                     CASE WHEN $7 THEN 'epoch' ELSE CLOCK_TIMESTAMP() END)",
        )
        .bind(approved.id)
        .bind(creator_id)
        .bind(app)
        .bind(next)
        .bind(account_due)
        .bind(certified_at)
        .bind(restore_due.unwrap_or(false))
        .execute(&mut *tx)
        .await
        .map_err(conflict)?;
        tx.commit().await.map_err(unavailable)
    }

    /// Keeps the grant that came with the approval of `certified_at`, in the place of an earlier one.
    /// `false`, and nothing kept, if the app has ended or the seller has approved again since.
    pub async fn keep_grant(
        &self,
        id: Uuid,
        creator: &CreatorPubky,
        certified_at: u64,
        grant: &HomeserverGrant,
    ) -> Result<bool, PersistenceError> {
        let hash = self.crypto.lookup_hash(creator.to_string().as_bytes());
        let envelope = self.seal(&EnvelopeContext::homeserver_grant(hash, id), grant)?;
        let kept = sqlx::query(
            "UPDATE seller_apps SET homeserver_grant_envelope = $3
             WHERE id = $1 AND stage = 'ready' AND certified_at = $2",
        )
        .bind(id)
        .bind(i64::try_from(certified_at).map_err(corrupt)?)
        .bind(envelope)
        .execute(&self.pool)
        .await
        .map_err(unavailable)?;
        Ok(kept.rows_affected() == 1)
    }

    /// The grant that is kept with an app. An app that the seller has replaced has none any more.
    pub async fn homeserver_grant(
        &self,
        id: Uuid,
        creator: &CreatorPubky,
    ) -> Result<Option<HomeserverGrant>, PersistenceError> {
        let envelope: Option<Option<Vec<u8>>> =
            sqlx::query_scalar("SELECT homeserver_grant_envelope FROM seller_apps WHERE id = $1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(unavailable)?;
        let hash = self.crypto.lookup_hash(creator.to_string().as_bytes());
        let context = EnvelopeContext::homeserver_grant(hash, id);
        envelope
            .flatten()
            .map(|envelope| self.unseal(&context, envelope))
            .transpose()
    }

    /// The apps that still have to join, oldest first.
    pub async fn not_joined(&self) -> Result<Vec<Uuid>, PersistenceError> {
        sqlx::query_scalar(
            "SELECT id FROM seller_apps WHERE stage = 'approved' ORDER BY created_at, id",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)
    }

    /// Records that an app which still has to join never will, as when the seller has removed it.
    /// They have to connect again. Nothing changes if they have approved it again since `app` was
    /// loaded.
    pub async fn never_joins(&self, app: &SellerApp) -> Result<(), PersistenceError> {
        sqlx::query(
            "UPDATE seller_apps SET stage = 'ended', homeserver_grant_envelope = NULL
             WHERE id = $1 AND stage = 'approved' AND certified_at = $2",
        )
        .bind(app.id)
        .bind(i64::try_from(app.certified_at).map_err(corrupt)?)
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(unavailable)
    }

    pub async fn load(&self, id: Uuid) -> Result<SellerApp, PersistenceError> {
        let mut connection = self.pool.acquire().await.map_err(unavailable)?;
        self.load_row(&mut connection, id).await
    }

    /// Records that an app has joined or goes on with a renewal, and forgets its approval;
    /// `false`, and nothing recorded, if a later opening than `store` has taken it over or the
    /// seller has approved again since `app` was loaded. The app is in use from here on, unless its
    /// seller still has to share an account.
    ///
    /// If the seller approved another account or USDT address, new orders use it from here on, and
    /// the orders that name the one before end. So do those whose requests an app sent that this
    /// one replaces. [`SellerRequests::withdraw`] says which ones stay. The new orders go on with
    /// the address of `next_index`, or a later one if the server has already used that for the same
    /// account. All of this happens at once or not at all.
    ///
    /// An app that had ended and is in use again counts as a new one from then on, because the
    /// payments of the orders that it was sending have counted without it.
    ///
    /// The app has the approved certificate and has read its feed to the end, and what it knows of
    /// the seller's requests is recorded. `unpaid` are those that it lists without a proof of
    /// payment. `complete` once it has sent everything and nothing went wrong with that record.
    /// Until then it can still tell of a request that may have gone out.
    pub async fn connected(
        &self,
        app: &SellerApp,
        store: &SellerAppStore,
        unpaid: &[[u8; 32]],
        complete: bool,
        next_index: i64,
    ) -> Result<bool, PersistenceError> {
        let hash = self.crypto.lookup_hash(app.creator.to_string().as_bytes());
        let envelope = self.seal(
            &EnvelopeContext::seller_app(hash, app.id),
            &StoredApp {
                version: APP_VERSION,
                keys: app.keys.clone(),
                approval: None,
            },
        )?;
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let Some(switched) = self.switch(&mut tx, app, store).await? else {
            return Ok(false);
        };
        self.skip_addresses_in(&mut *tx, &app.creator, next_index)
            .await?;
        let reconnection = Reconnection {
            new_app: switched.new_app,
            bitcoin: switched.bitcoin,
            usdt: switched.usdt,
            unpaid,
            complete,
        };
        SellerRequests::new(&self.pool, Arc::clone(&self.crypto))
            .withdraw(&mut tx, &app.creator, switched.creator_id, &reconnection)
            .await?;
        let connected = sqlx::query(
            "UPDATE seller_apps
             SET stage = CASE WHEN account_due THEN stage ELSE 'ready' END,
                 created_at = CASE WHEN stage = 'ended' AND NOT account_due THEN NOW()
                                   ELSE created_at END,
                 app_envelope = $2, next_credential_envelope = NULL
             WHERE id = $1 AND writer = $3",
        )
        .bind(app.id)
        .bind(envelope)
        .bind(store.writer())
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if connected.rows_affected() == 0 {
            return Ok(false);
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(true)
    }

    /// The account that the seller's new orders use once `app` is [`Self::connected`], and the index
    /// of its next address as the server knows it; `None` if they go on with the same account and
    /// app, or without an account.
    pub async fn next_account(
        &self,
        app: &SellerApp,
        store: &SellerAppStore,
    ) -> Result<Option<(BitcoinAccount, i64)>, PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let next = match self.switch(&mut tx, app, store).await? {
            Some(switched) if switched.new_app || switched.bitcoin => {
                self.next_address_in(&mut *tx, &app.creator).await?
            }
            _ => None,
        };
        // The seller isn't locked any more when the caller goes on.
        tx.rollback().await.map_err(unavailable)?;
        Ok(next)
    }

    /// Locks the seller. If they have approved other details with `app`, puts those in the place of
    /// the present ones, and voids the prepared orders. `None` if a later opening than `store` has
    /// taken the app over or the seller has approved again since it was loaded.
    async fn switch(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        app: &SellerApp,
        store: &SellerAppStore,
    ) -> Result<Option<Switched>, PersistenceError> {
        let seller = self.creator_row(tx, &app.creator, true).await?;
        let seller = seller.ok_or(PersistenceError::CorruptOrMissing)?;
        // An approval waits for the lock above. The app's own row is locked last, because whoever
        // records what the app has done with an order waits for it with that order locked.
        let stored: Option<(Option<Vec<u8>>, bool)> = sqlx::query_as(
            "SELECT next_credential_envelope, stage = 'approved' FROM seller_apps
             WHERE id = $1 AND writer = $2 AND certified_at = $3",
        )
        .bind(app.id)
        .bind(store.writer())
        .bind(i64::try_from(app.certified_at).map_err(corrupt)?)
        .fetch_optional(&mut **tx)
        .await
        .map_err(unavailable)?;
        let Some((next, new_app)) = stored else {
            return Ok(None);
        };
        let mut switched = Switched {
            creator_id: seller.id,
            new_app,
            bitcoin: false,
            usdt: false,
        };
        let Some(next) = next else {
            return Ok(Some(switched));
        };
        let before = self.open_seller(&seller)?;
        let seller = CreatorRow {
            credential_envelope: next,
            ..seller
        };
        let now = self.open_seller(&seller)?;
        switched.bitcoin = replaced(&before.bitcoin_account, &now.bitcoin_account);
        switched.usdt = replaced(&before.usdt_address, &now.usdt_address);
        if let (true, Some(left), Some(account)) = (
            switched.bitcoin,
            before.bitcoin_account,
            now.bitcoin_account,
        ) {
            self.change_account(tx, seller.id, &left, &account).await?;
        }
        // The generation refuses an order that is being prepared with the details from before.
        sqlx::query(
            "UPDATE creators
             SET credential_envelope = $2, updated_at = NOW(),
                 bitcoin_account_generation = bitcoin_account_generation + 1
             WHERE id = $1",
        )
        .bind(seller.id)
        .bind(seller.credential_envelope)
        .execute(&mut **tx)
        .await
        .map_err(unavailable)?;
        sqlx::query(
            "UPDATE marketplace_payment_preparations
             SET state = 'voided', voided_at = CLOCK_TIMESTAMP(), updated_at = CLOCK_TIMESTAMP()
             WHERE creator_id = $1 AND state = 'prepared'",
        )
        .bind(seller.id)
        .execute(&mut **tx)
        .await
        .map_err(unavailable)?;
        Ok(Some(switched))
    }

    /// Goes on with the addresses of `account` where they stopped, or begins with its first one if
    /// the seller never used it. Which accounts a seller left on Paykit v0.1 isn't known, and any
    /// can be one of them. One counter served them all, so it goes on for such a seller.
    async fn change_account(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        creator_id: Uuid,
        left: &BitcoinAccount,
        account: &BitcoinAccount,
    ) -> Result<(), PersistenceError> {
        for (statement, account) in [
            (
                "INSERT INTO left_bitcoin_accounts
                     (creator_id, account_lookup_hash, next_child_index)
                 SELECT id, $2, next_child_index FROM creators WHERE id = $1
                 ON CONFLICT (creator_id, account_lookup_hash)
                 DO UPDATE SET next_child_index = EXCLUDED.next_child_index",
                left,
            ),
            (
                "UPDATE creators SET next_child_index = COALESCE(
                     (SELECT earlier.next_child_index FROM left_bitcoin_accounts earlier
                      WHERE earlier.creator_id = $1 AND earlier.account_lookup_hash = $2),
                     CASE WHEN EXISTS (
                         SELECT 1 FROM creator_bitcoin_account_rotations WHERE creator_id = $1
                     ) THEN creators.next_child_index ELSE 0 END
                 )
                 WHERE id = $1",
                account,
            ),
        ] {
            let hash = self.crypto.bitcoin_account_lookup_hash(&account.xpub);
            sqlx::query(statement)
                .bind(creator_id)
                .bind(hash.as_bytes().as_slice())
                .execute(&mut **tx)
                .await
                .map_err(unavailable)?;
        }
        Ok(())
    }

    /// The seller's row. The lock keeps others from making orders for the seller. It isn't the
    /// strongest one, which would shut out a payment that is being recorded: while that holds its
    /// order, its foreign key on the seller is checked.
    async fn creator_row(
        &self,
        connection: &mut PgConnection,
        creator: &CreatorPubky,
        for_update: bool,
    ) -> Result<Option<CreatorRow>, PersistenceError> {
        let lock = if for_update { " FOR NO KEY UPDATE" } else { "" };
        let hash = self.crypto.lookup_hash(creator.to_string().as_bytes());
        sqlx::query_as(&format!(
            "SELECT id, creator_lookup_hash, credential_envelope
             FROM creators WHERE creator_lookup_hash = $1{lock}"
        ))
        .bind(hash.as_bytes().as_slice())
        .fetch_optional(connection)
        .await
        .map_err(unavailable)
    }

    async fn load_row(
        &self,
        connection: &mut PgConnection,
        id: Uuid,
    ) -> Result<SellerApp, PersistenceError> {
        let app: Option<(Vec<u8>, Uuid, i64, bool)> = sqlx::query_as(&format!(
            "SELECT app_envelope, creator_id, certified_at, {RESTORE_DUE}
             FROM seller_apps WHERE id = $1"
        ))
        .bind(id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(unavailable)?;
        let (envelope, creator_id, certified_at, restore_due) =
            app.ok_or(PersistenceError::CorruptOrMissing)?;
        let row: CreatorRow = sqlx::query_as(
            "SELECT id, creator_lookup_hash, credential_envelope
             FROM creators WHERE id = $1",
        )
        .bind(creator_id)
        .fetch_one(connection)
        .await
        .map_err(unavailable)?;
        let stored: StoredSeller = self.unseal(
            &EnvelopeContext::creator_credentials(row.lookup_hash()?, row.id),
            row.credential_envelope.clone(),
        )?;
        let app: StoredApp = self.unseal(
            &EnvelopeContext::seller_app(row.lookup_hash()?, id),
            envelope,
        )?;
        if stored.version != SELLER_VERSION || app.version != APP_VERSION {
            return Err(PersistenceError::CorruptOrMissing);
        }
        let creator = parse_creator(&stored.creator).map_err(corrupt)?;
        let join = app
            .approval
            .map(|stored| {
                Ok(JoinRequest {
                    identity: identity_key(&creator)?,
                    request: AppRequest::verify(&stored.request).map_err(corrupt)?,
                    keys: app.keys.clone(),
                    approval: stored.approval,
                })
            })
            .transpose()?;
        Ok(SellerApp {
            id,
            creator,
            label: stored.label,
            keys: app.keys,
            join,
            certified_at: u64::try_from(certified_at).map_err(corrupt)?,
            restore_due,
        })
    }

    pub(super) fn open_seller(&self, row: &CreatorRow) -> Result<Seller, PersistenceError> {
        let hash = row.lookup_hash()?;
        let context = EnvelopeContext::creator_credentials(hash, row.id);
        let envelope = EncryptedEnvelope::from_bytes(row.credential_envelope.clone());
        let bytes = Zeroizing::new(self.crypto.decrypt(&context, &envelope).map_err(corrupt)?);
        let stored: StoredSeller = postcard::from_bytes(&bytes).map_err(corrupt)?;
        if stored.version != SELLER_VERSION
            || self.crypto.lookup_hash(stored.creator.as_bytes()) != hash
        {
            return Err(PersistenceError::CorruptOrMissing);
        }
        Ok(Seller {
            label: Some(stored.label).filter(|label| !label.is_empty()),
            bitcoin_account: stored.bitcoin_account,
            usdt_address: stored.usdt_address,
        })
    }

    fn seal<T: Serialize>(
        &self,
        context: &EnvelopeContext,
        value: &T,
    ) -> Result<Vec<u8>, PersistenceError> {
        let bytes = Zeroizing::new(postcard::to_allocvec(value).map_err(corrupt)?);
        self.crypto
            .encrypt(context, &bytes)
            .map(|envelope| envelope.as_bytes().to_vec())
            .map_err(corrupt)
    }

    fn unseal<T: DeserializeOwned>(
        &self,
        context: &EnvelopeContext,
        envelope: Vec<u8>,
    ) -> Result<T, PersistenceError> {
        let bytes = self
            .crypto
            .decrypt(context, &EncryptedEnvelope::from_bytes(envelope))
            .map(Zeroizing::new)
            .map_err(corrupt)?;
        postcard::from_bytes(&bytes).map_err(corrupt)
    }
}

/// A seller's or a buyer's public key as the Dispatch crates take it.
pub fn identity_key(pubky: &impl Display) -> Result<[u8; 32], PersistenceError> {
    let text = pubky.to_string();
    pubky_key(text.strip_prefix("pubky").unwrap_or(&text)).map_err(corrupt)
}

/// The value that finds a seller or a buyer by the key that [`identity_key`] returns.
pub(super) fn identity_lookup_hash(crypto: &Crypto, identity: &[u8; 32]) -> LookupHash {
    crypto.lookup_hash(format!("pubky{}", pubky_id(identity)).as_bytes())
}

#[derive(Serialize, Deserialize)]
pub(super) struct StoredSeller {
    pub(super) version: u8,
    pub(super) creator: String,
    /// Empty for a seller who has never approved a Paykit v0.2 app.
    pub(super) label: String,
    pub(super) bitcoin_account: Option<BitcoinAccount>,
    pub(super) usdt_address: Option<UsdtAddress>,
}

/// What changes for a seller when their app is connected.
struct Switched {
    creator_id: Uuid,
    /// The app has only joined now.
    new_app: bool,
    /// The account is another than before.
    bitcoin: bool,
    /// So is the USDT address.
    usdt: bool,
}

#[derive(Serialize, Deserialize)]
struct StoredApp {
    version: u8,
    keys: AppKeys,
    approval: Option<StoredApproval>,
}

#[derive(Serialize, Deserialize)]
struct StoredApproval {
    request: SignedDoc,
    approval: Vec<u8>,
}

/// Whether `now` takes the place of something else.
fn replaced<T: PartialEq>(before: &Option<T>, now: &Option<T>) -> bool {
    before.is_some() && before != now
}

fn unavailable<E>(_: E) -> PersistenceError {
    PersistenceError::Unavailable
}

fn corrupt<E>(_: E) -> PersistenceError {
    PersistenceError::CorruptOrMissing
}

/// A row that exists already means that another request got there first.
fn conflict(error: sqlx::Error) -> PersistenceError {
    match error.as_database_error() {
        Some(error) if error.is_unique_violation() => PersistenceError::Conflict,
        _ => PersistenceError::Unavailable,
    }
}
