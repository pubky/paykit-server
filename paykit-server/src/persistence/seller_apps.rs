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
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    PersistenceError,
    creators::{CreatorCredentials, CreatorRow},
    seller_app_state::SellerAppStore,
};
use crate::{
    application::create_invoice::ReceivingDetails,
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    domain::{
        locks::{CreatorPubky, parse_creator},
        receiving::{BitcoinAccount, UsdtAddress},
    },
};

/// The version before this one is [`CreatorCredentials`], written for Paykit v0.1.
const SELLER_VERSION: u8 = 2;
const APP_VERSION: u8 = 1;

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
    pub bitcoin_account: BitcoinAccount,
    /// `None` if the seller doesn't share one now.
    pub usdt_address: Option<UsdtAddress>,
    pub join: JoinRequest,
}

/// A stored app.
pub struct SellerApp {
    pub id: Uuid,
    pub creator: CreatorPubky,
    pub label: String,
    pub keys: AppKeys,
    /// What the app joins with, until it has joined.
    pub join: Option<JoinRequest>,
}

/// How far a seller's app is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SellerAppStage {
    /// The seller approved it, and it still has to join.
    Approved,
    Ready,
    /// It can't go on until the seller connects again.
    Ended,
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

    /// Records that the feed of the seller's app was read to its end.
    pub async fn mark_read(&self, creator: &CreatorPubky) -> Result<(), PersistenceError> {
        let hash = self.crypto.lookup_hash(creator.to_string().as_bytes());
        sqlx::query(
            "UPDATE seller_apps SET read_at = clock_timestamp() FROM creators
             WHERE creators.id = seller_apps.creator_id AND creators.creator_lookup_hash = $1",
        )
        .bind(hash.as_bytes().as_slice())
        .execute(&self.pool)
        .await
        .map(|_| ())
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

    /// Records an approval. A renewal leaves the stored app as it is; a new one takes the place
    /// of an app that the seller has removed. If the seller's app is not the one the link
    /// was made for, another link came first: [`PersistenceError::Conflict`].
    ///
    /// The seller's label, account and USDT address never change here. An approval with
    /// another one is a [`PersistenceError::ReauthenticationMismatch`]. A seller without a USDT
    /// address can add one, and an approval without one leaves theirs as it is.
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
        let usdt_address = approved.usdt_address.clone().or_else(|| usdt.clone());
        if label.is_some_and(|label| label != approved.label)
            || account.is_some_and(|account| account != approved.bitcoin_account)
            || (usdt.is_some() && usdt != usdt_address)
        {
            return Err(PersistenceError::ReauthenticationMismatch);
        }
        let creator_id = known.as_ref().map_or_else(Uuid::new_v4, |row| row.id);
        let app: Option<Uuid> =
            sqlx::query_scalar("SELECT id FROM seller_apps WHERE creator_id = $1")
                .bind(creator_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(unavailable)?;
        // A renewal, or an approval that an earlier try stored without hearing of it.
        let stored = app == Some(approved.id);
        if !stored && app != approved.earlier {
            return Err(PersistenceError::Conflict);
        }
        if stored && usdt == usdt_address {
            return Ok(());
        }
        let hash = self
            .crypto
            .lookup_hash(approved.creator.to_string().as_bytes());
        let seller = self.seal(
            &EnvelopeContext::creator_credentials(hash, creator_id),
            &StoredSeller {
                version: SELLER_VERSION,
                creator: approved.creator.to_string(),
                label: approved.label.clone(),
                bitcoin_account: Some(approved.bitcoin_account.clone()),
                usdt_address,
            },
        )?;
        let statement = if known.is_some() {
            "UPDATE creators SET credential_envelope = $3, updated_at = NOW()
             WHERE id = $1 AND creator_lookup_hash = $2"
        } else {
            "INSERT INTO creators (id, creator_lookup_hash, credential_envelope)
             VALUES ($1, $2, $3)"
        };
        sqlx::query(statement)
            .bind(creator_id)
            .bind(hash.as_bytes().as_slice())
            .bind(seller)
            .execute(&mut *tx)
            .await
            .map_err(conflict)?;
        if stored {
            return tx.commit().await.map_err(unavailable);
        }

        sqlx::query("DELETE FROM seller_apps WHERE creator_id = $1")
            .bind(creator_id)
            .execute(&mut *tx)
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
            "INSERT INTO seller_apps (id, creator_id, stage, app_envelope)
             VALUES ($1, $2, 'approved', $3)",
        )
        .bind(approved.id)
        .bind(creator_id)
        .bind(app)
        .execute(&mut *tx)
        .await
        .map_err(conflict)?;
        tx.commit().await.map_err(unavailable)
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

    pub async fn load(&self, id: Uuid) -> Result<SellerApp, PersistenceError> {
        let mut connection = self.pool.acquire().await.map_err(unavailable)?;
        self.load_row(&mut connection, id).await
    }

    /// Records that an app has joined or goes on with a renewal, and forgets its approval;
    /// `false`, and nothing recorded, if a later opening than `store` has taken it over.
    ///
    /// An app that had ended counts as a new one from then on, because the payments of the orders
    /// that it was sending have counted without it.
    pub async fn connected(
        &self,
        app: &SellerApp,
        store: &SellerAppStore,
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
        sqlx::query(
            "UPDATE seller_apps
             SET stage = 'ready', app_envelope = $2,
                 created_at = CASE stage WHEN 'ended' THEN NOW() ELSE created_at END
             WHERE id = $1 AND writer = $3",
        )
        .bind(app.id)
        .bind(envelope)
        .bind(store.writer())
        .execute(&self.pool)
        .await
        .map(|connected| connected.rows_affected() == 1)
        .map_err(unavailable)
    }

    async fn creator_row(
        &self,
        connection: &mut PgConnection,
        creator: &CreatorPubky,
        for_update: bool,
    ) -> Result<Option<CreatorRow>, PersistenceError> {
        let lock = if for_update { " FOR UPDATE" } else { "" };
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
        let (envelope, creator_id): (Vec<u8>, Uuid) =
            sqlx::query_as("SELECT app_envelope, creator_id FROM seller_apps WHERE id = $1")
                .bind(id)
                .fetch_optional(&mut *connection)
                .await
                .map_err(unavailable)?
                .ok_or(PersistenceError::CorruptOrMissing)?;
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
        })
    }

    /// A seller connected on Paykit v0.1 keeps the bound account and with it the address
    /// counter, so no address is handed out twice.
    pub(super) fn open_seller(&self, row: &CreatorRow) -> Result<Seller, PersistenceError> {
        let hash = row.lookup_hash()?;
        let context = EnvelopeContext::creator_credentials(hash, row.id);
        let envelope = EncryptedEnvelope::from_bytes(row.credential_envelope.clone());
        let bytes = Zeroizing::new(self.crypto.decrypt(&context, &envelope).map_err(corrupt)?);
        let (creator, seller) = if bytes.first() == Some(&SELLER_VERSION) {
            let stored: StoredSeller = postcard::from_bytes(&bytes).map_err(corrupt)?;
            let seller = Seller {
                label: Some(stored.label),
                bitcoin_account: stored.bitcoin_account,
                usdt_address: stored.usdt_address,
            };
            (stored.creator, seller)
        } else {
            let credentials = CreatorCredentials::decode(&bytes)?;
            let seller = Seller {
                label: None,
                bitcoin_account: credentials.bitcoin_account().cloned(),
                usdt_address: credentials.usdt_address().cloned(),
            };
            (credentials.creator().to_string(), seller)
        };
        if self.crypto.lookup_hash(creator.as_bytes()) != hash {
            return Err(PersistenceError::CorruptOrMissing);
        }
        Ok(seller)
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
struct StoredSeller {
    version: u8,
    creator: String,
    label: String,
    bitcoin_account: Option<BitcoinAccount>,
    usdt_address: Option<UsdtAddress>,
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
