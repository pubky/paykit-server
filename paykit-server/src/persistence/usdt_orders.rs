//! The buyers' USDT proofs on Paykit v0.2.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{PersistenceError, identity_lookup_hash};
use crate::{
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    usdt::{SignedTransfer, VerifiedTransfer},
};

/// A buyer's proof, as `usdt_proofs` keeps it.
#[derive(Serialize, Deserialize)]
pub(super) struct StoredProof {
    pub(super) signed: SignedTransfer,
    /// What the chain said last. `None` while it has no such transfer, or only one that is too old
    /// for the order.
    pub(super) transfer: Option<TransferFacts>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) struct TransferFacts {
    pub(super) amount: u64,
    pub(super) timestamp: OffsetDateTime,
    pub(super) confirmations: u32,
    pub(super) finalized: bool,
}

impl From<&VerifiedTransfer> for TransferFacts {
    fn from(transfer: &VerifiedTransfer) -> Self {
        Self {
            amount: transfer.amount,
            timestamp: transfer.timestamp,
            confirmations: transfer.confirmations,
            finalized: transfer.finalized,
        }
    }
}

impl StoredProof {
    pub(super) fn new(signed: SignedTransfer) -> Self {
        Self {
            signed,
            transfer: None,
        }
    }

    pub(super) fn seal(
        &self,
        crypto: &Crypto,
        creator: LookupHash,
        outbox_id: Uuid,
    ) -> Result<EncryptedEnvelope, PersistenceError> {
        let proof = postcard::to_allocvec(self).map_err(|_| PersistenceError::CorruptOrMissing)?;
        crypto
            .encrypt(&EnvelopeContext::usdt_proof(creator, outbox_id), &proof)
            .map_err(|_| PersistenceError::CorruptOrMissing)
    }

    pub(super) fn open(
        crypto: &Crypto,
        creator: LookupHash,
        outbox_id: Uuid,
        envelope: Vec<u8>,
    ) -> Result<Self, PersistenceError> {
        let context = EnvelopeContext::usdt_proof(creator, outbox_id);
        let proof = crypto
            .decrypt(&context, &EncryptedEnvelope::from_bytes(envelope))
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
        postcard::from_bytes(&proof).map_err(|_| PersistenceError::CorruptOrMissing)
    }
}

/// Finds the orders by the transfers that their buyers' proofs name.
#[derive(Clone)]
pub struct UsdtOrders {
    pool: PgPool,
    crypto: Arc<Crypto>,
}

impl UsdtOrders {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>) -> Self {
        Self {
            pool: pool.clone(),
            crypto,
        }
    }

    /// The time of the block with `transfer`, if it can pay an order that `buyer` made with
    /// `seller`, both by their identity keys, and named it for. An order that the seller has
    /// canceled takes no payment.
    pub async fn paid_at(
        &self,
        transfer: &SignedTransfer,
        buyer: &[u8; 32],
        seller: &[u8; 32],
    ) -> Result<Option<OffsetDateTime>, PersistenceError> {
        let transfer = transfer.identity.as_bytes();
        let transfer = self.crypto.usdt_transfer_lookup_hash(transfer);
        let [buyer, seller] = [buyer, seller].map(|key| identity_lookup_hash(&self.crypto, key));
        let order: Option<(Uuid, Vec<u8>)> = sqlx::query_as(
            "SELECT proof.outbox_id, proof.proof_envelope
             FROM usdt_proofs proof
             JOIN outbox ON outbox.id = proof.outbox_id
             JOIN creators ON creators.id = outbox.creator_id
             JOIN marketplace_payment_preparations preparation
               ON preparation.id = outbox.marketplace_preparation_id
             WHERE proof.transfer_lookup_hash = $1 AND proof.pays AND outbox.canceled_at IS NULL
               AND preparation.reader_lookup_hash = $2 AND creators.creator_lookup_hash = $3
             LIMIT 1",
        )
        .bind(transfer.as_bytes().as_slice())
        .bind(buyer.as_bytes().as_slice())
        .bind(seller.as_bytes().as_slice())
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let Some((order, envelope)) = order else {
            return Ok(None);
        };
        let proof = StoredProof::open(&self.crypto, seller, order, envelope)?;
        let transfer = proof.transfer.ok_or(PersistenceError::CorruptOrMissing)?;
        Ok(Some(transfer.timestamp))
    }
}
