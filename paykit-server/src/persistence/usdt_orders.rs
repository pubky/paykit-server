//! The buyers' USDT proofs on Paykit v0.2.

use std::sync::Arc;

use paykit_sdk_v02::{Decimal, PaymentAmount, PaymentEndpointPayload};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{PersistenceError, identity_lookup_hash};
use crate::{
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    domain::{invoice::CriterionAsset, receiving::UsdtAddress},
    usdt::{ProvenTransfer, SignedTransfer, VerifiedTransfer},
};

/// A buyer's proof, as `usdt_proofs` keeps it.
#[derive(Serialize, Deserialize)]
pub(super) struct StoredProof {
    pub(super) signed: SignedTransfer,
    pub(super) requested_at: OffsetDateTime,
    /// What the chain said last. `None` while it has no such transfer, or only one that is too old
    /// for the request.
    pub(super) transfer: Option<TransferFacts>,
    /// Whether this is the first order that the transfer was found for. If it pays none, a refund
    /// belongs to this one.
    pub(super) found_first: bool,
}

#[derive(Serialize, Deserialize)]
pub(super) struct TransferFacts {
    pub(super) recipient: UsdtAddress,
    pub(super) amount: u64,
    pub(super) timestamp: OffsetDateTime,
    pub(super) confirmations: u32,
    pub(super) finalized: bool,
}

impl TransferFacts {
    /// `transfer` was checked to have gone to `recipient`.
    pub(super) fn new(recipient: UsdtAddress, transfer: &VerifiedTransfer) -> Self {
        Self {
            recipient,
            amount: transfer.amount,
            timestamp: transfer.timestamp,
            confirmations: transfer.confirmations,
            finalized: transfer.finalized,
        }
    }

    /// Whether it brought at least `amount` to the address in `payload`.
    fn covers(&self, payload: &PaymentEndpointPayload, amount: &PaymentAmount) -> bool {
        let paid = Decimal::new(&CriterionAsset::Usdt.decimal_amount(self.amount));
        self.recipient.payload() == payload.as_str()
            && amount.asset.as_str() == "usdt"
            && paid.is_ok_and(|paid| paid >= amount.value)
    }
}

impl StoredProof {
    pub(super) fn new(proven: ProvenTransfer) -> Self {
        Self {
            signed: proven.signed,
            requested_at: proven.requested_at,
            transfer: None,
            found_first: false,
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

    /// `transfer` is the hash that the row has of the transfer.
    pub(super) fn open(
        crypto: &Crypto,
        creator: LookupHash,
        outbox_id: Uuid,
        envelope: Vec<u8>,
        transfer: &[u8],
    ) -> Result<Self, PersistenceError> {
        let context = EnvelopeContext::usdt_proof(creator, outbox_id);
        let proof = crypto
            .decrypt(&context, &EncryptedEnvelope::from_bytes(envelope))
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
        let proof: Self =
            postcard::from_bytes(&proof).map_err(|_| PersistenceError::CorruptOrMissing)?;
        let named = crypto.signed_transfer_lookup_hash(&proof.signed);
        if named.as_bytes() != transfer {
            return Err(PersistenceError::CorruptOrMissing);
        }
        Ok(proof)
    }

    /// Locks the proof of this order and every other one that names the same transfer, also those of
    /// other sellers with the same address: it pays only one of them. The order is locked before.
    pub(super) async fn lock_transfer(
        tx: &mut Transaction<'_, Postgres>,
        outbox_id: Uuid,
    ) -> Result<(), PersistenceError> {
        sqlx::query(
            "SELECT 1 FROM usdt_proofs WHERE transfer_lookup_hash = (
                 SELECT transfer_lookup_hash FROM usdt_proofs WHERE outbox_id = $1
             ) ORDER BY outbox_id FOR UPDATE",
        )
        .bind(outbox_id)
        .execute(&mut **tx)
        .await
        .map(|_| ())
        .map_err(|_| PersistenceError::Unavailable)
    }

    /// Whether the transfer that this order's proof names has paid another seller, so that it doesn't
    /// belong to the order, although this seller's app has credited it too: it doesn't know the others.
    /// One whose credit Paykit has refused doesn't count, however unclear that is: this one is known.
    /// The transfer is locked by [`Self::lock_transfer`].
    pub(super) async fn paid_another_seller(
        tx: &mut Transaction<'_, Postgres>,
        outbox_id: Uuid,
    ) -> Result<bool, PersistenceError> {
        sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM usdt_proofs other JOIN outbox theirs ON theirs.id = other.outbox_id
                 WHERE other.transfer_lookup_hash = proof.transfer_lookup_hash
                   AND theirs.creator_id <> outbox.creator_id
                   AND (other.credited OR other.credited_elsewhere)
             ) OR EXISTS (
                 SELECT 1 FROM usdt_transfers_taken taken
                 WHERE taken.transfer_lookup_hash = proof.transfer_lookup_hash
                   AND taken.creator_id <> outbox.creator_id
             )
             FROM usdt_proofs proof JOIN outbox ON outbox.id = proof.outbox_id
             WHERE proof.outbox_id = $1",
        )
        .bind(outbox_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)
    }

    /// Records that Paykit has credited this transfer, named by its hash, to a request of the seller
    /// `creator_id` that no order here is paid with: that of a canceled `order`, or one without an
    /// order. No other order gets it any more, also not one whose credit has just started: Paykit still
    /// asks the server whether the transfer pays that one.
    ///
    /// After a restore the seller's order may only not be linked to its request yet. It still gets its
    /// credit then. A transfer that another seller has stays theirs.
    ///
    /// Outside of a transaction, or with the transfer locked by [`Self::lock_transfer`]. Otherwise an
    /// order that is looked at meanwhile misses this.
    pub(super) async fn take_transfer(
        database: &mut PgConnection,
        transfer: &[u8],
        creator_id: Uuid,
        order: Option<Uuid>,
    ) -> Result<(), PersistenceError> {
        sqlx::query(
            "INSERT INTO usdt_transfers_taken AS taken (transfer_lookup_hash, creator_id, outbox_id)
             VALUES ($1, $2, $3) ON CONFLICT (transfer_lookup_hash)
             DO UPDATE SET outbox_id = COALESCE(taken.outbox_id, EXCLUDED.outbox_id)
                 WHERE taken.creator_id = EXCLUDED.creator_id",
        )
        .bind(transfer)
        .bind(creator_id)
        .bind(order)
        .execute(&mut *database)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        sqlx::query(
            "WITH proofs AS (
                 SELECT outbox_id FROM usdt_proofs WHERE transfer_lookup_hash = $1
                 ORDER BY outbox_id FOR UPDATE
             )
             UPDATE usdt_proofs SET pays = FALSE FROM proofs
             WHERE usdt_proofs.outbox_id = proofs.outbox_id",
        )
        .bind(transfer)
        .execute(database)
        .await
        .map(|_| ())
        .map_err(|_| PersistenceError::Unavailable)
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

    /// The time of the block with the transfer, if it brought at least `amount` to `payload` and pays
    /// the order that Paykit is asked to credit it to now. `buyer` made that with `seller`, both by
    /// their identity keys.
    pub async fn paid_at(
        &self,
        signed: &SignedTransfer,
        payload: &PaymentEndpointPayload,
        amount: &PaymentAmount,
        buyer: &[u8; 32],
        seller: &[u8; 32],
    ) -> Result<Option<OffsetDateTime>, PersistenceError> {
        let named = self.crypto.signed_transfer_lookup_hash(signed);
        let [buyer, seller] = [buyer, seller].map(|key| identity_lookup_hash(&self.crypto, key));
        let order: Option<(Uuid, Vec<u8>)> = sqlx::query_as(
            "SELECT proof.outbox_id, proof.proof_envelope
             FROM usdt_proofs proof
             JOIN outbox ON outbox.id = proof.outbox_id
             JOIN creators ON creators.id = outbox.creator_id
             LEFT JOIN invoices invoice ON invoice.id = outbox.invoice_id
             LEFT JOIN marketplace_payment_preparations preparation
                    ON preparation.id = outbox.marketplace_preparation_id
             WHERE proof.transfer_lookup_hash = $1 AND proof.crediting AND proof.pays
               AND COALESCE(invoice.reader_lookup_hash, preparation.reader_lookup_hash) = $2
               AND creators.creator_lookup_hash = $3",
        )
        .bind(named.as_bytes().as_slice())
        .bind(buyer.as_bytes().as_slice())
        .bind(seller.as_bytes().as_slice())
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let Some((order, envelope)) = order else {
            return Ok(None);
        };
        let proof = StoredProof::open(&self.crypto, seller, order, envelope, named.as_bytes())?;
        let transfer = proof.transfer.ok_or(PersistenceError::CorruptOrMissing)?;
        let holds = proof.signed == *signed && transfer.covers(payload, amount);
        Ok(holds.then_some(transfer.timestamp))
    }
}
