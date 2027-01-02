//! The buyers' USDT proofs on Paykit v0.2.

use std::sync::Arc;

use paykit_sdk_v02::{Decimal, PaymentAmount, PaymentEndpointPayload};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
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

    /// Locks this transfer, named by its hash, and every proof that names it, also those of other
    /// sellers with the same address: it pays only one of them. An order is locked before its transfer.
    ///
    /// Uses `FOR NO KEY UPDATE` so transfer locking stays mutually exclusive with proof updates
    /// while remaining compatible with `FOR KEY SHARE` foreign-key checks from `usdt_transfers_taken`
    /// and `usdt_resolved_claims` when an order's proof has moved to a different transfer.
    pub(super) async fn lock_transfer(
        tx: &mut Transaction<'_, Postgres>,
        transfer: &[u8],
    ) -> Result<(), PersistenceError> {
        for lock in [
            // One that no proof here names yet has no row to lock.
            "SELECT pg_advisory_xact_lock(HASHTEXTEXTENDED(ENCODE($1, 'hex'), 0))",
            "SELECT 1 FROM usdt_proofs WHERE transfer_lookup_hash = $1
             ORDER BY outbox_id FOR NO KEY UPDATE",
        ] {
            sqlx::query(lock)
                .bind(transfer)
                .execute(&mut **tx)
                .await
                .map_err(|_| PersistenceError::Unavailable)?;
        }
        Ok(())
    }

    /// Whether this transfer has paid another seller than `creator_id`, so that it doesn't belong to
    /// this one, although their app has credited it too: it doesn't know the others. One whose credit
    /// Paykit has refused doesn't count, however unclear that is: this one is known. The transfer is
    /// locked by [`Self::lock_transfer`].
    pub(super) async fn paid_another_seller(
        tx: &mut Transaction<'_, Postgres>,
        transfer: &[u8],
        creator_id: Uuid,
    ) -> Result<bool, PersistenceError> {
        sqlx::query_scalar(&format!("SELECT {}", paid_another("$1", "$2")))
            .bind(transfer)
            .bind(creator_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|_| PersistenceError::Unavailable)
    }

    /// Whether this transfer is already recorded for another resolved Marketplace order of the
    /// seller `creator_id` than `outbox_id`. The transfer is locked by [`Self::lock_transfer`].
    pub(super) async fn taken_by_other_resolved_order(
        tx: &mut Transaction<'_, Postgres>,
        transfer: &[u8],
        creator_id: Uuid,
        outbox_id: Uuid,
    ) -> Result<bool, PersistenceError> {
        sqlx::query_scalar(&format!(
            "SELECT {}",
            taken_by_other_resolved_order("$1", "$2", "$3")
        ))
        .bind(transfer)
        .bind(creator_id)
        .bind(outbox_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)
    }

    /// Whether `outbox_id` belongs to a Marketplace order resolved as `refunded`.
    pub(super) async fn is_refunded_order(
        tx: &mut Transaction<'_, Postgres>,
        outbox_id: Uuid,
    ) -> Result<bool, PersistenceError> {
        sqlx::query_scalar(&format!("SELECT {}", own_order_refunded("$1")))
            .bind(outbox_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|_| PersistenceError::Unavailable)
    }

    /// Whether another order of the seller `creator_id` than `order` waits for the credit of this
    /// transfer. The transfer is locked by [`Self::lock_transfer`].
    pub(super) async fn waits_for_another_order(
        tx: &mut Transaction<'_, Postgres>,
        transfer: &[u8],
        creator_id: Uuid,
        order: Uuid,
    ) -> Result<bool, PersistenceError> {
        sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM usdt_proofs other JOIN outbox ON outbox.id = other.outbox_id
                 WHERE other.transfer_lookup_hash = $1 AND outbox.creator_id = $2
                   AND other.outbox_id <> $3 AND (other.pays OR other.crediting)
             )",
        )
        .bind(transfer)
        .bind(creator_id)
        .bind(order)
        .fetch_one(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)
    }

    /// Records that Paykit has credited this transfer to a request of the seller `creator_id` that no
    /// order here is paid with: that of a canceled `order`, one without an order, or one that Paykit
    /// doesn't name. No order `pays` with it any more, also not one whose credit has just started:
    /// Paykit still asks the server whether the transfer pays that one.
    ///
    /// After a restore the seller's order may only not be linked to its request yet. It still gets its
    /// credit then.
    ///
    /// The transfer is locked by [`Self::lock_transfer`], and hasn't
    /// [paid another seller](Self::paid_another_seller).
    pub(super) async fn take_transfer(
        tx: &mut Transaction<'_, Postgres>,
        transfer: &[u8],
        creator_id: Uuid,
        order: Option<Uuid>,
    ) -> Result<(), PersistenceError> {
        sqlx::query(
            "INSERT INTO usdt_transfers_taken AS taken (transfer_lookup_hash, creator_id, outbox_id)
             VALUES ($1, $2, $3) ON CONFLICT (transfer_lookup_hash)
             DO UPDATE SET outbox_id = COALESCE(taken.outbox_id, EXCLUDED.outbox_id)",
        )
        .bind(transfer)
        .bind(creator_id)
        .bind(order)
        .execute(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        sqlx::query("UPDATE usdt_proofs SET pays = FALSE WHERE transfer_lookup_hash = $1")
            .bind(transfer)
            .execute(&mut **tx)
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        Self::clear_resolved_claims(tx, transfer).await
    }

    /// Records that a resolved Marketplace order has consumed this verified uncredited transfer,
    /// without overwriting an existing `usdt_transfers_taken` row (including one with a `NULL`
    /// `outbox_id` recorded for another app or seller).
    ///
    /// When newly recorded, no other order `pays` with this transfer any more, including one whose
    /// credit has not yet checked [`UsdtOrders::paid_at`], and all deferred resolved-order claims
    /// for this transfer are cleared. When `keep_own_pays` is `false` (for example on `refunded`),
    /// `order`'s own `pays` flag is cleared as well; when `true` (on `paid_manually`), `order`'s
    /// own proof stays eligible to deliver the buyer's receipt once a disconnected seller
    /// reconnects.
    ///
    /// The transfer is locked by [`Self::lock_transfer`].
    pub(super) async fn take_transfer_if_unused(
        tx: &mut Transaction<'_, Postgres>,
        transfer: &[u8],
        creator_id: Uuid,
        order: Uuid,
        keep_own_pays: bool,
    ) -> Result<TakeTransferOutcome, PersistenceError> {
        let inserted = sqlx::query(
            "INSERT INTO usdt_transfers_taken (transfer_lookup_hash, creator_id, outbox_id)
             VALUES ($1, $2, $3)
             ON CONFLICT (transfer_lookup_hash) DO NOTHING",
        )
        .bind(transfer)
        .bind(creator_id)
        .bind(order)
        .execute(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        Self::clear_resolved_claims(tx, transfer).await?;
        if inserted.rows_affected() == 0 {
            let own: Option<bool> = sqlx::query_scalar(
                "SELECT (outbox_id = $2) IS TRUE FROM usdt_transfers_taken
                 WHERE transfer_lookup_hash = $1",
            )
            .bind(transfer)
            .bind(order)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
            return Ok(if own == Some(true) {
                TakeTransferOutcome::AlreadyOwn
            } else {
                TakeTransferOutcome::AlreadyOther
            });
        }
        if keep_own_pays {
            sqlx::query(
                "UPDATE usdt_proofs SET pays = FALSE
                 WHERE transfer_lookup_hash = $1 AND outbox_id <> $2",
            )
            .bind(transfer)
            .bind(order)
            .execute(&mut **tx)
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        } else {
            sqlx::query("UPDATE usdt_proofs SET pays = FALSE WHERE transfer_lookup_hash = $1")
                .bind(transfer)
                .execute(&mut **tx)
                .await
                .map_err(|_| PersistenceError::Unavailable)?;
        }
        Ok(TakeTransferOutcome::Inserted)
    }

    /// Clears any deferred resolved-order claims for `transfer` once another order or seller has
    /// credited or taken it.
    ///
    /// The transfer is locked by [`Self::lock_transfer`].
    pub(super) async fn clear_resolved_claims(
        tx: &mut Transaction<'_, Postgres>,
        transfer: &[u8],
    ) -> Result<(), PersistenceError> {
        sqlx::query("DELETE FROM usdt_resolved_claims WHERE transfer_lookup_hash = $1")
            .bind(transfer)
            .execute(&mut **tx)
            .await
            .map(|_| ())
            .map_err(|_| PersistenceError::Unavailable)
    }

    /// Clears deferred resolved-order claims for `transfer`, and any earlier deferred claim held
    /// by `outbox_id` once `outbox_id` itself is credited (for example a `paid_manually` order
    /// credited with a different transfer so the original transfer stays available to the other
    /// order).
    ///
    /// The caller holds `outbox FOR UPDATE` on `outbox_id` and [`Self::lock_transfer`] on both
    /// `transfer` and any deferred claims of `outbox_id` in sorted order.
    pub(super) async fn clear_resolved_claims_for_credited(
        tx: &mut Transaction<'_, Postgres>,
        transfer: &[u8],
        outbox_id: Uuid,
    ) -> Result<(), PersistenceError> {
        sqlx::query(
            "DELETE FROM usdt_resolved_claims
             WHERE transfer_lookup_hash = $1 OR outbox_id = $2",
        )
        .bind(transfer)
        .bind(outbox_id)
        .execute(&mut **tx)
        .await
        .map(|_| ())
        .map_err(|_| PersistenceError::Unavailable)
    }

    /// Whether another proof or taken-transfer record currently blocks recording a resolved order's
    /// claim for `transfer`.
    ///
    /// Refusals block only other sellers sharing the address: a same-seller refusal may still
    /// turn out to have been credited later, in which case `set_credit` surfaces it to the seller
    /// to decide rather than marking the order paid automatically.
    ///
    /// The transfer is locked by [`Self::lock_transfer`].
    pub(super) async fn claim_state_for_other(
        tx: &mut Transaction<'_, Postgres>,
        transfer: &[u8],
        outbox_id: Uuid,
        creator_id: Uuid,
    ) -> Result<TransferClaimState, PersistenceError> {
        let (already_taken, blocked_elsewhere, same_seller_crediting): (bool, bool, bool) =
            sqlx::query_as(
                "SELECT EXISTS (
                            SELECT 1 FROM usdt_transfers_taken taken
                            WHERE taken.transfer_lookup_hash = $1
                        ),
                        COALESCE(BOOL_OR(
                            other.credited OR other.credited_elsewhere
                            OR (theirs.creator_id <> $3 AND (other.crediting OR other.refusals > 0))
                        ), FALSE),
                        COALESCE(BOOL_OR(
                            theirs.creator_id = $3 AND other.crediting
                        ), FALSE)
                 FROM usdt_proofs other
                 JOIN outbox theirs ON theirs.id = other.outbox_id
                 WHERE other.transfer_lookup_hash = $1
                   AND other.outbox_id <> $2",
            )
            .bind(transfer)
            .bind(outbox_id)
            .bind(creator_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        Ok(TransferClaimState {
            already_taken,
            blocked_elsewhere,
            same_seller_crediting,
        })
    }

    /// After an in-flight credit attempt ends without crediting the order, records `transfer` for
    /// the earliest active Marketplace order of the same seller that recorded a deferred claim in
    /// `usdt_resolved_claims` while that credit was under way.
    ///
    /// The caller holds `creators FOR KEY SHARE` (acquired before order/outbox/transfer locks) and
    /// [`Self::lock_transfer`], and has already cleared `crediting = FALSE` on the ended attempt.
    pub(super) async fn claim_transfer_for_resolved_order(
        tx: &mut Transaction<'_, Postgres>,
        transfer: &[u8],
        creator_id: Uuid,
    ) -> Result<(), PersistenceError> {
        let candidate: Option<(Uuid, String)> = sqlx::query_as(
            "SELECT claim.outbox_id, preparation.business_outcome
             FROM usdt_resolved_claims claim
             JOIN outbox ON outbox.id = claim.outbox_id
             JOIN usdt_proofs proof ON proof.outbox_id = claim.outbox_id
             JOIN marketplace_payment_preparations preparation
               ON preparation.id = outbox.marketplace_preparation_id
             WHERE claim.transfer_lookup_hash = $1
               AND claim.creator_id = $2
               AND outbox.creator_id = $2
               AND outbox.intent_kind = 'payment_request_proposal'
               AND preparation.state = 'active'
               AND preparation.business_outcome IN ('paid_manually', 'refunded')
               AND NOT (preparation.business_outcome = 'paid_manually' AND proof.credited)
               AND NOT (
                   proof.transfer_lookup_hash = $1
                   AND (proof.credited OR proof.credited_elsewhere OR proof.crediting)
               )
               AND NOT EXISTS (
                   SELECT 1 FROM usdt_transfers_taken taken
                   WHERE taken.transfer_lookup_hash = $1
               )
               AND NOT EXISTS (
                   SELECT 1 FROM usdt_proofs other
                   JOIN outbox theirs ON theirs.id = other.outbox_id
                   WHERE other.transfer_lookup_hash = $1
                     AND other.outbox_id <> claim.outbox_id
                     AND (
                         other.credited
                         OR other.credited_elsewhere
                         OR other.crediting
                         OR (theirs.creator_id <> $2 AND other.refusals > 0)
                     )
               )
             ORDER BY claim.resolved_at, claim.outbox_id
             LIMIT 1",
        )
        .bind(transfer)
        .bind(creator_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let Some((outbox_id, business_outcome)) = candidate else {
            return Ok(());
        };
        Self::take_transfer_if_unused(
            tx,
            transfer,
            creator_id,
            outbox_id,
            business_outcome == "paid_manually",
        )
        .await?;
        Ok(())
    }
}

/// Whether another proof or taken-transfer record currently blocks recording a resolved order's
/// claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct TransferClaimState {
    pub(super) already_taken: bool,
    pub(super) blocked_elsewhere: bool,
    pub(super) same_seller_crediting: bool,
}

impl TransferClaimState {
    pub(super) const fn already_claimed(self) -> bool {
        self.blocked_elsewhere || self.same_seller_crediting
    }
}

/// Outcome of [`StoredProof::take_transfer_if_unused`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TakeTransferOutcome {
    Inserted,
    AlreadyOwn,
    AlreadyOther,
}

/// The condition of [`StoredProof::paid_another_seller`] in a query, for this `transfer` and `creator`.
pub(super) fn paid_another(transfer: &str, creator: &str) -> String {
    format!(
        "EXISTS (
             SELECT 1 FROM usdt_proofs other JOIN outbox theirs ON theirs.id = other.outbox_id
             WHERE other.transfer_lookup_hash = {transfer} AND theirs.creator_id <> {creator}
               AND (other.credited OR other.credited_elsewhere)
         ) OR EXISTS (
             SELECT 1 FROM usdt_transfers_taken taken
             WHERE taken.transfer_lookup_hash = {transfer} AND taken.creator_id <> {creator}
         )"
    )
}

/// The condition of [`StoredProof::taken_by_other_resolved_order`] in a query, for this
/// `transfer`, `creator`, and `outbox`.
pub(super) fn taken_by_other_resolved_order(transfer: &str, creator: &str, outbox: &str) -> String {
    format!(
        "EXISTS (
             SELECT 1 FROM usdt_transfers_taken taken
             JOIN outbox owner_outbox ON owner_outbox.id = taken.outbox_id
             JOIN marketplace_payment_preparations owner_prep
               ON owner_prep.id = owner_outbox.marketplace_preparation_id
             WHERE taken.transfer_lookup_hash = {transfer}
               AND taken.creator_id = {creator}
               AND taken.outbox_id <> {outbox}
               AND owner_prep.business_outcome IN ('paid_manually', 'refunded')
         )"
    )
}

/// The condition of [`StoredProof::is_refunded_order`] in a query, for this `outbox`.
pub(super) fn own_order_refunded(outbox: &str) -> String {
    format!(
        "EXISTS (
             SELECT 1 FROM outbox own_outbox
             JOIN marketplace_payment_preparations own_prep
               ON own_prep.id = own_outbox.marketplace_preparation_id
             WHERE own_outbox.id = {outbox}
               AND own_prep.business_outcome = 'refunded'
         )"
    )
}

/// Whether a USDT credit for `outbox` is refused because the transfer belongs to another resolved
/// Marketplace order of the same seller or because `outbox`'s own order is resolved as `refunded`.
pub(super) fn credit_blocked_by_resolution(transfer: &str, creator: &str, outbox: &str) -> String {
    format!(
        "({} OR {})",
        taken_by_other_resolved_order(transfer, creator, outbox),
        own_order_refunded(outbox),
    )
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
