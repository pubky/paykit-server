//! The USDT transfers that the server saw on Paykit v0.1.

use super::{usdt_proofs::LAST_CHECK, *};
use crate::{
    persistence::InvoiceStore,
    usdt::{ArbitrumVerifier, PaymentCandidate, VerificationError},
};

/// A transfer that isn't final yet.
#[derive(sqlx::FromRow)]
struct OpenTransfer {
    id: Uuid,
    observation_envelope: Vec<u8>,
    /// The Shop's order or the invoice of Locks.
    order_id: Uuid,
    is_invoice: bool,
    creator_lookup_hash: Vec<u8>,
    payment_record_envelope: Vec<u8>,
}

/// What is stored about a transfer. The account that it came from follows, if the server knew that.
#[derive(Serialize, Deserialize)]
struct Facts {
    identity: String,
    amount: u64,
    timestamp: OffsetDateTime,
}

impl MarketplacePreparationStore {
    /// Looks up the transfers that aren't final yet, which the chain can still take back. `false`:
    /// there are none left, and nothing adds any.
    pub async fn check_usdt_observations(
        &self,
        verifier: &ArbitrumVerifier,
    ) -> Result<bool, PersistenceError> {
        let open: Vec<OpenTransfer> = sqlx::query_as(
            "SELECT transfer.id, transfer.observation_envelope,
                    COALESCE(invoice.id, preparation.id) AS order_id,
                    invoice.id IS NOT NULL AS is_invoice, creators.creator_lookup_hash,
                    COALESCE(invoice.payment_record_envelope, settlement.payment_record_envelope)
                        AS payment_record_envelope
             FROM usdt_observations transfer
             LEFT JOIN invoices invoice ON invoice.id = transfer.invoice_id
             LEFT JOIN marketplace_payment_preparations preparation
                    ON preparation.id = transfer.marketplace_preparation_id
             LEFT JOIN marketplace_settlements settlement
                    ON settlement.preparation_id = preparation.id
             JOIN creators ON creators.id = COALESCE(invoice.creator_id, preparation.creator_id)
             WHERE NOT transfer.finalized
               AND (transfer.present
                    OR COALESCE(invoice.payment_deadline, preparation.payment_deadline) > $1)",
        )
        .bind(OffsetDateTime::now_utc() - LAST_CHECK)
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        let left = !open.is_empty();
        for transfer in open {
            // Trouble with one transfer doesn't hold up the others.
            if self
                .check_usdt_observation(verifier, transfer)
                .await
                .is_err()
            {
                tracing::warn!(
                    event = "usdt_transfer_not_checked",
                    "A USDT transfer can't be looked up"
                );
            }
        }
        Ok(left)
    }

    async fn check_usdt_observation(
        &self,
        verifier: &ArbitrumVerifier,
        open: OpenTransfer,
    ) -> Result<(), PersistenceError> {
        let creator_hash = stored_hash(&open.creator_lookup_hash)?;
        let (id, order_id) = (open.id, open.order_id);
        let context = if open.is_invoice {
            EnvelopeContext::usdt_observation(creator_hash, id, order_id)
        } else {
            EnvelopeContext::usdt_observation_for_marketplace(creator_hash, id, order_id)
        };
        let envelope = EncryptedEnvelope::from_bytes(open.observation_envelope);
        let stored = self.crypto.decrypt(&context, &envelope).map_err(corrupt)?;
        let (facts, sender): (Facts, _) = postcard::take_from_bytes(&stored).map_err(corrupt)?;
        let order = InvoicePaymentRecordV1::of_order(
            &self.crypto,
            creator_hash,
            order_id,
            open.is_invoice,
            open.payment_record_envelope,
        )?;
        let recipient = order
            .usdt_address()?
            .ok_or(PersistenceError::CorruptOrMissing)?;
        // The oldest rows don't say who sent the transfer.
        let sender = if sender.is_empty() {
            None
        } else {
            Some(sender.try_into().map_err(corrupt)?)
        };
        let transfer =
            PaymentCandidate::from_observation(&facts.identity, sender).map_err(corrupt)?;
        let transfer = match verifier.verify_candidate(&recipient, &transfer).await {
            Ok(transfer) => transfer,
            Err(VerificationError::InvalidProof) => None,
            Err(VerificationError::Unavailable) => return Err(PersistenceError::Unavailable),
        };
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        // A cancellation or a drain holds this lock too, so one of the two sees the other.
        for order_row in [
            "SELECT 1 FROM marketplace_settlements WHERE preparation_id = $1 FOR UPDATE",
            "SELECT 1 FROM invoices WHERE id = $1 FOR UPDATE",
        ] {
            sqlx::query(order_row)
                .bind(order_id)
                .execute(&mut *tx)
                .await
                .map_err(unavailable)?;
        }
        if let Some(transfer) = transfer {
            let facts = Facts {
                identity: transfer.identity,
                amount: transfer.amount,
                timestamp: transfer.timestamp,
            };
            let stored = postcard::to_allocvec(&(facts, transfer.sender)).map_err(corrupt)?;
            let envelope = self.crypto.encrypt(&context, &stored).map_err(corrupt)?;
            sqlx::query(
                "UPDATE usdt_observations
                 SET observation_envelope = $2, confirmations = $3, present = TRUE, finalized = $4,
                     checked_at = NOW()
                 WHERE id = $1 AND NOT finalized",
            )
            .bind(id)
            .bind(envelope.as_bytes())
            .bind(i32::try_from(transfer.confirmations).map_err(corrupt)?)
            .bind(transfer.finalized)
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
        } else {
            sqlx::query(
                "UPDATE usdt_observations
                 SET confirmations = 0, present = FALSE, checked_at = NOW()
                 WHERE id = $1 AND NOT finalized",
            )
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
        }
        if open.is_invoice {
            InvoiceStore::new(&self.pool, self.crypto.clone())
                .project_payments(
                    &mut tx,
                    order_id,
                    creator_hash,
                    &order,
                    OffsetDateTime::now_utc(),
                )
                .await?;
        }
        tx.commit().await.map_err(unavailable)
    }
}

fn unavailable(_: sqlx::Error) -> PersistenceError {
    PersistenceError::Unavailable
}

fn corrupt<E>(_: E) -> PersistenceError {
    PersistenceError::CorruptOrMissing
}
