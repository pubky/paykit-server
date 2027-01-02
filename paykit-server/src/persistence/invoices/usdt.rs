//! What the USDT transfers of an invoice mean for it.

use super::*;
use crate::persistence::{
    usdt_attempts::{self, ProposalTimes, ReceiptOwner},
    usdt_orders::StoredProof,
};

/// Which rows of `invoices` a USDT transfer may still turn out to have paid in time, also after
/// their deadline. The reader's proof names one that the chain hasn't shown yet, for as long as the
/// server waits for proofs, or one that Paykit still has to credit.
pub(super) const TRANSFER_PENDING: &str = "EXISTS (
    SELECT 1 FROM usdt_proofs proof JOIN outbox ON outbox.id = proof.outbox_id
    WHERE outbox.invoice_id = invoices.id AND outbox.owed = 'receipt' AND NOT proof.credited
      AND CASE
          WHEN proof.pays OR proof.crediting THEN EXISTS (
              SELECT 1 FROM seller_apps
              WHERE seller_apps.creator_id = outbox.creator_id AND stage <> 'ended'
          )
          ELSE outbox.usdt_proof_until > NOW()
              AND (proof.next_check_at <= NOW()
                   OR proof.next_check_at IS NOT NULL AND proof.failure_count > 0)
      END
)";

/// Which rows of `invoices` a USDT transfer has paid: Paykit has credited it. That stays so if the
/// chain no longer shows the transfer.
pub(super) const TRANSFER_CREDITED: &str = "EXISTS (
    SELECT 1 FROM usdt_proofs proof JOIN outbox ON outbox.id = proof.outbox_id
    WHERE outbox.invoice_id = invoices.id AND proof.credited
)";

#[derive(Serialize, Deserialize)]
struct TransferFacts {
    identity: String,
    amount: u64,
    timestamp: OffsetDateTime,
}

#[derive(sqlx::FromRow)]
struct UsdtObservationRow {
    id: Uuid,
    observation_envelope: Vec<u8>,
    transfer_lookup_hash: Vec<u8>,
    confirmations: i32,
    finalized: bool,
}

#[derive(sqlx::FromRow)]
struct UsdtProofRow {
    outbox_id: Uuid,
    proof_envelope: Vec<u8>,
    transfer_lookup_hash: Vec<u8>,
    credited: bool,
    /// Whether the transfer still waits for Paykit's credit.
    waits: bool,
}

#[derive(sqlx::FromRow)]
pub(super) struct UsdtInvoiceRow {
    pub(super) id: Uuid,
    pub(super) creator_lookup_hash: Vec<u8>,
    pub(super) payment_record_envelope: Vec<u8>,
    pub(super) invoice_created_at: OffsetDateTime,
    pub(super) payment_deadline: OffsetDateTime,
}

impl InvoiceStore {
    pub(super) async fn scan_usdt_observation_integrity(&self) -> Result<(), PersistenceError> {
        let rows = sqlx::query_as::<_, (Uuid, Uuid, Vec<u8>, Vec<u8>, Vec<u8>)>(
            "SELECT o.id, o.invoice_id, c.creator_lookup_hash, o.observation_envelope, o.transfer_lookup_hash
             FROM usdt_observations o JOIN invoices i ON i.id=o.invoice_id JOIN creators c ON c.id=i.creator_id")
            .fetch_all(&self.pool).await.map_err(|_| PersistenceError::Unavailable)?;
        for (id, invoice, creator_hash, envelope, identity_hash) in rows {
            let creator_hash = lookup_hash(&creator_hash)?;
            self.transfer_facts(id, invoice, creator_hash, envelope, identity_hash)?;
        }
        usdt_attempts::scan_integrity(&self.pool, &self.crypto).await
    }

    fn transfer_facts(
        &self,
        id: Uuid,
        invoice: Uuid,
        creator_hash: LookupHash,
        envelope: Vec<u8>,
        identity_hash: Vec<u8>,
    ) -> Result<TransferFacts, PersistenceError> {
        let plaintext = self
            .crypto
            .decrypt(
                &EnvelopeContext::usdt_observation(creator_hash, id, invoice),
                &EncryptedEnvelope::from_bytes(envelope),
            )
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
        // The sender follows, except in the oldest rows.
        let (facts, _): (TransferFacts, _) = postcard::take_from_bytes(&plaintext)
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
        if identity_hash
            != self
                .crypto
                .usdt_transfer_lookup_hash(facts.identity.as_bytes())
                .as_bytes()
        {
            return Err(PersistenceError::CorruptOrMissing);
        }
        Ok(facts)
    }

    pub(super) async fn usdt_payment(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        row: &UsdtInvoiceRow,
        creator_hash: LookupHash,
        required: u64,
    ) -> Result<Option<(String, super::settlement::ObservedPayment)>, PersistenceError> {
        if let Some(payment) = self
            .usdt_proof_payment(tx, row.id, creator_hash, required)
            .await?
        {
            return Ok(payment);
        }
        let observations: Vec<UsdtObservationRow> = sqlx::query_as(
            "SELECT id, observation_envelope, transfer_lookup_hash, confirmations, finalized
             FROM usdt_observations WHERE invoice_id = $1 AND present",
        )
        .bind(row.id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let mut proposal_times = ProposalTimes::new(ReceiptOwner::Invoice(row.id));
        let mut selected: Option<(String, super::settlement::ObservedPayment)> = None;
        for observation in observations {
            // Each receipt is bounded by the proposal times of the attempts it
            // was verified for, any of which may accept it; one with no
            // attested attempt never pays.
            let proposal_recorded_at = proposal_times
                .bound(tx, &self.crypto, creator_hash, observation.id)
                .await?
                .proposal_recorded_at;
            let window_start =
                crate::usdt::payment_window_start(row.invoice_created_at, proposal_recorded_at);
            let facts = self.transfer_facts(
                observation.id,
                row.id,
                creator_hash,
                observation.observation_envelope,
                observation.transfer_lookup_hash,
            )?;
            let timely = window_start.is_some_and(|start| facts.timestamp >= start)
                && facts.timestamp <= row.payment_deadline;
            let candidate = super::settlement::ObservedPayment {
                present: true,
                matched: facts.amount >= required,
                timely,
                confirmations: observation.confirmations,
                finalized: observation.finalized,
                received_at: Some(facts.timestamp.max(row.invoice_created_at)),
            };
            // Choose one receipt, never combine partial transfers. A final qualifying
            // receipt must not be hidden by a newer unfinalized receipt.
            let rank = |payment: &super::settlement::ObservedPayment| {
                (
                    payment.eligible(),
                    payment.finalized,
                    payment.matched,
                    payment.confirmations,
                )
            };
            if selected.as_ref().is_none_or(|(identity, current)| {
                (rank(&candidate), &facts.identity) > (rank(current), identity)
            }) {
                selected = Some((facts.identity, candidate));
            }
        }
        Ok(selected)
    }

    /// As [`Self::usdt_payment`], for an invoice whose reader sent a proof on Paykit v0.2. `None`
    /// for any other invoice.
    ///
    /// Paykit's credit makes the invoice paid. Locks gives access for a transfer that has a
    /// confirmation and came in time: one that still waits for its credit shows no confirmation,
    /// and one that Paykit can't credit to this invoice never counts as in time, because it may
    /// have paid for something else.
    async fn usdt_proof_payment(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        invoice: Uuid,
        creator_hash: LookupHash,
        required: u64,
    ) -> Result<Option<Option<(String, super::settlement::ObservedPayment)>>, PersistenceError>
    {
        let row: Option<UsdtProofRow> = sqlx::query_as(&format!(
            "SELECT proof.outbox_id, proof.proof_envelope, proof.transfer_lookup_hash,
                    proof.credited,
                    (proof.pays OR proof.crediting) AND {TRANSFER_PENDING} AS waits
             FROM usdt_proofs proof
             JOIN outbox ON outbox.id = proof.outbox_id
             JOIN invoices ON invoices.id = outbox.invoice_id
             WHERE invoices.id = $1"
        ))
        .bind(invoice)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let proof = StoredProof::open(
            &self.crypto,
            creator_hash,
            row.outbox_id,
            row.proof_envelope,
            &row.transfer_lookup_hash,
        )?;
        let Some(transfer) = proof.transfer else {
            return Ok(Some(None));
        };
        let confirmations = if row.waits { 0 } else { transfer.confirmations };
        let payment = super::settlement::ObservedPayment {
            present: true,
            matched: transfer.amount >= required,
            timely: row.credited || row.waits,
            confirmations: i32::try_from(confirmations)
                .map_err(|_| PersistenceError::CorruptOrMissing)?,
            finalized: transfer.finalized && !row.waits,
            // The credit has marked the invoice.
            received_at: None,
        };
        Ok(Some(Some((proof.signed.identity, payment))))
    }

    /// Reconciles every flagged pre-upgrade USDT credit of `creator` whose
    /// proposal time is known. Paths that read payment markers without
    /// observing USDT first, such as payment drains, call it before they do.
    pub async fn reconcile_usdt_credits(
        &self,
        creator: &CreatorPubky,
    ) -> Result<(), PersistenceError> {
        let rows: Vec<UsdtInvoiceRow> = sqlx::query_as(
            "SELECT i.id, c.creator_lookup_hash, i.payment_record_envelope,
                    i.invoice_created_at, i.payment_deadline
             FROM invoices i JOIN creators c ON c.id = i.creator_id
             WHERE c.creator_lookup_hash = $1 AND i.usdt_credit_reconcile",
        )
        .bind(
            self.crypto
                .lookup_hash(creator.to_string().as_bytes())
                .as_bytes()
                .as_slice(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        for row in rows {
            let creator_hash = lookup_hash(&row.creator_lookup_hash)?;
            let payment: InvoicePaymentRecordV1 = postcard::from_bytes(
                &self
                    .crypto
                    .decrypt(
                        &EnvelopeContext::invoice_payment_record(creator_hash, row.id),
                        &EncryptedEnvelope::from_bytes(row.payment_record_envelope.clone()),
                    )
                    .map_err(|_| PersistenceError::CorruptOrMissing)?,
            )
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
            self.reconcile_usdt_credit(&row, creator_hash, &payment)
                .await?;
        }
        Ok(())
    }

    /// Recomputes a payment marker credited from USDT alone before the
    /// proposal-time rule, once the invoice's proposal time is recorded: the
    /// marker is cleared and rebuilt from the invoice's current evidence, so it
    /// stays only if that evidence qualifies now, and expiry follows. A marker
    /// backed by a timely Bitcoin outpoint is kept; a late amount-matched one
    /// is not settlement evidence. Until the proposal time is
    /// recorded the marker stands.
    async fn reconcile_usdt_credit(
        &self,
        row: &UsdtInvoiceRow,
        creator_hash: LookupHash,
        payment: &InvoicePaymentRecordV1,
    ) -> Result<(), PersistenceError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        let due: bool = sqlx::query_scalar(
            "SELECT invoice.usdt_credit_reconcile AND EXISTS (
                 SELECT 1 FROM payment_request_lifecycles lifecycle
                 WHERE lifecycle.invoice_id = invoice.id
                   AND lifecycle.proposal_recorded_at IS NOT NULL)
             FROM invoices invoice WHERE invoice.id = $1 FOR UPDATE OF invoice",
        )
        .bind(row.id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        if !due
            || self
                .usdt_attempt_time_pending(&mut tx, row, creator_hash)
                .await?
        {
            return Ok(());
        }
        sqlx::query(
            "UPDATE invoices
             SET usdt_credit_reconcile = FALSE,
                 first_amount_matched_observed_at = CASE
                     WHEN EXISTS (
                         SELECT 1 FROM invoice_timely_amount_matched_outpoints timely
                         WHERE timely.invoice_id = invoices.id
                     ) THEN first_amount_matched_observed_at
                 END,
                 updated_at = NOW()
             WHERE id = $1",
        )
        .bind(row.id)
        .execute(&mut *tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let now: OffsetDateTime = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        self.project_payments(&mut tx, row.id, creator_hash, payment, now)
            .await?;
        tx.commit().await.map_err(|_| PersistenceError::Unavailable)
    }

    /// Whether a present receipt of the invoice was verified for an attempt
    /// whose proposal time is not recorded yet. Reconciliation waits for it,
    /// so a receipt that may still qualify does not clear the marker.
    async fn usdt_attempt_time_pending(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        row: &UsdtInvoiceRow,
        creator_hash: LookupHash,
    ) -> Result<bool, PersistenceError> {
        let observations: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM usdt_observations WHERE invoice_id = $1 AND present",
        )
        .bind(row.id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let mut proposal_times = ProposalTimes::new(ReceiptOwner::Invoice(row.id));
        for observation in observations {
            if proposal_times
                .bound(tx, &self.crypto, creator_hash, observation)
                .await?
                .pending
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) async fn usdt_payment_status(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        invoice: Uuid,
    ) -> Result<Option<UsdtPaymentStatus>, PersistenceError> {
        let row: Option<UsdtInvoiceRow> = sqlx::query_as(
            "SELECT i.id, c.creator_lookup_hash, i.payment_record_envelope,
                    i.invoice_created_at, i.payment_deadline
             FROM invoices i JOIN creators c ON c.id = i.creator_id
             WHERE i.id = $1
               AND (EXISTS (SELECT 1 FROM usdt_observations WHERE invoice_id = i.id AND present)
                    OR EXISTS (SELECT 1 FROM usdt_proofs JOIN outbox ON outbox.id = outbox_id
                               WHERE outbox.invoice_id = i.id))",
        )
        .bind(invoice)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let creator_hash = lookup_hash(&row.creator_lookup_hash)?;
        let payment: InvoicePaymentRecordV1 = postcard::from_bytes(
            &self
                .crypto
                .decrypt(
                    &EnvelopeContext::invoice_payment_record(creator_hash, row.id),
                    &EncryptedEnvelope::from_bytes(row.payment_record_envelope.clone()),
                )
                .map_err(|_| PersistenceError::CorruptOrMissing)?,
        )
        .map_err(|_| PersistenceError::CorruptOrMissing)?;
        let destination = payment
            .usdt
            .as_ref()
            .ok_or(PersistenceError::CorruptOrMissing)?;
        self.usdt_payment(tx, &row, creator_hash, destination.required_amount)
            .await?
            .map(|(_, payment)| {
                Ok(UsdtPaymentStatus {
                    confirmations: u32::try_from(payment.confirmations)
                        .map_err(|_| PersistenceError::CorruptOrMissing)?,
                    amount_matched: payment.matched,
                    paid_on_time: payment.eligible(),
                    finalized: payment.finalized,
                })
            })
            .transpose()
    }
}
