//! What the chain says about the buyers' USDT proofs on Paykit v0.2.

use super::usdt::transaction_hash;
use super::*;
use alloy_primitives::Address;

use crate::{
    application::marketplace_status::{MarketplaceUsdtStatus, NotCredited},
    persistence::usdt_orders::{
        StoredProof, TakeTransferOutcome, TransferFacts, taken_by_other_resolved_order,
    },
    usdt::{ArbitrumVerifier, Fit, OrderTerms, SignedTransfer, VerificationError},
};

/// How long after an order's deadline the chain is still asked about its transfer.
pub(super) const LAST_CHECK: Duration = Duration::days(7);

#[derive(sqlx::FromRow)]
struct CurrentProofRow {
    proof_envelope: Vec<u8>,
    transfer_lookup_hash: Vec<u8>,
    credited: bool,
    next_check_at: Option<OffsetDateTime>,
}

/// A proof whose transfer has to be looked up.
#[derive(sqlx::FromRow)]
struct DueProof {
    outbox_id: Uuid,
    proof_envelope: Vec<u8>,
    transfer_lookup_hash: Vec<u8>,
    /// Set when this check began. Another time or none shows that a later check has ended, whose
    /// answer is newer.
    next_check_at: OffsetDateTime,
    /// The Shop's order or the invoice of Locks.
    order_id: Uuid,
    is_invoice: bool,
    payment_deadline: OffsetDateTime,
    creator_lookup_hash: Vec<u8>,
    payment_record_envelope: Vec<u8>,
}

#[derive(sqlx::FromRow)]
struct ResolvedProofRow {
    proof_envelope: Vec<u8>,
    credited: bool,
    credited_elsewhere: bool,
    waits: bool,
    payable: bool,
}

#[derive(sqlx::FromRow)]
struct ProofStatusRow {
    outbox_id: Uuid,
    proof_envelope: Vec<u8>,
    transfer_lookup_hash: Vec<u8>,
    credited: bool,
    /// Whether the transfer pays the order as soon as the seller's app has credited it.
    waits: bool,
    /// Whether the order was canceled or declined.
    ended: bool,
    /// Whether the transfer could pay the order, whatever has become of its credit.
    pays: bool,
    /// Whether the transfer belongs to something else.
    elsewhere: bool,
    /// Whether Paykit has credited it to this order, and the server heard of that only after the order
    /// was canceled.
    taken: bool,
    /// Whether Paykit issued a receipt for this order using a transfer already recorded for
    /// another resolved order of the same seller.
    receipted_taken: bool,
    /// Whether Paykit has said so about another order of the seller.
    elsewhere_for_another: bool,
    /// Whether the transfer may have paid for something, or can still pay an order here.
    claimed: bool,
}

fn proof_waits(proof: &str, request: &str) -> String {
    format!(
        "({proof}.pays OR {proof}.crediting) AND NOT {proof}.credited
         AND {request}.owed IS NOT DISTINCT FROM 'receipt' AND EXISTS (
             SELECT 1 FROM seller_apps
             WHERE seller_apps.creator_id = {request}.creator_id AND stage <> 'ended'
         )"
    )
}

impl MarketplacePreparationStore {
    /// Looks up the transfers that the buyers' proofs name, at most `limit` of those that are due.
    /// This only records what is on the chain: an order is paid once Paykit has credited the
    /// transfer.
    pub async fn check_usdt_proofs(
        &self,
        verifier: &ArbitrumVerifier,
        limit: i64,
    ) -> Result<(), PersistenceError> {
        // The next check is set first, so a proof that can't be checked waits longer each time.
        let due: Vec<DueProof> = sqlx::query_as(
            "WITH due AS (
                 UPDATE usdt_proofs
                 SET next_check_at = NOW() + LEAST(
                         INTERVAL '10 seconds' * POWER(2, LEAST(failure_count, 10)),
                         INTERVAL '1 hour'
                     ),
                     failure_count = failure_count + 1
                 WHERE outbox_id IN (
                     SELECT outbox_id FROM usdt_proofs WHERE next_check_at <= NOW()
                     ORDER BY next_check_at LIMIT $1 FOR UPDATE SKIP LOCKED
                 )
                 RETURNING outbox_id, proof_envelope, transfer_lookup_hash, next_check_at
             )
             SELECT due.outbox_id, due.proof_envelope, due.transfer_lookup_hash,
                    due.next_check_at,
                    COALESCE(preparation.id, invoice.id) AS order_id,
                    invoice.id IS NOT NULL AS is_invoice,
                    COALESCE(preparation.payment_deadline, invoice.payment_deadline)
                        AS payment_deadline,
                    creators.creator_lookup_hash,
                    COALESCE(settlement.payment_record_envelope, invoice.payment_record_envelope)
                        AS payment_record_envelope
             FROM due
             JOIN outbox ON outbox.id = due.outbox_id
             LEFT JOIN marketplace_payment_preparations preparation
                    ON preparation.id = outbox.marketplace_preparation_id
             LEFT JOIN marketplace_settlements settlement
                    ON settlement.preparation_id = preparation.id
             LEFT JOIN invoices invoice ON invoice.id = outbox.invoice_id
             JOIN creators ON creators.id = outbox.creator_id",
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        for proof in due {
            // Trouble with one proof doesn't hold up the others.
            if self.check_usdt_proof(verifier, proof).await.is_err() {
                tracing::warn!(
                    event = "usdt_proof_not_checked",
                    "The transfer that a buyer's proof names can't be looked up"
                );
            }
        }
        Ok(())
    }

    async fn check_usdt_proof(
        &self,
        verifier: &ArbitrumVerifier,
        due: DueProof,
    ) -> Result<(), PersistenceError> {
        let creator_hash = stored_hash(&due.creator_lookup_hash)?;
        let proof = StoredProof::open(
            &self.crypto,
            creator_hash,
            due.outbox_id,
            due.proof_envelope,
            &due.transfer_lookup_hash,
        )?;
        let (order, record) = (due.order_id, due.payment_record_envelope);
        let order = InvoicePaymentRecordV1::of_order(
            &self.crypto,
            creator_hash,
            order,
            due.is_invoice,
            record,
        )?;
        let recipient = order
            .usdt_address()?
            .ok_or(PersistenceError::CorruptOrMissing)?;
        let terms = OrderTerms {
            amount: order.usdt_required_amount()?,
            requested_at: proof.requested_at,
            deadline: due.payment_deadline,
        };
        let over = due.payment_deadline + LAST_CHECK < OffsetDateTime::now_utc();
        // The chain can still take a transfer back until its block is final.
        let (raw_transfer, last) = match verifier.verify_signed(&recipient, &proof.signed).await {
            Ok(Some(transfer)) => {
                let last = over || transfer.finalized;
                (Some(transfer), last)
            }
            Ok(None) => (None, over),
            Err(VerificationError::InvalidProof) => (None, true),
            Err(VerificationError::Unavailable) => return Ok(()),
        };
        let found = raw_transfer.is_some();
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        // A cancellation or a drain holds this lock too, so one of the two sees the other.
        for order_row in [
            "SELECT 1 FROM marketplace_settlements WHERE preparation_id = $1 FOR UPDATE",
            "SELECT 1 FROM invoices WHERE id = $1 FOR UPDATE",
        ] {
            sqlx::query(order_row)
                .bind(due.order_id)
                .execute(&mut *tx)
                .await
                .map_err(unavailable)?;
        }
        // Two sellers can have the same address, and a buyer can sign one transfer for both. It pays
        // only one of them, also when both are checked at the same time.
        StoredProof::lock_transfer(&mut tx, &due.transfer_lookup_hash).await?;
        // Re-read the row under the order and transfer locks so a concurrent credit or proof
        // replacement is observed before updating the stored envelope.
        let current: Option<CurrentProofRow> = sqlx::query_as(
            "SELECT proof_envelope, transfer_lookup_hash, credited, next_check_at
             FROM usdt_proofs
             WHERE outbox_id = $1",
        )
        .bind(due.outbox_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let Some(current) = current else {
            return Ok(());
        };
        if current.transfer_lookup_hash != due.transfer_lookup_hash
            || current.next_check_at != Some(due.next_check_at)
        {
            return Ok(());
        }
        let credited = current.credited;
        let mut proof = StoredProof::open(
            &self.crypto,
            creator_hash,
            due.outbox_id,
            current.proof_envelope,
            &due.transfer_lookup_hash,
        )?;
        // A much older transfer paid something else, so the seller doesn't see it with an
        // uncredited order; once Paykit has credited it, keep verified transfer facts even if older.
        let transfer = if credited {
            raw_transfer
        } else {
            raw_transfer.filter(|transfer| transfer.fit(&terms) != Fit::Older)
        };
        // A finalized transfer cannot reorg, so once a credited proof has finalized transfer facts
        // it never downgrades or clears them on a lagging finality tip or later chain miss;
        // pre-finality transfers remain reorg-sensitive until finalized (while a provider outage
        // returns `Unavailable` above and keeps the last known facts unchanged).
        let already_finalized = credited
            && proof
                .transfer
                .as_ref()
                .is_some_and(|transfer| transfer.finalized);
        if !already_finalized {
            proof.transfer = transfer
                .as_ref()
                .map(|transfer| TransferFacts::new(recipient, transfer));
        }
        let last = last || already_finalized;
        // The order keeps this while a reorg has removed the transfer, as long as it can come back.
        // An invoice of Locks names no account, so an order can still do it.
        proof.found_first = match proof.transfer {
            _ if due.is_invoice => false,
            Some(_) => {
                proof.found_first
                    || !self
                        .found_before(&mut tx, due.outbox_id, &due.transfer_lookup_hash)
                        .await?
            }
            None => proof.found_first && !last,
        };
        let pays = !credited
            && transfer.is_some_and(|transfer| transfer.fit(&terms) == Fit::Pays)
            && !self.seen_on_v01(&mut tx, &proof.signed).await?;
        let envelope = proof.seal(&self.crypto, creator_hash, due.outbox_id)?;
        sqlx::query(
            "UPDATE usdt_proofs proof
             SET proof_envelope = $2,
                 pays = CASE WHEN proof.credited THEN proof.pays ELSE $3 AND EXISTS (
                     SELECT 1 FROM outbox
                     JOIN payment_request_lifecycles lifecycle
                       ON lifecycle.sdk_payment_request_id = ENCODE(outbox.request_hash, 'hex')
                     LEFT JOIN marketplace_payment_preparations preparation
                            ON preparation.id = outbox.marketplace_preparation_id
                     WHERE outbox.id = proof.outbox_id AND outbox.canceled_at IS NULL
                       AND lifecycle.request_state NOT IN ('rejected', 'canceled')
                       AND preparation.business_outcome IS DISTINCT FROM 'refunded'
                 ) AND NOT EXISTS (
                     SELECT 1 FROM usdt_proofs other
                     JOIN outbox theirs ON theirs.id = other.outbox_id
                     JOIN outbox ours ON ours.id = proof.outbox_id
                     WHERE other.transfer_lookup_hash = proof.transfer_lookup_hash
                       AND theirs.creator_id <> ours.creator_id
                       -- After a refusal nobody may ever know whether Paykit made the credit.
                       AND (other.pays OR other.crediting OR other.credited
                            OR other.credited_elsewhere OR other.refusals > 0)
                 ) AND NOT EXISTS (
                     SELECT 1 FROM usdt_transfers_taken taken
                     LEFT JOIN outbox owner_outbox ON owner_outbox.id = taken.outbox_id
                     LEFT JOIN marketplace_payment_preparations owner_prep
                            ON owner_prep.id = owner_outbox.marketplace_preparation_id
                     WHERE taken.transfer_lookup_hash = proof.transfer_lookup_hash
                       AND (
                           taken.outbox_id IS DISTINCT FROM proof.outbox_id
                           OR owner_prep.business_outcome IS DISTINCT FROM 'paid_manually'
                       )
                 ) END,
                 next_check_at = CASE WHEN $4 THEN NULL
                                      WHEN $5 THEN NOW() + INTERVAL '1 minute'
                                      ELSE next_check_at END,
                 failure_count = CASE WHEN $5 THEN 0 ELSE failure_count END
             WHERE outbox_id = $1 AND next_check_at = $6",
        )
        .bind(due.outbox_id)
        .bind(envelope.as_bytes())
        .bind(pays)
        .bind(last)
        .bind(found)
        .bind(due.next_check_at)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)
    }

    /// Consumes a verified uncredited USDT transfer on an active Marketplace order resolved as
    /// `paid_manually` or `refunded` so the same transfer cannot be replayed against another order,
    /// a Locks invoice, or another seller sharing the address.
    ///
    /// Follows canonical lock order: preparation (held by caller) -> `marketplace_settlements` ->
    /// `outbox` -> `StoredProof::lock_transfer` -> `usdt_transfers_taken` / `usdt_resolved_claims`.
    pub(super) async fn consume_resolved_usdt_proof(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        creator_hash: LookupHash,
        preparation_id: Uuid,
        outcome: MarketplaceResolutionOutcome,
    ) -> Result<(), PersistenceError> {
        let settlement_present: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM marketplace_settlements WHERE preparation_id = $1 FOR UPDATE",
        )
        .bind(preparation_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(unavailable)?;
        if settlement_present.is_none() {
            return Err(PersistenceError::CorruptOrMissing);
        }
        let locked_proof: Option<(Uuid, Uuid, Vec<u8>)> = sqlx::query_as(
            "SELECT proof.outbox_id, outbox.creator_id, proof.transfer_lookup_hash
             FROM outbox
             JOIN usdt_proofs proof ON proof.outbox_id = outbox.id
             WHERE outbox.marketplace_preparation_id = $1
               AND outbox.intent_kind = 'payment_request_proposal'
             FOR UPDATE OF outbox",
        )
        .bind(preparation_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(unavailable)?;
        let Some((outbox_id, creator_id, transfer_lookup_hash)) = locked_proof else {
            return Ok(());
        };
        StoredProof::lock_transfer(tx, &transfer_lookup_hash).await?;
        let waits = proof_waits("proof", "outbox");
        let proof_row: Option<ResolvedProofRow> = sqlx::query_as(&format!(
            "SELECT proof.proof_envelope, proof.credited, proof.credited_elsewhere,
                    {waits} AS waits,
                    (proof.pays OR proof.crediting) AND NOT proof.credited
                        AND outbox.owed IS NOT DISTINCT FROM 'receipt' AS payable
             FROM usdt_proofs proof
             JOIN outbox ON outbox.id = proof.outbox_id
             WHERE proof.outbox_id = $1"
        ))
        .bind(outbox_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(unavailable)?;
        let Some(proof_row) = proof_row else {
            return Ok(());
        };
        if proof_row.credited || proof_row.credited_elsewhere {
            return Ok(());
        }
        if outcome == MarketplaceResolutionOutcome::Refunded {
            sqlx::query("UPDATE usdt_proofs SET pays = FALSE WHERE outbox_id = $1")
                .bind(outbox_id)
                .execute(&mut **tx)
                .await
                .map_err(unavailable)?;
        }
        let proof = StoredProof::open(
            &self.crypto,
            creator_hash,
            outbox_id,
            proof_row.proof_envelope,
            &transfer_lookup_hash,
        )?;
        let defer_only = !proof.found_first && !proof_row.waits;
        if proof.transfer.is_none() || defer_only && !proof_row.payable {
            return Ok(());
        }
        if self.seen_on_v01(tx, &proof.signed).await? {
            return Ok(());
        }
        let claim =
            StoredProof::claim_state_for_other(tx, &transfer_lookup_hash, outbox_id, creator_id)
                .await?;
        if defer_only && !claim.same_seller_crediting {
            return Ok(());
        }
        if claim.already_claimed() {
            if !claim.blocked_elsewhere && !claim.already_taken && claim.same_seller_crediting {
                sqlx::query(
                    "INSERT INTO usdt_resolved_claims
                         (transfer_lookup_hash, outbox_id, creator_id, resolved_at)
                     SELECT $1, $2, $3, preparation.resolved_at
                     FROM marketplace_payment_preparations preparation
                     WHERE preparation.id = $4
                     ON CONFLICT (transfer_lookup_hash, outbox_id) DO NOTHING",
                )
                .bind(&transfer_lookup_hash)
                .bind(outbox_id)
                .bind(creator_id)
                .bind(preparation_id)
                .execute(&mut **tx)
                .await
                .map_err(unavailable)?;
            }
            tracing::warn!(
                event = "resolved_usdt_transfer_already_claimed",
                "A resolved order's USDT transfer is already claimed by another order"
            );
            return Ok(());
        }
        if StoredProof::take_transfer_if_unused(
            tx,
            &transfer_lookup_hash,
            creator_id,
            outbox_id,
            outcome == MarketplaceResolutionOutcome::PaidManually,
        )
        .await?
            == TakeTransferOutcome::AlreadyOther
        {
            tracing::warn!(
                event = "resolved_usdt_transfer_already_taken",
                "A resolved order's USDT transfer was already recorded as taken"
            );
        }
        Ok(())
    }

    /// Whether an order or an invoice on Paykit v0.1 has this transfer.
    async fn seen_on_v01(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        transfer: &SignedTransfer,
    ) -> Result<bool, PersistenceError> {
        let named = transfer.identity.as_bytes();
        let named = self.crypto.usdt_transfer_lookup_hash(named);
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM usdt_observations WHERE transfer_lookup_hash = $1)",
        )
        .bind(named.as_bytes().as_slice())
        .fetch_one(&mut **tx)
        .await
        .map_err(unavailable)
    }

    /// Whether the `transfer` of this order was found for another one first.
    async fn found_before(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        outbox_id: Uuid,
        transfer: &[u8],
    ) -> Result<bool, PersistenceError> {
        let others: Vec<(Uuid, Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT other.outbox_id, other.proof_envelope, creators.creator_lookup_hash
             FROM usdt_proofs other
             JOIN outbox ON outbox.id = other.outbox_id
             JOIN creators ON creators.id = outbox.creator_id
             WHERE other.transfer_lookup_hash = $1 AND other.outbox_id <> $2",
        )
        .bind(transfer)
        .bind(outbox_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(unavailable)?;
        // One that can't be read has no status either, so it names no account.
        Ok(others.into_iter().any(|(id, envelope, creator)| {
            stored_hash(&creator)
                .and_then(|creator| {
                    StoredProof::open(&self.crypto, creator, id, envelope, transfer)
                })
                .is_ok_and(|other| other.found_first)
        }))
    }

    /// As [`Self::status_usdt`], for an order whose buyer sent a proof on Paykit v0.2. `None` for
    /// any other order.
    ///
    /// Paykit's credit makes the order paid. The Shop settles an order by a transfer that has a
    /// confirmation: one that still waits for its credit shows none, and one that Paykit can't
    /// credit to this order never matches. If it is large enough, the status says why, and the
    /// seller decides. A transfer that belongs to something else isn't shown at all, so the order is
    /// like one without a payment.
    pub(super) async fn status_usdt_proof(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        creator_hash: LookupHash,
        preparation_id: Uuid,
        payment: &InvoicePaymentRecordV1,
        payment_deadline: OffsetDateTime,
    ) -> Result<Option<Option<(MarketplaceUsdtStatus, Option<OffsetDateTime>)>>, PersistenceError>
    {
        let (waits, other_waits) = (
            proof_waits("proof", "outbox"),
            proof_waits("other", "theirs"),
        );
        let taken_resolved = taken_by_other_resolved_order(
            "proof.transfer_lookup_hash",
            "outbox.creator_id",
            "proof.outbox_id",
        );
        let row: Option<ProofStatusRow> = sqlx::query_as(&format!(
            "SELECT proof.outbox_id, proof.proof_envelope, proof.transfer_lookup_hash,
                    proof.credited, proof.pays OR proof.crediting AS pays, {waits} AS waits,
                    proof.credited_elsewhere OR others.have_it
                        OR taken.transfer_lookup_hash IS NOT NULL
                           AND taken.outbox_id IS DISTINCT FROM proof.outbox_id AS elsewhere,
                    (taken.outbox_id = proof.outbox_id) IS TRUE AS taken,
                    (outbox.receipted_at IS NOT NULL
                        AND {taken_resolved}
                        AND NOT EXISTS (
                            SELECT 1 FROM bitcoin_observations observation
                            JOIN marketplace_timely_amount_matched_outpoints timely
                              ON timely.preparation_id = observation.marketplace_preparation_id
                             AND timely.outpoint_lookup_hash = observation.outpoint_lookup_hash
                            WHERE observation.marketplace_preparation_id = outbox.marketplace_preparation_id
                              AND observation.active AND observation.present
                        )) IS TRUE AS receipted_taken,
                    others.credited_elsewhere AS elsewhere_for_another,
                    EXISTS (
                        SELECT 1 FROM usdt_proofs same
                        WHERE same.transfer_lookup_hash = proof.transfer_lookup_hash
                          AND (same.pays OR same.crediting OR same.refusals > 0
                               OR same.outbox_id <> proof.outbox_id
                                  AND same.next_check_at IS NOT NULL)
                    ) AS claimed,
                    outbox.canceled_at IS NOT NULL OR EXISTS (
                        SELECT 1 FROM payment_request_lifecycles lifecycle
                        WHERE lifecycle.sdk_payment_request_id = ENCODE(outbox.request_hash, 'hex')
                          AND lifecycle.request_state IN ('rejected', 'canceled')
                    ) AS ended
             FROM usdt_proofs proof JOIN outbox ON outbox.id = proof.outbox_id
             LEFT JOIN usdt_transfers_taken taken
                    ON taken.transfer_lookup_hash = proof.transfer_lookup_hash
             CROSS JOIN LATERAL (
                 SELECT BOOL_OR(
                            other.credited OR theirs.creator_id <> outbox.creator_id
                                AND (other.credited_elsewhere OR {other_waits})
                        ) IS TRUE AS have_it,
                        BOOL_OR(other.credited_elsewhere) IS TRUE AS credited_elsewhere
                 FROM usdt_proofs other JOIN outbox theirs ON theirs.id = other.outbox_id
                 WHERE other.transfer_lookup_hash = proof.transfer_lookup_hash
                   AND other.outbox_id <> proof.outbox_id
             ) others
             WHERE outbox.marketplace_preparation_id = $1"
        ))
        .bind(preparation_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(unavailable)?;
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
        let waits = row.waits;
        let pays = row.credited || waits;
        let is_enough = transfer.amount >= payment.usdt_required_amount()?;
        // The buyer can name one transfer for several orders.
        let shown = if row.taken {
            true
        } else if row.elsewhere_for_another {
            // Paykit doesn't say what it has credited the transfer to. It can be this order, if the
            // transfer could have paid it.
            is_enough && (row.pays || row.ended)
        } else {
            // One that pays none of them belongs to the order that it was found for first, so the
            // seller decides about it once.
            proof.found_first
        };
        if !row.credited
            && (!row.receipted_taken && (!waits && !shown || row.elsewhere)
                || self.seen_on_v01(tx, &proof.signed).await?)
        {
            return Ok(Some(None));
        }
        let status = MarketplaceUsdtStatus::new(
            transaction_hash(&proof.signed.identity)?,
            transfer.amount,
            transfer.timestamp,
            if waits { 0 } else { transfer.confirmations },
            pays,
            pays,
            transfer.finalized && !waits,
        );
        let not_credited = if pays || !is_enough {
            None
        } else if transfer.timestamp > payment_deadline {
            Some(NotCredited::Late)
        } else if row.ended {
            Some(NotCredited::RequestEnded)
        } else {
            // Also if it may have paid another seller with the same address.
            Some(NotCredited::SellerDisconnected)
        };
        // The Shop offers it for a refund, so it is left out in any doubt.
        let refundable = row.credited || !row.claimed && !row.receipted_taken;
        let sender = refundable.then(|| format!("{:#x}", Address::from(proof.signed.sender)));
        let paid_at = row.credited.then_some(transfer.timestamp);
        Ok(Some(Some((
            status
                .with_not_credited(not_credited)
                .with_payment_address(sender),
            paid_at,
        ))))
    }
}

fn unavailable(_: sqlx::Error) -> PersistenceError {
    PersistenceError::Unavailable
}
