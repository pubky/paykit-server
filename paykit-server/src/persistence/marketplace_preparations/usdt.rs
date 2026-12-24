//! What the USDT transfers of the Shop's order mean for it.

use super::*;
use crate::{
    application::marketplace_status::MarketplaceUsdtStatus,
    domain::receiving::USDT_CHAIN_ID,
    persistence::usdt_attempts::{ProposalTimes, ReceiptOwner},
};

/// Facts of one verified ERC-20 receipt. The identity is `chain:transaction:log_index`.
#[derive(Serialize, Deserialize)]
struct MarketplaceUsdtFacts {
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
struct ScannedReceipt {
    preparation_id: Uuid,
    creator_lookup_hash: Vec<u8>,
    id: Uuid,
    observation_envelope: Vec<u8>,
    transfer_lookup_hash: Vec<u8>,
    confirmations: i32,
    finalized: bool,
}

impl MarketplacePreparationStore {
    fn usdt_facts(
        &self,
        creator_hash: LookupHash,
        preparation_id: Uuid,
        row: &UsdtObservationRow,
    ) -> Result<MarketplaceUsdtFacts, PersistenceError> {
        let plaintext = self
            .crypto
            .decrypt(
                &EnvelopeContext::usdt_observation_for_marketplace(
                    creator_hash,
                    row.id,
                    preparation_id,
                ),
                &EncryptedEnvelope::from_bytes(row.observation_envelope.clone()),
            )
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
        // The sender follows, except in the oldest rows.
        let (facts, _): (MarketplaceUsdtFacts, _) = postcard::take_from_bytes(&plaintext)
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
        if row.transfer_lookup_hash
            != self
                .crypto
                .usdt_transfer_lookup_hash(facts.identity.as_bytes())
                .as_bytes()
            || row.confirmations < 0
        {
            return Err(PersistenceError::CorruptOrMissing);
        }
        Ok(facts)
    }

    /// Authenticates every Marketplace USDT receipt against its keyed identity hash.
    pub(super) async fn scan_usdt_observation_integrity(&self) -> Result<(), PersistenceError> {
        let rows: Vec<ScannedReceipt> = sqlx::query_as(
            "SELECT observation.marketplace_preparation_id AS preparation_id,
                    creators.creator_lookup_hash,
                    observation.id, observation.observation_envelope,
                    observation.transfer_lookup_hash, observation.confirmations,
                    observation.finalized
             FROM usdt_observations observation
             JOIN marketplace_settlements settlement
               ON settlement.preparation_id = observation.marketplace_preparation_id
             JOIN creators ON creators.id = settlement.creator_id
             ORDER BY observation.id",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        for row in rows {
            let creator_hash = stored_hash(&row.creator_lookup_hash)?;
            self.usdt_facts(
                creator_hash,
                row.preparation_id,
                &UsdtObservationRow {
                    id: row.id,
                    observation_envelope: row.observation_envelope,
                    transfer_lookup_hash: row.transfer_lookup_hash,
                    confirmations: row.confirmations,
                    finalized: row.finalized,
                },
            )?;
        }
        Ok(())
    }

    /// The one present receipt to display, never a sum of partial transfers (a final
    /// qualifying receipt is not hidden by a newer unfinalized one), and separately the
    /// block time of the earliest present receipt that qualifies. Which rail was paid
    /// first must not depend on which receipt ranks highest for display.
    pub(super) async fn status_usdt(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        creator_hash: LookupHash,
        preparation_id: Uuid,
        payment: &InvoicePaymentRecordV1,
        activated_at: OffsetDateTime,
        payment_deadline: OffsetDateTime,
    ) -> Result<Option<(MarketplaceUsdtStatus, Option<OffsetDateTime>)>, PersistenceError> {
        if let Some(status) = self
            .status_usdt_proof(tx, creator_hash, preparation_id, payment, payment_deadline)
            .await?
        {
            return Ok(status);
        }
        let rows: Vec<UsdtObservationRow> = sqlx::query_as(
            "SELECT id, observation_envelope, transfer_lookup_hash, confirmations, finalized
             FROM usdt_observations
             WHERE marketplace_preparation_id = $1 AND present
             ORDER BY id",
        )
        .bind(preparation_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        if !payment.has_usdt() {
            return if rows.is_empty() {
                Ok(None)
            } else {
                Err(PersistenceError::CorruptOrMissing)
            };
        }
        let required = payment.usdt_required_amount()?;
        // Each receipt's window opens at activation, or later at the earliest
        // proposal record time among the attempts it was verified for less the
        // chain's timestamp tolerance, and stays shut until one is recorded, as for
        // Locks invoices. A receipt with no attested attempt never pays.
        let mut proposal_times = ProposalTimes::new(ReceiptOwner::Preparation(preparation_id));
        let mut selected: Option<((bool, bool, bool, u32), MarketplaceUsdtStatus)> = None;
        let mut first_qualifying_at: Option<OffsetDateTime> = None;
        for row in rows {
            let facts = self.usdt_facts(creator_hash, preparation_id, &row)?;
            let proposal_recorded_at = proposal_times
                .bound(tx, &self.crypto, creator_hash, row.id)
                .await?
                .proposal_recorded_at;
            let window_start =
                crate::usdt::payment_window_start(activated_at, proposal_recorded_at);
            let confirmations =
                u32::try_from(row.confirmations).map_err(|_| PersistenceError::CorruptOrMissing)?;
            let amount_matched = facts.amount >= required;
            let paid_on_time = amount_matched
                && window_start.is_some_and(|start| facts.timestamp >= start)
                && facts.timestamp <= payment_deadline;
            if paid_on_time {
                first_qualifying_at = Some(
                    first_qualifying_at.map_or(facts.timestamp, |first| first.min(facts.timestamp)),
                );
            }
            let tx_hash = transaction_hash(&facts.identity)?;
            let rank = (paid_on_time, row.finalized, amount_matched, confirmations);
            let candidate = MarketplaceUsdtStatus::new(
                tx_hash,
                facts.amount,
                facts.timestamp,
                confirmations,
                amount_matched,
                paid_on_time,
                row.finalized,
            );
            if selected.as_ref().is_none_or(|(current, _)| rank > *current) {
                selected = Some((rank, candidate));
            }
        }
        Ok(selected.map(|(_, status)| (status, first_qualifying_at)))
    }
}

/// `chain:0xtransaction:log_index` to the canonical lowercase transaction hash.
pub(super) fn transaction_hash(identity: &str) -> Result<String, PersistenceError> {
    let mut parts = identity.split(':');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(chain), Some(hash), Some(_), None)
            if chain == USDT_CHAIN_ID
                && hash.len() == 66
                && hash.starts_with("0x")
                && hash[2..]
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) =>
        {
            Ok(hash.to_owned())
        }
        _ => Err(PersistenceError::CorruptOrMissing),
    }
}
