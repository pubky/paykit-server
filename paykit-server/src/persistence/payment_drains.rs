//! Atomic lock-wide Payment Request drain persistence.

use std::sync::Arc;

use sqlx::{PgPool, Postgres, Transaction};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    domain::locks::PubkyLockResource,
    persistence::{
        PersistenceError, bitcoin_orders::PAID_ORDERS, invoices::REQUEST_STATE,
        seller_requests::WITHDRAWAL,
    },
};

#[derive(Clone, Debug)]
pub struct PaymentDrainStore {
    pool: PgPool,
    crypto: Arc<Crypto>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct PaymentDrainSnapshot {
    drain_id: Uuid,
    created_at: OffsetDateTime,
    accepted_count: u64,
    terminal_count: u64,
    cancellation_enqueued_count: u64,
    completed: bool,
    replayed: bool,
}

impl std::fmt::Debug for PaymentDrainSnapshot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PaymentDrainSnapshot")
            .field("accepted_count", &self.accepted_count)
            .field("terminal_count", &self.terminal_count)
            .field(
                "cancellation_enqueued_count",
                &self.cancellation_enqueued_count,
            )
            .field("completed", &self.completed)
            .field("replayed", &self.replayed)
            .finish_non_exhaustive()
    }
}

impl PaymentDrainSnapshot {
    pub fn drain_id(&self) -> Uuid {
        self.drain_id
    }

    pub fn created_at(&self) -> OffsetDateTime {
        self.created_at
    }

    pub fn accepted_count(&self) -> u64 {
        self.accepted_count
    }

    pub fn terminal_count(&self) -> u64 {
        self.terminal_count
    }

    pub fn cancellation_enqueued_count(&self) -> u64 {
        self.cancellation_enqueued_count
    }

    pub fn completed(&self) -> bool {
        self.completed
    }

    pub fn replayed(&self) -> bool {
        self.replayed
    }
}

#[derive(sqlx::FromRow)]
struct CreatorRow {
    id: Uuid,
    creator_lookup_hash: Vec<u8>,
}

#[derive(sqlx::FromRow)]
struct ExistingDrainRow {
    id: Uuid,
    lock_resource_envelope: Vec<u8>,
    accepted_count: i64,
    terminal_count: i64,
    cancellation_enqueued_count: i64,
    cancellation_set_hash: Vec<u8>,
    item_set_hash: Vec<u8>,
    status: String,
    created_at: OffsetDateTime,
}

impl PaymentDrainStore {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>) -> Self {
        Self {
            pool: pool.clone(),
            crypto,
        }
    }

    /// Drains read invoice payment markers directly, so every drain read
    /// first reconciles the Creator's flagged pre-upgrade USDT credit whose
    /// proposal time is known, whatever the server's USDT configuration. A
    /// marker still flagged, because its proposal time is not yet known, never
    /// counts as payment, so a drain waits for it rather than completing.
    async fn reconcile_usdt_credits(
        &self,
        lock_resource: &PubkyLockResource,
    ) -> Result<(), PersistenceError> {
        super::InvoiceStore::new(&self.pool, self.crypto.clone())
            .reconcile_usdt_credits(lock_resource.creator())
            .await
    }

    /// Returns an authenticated immutable replay without performing SDK or
    /// classification work. `None` means this lock has not been drained.
    pub async fn exact_replay(
        &self,
        lock_resource: &PubkyLockResource,
    ) -> Result<Option<PaymentDrainSnapshot>, PersistenceError> {
        self.reconcile_usdt_credits(lock_resource).await?;
        let canonical_lock = lock_resource.to_string();
        let creator_hash = self
            .crypto
            .lookup_hash(lock_resource.creator().to_string().as_bytes());
        let lock_hash = self.crypto.lookup_hash(canonical_lock.as_bytes());
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        let existing = sqlx::query_as::<_, ExistingDrainRow>(
            "SELECT drains.id, drains.lock_resource_envelope, drains.accepted_count,
                    drains.terminal_count, drains.cancellation_enqueued_count,
                    drains.cancellation_set_hash, drains.item_set_hash,
                    drains.status, drains.created_at
             FROM payment_drains AS drains
             JOIN creators ON creators.id = drains.creator_id
             JOIN lock_payment_generations AS generation
               ON generation.creator_id = drains.creator_id
              AND generation.lock_resource_lookup_hash = drains.lock_resource_lookup_hash
              AND generation.current_generation = drains.lock_resource_generation
              AND generation.active_drain_id = drains.id
             WHERE creators.creator_lookup_hash = $1
               AND drains.lock_resource_lookup_hash = $2
             FOR UPDATE OF drains",
        )
        .bind(creator_hash.as_bytes().as_slice())
        .bind(lock_hash.as_bytes().as_slice())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let Some(existing) = existing else {
            return Ok(None);
        };
        let plaintext = self
            .crypto
            .decrypt(
                &EnvelopeContext::payment_drain(creator_hash, existing.id),
                &EncryptedEnvelope::from_bytes(existing.lock_resource_envelope.clone()),
            )
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
        if plaintext != canonical_lock.as_bytes() {
            return Err(PersistenceError::Conflict);
        }
        self.validate_frozen_sets(&mut transaction, &existing)
            .await?;
        let progressed = sqlx::query_as::<_, ExistingDrainRow>(
            "WITH frozen AS (
                 SELECT
                     COUNT(*) FILTER (
                         WHERE item.classification = 'accepted'
                           AND invoice.payment_expired_at IS NULL
                           AND NOT (
                               invoice.first_amount_matched_observed_at IS NOT NULL
                               AND invoice.first_amount_matched_observed_at <= invoice.payment_deadline
                               AND NOT invoice.usdt_credit_reconcile
                               OR EXISTS (
                                   SELECT 1
                                   FROM invoice_provider_v2_first_threshold_evidence evidence
                                   WHERE evidence.invoice_id = invoice.id
                               )
                           )
                     ) AS accepted_count,
                     COUNT(*) FILTER (
                         WHERE item.classification IN ('rejected', 'canceled', 'proposal_expired')
                            OR (
                                item.classification = 'accepted'
                                AND (
                                    invoice.payment_expired_at IS NOT NULL
                                    OR (
                                        invoice.first_amount_matched_observed_at IS NOT NULL
                                        AND invoice.first_amount_matched_observed_at <= invoice.payment_deadline
                                        AND NOT invoice.usdt_credit_reconcile
                                    )
                                    OR EXISTS (
                                        SELECT 1
                                        FROM invoice_provider_v2_first_threshold_evidence evidence
                                        WHERE evidence.invoice_id = invoice.id
                                    )
                                )
                            )
                     ) AS terminal_count,
                     (SELECT COUNT(*)
                      FROM payment_drain_cancellations cancellation
                      WHERE cancellation.drain_id = $1) AS cancellation_count
                 FROM payment_drain_items AS item
                 JOIN invoices AS invoice ON invoice.id = item.invoice_id
                 WHERE item.drain_id = $1
             )
             UPDATE payment_drains AS drain
             SET accepted_count = frozen.accepted_count,
                 terminal_count = frozen.terminal_count,
                 status = CASE WHEN frozen.accepted_count = 0 THEN 'completed' ELSE 'active' END,
                 completed_at = CASE
                     WHEN frozen.accepted_count = 0
                         THEN COALESCE(drain.completed_at, transaction_timestamp())
                     ELSE NULL
                 END,
                 updated_at = transaction_timestamp()
             FROM frozen
             WHERE drain.id = $1
               AND frozen.cancellation_count = drain.cancellation_enqueued_count
               AND frozen.accepted_count <= drain.accepted_count
               AND frozen.terminal_count >= drain.terminal_count
               AND frozen.terminal_count - drain.terminal_count
                   = drain.accepted_count - frozen.accepted_count
             RETURNING drain.id, drain.lock_resource_envelope, drain.accepted_count,
                       drain.terminal_count, drain.cancellation_enqueued_count,
                       drain.cancellation_set_hash, drain.item_set_hash,
                       drain.status, drain.created_at",
        )
        .bind(existing.id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?
        .ok_or(PersistenceError::CorruptOrMissing)?;
        transaction
            .commit()
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        snapshot(progressed, true).map(Some)
    }

    /// Idempotently removes a completed operational drain while retaining its
    /// invoices, lifecycle projection, observations, and outbox history.
    pub async fn cleanup_completed(
        &self,
        lock_resource: &PubkyLockResource,
        cleanup_token: &[u8; 32],
    ) -> Result<(), PersistenceError> {
        self.reconcile_usdt_credits(lock_resource).await?;
        let canonical_lock = lock_resource.to_string();
        let creator_hash = self
            .crypto
            .lookup_hash(lock_resource.creator().to_string().as_bytes());
        let lock_hash = self.crypto.lookup_hash(canonical_lock.as_bytes());
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|_| PersistenceError::Unavailable)?;

        let creator_id: Option<Uuid> =
            sqlx::query_scalar("SELECT id FROM creators WHERE creator_lookup_hash = $1 FOR UPDATE")
                .bind(creator_hash.as_bytes().as_slice())
                .fetch_optional(&mut *transaction)
                .await
                .map_err(|_| PersistenceError::Unavailable)?;
        let Some(creator_id) = creator_id else {
            return Err(PersistenceError::Conflict);
        };

        let generation: Option<(i64, Option<Uuid>, Option<Vec<u8>>)> = sqlx::query_as(
            "SELECT current_generation, active_drain_id, last_cleanup_token
             FROM lock_payment_generations
             WHERE creator_id = $1 AND lock_resource_lookup_hash = $2
             FOR UPDATE",
        )
        .bind(creator_id)
        .bind(lock_hash.as_bytes().as_slice())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let Some((current_generation, active_drain_id, last_cleanup_token)) = generation else {
            let orphaned: bool = sqlx::query_scalar(
                "SELECT EXISTS(
                     SELECT 1 FROM payment_drains
                     WHERE creator_id = $1 AND lock_resource_lookup_hash = $2
                     UNION ALL
                     SELECT 1 FROM invoices
                     WHERE creator_id = $1 AND lock_resource_lookup_hash = $2
                 )",
            )
            .bind(creator_id)
            .bind(lock_hash.as_bytes().as_slice())
            .fetch_one(&mut *transaction)
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
            if orphaned {
                return Err(PersistenceError::CorruptOrMissing);
            }
            return Err(PersistenceError::Conflict);
        };
        let Some(drain_id) = active_drain_id else {
            let orphaned: bool = sqlx::query_scalar(
                "SELECT EXISTS(
                     SELECT 1 FROM payment_drains
                     WHERE creator_id = $1 AND lock_resource_lookup_hash = $2
                 )",
            )
            .bind(creator_id)
            .bind(lock_hash.as_bytes().as_slice())
            .fetch_one(&mut *transaction)
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
            if orphaned {
                return Err(PersistenceError::CorruptOrMissing);
            }
            let receipt = last_cleanup_token.ok_or(PersistenceError::CorruptOrMissing)?;
            if receipt.as_slice() != cleanup_token {
                return Err(PersistenceError::Conflict);
            }
            transaction
                .commit()
                .await
                .map_err(|_| PersistenceError::Unavailable)?;
            return Ok(());
        };

        let drain: ExistingDrainRow = sqlx::query_as(
            "SELECT id, lock_resource_envelope, accepted_count, terminal_count,
                    cancellation_enqueued_count, cancellation_set_hash, item_set_hash, status, created_at
             FROM payment_drains
             WHERE id = $1 AND creator_id = $2 AND lock_resource_lookup_hash = $3
               AND lock_resource_generation = $4
             FOR UPDATE",
        )
        .bind(drain_id)
        .bind(creator_id)
        .bind(lock_hash.as_bytes().as_slice())
        .bind(current_generation)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?
        .ok_or(PersistenceError::CorruptOrMissing)?;
        let expected_token = self.crypto.payment_drain_cleanup_token(drain.id);
        if expected_token.as_bytes() != cleanup_token {
            return Err(PersistenceError::Conflict);
        }
        let plaintext = self
            .crypto
            .decrypt(
                &EnvelopeContext::payment_drain(creator_hash, drain.id),
                &EncryptedEnvelope::from_bytes(drain.lock_resource_envelope.clone()),
            )
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
        if plaintext != canonical_lock.as_bytes() {
            return Err(PersistenceError::CorruptOrMissing);
        }
        self.validate_frozen_sets(&mut transaction, &drain).await?;
        let canonical: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT
                 COUNT(*) FILTER (
                     WHERE item.classification = 'accepted'
                       AND invoice.payment_expired_at IS NULL
                       AND NOT (
                           invoice.first_amount_matched_observed_at IS NOT NULL
                           AND invoice.first_amount_matched_observed_at <= invoice.payment_deadline
                           AND NOT invoice.usdt_credit_reconcile
                           OR EXISTS (
                               SELECT 1
                               FROM invoice_provider_v2_first_threshold_evidence evidence
                               WHERE evidence.invoice_id = invoice.id
                           )
                       )
                 ),
                 COUNT(*) FILTER (
                     WHERE item.classification IN ('rejected', 'canceled', 'proposal_expired')
                        OR (item.classification = 'accepted' AND (
                            invoice.payment_expired_at IS NOT NULL
                            OR (invoice.first_amount_matched_observed_at IS NOT NULL
                                AND invoice.first_amount_matched_observed_at <= invoice.payment_deadline
                                AND NOT invoice.usdt_credit_reconcile)
                            OR EXISTS (
                                SELECT 1
                                FROM invoice_provider_v2_first_threshold_evidence evidence
                                WHERE evidence.invoice_id = invoice.id
                            )
                        ))
                 ),
                 COUNT(*),
                 (SELECT COUNT(*) FROM payment_drain_cancellations WHERE drain_id = $1)
             FROM payment_drain_items item
             JOIN invoices invoice ON invoice.id = item.invoice_id
             WHERE item.drain_id = $1",
        )
        .bind(drain.id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        if canonical.0 != drain.accepted_count
            || canonical.1 != drain.terminal_count
            || canonical.3 != drain.cancellation_enqueued_count
            || drain.status
                != if canonical.0 == 0 {
                    "completed"
                } else {
                    "active"
                }
        {
            return Err(PersistenceError::CorruptOrMissing);
        }
        if canonical.0 != 0 {
            return Err(PersistenceError::Conflict);
        }
        let drain_id = drain.id;
        let validated = snapshot(drain, false)?;
        if !validated.completed() {
            return Err(PersistenceError::Conflict);
        }

        sqlx::query(
            "UPDATE lock_payment_generations
             SET last_cleanup_token = $1
             WHERE creator_id = $2 AND lock_resource_lookup_hash = $3",
        )
        .bind(cleanup_token.as_slice())
        .bind(creator_id)
        .bind(lock_hash.as_bytes().as_slice())
        .execute(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        sqlx::query("DELETE FROM payment_drains WHERE id = $1")
            .bind(drain_id)
            .execute(&mut *transaction)
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        transaction
            .commit()
            .await
            .map_err(|_| PersistenceError::Unavailable)
    }

    /// Creates or exactly replays the drain of a lock. It waits for the invoices whose requests are
    /// accepted, or whose payment has been seen, and withdraws the requests that are still open. One
    /// that is on its way, or that may have gone out through Paykit v0.1, can't be withdrawn, so the
    /// drain waits for its payment or its deadline too. So it does for every request that went out
    /// unless `feed_read` says that the creator's app has just read its feed to the end: an app that
    /// can't do that can't withdraw a request either.
    pub async fn create(
        &self,
        lock_resource: &PubkyLockResource,
        feed_read: bool,
    ) -> Result<PaymentDrainSnapshot, PersistenceError> {
        self.reconcile_usdt_credits(lock_resource).await?;
        let canonical_lock = lock_resource.to_string();
        let creator_hash = self
            .crypto
            .lookup_hash(lock_resource.creator().to_string().as_bytes());
        let lock_hash = self.crypto.lookup_hash(canonical_lock.as_bytes());
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|_| PersistenceError::Unavailable)?;

        let creator = sqlx::query_as::<_, CreatorRow>(
            "SELECT id, creator_lookup_hash FROM creators
             WHERE creator_lookup_hash = $1 FOR NO KEY UPDATE",
        )
        .bind(creator_hash.as_bytes().as_slice())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?
        .ok_or(PersistenceError::CorruptOrMissing)?;
        if lookup_hash(&creator.creator_lookup_hash)? != creator_hash {
            return Err(PersistenceError::CorruptOrMissing);
        }

        if let Some(existing) = sqlx::query_as::<_, ExistingDrainRow>(
            "SELECT id, lock_resource_envelope, accepted_count, terminal_count,
                    cancellation_enqueued_count, cancellation_set_hash, item_set_hash, status, created_at
             FROM payment_drains
             WHERE creator_id = $1 AND lock_resource_lookup_hash = $2
             FOR UPDATE",
        )
        .bind(creator.id)
        .bind(lock_hash.as_bytes().as_slice())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?
        {
            let plaintext = self
                .crypto
                .decrypt(
                    &EnvelopeContext::payment_drain(creator_hash, existing.id),
                    &EncryptedEnvelope::from_bytes(existing.lock_resource_envelope.clone()),
                )
                .map_err(|_| PersistenceError::CorruptOrMissing)?;
            if plaintext != canonical_lock.as_bytes() {
                return Err(PersistenceError::Conflict);
            }
            transaction
                .commit()
                .await
                .map_err(|_| PersistenceError::Unavailable)?;
            return self
                .exact_replay(lock_resource)
                .await?
                .ok_or(PersistenceError::CorruptOrMissing);
        }

        sqlx::query(
            "INSERT INTO lock_payment_generations
                 (creator_id, lock_resource_lookup_hash)
             VALUES ($1, $2)
             ON CONFLICT (creator_id, lock_resource_lookup_hash) DO NOTHING",
        )
        .bind(creator.id)
        .bind(lock_hash.as_bytes().as_slice())
        .execute(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let (lock_resource_generation, active_drain_id): (i64, Option<Uuid>) = sqlx::query_as(
            "SELECT current_generation, active_drain_id
                 FROM lock_payment_generations
                 WHERE creator_id = $1 AND lock_resource_lookup_hash = $2
                 FOR UPDATE",
        )
        .bind(creator.id)
        .bind(lock_hash.as_bytes().as_slice())
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        if lock_resource_generation < 0 || active_drain_id.is_some() {
            return Err(PersistenceError::CorruptOrMissing);
        }

        // Payments are recorded under the invoice's lock, and requests go out under the other one.
        for rows in [
            "SELECT id FROM invoices
             WHERE creator_id = $1 AND lock_resource_lookup_hash = $2
               AND lock_resource_generation = $3
             ORDER BY id FOR UPDATE",
            "SELECT outbox.id FROM outbox JOIN invoices ON invoices.id = outbox.invoice_id
             WHERE invoices.creator_id = $1 AND lock_resource_lookup_hash = $2
               AND lock_resource_generation = $3
             ORDER BY outbox.id FOR UPDATE OF outbox",
        ] {
            sqlx::query(rows)
                .bind(creator.id)
                .bind(lock_hash.as_bytes().as_slice())
                .bind(lock_resource_generation)
                .execute(&mut *transaction)
                .await
                .map_err(|_| PersistenceError::Unavailable)?;
        }
        let invoices: Vec<(Uuid, String, bool)> = sqlx::query_as(&format!(
            "WITH {PAID_ORDERS}
             SELECT invoices.id, {REQUEST_STATE},
                    EXISTS (SELECT 1 FROM timely_payments WHERE order_id = invoices.id)
                    OR EXISTS (
                        SELECT 1 FROM outbox
                        WHERE outbox.invoice_id = invoices.id
                          AND outbox.intent_kind = 'payment_request_proposal'
                          AND CASE WHEN outbox.request_hash IS NULL
                              THEN outbox.maybe_sent OR outbox.status IN
                                   ('sending', 'leased', 'handed_off', 'delivered')
                              ELSE NOT ($4 AND EXISTS (
                                  SELECT 1 FROM seller_apps
                                  WHERE seller_apps.creator_id = outbox.creator_id
                                    AND seller_apps.stage = 'ready'
                              )) END
                    )
             FROM invoices
             WHERE creator_id = $1 AND lock_resource_lookup_hash = $2
               AND lock_resource_generation = $3
             ORDER BY id"
        ))
        .bind(creator.id)
        .bind(lock_hash.as_bytes().as_slice())
        .bind(lock_resource_generation)
        .bind(feed_read)
        .fetch_all(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;

        let drain_id = Uuid::new_v4();
        let mut withdrawn = Vec::new();
        let mut classifications = Vec::new();
        for (invoice_id, request_state, not_withdrawn) in invoices {
            let classification = match request_state.as_str() {
                "accepted" => "accepted",
                "proposed" if not_withdrawn => "accepted",
                "proposed" => {
                    withdrawn.push(invoice_id);
                    "canceled"
                }
                "rejected" => "rejected",
                "canceled" => "canceled",
                "proposal_expired" => "proposal_expired",
                "invalid_conflict" => return Err(PersistenceError::Conflict),
                _ => return Err(PersistenceError::CorruptOrMissing),
            };
            classifications.push((invoice_id, classification));
        }
        let accepted = |(_, classification): &&(Uuid, &str)| *classification == "accepted";
        let accepted_count = row_count(classifications.iter().filter(accepted).count())?;
        let terminal_count = row_count(classifications.len())? - accepted_count;
        let cancellation_set_hash = cancellation_rows_hash(&self.crypto, &[]);
        let item_set_hash = item_rows_hash(
            &self.crypto,
            &classifications
                .iter()
                .map(|(invoice_id, classification)| {
                    (
                        *invoice_id,
                        creator.id,
                        lock_hash.as_bytes().to_vec(),
                        lock_resource_generation,
                        *classification,
                    )
                })
                .collect::<Vec<_>>(),
        );

        let lock_envelope = self
            .crypto
            .encrypt(
                &EnvelopeContext::payment_drain(creator_hash, drain_id),
                canonical_lock.as_bytes(),
            )
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
        let completed = accepted_count == 0;
        let created_at: OffsetDateTime = sqlx::query_scalar(
            "INSERT INTO payment_drains (
                 id, creator_id, lock_resource_lookup_hash, lock_resource_envelope,
                 lock_resource_generation, accepted_count, terminal_count,
                 cancellation_enqueued_count, cancellation_set_hash, item_set_hash,
                 status, completed_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, 0, $8, $9,
                       CASE WHEN $10 THEN 'completed' ELSE 'active' END,
                       CASE WHEN $10 THEN transaction_timestamp() ELSE NULL END)
             RETURNING created_at",
        )
        .bind(drain_id)
        .bind(creator.id)
        .bind(lock_hash.as_bytes().as_slice())
        .bind(lock_envelope.as_bytes())
        .bind(lock_resource_generation)
        .bind(accepted_count)
        .bind(terminal_count)
        .bind(cancellation_set_hash.as_bytes().as_slice())
        .bind(item_set_hash.as_bytes().as_slice())
        .bind(completed)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let fenced = sqlx::query(
            "UPDATE lock_payment_generations
             SET active_drain_id = $1,
                 provider_v2_drain_fenced = TRUE,
                 updated_at = transaction_timestamp()
             WHERE creator_id = $2 AND lock_resource_lookup_hash = $3
               AND current_generation = $4 AND active_drain_id IS NULL",
        )
        .bind(drain_id)
        .bind(creator.id)
        .bind(lock_hash.as_bytes().as_slice())
        .bind(lock_resource_generation)
        .execute(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        if fenced.rows_affected() != 1 {
            return Err(PersistenceError::Conflict);
        }

        sqlx::query(&format!(
            "UPDATE outbox SET {WITHDRAWAL}
             WHERE invoice_id = ANY($1) AND intent_kind = 'payment_request_proposal'"
        ))
        .bind(withdrawn)
        .execute(&mut *transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        for (invoice_id, classification) in classifications {
            sqlx::query(
                "INSERT INTO payment_drain_items (
                     drain_id, invoice_id, classification
                 ) VALUES ($1, $2, $3)",
            )
            .bind(drain_id)
            .bind(invoice_id)
            .bind(classification)
            .execute(&mut *transaction)
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        }
        transaction
            .commit()
            .await
            .map_err(|_| PersistenceError::Unavailable)?;
        Ok(PaymentDrainSnapshot {
            drain_id,
            created_at,
            accepted_count: count(accepted_count)?,
            terminal_count: count(terminal_count)?,
            cancellation_enqueued_count: 0,
            completed,
            replayed: false,
        })
    }

    async fn validate_frozen_sets(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        drain: &ExistingDrainRow,
    ) -> Result<(), PersistenceError> {
        let rows: Vec<(Uuid, String, Uuid, Vec<u8>)> = sqlx::query_as(
            "SELECT cancellation.invoice_id, cancellation.sdk_payment_request_id,
                    cancellation.cancellation_outbox_id, outbox.intent_envelope
             FROM payment_drain_cancellations AS cancellation
             JOIN outbox ON outbox.id = cancellation.cancellation_outbox_id
             WHERE cancellation.drain_id = $1
               AND outbox.cancellation_drain_required
             ORDER BY cancellation.invoice_id, cancellation.sdk_payment_request_id,
                      cancellation.cancellation_outbox_id",
        )
        .bind(drain.id)
        .fetch_all(&mut **transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        let expected_count = usize::try_from(drain.cancellation_enqueued_count)
            .map_err(|_| PersistenceError::CorruptOrMissing)?;
        if rows.len() != expected_count
            || cancellation_rows_hash(&self.crypto, &rows).as_bytes()
                != drain.cancellation_set_hash.as_slice()
        {
            return Err(PersistenceError::CorruptOrMissing);
        }
        let item_rows: Vec<(Uuid, Uuid, Vec<u8>, i64, String)> = sqlx::query_as(
            "SELECT item.invoice_id, invoice.creator_id,
                    invoice.lock_resource_lookup_hash, invoice.lock_resource_generation,
                    item.classification
             FROM payment_drain_items AS item
             JOIN invoices AS invoice ON invoice.id = item.invoice_id
             WHERE item.drain_id = $1
             ORDER BY item.invoice_id, item.classification",
        )
        .bind(drain.id)
        .fetch_all(&mut **transaction)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        if item_rows_hash(&self.crypto, &item_rows).as_bytes() != drain.item_set_hash.as_slice() {
            return Err(PersistenceError::CorruptOrMissing);
        }
        Ok(())
    }
}

fn cancellation_rows_hash(crypto: &Crypto, rows: &[(Uuid, String, Uuid, Vec<u8>)]) -> LookupHash {
    let mut bytes = b"payment-drain-cancellation-set-v1\0".to_vec();
    for (invoice_id, payment_request_id, outbox_id, intent_envelope) in rows {
        bytes.extend_from_slice(invoice_id.as_bytes());
        bytes.extend_from_slice(&(payment_request_id.len() as u64).to_be_bytes());
        bytes.extend_from_slice(payment_request_id.as_bytes());
        bytes.extend_from_slice(outbox_id.as_bytes());
        bytes.extend_from_slice(&(intent_envelope.len() as u64).to_be_bytes());
        bytes.extend_from_slice(intent_envelope);
    }
    crypto.lookup_hash(&bytes)
}

fn item_rows_hash<S: AsRef<str>>(
    crypto: &Crypto,
    rows: &[(Uuid, Uuid, Vec<u8>, i64, S)],
) -> LookupHash {
    let mut bytes = b"payment-drain-item-set-v1\0".to_vec();
    for (invoice_id, creator_id, lock_hash, generation, classification) in rows {
        let classification = classification.as_ref();
        bytes.extend_from_slice(invoice_id.as_bytes());
        bytes.extend_from_slice(creator_id.as_bytes());
        bytes.extend_from_slice(&(lock_hash.len() as u64).to_be_bytes());
        bytes.extend_from_slice(lock_hash);
        bytes.extend_from_slice(&generation.to_be_bytes());
        bytes.extend_from_slice(&(classification.len() as u64).to_be_bytes());
        bytes.extend_from_slice(classification.as_bytes());
    }
    crypto.lookup_hash(&bytes)
}

fn snapshot(
    row: ExistingDrainRow,
    replayed: bool,
) -> Result<PaymentDrainSnapshot, PersistenceError> {
    let completed = match row.status.as_str() {
        "active" => false,
        "completed" => true,
        _ => return Err(PersistenceError::CorruptOrMissing),
    };
    let accepted_count = count(row.accepted_count)?;
    if completed == (accepted_count > 0) {
        return Err(PersistenceError::CorruptOrMissing);
    }
    Ok(PaymentDrainSnapshot {
        drain_id: row.id,
        created_at: row.created_at,
        accepted_count,
        terminal_count: count(row.terminal_count)?,
        cancellation_enqueued_count: count(row.cancellation_enqueued_count)?,
        completed,
        replayed,
    })
}

fn row_count(rows: usize) -> Result<i64, PersistenceError> {
    i64::try_from(rows).map_err(|_| PersistenceError::InvalidInput)
}

fn count(value: i64) -> Result<u64, PersistenceError> {
    u64::try_from(value).map_err(|_| PersistenceError::CorruptOrMissing)
}

fn lookup_hash(bytes: &[u8]) -> Result<LookupHash, PersistenceError> {
    let bytes: [u8; 32] = bytes
        .try_into()
        .map_err(|_| PersistenceError::CorruptOrMissing)?;
    Ok(LookupHash::from_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(status: &str, accepted_count: i64) -> ExistingDrainRow {
        ExistingDrainRow {
            id: Uuid::nil(),
            lock_resource_envelope: Vec::new(),
            accepted_count,
            terminal_count: 0,
            cancellation_enqueued_count: 0,
            cancellation_set_hash: vec![0; 32],
            item_set_hash: vec![0; 32],
            status: status.to_owned(),
            created_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    #[test]
    fn snapshot_rejects_status_that_disagrees_with_accepted_count() {
        assert!(snapshot(row("active", 0), true).is_err());
        assert!(snapshot(row("completed", 1), true).is_err());
        assert!(snapshot(row("active", 1), true).is_ok());
        assert!(snapshot(row("completed", 0), true).is_ok());
    }
}
