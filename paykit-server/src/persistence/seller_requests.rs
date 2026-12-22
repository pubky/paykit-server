//! The Paykit v0.2 request of each order: whether it went out, and what the buyer answered.

use std::{sync::Arc, time::Duration};

use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use super::PersistenceError;
use crate::{
    application::semantic_intent::DeliveryIntentV1,
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    domain::{locks::CreatorPubky, payment_request_lifecycle::PaymentRequestLifecycleState},
};

/// Which rows of `outbox` are requests that still have to go out. The Paykit v0.1 sender may have
/// tried one before its seller moved over, and failed before it could send it.
const UNSENT: &str = "outbox.intent_kind = 'payment_request_proposal'
    AND (outbox.status = 'queued'
         OR (outbox.status = 'retryable' AND outbox.error_class <> 'payment_request_proposal'))";

/// Which rows of `outbox` are requests that the Paykit v0.1 sender may have sent before its seller
/// moved over: it failed at the last step, or stopped without a word. An order gets one request in
/// its life, so these never go out again.
const MAYBE_SENT: &str = "outbox.intent_kind = 'payment_request_proposal'
    AND ((outbox.status = 'retryable'
          AND COALESCE(outbox.error_class, 'payment_request_proposal') = 'payment_request_proposal')
         OR (outbox.status = 'leased' AND outbox.lease_expires_at <= CLOCK_TIMESTAMP()))";

/// The error of an order that ended before its request went out. It tells Locks that the order has
/// expired.
const EXPIRED: &str = "proposal_expired";

/// The requests that a buyer can still pay, sent or not. `NOW()` lets the indexes on the
/// deadlines work.
const OPEN_REQUESTS: &str = "open_orders AS (
    SELECT outbox.id, outbox.creator_id, outbox.status, outbox.message_id, outbox.request_hash,
           preparation.reader_lookup_hash AS buyer
    FROM marketplace_payment_preparations preparation
    JOIN outbox ON outbox.marketplace_preparation_id = preparation.id
    WHERE preparation.payment_deadline > NOW()
      AND outbox.intent_kind = 'payment_request_proposal'
      AND outbox.status <> 'permanently_failed'
    UNION ALL
    SELECT outbox.id, outbox.creator_id, outbox.status, outbox.message_id, outbox.request_hash,
           invoice.reader_lookup_hash
    FROM invoices invoice JOIN outbox ON outbox.invoice_id = invoice.id
    WHERE invoice.payment_deadline > NOW()
      AND outbox.intent_kind = 'payment_request_proposal'
      AND outbox.status <> 'permanently_failed'
), open_requests AS (
    SELECT open_orders.*, lifecycle.proposal_recorded_at AS sent_at
    FROM open_orders
    LEFT JOIN payment_request_lifecycles lifecycle
           ON lifecycle.sdk_payment_request_id = ENCODE(open_orders.request_hash, 'hex')
    WHERE COALESCE(lifecycle.request_state, '') NOT IN ('rejected', 'canceled')
)";

/// How far a request has got on its way to the buyer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestDelivery {
    OnItsWay,
    /// The buyer hasn't allowed this seller to send them anything.
    WaitingForBuyer,
    Delivered,
    /// It won't arrive any more.
    Failed,
}

impl RequestDelivery {
    const fn as_str(self) -> &'static str {
        match self {
            Self::OnItsWay => "sent",
            Self::WaitingForBuyer => "waiting_for_buyer",
            Self::Delivered => "delivered",
            Self::Failed => "permanently_failed",
        }
    }
}

/// A request that the buyer's Dispatch hasn't taken yet.
#[derive(Clone, Debug)]
pub struct UndeliveredRequest {
    pub id: Uuid,
    pub message_id: String,
    pub delivery: RequestDelivery,
    pub buyer: LookupHash,
    pub sent_ago: Duration,
}

#[derive(Clone, Debug)]
pub struct SellerRequests {
    pool: PgPool,
    crypto: Arc<Crypto>,
}

impl SellerRequests {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>) -> Self {
        Self {
            pool: pool.clone(),
            crypto,
        }
    }

    /// The seller's orders whose request still has to go out, oldest first.
    pub async fn unsent(&self, creator: &CreatorPubky) -> Result<Vec<Uuid>, PersistenceError> {
        sqlx::query_scalar(&format!(
            "SELECT outbox.id FROM outbox
             JOIN creators ON creators.id = outbox.creator_id
             WHERE creators.creator_lookup_hash = $1 AND {UNSENT}
             ORDER BY outbox.created_at, outbox.id"
        ))
        .bind(self.hash(creator).as_bytes().as_slice())
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)
    }

    /// Records that an order's request goes out now, and returns it. From here on it may have
    /// gone out, until [`Self::sent`] or [`Self::not_sent`] says how it ended.
    ///
    /// `None`: it can't go out any more. The buyer could no longer accept or pay it, or a drain
    /// has closed its lock.
    pub async fn start(
        &self,
        creator: &CreatorPubky,
        id: Uuid,
    ) -> Result<Option<DeliveryIntentV1>, PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let row: Option<(Vec<u8>, bool, OffsetDateTime)> = sqlx::query_as(&format!(
            "SELECT outbox.intent_envelope,
                    EXISTS (
                        SELECT 1 FROM marketplace_payment_preparations preparation
                        WHERE preparation.id = outbox.marketplace_preparation_id
                          AND preparation.state = 'active'
                          AND preparation.payment_deadline > CLOCK_TIMESTAMP()
                    ) OR EXISTS (
                        SELECT 1 FROM invoices invoice
                        JOIN lock_payment_generations generation
                          ON generation.creator_id = invoice.creator_id
                         AND generation.lock_resource_lookup_hash = invoice.lock_resource_lookup_hash
                        WHERE invoice.id = outbox.invoice_id
                          AND generation.current_generation = invoice.lock_resource_generation
                          AND generation.active_drain_id IS NULL
                          AND invoice.payment_deadline > CLOCK_TIMESTAMP()
                    ),
                    CLOCK_TIMESTAMP()
             FROM outbox JOIN creators ON creators.id = outbox.creator_id
             WHERE outbox.id = $1 AND creators.creator_lookup_hash = $2 AND {UNSENT}
             FOR UPDATE OF outbox"
        ))
        .bind(id)
        .bind(self.hash(creator).as_bytes().as_slice())
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let Some((envelope, open, now)) = row else {
            return Ok(None);
        };
        // An order that can't be read never goes out.
        let intent = self.open_intent(creator, id, envelope).ok();
        let intent = intent.filter(|intent| {
            let expires_at = intent.proposal_expires_at().ok().flatten();
            open && expires_at.is_none_or(|expires_at| now < expires_at)
        });
        let (status, error) = if intent.is_some() {
            ("sending", None)
        } else {
            ("permanently_failed", Some(EXPIRED))
        };
        // What the older sender noted about its tries is over.
        sqlx::query(
            "UPDATE outbox
             SET status = $2, lease_owner = NULL, claim_token = NULL, lease_expires_at = NULL,
                 next_attempt_at = NOW(), failure_count = 0, error_class = $3,
                 updated_at = NOW()
             WHERE id = $1",
        )
        .bind(id)
        .bind(status)
        .bind(error)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(intent)
    }

    /// Records the request that went out for an order.
    pub async fn sent(
        &self,
        id: Uuid,
        message_id: &str,
        request_hash: &[u8; 32],
        proposal_expires_at: Option<OffsetDateTime>,
        delivery: RequestDelivery,
    ) -> Result<(), PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let sent = sqlx::query(
            "UPDATE outbox SET status = $2, message_id = $3, request_hash = $4, updated_at = NOW()
             WHERE id = $1 AND status = 'sending'",
        )
        .bind(id)
        .bind(delivery.as_str())
        .bind(message_id)
        .bind(request_hash.as_slice())
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if sent.rows_affected() != 1 {
            return Err(PersistenceError::Conflict);
        }
        sqlx::query(
            "INSERT INTO payment_request_lifecycles
                 (sdk_payment_request_id, invoice_id, marketplace_preparation_id, request_state,
                  last_event_at, proposal_recorded_at, proposal_expires_at)
             SELECT ENCODE(request_hash, 'hex'), invoice_id, marketplace_preparation_id,
                    'proposed', NOW(), NOW(), $2
             FROM outbox WHERE id = $1",
        )
        .bind(id)
        .bind(proposal_expires_at)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)
    }

    /// Records that nothing went out for an order. It is tried `again`, or never.
    pub async fn not_sent(&self, id: Uuid, again: bool) -> Result<(), PersistenceError> {
        sqlx::query(
            "UPDATE outbox SET status = $2, updated_at = NOW() WHERE id = $1 AND status = 'sending'",
        )
        .bind(id)
        .bind(if again { "queued" } else { "permanently_failed" })
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(unavailable)
    }

    /// The seller's requests that still have to arrive and can be paid.
    pub async fn undelivered(
        &self,
        creator: &CreatorPubky,
    ) -> Result<Vec<UndeliveredRequest>, PersistenceError> {
        let rows: Vec<(Uuid, String, bool, Vec<u8>, OffsetDateTime, OffsetDateTime)> =
            sqlx::query_as(&format!(
                "WITH {OPEN_REQUESTS}
                 SELECT open_requests.id, message_id, open_requests.status = 'waiting_for_buyer',
                        buyer, sent_at, CLOCK_TIMESTAMP()
                 FROM open_requests JOIN creators ON creators.id = creator_id
                 WHERE creators.creator_lookup_hash = $1
                   AND open_requests.status IN ('sent', 'waiting_for_buyer')
                 ORDER BY sent_at"
            ))
            .bind(self.hash(creator).as_bytes().as_slice())
            .fetch_all(&self.pool)
            .await
            .map_err(unavailable)?;
        rows.into_iter()
            .map(|(id, message_id, waits_for_buyer, buyer, sent_at, now)| {
                let buyer = buyer.try_into().map_err(corrupt)?;
                Ok(UndeliveredRequest {
                    id,
                    message_id,
                    delivery: if waits_for_buyer {
                        RequestDelivery::WaitingForBuyer
                    } else {
                        RequestDelivery::OnItsWay
                    },
                    buyer: LookupHash::from_bytes(buyer),
                    sent_ago: (now - sent_at).try_into().unwrap_or_default(),
                })
            })
            .collect()
    }

    pub async fn set_delivery(
        &self,
        id: Uuid,
        delivery: RequestDelivery,
    ) -> Result<(), PersistenceError> {
        sqlx::query(
            "UPDATE outbox SET status = $2, updated_at = NOW()
             WHERE id = $1 AND status IN ('sent', 'waiting_for_buyer') AND status <> $2",
        )
        .bind(id)
        .bind(delivery.as_str())
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(unavailable)
    }

    /// Records what the buyers have answered, by the hash of each request. A request with an
    /// answer has arrived, whatever is known of its message.
    pub async fn answered(
        &self,
        creator: &CreatorPubky,
        answers: &[([u8; 32], PaymentRequestLifecycleState)],
    ) -> Result<(), PersistenceError> {
        let (requests, states): (Vec<_>, Vec<_>) = answers
            .iter()
            .map(|(request, state)| (alloy_primitives::hex::encode(request), state.as_str()))
            .unzip();
        sqlx::query(
            "WITH answered AS (
                 UPDATE payment_request_lifecycles lifecycle
                 SET request_state = answer.state, last_event_at = NOW(), updated_at = NOW()
                 FROM UNNEST($2::TEXT[], $3::TEXT[]) AS answer(request, state)
                 JOIN outbox ON outbox.request_hash = DECODE(answer.request, 'hex')
                 JOIN creators ON creators.id = outbox.creator_id
                 WHERE creators.creator_lookup_hash = $1
                   AND lifecycle.sdk_payment_request_id = answer.request
                   AND lifecycle.request_state <> answer.state
                 RETURNING outbox.id
             )
             UPDATE outbox SET status = 'delivered', updated_at = NOW()
             FROM answered
             WHERE outbox.id = answered.id AND outbox.status <> 'delivered'",
        )
        .bind(self.hash(creator).as_bytes().as_slice())
        .bind(requests)
        .bind(states)
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(unavailable)
    }

    /// Records which requests the buyer can no longer accept, and which orders can no longer
    /// go out: nobody could pay them any more, or their seller has to connect again.
    pub async fn expire(&self) -> Result<(), PersistenceError> {
        for statement in [
            "UPDATE payment_request_lifecycles
             SET request_state = 'proposal_expired', last_event_at = NOW(), updated_at = NOW()
             WHERE request_state = 'proposed' AND proposal_expires_at <= NOW()",
            &format!(
                "UPDATE outbox
                 SET status = 'permanently_failed', error_class = '{EXPIRED}', updated_at = NOW()
                 FROM seller_apps
                 WHERE seller_apps.creator_id = outbox.creator_id
                   AND (({UNSENT} AND seller_apps.stage = 'ended')
                        OR (({UNSENT} OR {MAYBE_SENT}) AND (EXISTS (
                            SELECT 1 FROM marketplace_payment_preparations preparation
                            WHERE preparation.id = outbox.marketplace_preparation_id
                              AND preparation.payment_deadline <= NOW()
                        ) OR EXISTS (
                            SELECT 1 FROM invoices
                            WHERE invoices.id = outbox.invoice_id
                              AND invoices.payment_deadline <= NOW()
                        ))))"
            ),
        ] {
            sqlx::query(statement)
                .execute(&self.pool)
                .await
                .map_err(unavailable)?;
        }
        Ok(())
    }

    /// Whether the buyer of one of the seller's orders can still answer or pay.
    pub async fn has_open(&self, creator: &CreatorPubky) -> Result<bool, PersistenceError> {
        sqlx::query_scalar(&format!(
            "WITH {OPEN_REQUESTS}
             SELECT EXISTS (
                 SELECT 1 FROM open_requests JOIN creators ON creators.id = creator_id
                 WHERE creators.creator_lookup_hash = $1
             )"
        ))
        .bind(self.hash(creator).as_bytes().as_slice())
        .fetch_one(&self.pool)
        .await
        .map_err(unavailable)
    }

    /// The apps of the sellers for whom [`Self::has_open`] holds.
    pub async fn apps_with_open(&self) -> Result<Vec<Uuid>, PersistenceError> {
        sqlx::query_scalar(&format!(
            "WITH {OPEN_REQUESTS}
             SELECT id FROM seller_apps
             WHERE stage = 'ready' AND creator_id IN (SELECT creator_id FROM open_requests)"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)
    }

    fn open_intent(
        &self,
        creator: &CreatorPubky,
        id: Uuid,
        envelope: Vec<u8>,
    ) -> Result<DeliveryIntentV1, PersistenceError> {
        let context = EnvelopeContext::outbox_semantic_intent(self.hash(creator), id);
        let bytes = self
            .crypto
            .decrypt(&context, &EncryptedEnvelope::from_bytes(envelope))
            .map_err(corrupt)?;
        DeliveryIntentV1::decode(&bytes).map_err(corrupt)
    }

    fn hash(&self, creator: &CreatorPubky) -> LookupHash {
        self.crypto.lookup_hash(creator.to_string().as_bytes())
    }
}

fn unavailable<E>(_: E) -> PersistenceError {
    PersistenceError::Unavailable
}

fn corrupt<E>(_: E) -> PersistenceError {
    PersistenceError::CorruptOrMissing
}
