//! The Paykit v0.2 request of each order: whether it went out, and what the buyer answered.

use std::{collections::HashMap, sync::Arc, time::Duration};

use sqlx::{PgExecutor, PgPool, Postgres, Transaction};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{
    PersistenceError,
    bitcoin_orders::PAID_ORDERS,
    identity_key, identity_lookup_hash,
    invoices::InvoicePaymentRecordV1,
    seller_app_state::SellerAppStore,
    seller_apps::{READ_BEFORE, SellerApps},
    usdt_orders::{StoredProof, credit_blocked_by_resolution, paid_another},
};
use crate::{
    application::semantic_intent::DeliveryIntentV1,
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    domain::{locks::CreatorPubky, payment_request_lifecycle::PaymentRequestLifecycleState},
    usdt::ProvenTransfer,
};

/// Which rows of `outbox` are requests that still have to go out.
pub(super) const UNSENT: &str =
    "outbox.intent_kind = 'payment_request_proposal' AND outbox.status = 'queued'";

/// Which rows of `outbox` belong to an order whose payment has been seen, next to
/// [`PAID_ORDERS`]. It needn't be in a block yet: a buyer who is asked now would pay twice.
const PAYMENT_SEEN: &str = "EXISTS (
    SELECT 1 FROM timely_payments
    WHERE order_id = COALESCE(outbox.marketplace_preparation_id, outbox.invoice_id)
)";

/// The error of an order that ended before its request went out. It tells Locks that the order has
/// expired.
const EXPIRED: &str = "proposal_expired";

/// The next attempt of a request that hadn't gone out, or not for sure, in the copy of the database
/// that was put back. It never goes out from here: the seller's restored app tells whether it did.
const WITHHELD: &str = "infinity";

/// Which rows of `outbox` are requests that may have gone out. That has to be found out also after
/// a cancellation, which the buyer has to learn of, and after the payment deadline, because they
/// may have paid in time.
const UNCLEAR: &str = "outbox.intent_kind = 'payment_request_proposal'
    AND outbox.status = 'sending'";

/// The error of a request of which the seller's app can't tell whether it went out, although it
/// has read everything. No other one is ever on a request that may have gone out.
const UNKNOWN: &str = "request_unknown";

/// Which rows of `outbox` are [`UNCLEAR`] requests of which the seller's app may still tell what
/// became of them.
const UNDECIDED: &str = "outbox.intent_kind = 'payment_request_proposal'
    AND outbox.status = 'sending' AND outbox.error_class IS NULL";

/// Which [`UNCLEAR`] rows of `outbox` stay so if the seller's app doesn't list the request: the order
/// can be paid in USDT, and the seller has removed the app that was sending it. One that was
/// [`WITHHELD`], so that its next attempt isn't finite, never goes out anyway, and ends then.
pub(super) const ASKED_ONCE: &str = "(outbox.usdt_proof_until IS NOT NULL
    AND ISFINITE(outbox.next_attempt_at)
    AND NOT EXISTS (SELECT 1 FROM seller_apps WHERE id = outbox.seller_app_id))";

/// How a row of `outbox` changes when its request is withdrawn. One that hasn't gone out never
/// does, and the buyer is told of one that has.
pub(super) const WITHDRAWAL: &str = "canceled_at = CLOCK_TIMESTAMP(),
    status = CASE WHEN status = 'queued' THEN 'permanently_failed' ELSE status END,
    owed = CASE WHEN request_hash IS NOT NULL THEN 'cancellation' END,
    next_attempt_at = NOW(), failure_count = 0, updated_at = NOW()";

/// How a row of `outbox` changes when its lock is drained and its request may have gone out. The buyer
/// is told as after a [`WITHDRAWAL`]. They can have paid before they hear it, so a payment still counts
/// as for an open request, and the order isn't canceled.
pub(super) const DRAIN_WITHDRAWAL: &str = "withdrawn_at = CLOCK_TIMESTAMP(),
    owed = CASE WHEN request_hash IS NOT NULL THEN 'cancellation' END,
    next_attempt_at = NOW(), failure_count = 0, updated_at = NOW()";

/// Which rows of `outbox` have a request that the seller's side has withdrawn, and that isn't closed
/// because it is paid.
const WITHDRAWN: &str = "(outbox.canceled_at IS NOT NULL
    OR outbox.withdrawn_at IS NOT NULL AND outbox.paid_unproven_at IS NULL)";

/// The app that the seller of a row of `outbox` has now. It is noted with a request that it sends, or
/// may have sent.
const PRESENT_APP: &str =
    "(SELECT id FROM seller_apps WHERE seller_apps.creator_id = outbox.creator_id)";

/// The requests whose payment can still come, sent or not. `NOW()` lets the indexes on the deadlines
/// work.
const OPEN_REQUESTS: &str = "open_orders AS (
    SELECT outbox.id, outbox.creator_id, outbox.request_hash, outbox.canceled_at,
           preparation.reader_lookup_hash AS buyer
    FROM marketplace_payment_preparations preparation
    JOIN outbox ON outbox.marketplace_preparation_id = preparation.id
    WHERE preparation.payment_deadline > NOW()
      AND outbox.intent_kind = 'payment_request_proposal'
      AND outbox.status <> 'permanently_failed'
    UNION ALL
    SELECT outbox.id, outbox.creator_id, outbox.request_hash, outbox.canceled_at,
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
      AND open_orders.canceled_at IS NULL
)";

/// The requests that a buyer can have paid in USDT, also after the deadline: only their proof tells
/// of that, and it can come later than the payment. The server waits for a day, and for a week if
/// the payment opens a lock that the creator didn't give up while the request was open.
const AWAITED_PROOFS: &str = "awaited_proofs AS (
    SELECT outbox.creator_id FROM outbox
    JOIN payment_request_lifecycles lifecycle
      ON lifecycle.sdk_payment_request_id = ENCODE(outbox.request_hash, 'hex')
    WHERE outbox.usdt_proof_until > NOW() - INTERVAL '6 days'
      AND (outbox.usdt_proof_until > NOW()
           OR outbox.invoice_id IS NOT NULL AND outbox.withdrawn_at IS NULL)
      AND outbox.canceled_at IS NULL AND outbox.paid_unproven_at IS NULL
      AND lifecycle.request_state NOT IN ('rejected', 'canceled', 'proof_submitted')
)";

/// The requests whose buyer is owed something, next to [`PAID_ORDERS`]. What a Bitcoin payment
/// brings about is due only while that is in a block, but a receipt that was issued always is. For
/// a USDT transfer the receipt comes first: it is Paykit's credit, which makes the order paid. Once
/// Paykit has been asked for that, it is due, whatever becomes of the transfer. `app_removed`: the
/// seller has removed the app that sent the request. The `owed_requests` are those for which the server
/// can send something now, because no earlier try failed a moment ago.
const OWED_REQUESTS: &str = "due_requests AS (
    SELECT outbox.id, outbox.creator_id, outbox.request_hash, outbox.owed, outbox.failure_count,
           outbox.next_attempt_at, outbox.canceled_at IS NOT NULL
               OR outbox.withdrawn_at IS NOT NULL AND outbox.paid_unproven_at IS NULL AS canceled,
           outbox.owed = 'receipt' AND NOT proof.credited AS uncredited,
           NOT EXISTS (
               SELECT 1 FROM seller_apps WHERE id = outbox.seller_app_id
           ) AS app_removed
    FROM outbox LEFT JOIN usdt_proofs proof ON proof.outbox_id = outbox.id
    WHERE outbox.owed IS NOT NULL
      AND CASE
          WHEN outbox.owed = 'cancellation' THEN TRUE
          WHEN outbox.owed = 'receipt' AND proof.outbox_id IS NOT NULL
              THEN proof.pays OR proof.crediting OR proof.credited
          ELSE outbox.receipted_at IS NOT NULL OR EXISTS (
              SELECT 1 FROM paid_orders
              WHERE order_id = COALESCE(outbox.marketplace_preparation_id, outbox.invoice_id)
          )
      END
), owed_requests AS (
    SELECT * FROM due_requests WHERE next_attempt_at <= NOW()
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

/// A request that went out.
#[derive(Clone, Debug)]
pub struct SentRequest {
    pub message_id: String,
    pub request_hash: [u8; 32],
    /// `None` for one that went out just now.
    pub sent_at: Option<OffsetDateTime>,
    pub proposal_expires_at: Option<OffsetDateTime>,
    pub delivery: RequestDelivery,
    /// What the buyer has answered already, or that the request is canceled.
    pub answer: Option<PaymentRequestLifecycleState>,
    /// The USDT transfer that their proof names.
    pub transfer: Option<ProvenTransfer>,
}

/// One try to send the request of an order. How it ended counts only while it is the latest one,
/// because a server that has lost its seller's app to another one may still tell of an earlier.
#[derive(Clone, Copy, Debug)]
pub struct Attempt {
    order: Uuid,
    token: Uuid,
}

type UnclearRow = (Uuid, Option<Uuid>, Vec<u8>, Vec<Vec<u8>>, bool);

/// An order whose request may have gone out.
#[derive(Clone, Debug)]
pub struct UnclearRequest {
    pub attempt: Attempt,
    /// The identity key of the buyer.
    pub buyer: [u8; 32],
    pub payment_reference: String,
    /// The requests of the seller's other orders with this reference. An order that is activated
    /// now has a reference of its own.
    pub others: Vec<Vec<u8>>,
    pub proposal_expires_at: Option<OffsetDateTime>,
    /// Whether it stays unclear if the seller's app doesn't list the request, see [`ASKED_ONCE`].
    pub asked_once: bool,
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

/// What the server still has to send the buyer of a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owed {
    /// The receipt for their proof, once the order is paid.
    Receipt,
    /// Word that their request is canceled.
    Cancellation,
    /// The end of a request that was paid without a proof, so that nobody pays it again. Once
    /// that has begun it is a [`Self::Cancellation`].
    Closing,
}

impl Owed {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Receipt => "receipt",
            Self::Cancellation => "cancellation",
            Self::Closing => "closing",
        }
    }

    fn parse(text: &str) -> Result<Self, PersistenceError> {
        match text {
            "receipt" => Ok(Self::Receipt),
            "cancellation" => Ok(Self::Cancellation),
            "closing" => Ok(Self::Closing),
            _ => Err(PersistenceError::CorruptOrMissing),
        }
    }
}

/// A request whose buyer is owed something.
#[derive(Clone, Copy, Debug)]
pub struct OwedRequest {
    pub id: Uuid,
    pub request_hash: [u8; 32],
    pub owed: Owed,
    /// Whether the seller has canceled the order or given up its lock, so that isn't said to be paid.
    pub canceled: bool,
    /// Whether Paykit still has to credit a USDT transfer to it.
    pub uncredited: bool,
    /// Whether the seller has removed the app that sent it. The present one may not know it.
    pub app_removed: bool,
}

/// How often Paykit can refuse to credit a USDT transfer, within about 45 minutes. After that the
/// seller has to decide what becomes of it. A proof also gets this count when Paykit never credits
/// the transfer, or when nobody can find out any more whether it did.
pub(super) const CREDIT_REFUSALS: i32 = 9;

/// The stored form of an [`OwedRequest`]. The hash is missing until it's known whether the request
/// went out, and what is owed also until the order is canceled or paid.
type OwedRow = (Uuid, Option<Vec<u8>>, Option<String>, bool, bool, bool);

/// The stored form of a request that has ended, with the message that it went out with.
type EndedRow = (Option<String>, Uuid, Option<Vec<u8>>, Option<String>, bool);

impl OwedRequest {
    fn read(row: OwedRow) -> Result<Option<Self>, PersistenceError> {
        let (id, Some(request_hash), Some(owed), canceled, uncredited, app_removed) = row else {
            return Ok(None);
        };
        Ok(Some(Self {
            id,
            request_hash: request_hash.try_into().map_err(corrupt)?,
            owed: Owed::parse(&owed)?,
            canceled,
            uncredited,
            app_removed,
        }))
    }
}

/// What a seller who has connected again brings instead of what they had.
pub(super) struct Reconnection<'a> {
    /// Another app, because they removed the one that sent the requests so far. The buyers' wallets
    /// don't pay those any more.
    pub new_app: bool,
    /// Another account.
    pub bitcoin: bool,
    /// Another USDT address.
    pub usdt: bool,
    /// The requests that the app lists without a proof of payment.
    pub unpaid: &'a [[u8; 32]],
    /// Whether the app can tell no more of the requests that may have gone out.
    pub complete: bool,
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

    /// Keeps back the requests of the sellers whose app was last read before `at`, see [`WITHHELD`].
    /// Those that are [`ASKED_ONCE`] don't go out again as they are.
    pub(super) async fn withhold(
        tx: &mut Transaction<'_, Postgres>,
        at: OffsetDateTime,
    ) -> Result<(), PersistenceError> {
        sqlx::query(&format!(
            "UPDATE outbox
             SET status = 'sending', next_attempt_at = '{WITHHELD}',
                 claim_token = GEN_RANDOM_UUID(), seller_app_id = {PRESENT_APP}, updated_at = NOW()
             WHERE (({UNSENT}) OR ({UNCLEAR}) AND NOT {ASKED_ONCE})
               AND creator_id IN ({READ_BEFORE})"
        ))
        .bind(at)
        .execute(&mut **tx)
        .await
        .map(|_| ())
        .map_err(unavailable)
    }

    /// Which of these requests belong to no order.
    pub async fn without_order(
        &self,
        requests: &[[u8; 32]],
    ) -> Result<Vec<[u8; 32]>, PersistenceError> {
        let requests: Vec<_> = requests.iter().map(<[u8; 32]>::as_slice).collect();
        sqlx::query_scalar(
            "SELECT hash FROM UNNEST($1::BYTEA[]) AS request(hash)
             WHERE NOT EXISTS (SELECT 1 FROM outbox WHERE outbox.request_hash = request.hash)",
        )
        .bind(requests)
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)
    }

    /// The seller's orders whose request can go out now, oldest first. An order that is paid
    /// already waits, as long as its payment stands, and so does one whose last tries failed. One
    /// that is outdated never goes out, see [`Self::end_outdated`].
    pub async fn unsent(&self, creator: &CreatorPubky) -> Result<Vec<Uuid>, PersistenceError> {
        sqlx::query_scalar(&format!(
            "WITH {PAID_ORDERS}
             SELECT outbox.id FROM outbox
             JOIN creators ON creators.id = outbox.creator_id
             WHERE creators.creator_lookup_hash = $1 AND {UNSENT} AND NOT outbox.outdated
               AND NOT {PAYMENT_SEEN}
               AND outbox.next_attempt_at <= NOW()
             ORDER BY outbox.created_at, outbox.id"
        ))
        .bind(self.hash(creator).as_bytes().as_slice())
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)
    }

    /// Records that an order's request goes out now, and returns it. From here on it may have
    /// gone out, and is one of [`Self::unclear`], until [`Self::sent`] or [`Self::not_sent`] says
    /// how it ended.
    ///
    /// `None`: it can't go out, or not any more. The order is paid, the buyer could no longer
    /// accept or pay it, or a drain has closed its lock.
    pub async fn start(
        &self,
        creator: &CreatorPubky,
        id: Uuid,
    ) -> Result<Option<(Attempt, DeliveryIntentV1)>, PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let row: Option<(Vec<u8>, bool, OffsetDateTime)> = sqlx::query_as(&format!(
            "WITH {PAID_ORDERS}
             SELECT outbox.intent_envelope,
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
               AND NOT outbox.outdated AND NOT {PAYMENT_SEEN}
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
        let token = Uuid::new_v4();
        sqlx::query(&format!(
            "UPDATE outbox
             SET status = $2, claim_token = $3, next_attempt_at = NOW(), error_class = $4,
                 seller_app_id = {PRESENT_APP}, updated_at = NOW()
             WHERE id = $1"
        ))
        .bind(id)
        .bind(status)
        .bind(token)
        .bind(error)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(intent.map(|intent| (Attempt { order: id, token }, intent)))
    }

    /// The seller's orders whose request may have gone out, unless it is being sent right now.
    pub async fn unclear(
        &self,
        creator: &CreatorPubky,
    ) -> Result<Vec<UnclearRequest>, PersistenceError> {
        let rows: Vec<UnclearRow> = sqlx::query_as(&format!(
            "SELECT outbox.id, outbox.claim_token, outbox.intent_envelope, ARRAY(
                 SELECT other.request_hash FROM outbox other
                 WHERE other.creator_id = outbox.creator_id
                   AND other.proposal_lookup_hash = outbox.proposal_lookup_hash
                   AND other.request_hash IS NOT NULL
             ), {ASKED_ONCE}
             FROM outbox JOIN creators ON creators.id = outbox.creator_id
             WHERE creators.creator_lookup_hash = $1 AND {UNCLEAR}"
        ))
        .bind(self.hash(creator).as_bytes().as_slice())
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        let mut unclear = Vec::new();
        for (order, token, envelope, others, asked_once) in rows {
            let request = self
                .open_intent(creator, order, envelope)
                .and_then(|intent| {
                    let token = token.ok_or(PersistenceError::CorruptOrMissing)?;
                    Ok(UnclearRequest {
                        attempt: Attempt { order, token },
                        buyer: identity_key(&intent.reader_pubky())?,
                        payment_reference: intent
                            .proposal_payment_reference()
                            .map_err(corrupt)?
                            .to_owned(),
                        others,
                        proposal_expires_at: intent.proposal_expires_at().map_err(corrupt)?,
                        asked_once,
                    })
                });
            match request {
                Ok(request) => unclear.push(request),
                // One that can't be read holds up no other.
                Err(_) => tracing::warn!(
                    event = "paykit_unclear_order_unreadable",
                    "An order whose request may have gone out can't be read"
                ),
            }
        }
        Ok(unclear)
    }

    /// Records the request that went out for an order. If it has been withdrawn in the meantime, its
    /// buyer has to learn that. If it was paid in the meantime, that counts now, after what the buyer
    /// has answered.
    pub async fn sent(
        &self,
        creator: &CreatorPubky,
        attempt: Attempt,
        request: &SentRequest,
    ) -> Result<(), PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        if request
            .transfer
            .as_ref()
            .is_some_and(|transfer| transfer.credited)
        {
            lock_creator(&mut tx, self.hash(creator)).await?;
        }
        // One of this and the observer notes a payment.
        let order = lock_order_of(&mut tx, attempt.order).await?;
        let sent = sqlx::query(&format!(
            "UPDATE outbox
             SET status = $2, message_id = $3, request_hash = $4, error_class = NULL,
                 owed = CASE WHEN {WITHDRAWN} THEN 'cancellation' END,
                 next_attempt_at = NOW(), failure_count = 0, updated_at = NOW()
             WHERE id = $1 AND status = 'sending' AND claim_token = $5"
        ))
        .bind(attempt.order)
        .bind(request.delivery.as_str())
        .bind(&request.message_id)
        .bind(request.request_hash.as_slice())
        .bind(attempt.token)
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
                    'proposed', NOW(), COALESCE($2, NOW()), $3
             FROM outbox WHERE id = $1",
        )
        .bind(attempt.order)
        .bind(request.sent_at)
        .bind(request.proposal_expires_at)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if let Some(answer) = request.answer {
            let answers = [(request.request_hash, answer)];
            self.record_answers(&mut *tx, creator, &answers).await?;
        }
        if let Some(transfer) = &request.transfer {
            self.keep_transfer(&mut tx, creator, &request.request_hash, transfer)
                .await?;
        }
        note_payment(&mut tx, order).await?;
        tx.commit().await.map_err(unavailable)
    }

    /// Records that nothing went out for an order. It is tried `again`, or never, as when it
    /// has been withdrawn. The first new try can follow at once, and later ones wait ten seconds,
    /// thirty, and then a minute each. One that names an account or address that the seller has
    /// left waits for [`Self::end_outdated`]. One that was [`WITHHELD`] never goes out.
    pub async fn not_sent(&self, attempt: Attempt, again: bool) -> Result<(), PersistenceError> {
        sqlx::query(&format!(
            "UPDATE outbox
             SET status = CASE WHEN ($2 AND next_attempt_at < '{WITHHELD}' OR outdated)
                                    AND canceled_at IS NULL AND withdrawn_at IS NULL
                               THEN 'queued'
                               ELSE 'permanently_failed' END,
                 error_class = NULL,
                 next_attempt_at = NOW() + LEAST(
                     INTERVAL '10 seconds' * (POWER(2, LEAST(failure_count, 10)) - 1),
                     INTERVAL '1 minute'
                 ),
                 failure_count = failure_count + 1, updated_at = NOW()
             WHERE id = $1 AND status = 'sending' AND claim_token = $3"
        ))
        .bind(attempt.order)
        .bind(again)
        .bind(attempt.token)
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(unavailable)
    }

    /// Records that the seller's app can't tell whether an order's request went out. It never goes
    /// out again, and a payment counts without an answer from here on.
    pub async fn unknown(&self, attempt: Attempt) -> Result<(), PersistenceError> {
        sqlx::query(
            "UPDATE outbox SET error_class = $2
             WHERE id = $1 AND status = 'sending' AND claim_token = $3 AND error_class IS NULL",
        )
        .bind(attempt.order)
        .bind(UNKNOWN)
        .bind(attempt.token)
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(unavailable)
    }

    /// Withdraws the open requests that name an account or address the seller has left, except
    /// those that a buyer has accepted, and all that an app sent which the seller has removed.
    ///
    /// One whose payment has been seen or proven stays, and is watched to its end. So does one that
    /// the app can't cancel, because Paykit v0.1 may have sent it or the app can't open its record,
    /// and one of which the app can never tell whether it went out: its buyer may have it, and can't
    /// be told. [`PersistenceError::Unavailable`] while the app can still tell more of one of them
    /// that isn't paid.
    ///
    /// Those that stay and that the seller has left are outdated from here on: if it turns out that
    /// the buyer doesn't have one, [`Self::end_outdated`] ends it.
    ///
    /// Those that a drain has withdrawn stay as they are.
    ///
    /// The caller has locked the seller, so no order is activated meanwhile.
    pub(super) async fn withdraw(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        creator: &CreatorPubky,
        creator_id: Uuid,
        reconnection: &Reconnection<'_>,
    ) -> Result<(), PersistenceError> {
        let Reconnection {
            new_app,
            bitcoin,
            usdt,
            unpaid,
            complete,
        } = *reconnection;
        if !(new_app || bitcoin || usdt) {
            return Ok(());
        }
        // The observer records a payment under the same locks: before this, or for a canceled order.
        for orders in [
            "SELECT 1 FROM marketplace_settlements settlement
             JOIN marketplace_payment_preparations preparation
               ON preparation.id = settlement.preparation_id
             WHERE preparation.creator_id = $1 AND preparation.payment_deadline > NOW()
             ORDER BY preparation.id FOR UPDATE OF settlement",
            "SELECT 1 FROM invoices WHERE creator_id = $1 AND payment_deadline > NOW()
             ORDER BY id FOR UPDATE",
        ] {
            sqlx::query(orders)
                .bind(creator_id)
                .execute(&mut **tx)
                .await
                .map_err(unavailable)?;
        }
        let unpaid: Vec<&[u8]> = unpaid.iter().map(<[u8; 32]>::as_slice).collect();
        // A payment alone makes an order accepted too, also one whose buyer has no request yet.
        let open: Vec<(Uuid, Vec<u8>, bool, bool, bool, bool)> = sqlx::query_as(&format!(
            "WITH {OPEN_REQUESTS}, {PAID_ORDERS}
             SELECT outbox.id, outbox.intent_envelope, {UNSENT}, {UNCLEAR},
                    outbox.status = 'delivered'
                        AND COALESCE(lifecycle.request_state = 'accepted', FALSE),
                    outbox.paid_unproven_at IS NOT NULL OR {PAYMENT_SEEN}
             FROM open_requests JOIN outbox ON outbox.id = open_requests.id
             LEFT JOIN payment_request_lifecycles lifecycle
                    ON lifecycle.sdk_payment_request_id = ENCODE(outbox.request_hash, 'hex')
             WHERE outbox.creator_id = $1
               AND (outbox.request_hash = ANY($2) OR {UNSENT} OR {UNCLEAR})
               AND outbox.withdrawn_at IS NULL
               AND COALESCE(lifecycle.request_state, 'proposed') IN ('proposed', 'accepted')
             ORDER BY outbox.id
             FOR UPDATE OF outbox"
        ))
        .bind(creator_id)
        .bind(unpaid)
        .fetch_all(&mut **tx)
        .await
        .map_err(unavailable)?;
        let (mut withdrawn, mut outdated) = (Vec::new(), Vec::new());
        for (id, envelope, unsent, unclear, accepted, paid) in open {
            let destinations = self
                .open_intent(creator, id, envelope)
                .and_then(|intent| InvoicePaymentRecordV1::from_intent(0, &intent));
            // One that can't be read can name either.
            let left = destinations.map_or(bitcoin || usdt, |named| {
                bitcoin && named.has_bitcoin() || usdt && named.has_usdt()
            });
            if !(left && !accepted || new_app && !unsent && !paid) {
                continue;
            }
            if unclear && !paid && !complete {
                return Err(PersistenceError::Unavailable);
            }
            if !(unclear || paid) {
                withdrawn.push(id);
            } else if left {
                outdated.push(id);
            }
        }
        for (change, ids) in [(WITHDRAWAL, withdrawn), ("outdated = TRUE", outdated)] {
            sqlx::query(&format!("UPDATE outbox SET {change} WHERE id = ANY($1)"))
                .bind(ids)
                .execute(&mut **tx)
                .await
                .map_err(unavailable)?;
        }
        Ok(())
    }

    /// Withdraws the outdated requests that their buyers don't have, so that nobody is asked to pay
    /// to an account or address that the seller has left. One whose payment has been seen waits for
    /// as long as that stands, because it counts.
    pub async fn end_outdated(&self, creator: &CreatorPubky) -> Result<(), PersistenceError> {
        let ends = format!(
            "outbox.outdated AND outbox.canceled_at IS NULL AND outbox.paid_unproven_at IS NULL
             AND outbox.status IN ('queued', 'sent', 'waiting_for_buyer')
             AND NOT {PAYMENT_SEEN}"
        );
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let orders: Vec<Uuid> = sqlx::query_scalar(&format!(
            "WITH {PAID_ORDERS}
             SELECT COALESCE(outbox.marketplace_preparation_id, outbox.invoice_id)
             FROM outbox JOIN creators ON creators.id = outbox.creator_id
             WHERE creators.creator_lookup_hash = $1 AND {ends}"
        ))
        .bind(self.hash(creator).as_bytes().as_slice())
        .fetch_all(&mut *tx)
        .await
        .map_err(unavailable)?;
        if orders.is_empty() {
            return Ok(());
        }
        // A payment that is being recorded still counts.
        lock_orders(&mut tx, &orders).await?;
        lock_requests(&mut tx, &orders).await?;
        sqlx::query(&format!(
            "WITH {PAID_ORDERS}
             UPDATE outbox SET {WITHDRAWAL}
             WHERE COALESCE(outbox.marketplace_preparation_id, outbox.invoice_id) = ANY($1)
               AND {ends}"
        ))
        .bind(orders)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)
    }

    /// The seller's requests that still have to arrive and be paid, without those that were withdrawn.
    /// One whose payment has been seen waits, as in [`Self::unsent`].
    pub async fn undelivered(
        &self,
        creator: &CreatorPubky,
    ) -> Result<Vec<UndeliveredRequest>, PersistenceError> {
        let rows: Vec<(Uuid, String, bool, Vec<u8>, OffsetDateTime, OffsetDateTime)> =
            sqlx::query_as(&format!(
                "WITH {OPEN_REQUESTS}, {PAID_ORDERS}
                 SELECT outbox.id, outbox.message_id, outbox.status = 'waiting_for_buyer',
                        buyer, sent_at, CLOCK_TIMESTAMP()
                 FROM open_requests JOIN outbox ON outbox.id = open_requests.id
                 JOIN creators ON creators.id = outbox.creator_id
                 WHERE creators.creator_lookup_hash = $1
                   AND outbox.status IN ('sent', 'waiting_for_buyer')
                   AND outbox.withdrawn_at IS NULL
                   AND outbox.paid_unproven_at IS NULL AND NOT {PAYMENT_SEEN}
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

    /// The requests that haven't arrived at this buyer as far as is known, each with its message. Also
    /// those of orders that have been canceled or paid meanwhile.
    pub(crate) async fn undelivered_to(
        &self,
        creator: &CreatorPubky,
        buyer: &[u8; 32],
    ) -> Result<Vec<(Uuid, String)>, PersistenceError> {
        let buyer = identity_lookup_hash(&self.crypto, buyer);
        sqlx::query_as(&format!(
            "WITH {OPEN_REQUESTS}
             SELECT outbox.id, outbox.message_id
             FROM open_orders
             JOIN outbox ON outbox.id = open_orders.id
             JOIN creators ON creators.id = outbox.creator_id
             WHERE creators.creator_lookup_hash = $1 AND buyer = $2
               AND outbox.status IN ('sent', 'waiting_for_buyer')"
        ))
        .bind(self.hash(creator).as_bytes().as_slice())
        .bind(buyer.as_bytes().as_slice())
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)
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
    /// answer has arrived, whatever is known of its message, but the seller's own cancellation
    /// is none, nor is that of a request that couldn't arrive any more. The order of one that a
    /// drain has withdrawn isn't canceled by it either. From a proof on, its buyer is owed a
    /// receipt, and nothing replaces the proof: a server that has lost the app to another one can
    /// come with an older answer. An order that has been declined or canceled stays so, and a
    /// payment for it gets no receipt. One that was paid without a proof can't be declined or
    /// canceled any more, also not by the server's own [`Owed::Closing`]: an answer and a payment
    /// that come at once are recorded one after the other, by the lock on the order's row.
    ///
    /// `transfers` are the USDT transfers that new proofs name, without those that Paykit has
    /// [credited](Self::credited). The chain is asked about them next, also for an order that has ended,
    /// so that the seller learns of the money.
    ///
    /// `false`: the payment of one that was declined or canceled can still be undone, and then that
    /// has to be recorded after all.
    pub async fn answered(
        &self,
        creator: &CreatorPubky,
        answers: &[([u8; 32], PaymentRequestLifecycleState)],
        transfers: &[([u8; 32], ProvenTransfer)],
    ) -> Result<bool, PersistenceError> {
        debug_assert!(transfers.iter().all(|(_, transfer)| !transfer.credited));
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let all_recorded = self.record_answers(&mut *tx, creator, answers).await?;
        for (request, transfer) in transfers {
            self.keep_transfer(&mut tx, creator, request, transfer)
                .await?;
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(all_recorded)
    }

    /// A request takes only one proof. If Paykit has credited another one than was recorded first, that
    /// is the one that counts. The order is paid with it at once, and the caller has locked that:
    /// otherwise it would be without a payment for a moment, and could be canceled or expire. A request
    /// that isn't the server's is passed over.
    ///
    /// Paykit may have credited the one recorded first to something else. That still counts, unless
    /// another order of the seller waits for that credit.
    async fn keep_transfer(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        creator: &CreatorPubky,
        request: &[u8; 32],
        transfer: &ProvenTransfer,
    ) -> Result<(), PersistenceError> {
        let creator = self.hash(creator);
        let id: Option<Uuid> = sqlx::query_scalar(
            "SELECT outbox.id FROM outbox JOIN creators ON creators.id = outbox.creator_id
             WHERE creators.creator_lookup_hash = $1 AND outbox.request_hash = $2",
        )
        .bind(creator.as_bytes().as_slice())
        .bind(request.as_slice())
        .fetch_optional(&mut **tx)
        .await
        .map_err(unavailable)?;
        let Some(id) = id else {
            return Ok(());
        };
        let named = self.crypto.signed_transfer_lookup_hash(&transfer.signed);
        let envelope = StoredProof::new(transfer.clone()).seal(&self.crypto, creator, id)?;
        let mut replaced_crediting: Option<(Vec<u8>, Uuid)> = None;
        if transfer.credited {
            // Before the transfer lock, matching `cancel`, `resolve`, and `given`.
            sqlx::query("SELECT 1 FROM outbox WHERE id = $1 FOR UPDATE")
                .bind(id)
                .execute(&mut **tx)
                .await
                .map_err(unavailable)?;
            // Lock any replaced transfer and any deferred resolved claim of this order alongside
            // `named` in sorted order before updating the proof row so concurrent proof
            // replacements or claim promotions never wait for each other.
            let replaced: Option<(Vec<u8>, Uuid, bool, bool)> = sqlx::query_as(
                "SELECT transfer_lookup_hash, creator_id, credited_elsewhere, crediting
                 FROM usdt_proofs JOIN outbox ON outbox.id = outbox_id
                 WHERE outbox_id = $1 AND NOT credited
                   AND transfer_lookup_hash <> $2",
            )
            .bind(id)
            .bind(named.as_bytes().as_slice())
            .fetch_optional(&mut **tx)
            .await
            .map_err(unavailable)?;
            let claimed: Vec<Vec<u8>> = sqlx::query_scalar(
                "SELECT transfer_lookup_hash FROM usdt_resolved_claims WHERE outbox_id = $1",
            )
            .bind(id)
            .fetch_all(&mut **tx)
            .await
            .map_err(unavailable)?;
            let mut transfers = vec![named.as_bytes().as_slice()];
            transfers.extend(
                replaced
                    .iter()
                    .map(|(replaced, _, _, _)| replaced.as_slice()),
            );
            transfers.extend(claimed.iter().map(Vec::as_slice));
            // Always in this order, so that no two wait for each other.
            transfers.sort_unstable();
            transfers.dedup();
            for transfer in transfers {
                StoredProof::lock_transfer(tx, transfer).await?;
            }
            // Only the proof said that Paykit has credited it to something else. If another order of the
            // seller waits for that credit, it keeps the transfer from other sellers, and shows it.
            if let Some((replaced, creator_id, credited_elsewhere, crediting)) = replaced {
                if credited_elsewhere
                    && !StoredProof::waits_for_another_order(tx, &replaced, creator_id, id).await?
                {
                    StoredProof::take_transfer(tx, &replaced, creator_id, None).await?;
                }
                if crediting && !credited_elsewhere {
                    replaced_crediting = Some((replaced, creator_id));
                }
            }
        }
        sqlx::query(
            "INSERT INTO usdt_proofs (outbox_id, transfer_lookup_hash, proof_envelope)
             VALUES ($1, $2, $3)
             ON CONFLICT (outbox_id) DO UPDATE
             SET transfer_lookup_hash = EXCLUDED.transfer_lookup_hash,
                 proof_envelope = EXCLUDED.proof_envelope, pays = FALSE, crediting = FALSE,
                 credited_elsewhere = FALSE, refusals = 0,
                 next_check_at = NOW(), failure_count = 0
             WHERE $4 AND NOT usdt_proofs.credited
               AND usdt_proofs.transfer_lookup_hash <> EXCLUDED.transfer_lookup_hash",
        )
        .bind(id)
        .bind(named.as_bytes().as_slice())
        .bind(envelope.as_bytes())
        .bind(transfer.credited)
        .execute(&mut **tx)
        .await
        .map_err(unavailable)?;
        if let Some((replaced, creator_id)) = replaced_crediting {
            StoredProof::claim_transfer_for_resolved_order(tx, &replaced, creator_id).await?;
        }
        if transfer.credited {
            Self::set_credit(tx, id, true, false).await?;
        }
        Ok(())
    }

    /// Records the transfers that Paykit has credited to these requests of the seller, if there is no
    /// order for them here. They pay no other order then.
    pub async fn take_transfers(
        &self,
        creator: &CreatorPubky,
        credited: &[([u8; 32], ProvenTransfer)],
    ) -> Result<(), PersistenceError> {
        if credited.is_empty() {
            return Ok(());
        }
        let (requests, transfers): (Vec<_>, Vec<_>) = credited
            .iter()
            .map(|(request, transfer)| {
                let named = self.crypto.signed_transfer_lookup_hash(&transfer.signed);
                (request.as_slice(), named.as_bytes().to_vec())
            })
            .unzip();
        // The seller's app tells of all of them each time.
        let new: Vec<(Vec<u8>, Uuid)> = sqlx::query_as(
            "SELECT DISTINCT credit.transfer, creators.id
             FROM UNNEST($2::BYTEA[], $3::BYTEA[]) AS credit(request, transfer), creators
             WHERE creators.creator_lookup_hash = $1
               AND NOT EXISTS (SELECT 1 FROM outbox WHERE request_hash = credit.request)
               AND NOT EXISTS (
                   SELECT 1 FROM usdt_transfers_taken WHERE transfer_lookup_hash = credit.transfer
               )",
        )
        .bind(self.hash(creator).as_bytes().as_slice())
        .bind(requests)
        .bind(transfers)
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        for (transfer, creator_id) in new {
            let mut tx = self.pool.begin().await.map_err(unavailable)?;
            lock_creator(&mut tx, self.hash(creator)).await?;
            StoredProof::lock_transfer(&mut tx, &transfer).await?;
            if !StoredProof::paid_another_seller(&mut tx, &transfer, creator_id).await? {
                StoredProof::take_transfer(&mut tx, &transfer, creator_id, None).await?;
            }
            tx.commit().await.map_err(unavailable)?;
        }
        Ok(())
    }

    async fn record_answers(
        &self,
        database: impl PgExecutor<'_>,
        creator: &CreatorPubky,
        answers: &[([u8; 32], PaymentRequestLifecycleState)],
    ) -> Result<bool, PersistenceError> {
        let (requests, states): (Vec<_>, Vec<_>) = answers
            .iter()
            .map(|(request, state)| (alloy_primitives::hex::encode(request), state.as_str()))
            .unzip();
        sqlx::query_scalar(
            "WITH answers AS (
                 SELECT outbox.id, answer.request, answer.state, outbox.owed,
                        outbox.paid_unproven_at IS NOT NULL
                            AND answer.state <> 'proof_submitted' AS too_late
                 FROM UNNEST($2::TEXT[], $3::TEXT[]) AS answer(request, state)
                 JOIN outbox ON outbox.request_hash = DECODE(answer.request, 'hex')
                 JOIN creators ON creators.id = outbox.creator_id
                 JOIN payment_request_lifecycles lifecycle
                   ON lifecycle.sdk_payment_request_id = answer.request
                 WHERE creators.creator_lookup_hash = $1
                   AND lifecycle.request_state <> answer.state
                   AND NOT (outbox.withdrawn_at IS NOT NULL AND answer.state = 'canceled')
                 ORDER BY outbox.id
                 FOR UPDATE OF outbox
             ), answered AS (
                 UPDATE payment_request_lifecycles lifecycle
                 SET request_state = answers.state, last_event_at = NOW(), updated_at = NOW()
                 FROM answers
                 WHERE lifecycle.sdk_payment_request_id = answers.request AND NOT too_late
                   AND lifecycle.request_state NOT IN ('rejected', 'canceled', 'proof_submitted')
                 RETURNING answers.id, answers.state = 'proof_submitted' AS proven,
                           answers.state = 'canceled' AS canceled
             ), recorded AS (
                 UPDATE outbox
                 SET status = CASE WHEN canceled AND (canceled_at IS NOT NULL
                                                      OR status = 'permanently_failed')
                                   THEN status ELSE 'delivered' END,
                     owed = CASE WHEN proven AND canceled_at IS NULL THEN 'receipt' ELSE owed END,
                     next_attempt_at = CASE WHEN proven THEN NOW() ELSE next_attempt_at END,
                     failure_count = CASE WHEN proven THEN 0 ELSE failure_count END,
                     updated_at = NOW()
                 FROM answered WHERE outbox.id = answered.id
             )
             SELECT NOT EXISTS (SELECT 1 FROM answers WHERE too_late AND owed = 'closing')",
        )
        .bind(self.hash(creator).as_bytes().as_slice())
        .bind(requests)
        .bind(states)
        .fetch_one(database)
        .await
        .map_err(unavailable)
    }

    /// Records which requests the buyer can no longer accept, and which orders can no longer
    /// go out: nobody could pay them any more, or their seller has to connect again. One that is in
    /// use, as while its payment is recorded, is left for the next call.
    pub async fn expire(&self) -> Result<(), PersistenceError> {
        for statement in [
            "UPDATE payment_request_lifecycles
             SET request_state = 'proposal_expired', last_event_at = NOW(), updated_at = NOW()
             WHERE sdk_payment_request_id IN (
                 SELECT sdk_payment_request_id FROM payment_request_lifecycles
                 WHERE request_state = 'proposed' AND proposal_expires_at <= NOW()
                 FOR UPDATE SKIP LOCKED
             )",
            &format!(
                "UPDATE outbox
                 SET status = 'permanently_failed', error_class = '{EXPIRED}', updated_at = NOW()
                 WHERE id IN (
                     SELECT outbox.id FROM outbox
                     JOIN seller_apps ON seller_apps.creator_id = outbox.creator_id
                     WHERE {UNSENT}
                       AND ((seller_apps.stage = 'ended' AND NOT seller_apps.account_due)
                            OR EXISTS (
                                SELECT 1 FROM marketplace_payment_preparations preparation
                                WHERE preparation.id = outbox.marketplace_preparation_id
                                  AND preparation.payment_deadline <= NOW()
                            ) OR EXISTS (
                                SELECT 1 FROM invoices
                                WHERE invoices.id = outbox.invoice_id
                                  AND invoices.payment_deadline <= NOW()
                            ))
                     FOR UPDATE OF outbox SKIP LOCKED
                 )"
            ),
        ] {
            sqlx::query(statement)
                .execute(&self.pool)
                .await
                .map_err(unavailable)?;
        }
        Ok(())
    }

    /// The seller's requests whose buyer is owed something that can be sent now.
    pub async fn owed(&self, creator: &CreatorPubky) -> Result<Vec<OwedRequest>, PersistenceError> {
        let rows = sqlx::query_as(&format!(
            "WITH {PAID_ORDERS}, {OWED_REQUESTS}
             SELECT owed_requests.id, request_hash, owed, canceled, COALESCE(uncredited, FALSE),
                    app_removed
             FROM owed_requests JOIN creators ON creators.id = creator_id
             WHERE creators.creator_lookup_hash = $1
             ORDER BY owed_requests.next_attempt_at, owed_requests.id"
        ))
        .bind(self.hash(creator).as_bytes().as_slice())
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        read_owed(rows)
    }

    /// What this buyer is owed, also if it isn't tried again yet.
    pub(crate) async fn owed_to(
        &self,
        creator: &CreatorPubky,
        buyer: &[u8; 32],
    ) -> Result<Vec<OwedRequest>, PersistenceError> {
        let buyer = identity_lookup_hash(&self.crypto, buyer);
        let rows = sqlx::query_as(&format!(
            "WITH {PAID_ORDERS}, {OWED_REQUESTS}
             SELECT due_requests.id, due_requests.request_hash, due_requests.owed, canceled,
                    COALESCE(uncredited, FALSE), app_removed
             FROM due_requests
             JOIN outbox ON outbox.id = due_requests.id
             JOIN creators ON creators.id = outbox.creator_id
             LEFT JOIN invoices invoice ON invoice.id = outbox.invoice_id
             LEFT JOIN marketplace_payment_preparations preparation
                    ON preparation.id = outbox.marketplace_preparation_id
             WHERE creators.creator_lookup_hash = $1
               AND COALESCE(invoice.reader_lookup_hash, preparation.reader_lookup_hash) = $2"
        ))
        .bind(self.hash(creator).as_bytes().as_slice())
        .bind(buyer.as_bytes().as_slice())
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        read_owed(rows)
    }

    /// The requests of canceled and paid orders and of drained locks that may still wait in this `app`
    /// of a seller for this buyer, each with its message once that is known. `None` instead of a request
    /// stands for one that can't be canceled yet: it may have gone out, which has to be found out first,
    /// or its payment has been seen but is in no block, and may still be undone, or that was undone a
    /// moment ago and [`Self::end_outdated`] comes first. One that nobody can pay any more doesn't count,
    /// nor does an outdated one if the app can never tell what became of it: that one stays open. A paid
    /// one does count then: its request can still wait in the app, and would ask its buyer to pay again.
    pub async fn ended_undelivered(
        &self,
        app: Uuid,
        buyer: &[u8; 32],
    ) -> Result<Vec<(Option<String>, Option<OwedRequest>)>, PersistenceError> {
        let buyer = identity_lookup_hash(&self.crypto, buyer);
        let rows: Vec<EndedRow> = sqlx::query_as(&format!(
            "WITH {OPEN_REQUESTS}, {PAID_ORDERS}
             SELECT outbox.message_id, outbox.id, outbox.request_hash, outbox.owed, {WITHDRAWN}
             FROM open_orders
             JOIN outbox ON outbox.id = open_orders.id
             WHERE outbox.seller_app_id = $1 AND buyer = $2
               AND (outbox.status IN ('sent', 'waiting_for_buyer')
                        AND (outbox.owed IN ('cancellation', 'closing')
                             OR outbox.id IN (SELECT id FROM open_requests)
                                 AND outbox.paid_unproven_at IS NULL
                                 AND (outbox.outdated OR {PAYMENT_SEEN}))
                    OR {UNCLEAR} AND ({WITHDRAWN} OR {PAYMENT_SEEN})
                    OR {UNDECIDED} AND outbox.outdated)"
        ))
        .bind(app)
        .bind(buyer.as_bytes().as_slice())
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        rows.into_iter()
            .map(|(message, id, hash, owed, canceled)| {
                Ok((
                    message,
                    OwedRequest::read((id, hash, owed, canceled, false, false))?,
                ))
            })
            .collect()
    }

    /// Records that a request that was paid without a proof is being closed. From here on its
    /// buyer can no longer pay it, whatever becomes of the payment. `false`: the payment is in no
    /// block any more, or there is a proof. `None`, and nothing recorded, if a later opening than
    /// `store` has taken over the seller's app.
    pub async fn close(
        &self,
        store: &SellerAppStore,
        request: &mut OwedRequest,
    ) -> Result<Option<bool>, PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let closing = sqlx::query(&format!(
            "WITH {PAID_ORDERS}, {OWED_REQUESTS}
             UPDATE outbox SET owed = 'cancellation', updated_at = NOW()
             WHERE id = $1 AND owed = 'closing' AND id IN (SELECT id FROM due_requests)"
        ))
        .bind(request.id)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        request.owed = Owed::Cancellation;
        let closing = closing.rows_affected() == 1;
        Ok(store.commit_changes(tx).await?.then_some(closing))
    }

    /// Records that the receipt for an order is being made. From here on its buyer may have it,
    /// whatever becomes of the payment, so the order can't be canceled any more. `false`: the
    /// payment is in no block any more, or no receipt is owed. `None`, and nothing recorded, if a
    /// later opening than `store` has taken over the seller's app.
    pub async fn issue_receipt(
        &self,
        store: &SellerAppStore,
        request: &OwedRequest,
    ) -> Result<Option<bool>, PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let issuing = sqlx::query(&format!(
            "WITH {PAID_ORDERS}, {OWED_REQUESTS}
             UPDATE outbox SET receipted_at = COALESCE(receipted_at, NOW()), updated_at = NOW()
             WHERE id = $1 AND owed = 'receipt' AND id IN (SELECT id FROM due_requests)"
        ))
        .bind(request.id)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        let issuing = issuing.rows_affected() == 1;
        Ok(store.commit_changes(tx).await?.then_some(issuing))
    }

    /// Records that a buyer has no receipt after all, although [`Self::issue_receipt`] said so. If
    /// it is `over`, they are owed none any more. `false`, and nothing recorded, if a later opening
    /// than `store` has taken over the seller's app.
    pub async fn no_receipt(
        &self,
        store: &SellerAppStore,
        request: &OwedRequest,
        over: bool,
    ) -> Result<bool, PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        sqlx::query(
            "UPDATE outbox
             SET receipted_at = NULL, owed = CASE WHEN NOT $2 THEN owed END, updated_at = NOW()
             WHERE id = $1 AND owed = 'receipt'",
        )
        .bind(request.id)
        .bind(over)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        store.commit_changes(tx).await
    }

    /// Records that Paykit is asked now to credit a USDT transfer to its order. From here on it may
    /// have done so, until something shows how that ended. `false`: the transfer doesn't pay the order
    /// any more, or it isn't known yet how an earlier try with it ended, for this order or another, or
    /// whether it has paid a seller who still has to be restored.
    pub async fn start_credit(&self, request: &OwedRequest) -> Result<bool, PersistenceError> {
        if self.awaits_restore(request).await? {
            return Ok(false);
        }
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let starts = Self::set_credit(&mut tx, request.id, false, true).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(starts)
    }

    /// Whether another seller still has to be restored who takes USDT at the address of this order:
    /// only their app knows what they were paid for after the copy of the database was made. They may
    /// never come back, so once the server no longer waits for a proof of the order either, it is
    /// left to its seller.
    async fn awaits_restore(&self, request: &OwedRequest) -> Result<bool, PersistenceError> {
        let apps = SellerApps::new(&self.pool, Arc::clone(&self.crypto));
        let addresses = apps.usdt_addresses_to_restore().await?;
        if addresses.is_empty() {
            return Ok(false);
        }
        let (envelope, named, creator, counts): (Vec<u8>, Vec<u8>, Vec<u8>, bool) = sqlx::query_as(
            "SELECT proof.proof_envelope, proof.transfer_lookup_hash,
                    creators.creator_lookup_hash, (outbox.usdt_proof_until > NOW()) IS TRUE
             FROM usdt_proofs proof
             JOIN outbox ON outbox.id = proof.outbox_id
             JOIN creators ON creators.id = outbox.creator_id
             WHERE proof.outbox_id = $1",
        )
        .bind(request.id)
        .fetch_one(&self.pool)
        .await
        .map_err(unavailable)?;
        let creator = creator.as_slice().try_into().map(LookupHash::from_bytes);
        let creator = creator.map_err(|_| PersistenceError::CorruptOrMissing)?;
        let proof = StoredProof::open(&self.crypto, creator, request.id, envelope, &named)?;
        let to = proof.transfer.map(|transfer| transfer.recipient);
        let waits = to.is_some_and(|to| addresses.contains(&to));
        if waits && !counts {
            self.given(request, false).await?;
        }
        Ok(waits)
    }

    /// Records that Paykit has credited these USDT transfers to the orders of the requests, which makes
    /// the orders paid, unless a transfer has already paid another seller with the same address.
    pub async fn credited(
        &self,
        creator: &CreatorPubky,
        transfers: &[([u8; 32], ProvenTransfer)],
    ) -> Result<(), PersistenceError> {
        if transfers.is_empty() {
            return Ok(());
        }
        let requests: Vec<_> = transfers.iter().map(|(request, _)| &request[..]).collect();
        // The seller's app tells of all of them each time.
        let unpaid: Vec<(Vec<u8>, Uuid)> = sqlx::query_as(
            "SELECT outbox.request_hash, outbox.id
             FROM outbox JOIN creators ON creators.id = outbox.creator_id
             WHERE creators.creator_lookup_hash = $1 AND outbox.request_hash = ANY($2)
               AND NOT EXISTS (
                   SELECT 1 FROM usdt_proofs WHERE outbox_id = outbox.id AND credited
               )",
        )
        .bind(self.hash(creator).as_bytes().as_slice())
        .bind(requests)
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        let unpaid: HashMap<_, _> = unpaid.into_iter().collect();
        for (request, transfer) in transfers {
            let Some(id) = unpaid.get(request.as_slice()) else {
                continue;
            };
            let mut tx = self.pool.begin().await.map_err(unavailable)?;
            lock_creator(&mut tx, self.hash(creator)).await?;
            // A cancellation or a drain holds this lock too, so one of the two sees the other.
            lock_order_of(&mut tx, *id).await?;
            self.keep_transfer(&mut tx, creator, request, transfer)
                .await?;
            tx.commit().await.map_err(unavailable)?;
        }
        Ok(())
    }

    /// Records for the requests with a USDT proof whether the seller's app has a receipt for them:
    /// from a try whose end wasn't clear, or from another app of the seller. An order that has none
    /// stays unpaid, and so does a canceled one, but its transfer pays no other order then. One whose
    /// transfer has paid another seller is left alone.
    pub async fn settle_credits(
        &self,
        creator: &CreatorPubky,
        credits: &[([u8; 32], bool)],
    ) -> Result<(), PersistenceError> {
        if credits.is_empty() {
            return Ok(());
        }
        let (requests, credited): (Vec<_>, Vec<_>) = credits
            .iter()
            .map(|(request, credited)| (request.as_slice(), *credited))
            .unzip();
        let lost = paid_another("proof.transfer_lookup_hash", "outbox.creator_id");
        let blocked = credit_blocked_by_resolution(
            "proof.transfer_lookup_hash",
            "outbox.creator_id",
            "outbox.id",
        );
        let settled: Vec<(Uuid, bool)> = sqlx::query_as(&format!(
            "SELECT outbox.id, settled.credited
             FROM UNNEST($2::BYTEA[], $3::BOOLEAN[]) AS settled(request, credited)
             JOIN outbox ON outbox.request_hash = settled.request
             JOIN creators ON creators.id = outbox.creator_id
             JOIN usdt_proofs proof ON proof.outbox_id = outbox.id
             WHERE creators.creator_lookup_hash = $1 AND NOT proof.credited
               AND CASE WHEN outbox.canceled_at IS NULL
                        THEN proof.crediting OR settled.credited AND NOT ({lost})
                             AND (outbox.receipted_at IS NULL
                                  OR outbox.owed = 'receipt'
                                  OR NOT ({blocked}))
                        ELSE settled.credited AND NOT ({lost}) AND (
                            NOT ({blocked}) AND NOT EXISTS (
                                SELECT 1 FROM usdt_transfers_taken taken
                                WHERE taken.transfer_lookup_hash = proof.transfer_lookup_hash
                                  AND taken.outbox_id IS NOT NULL
                            ) OR outbox.receipted_at IS NULL AND ({blocked})
                        )
                   END"
        ))
        .bind(self.hash(creator).as_bytes().as_slice())
        .bind(requests)
        .bind(credited)
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        for (id, credited) in settled {
            let mut tx = self.pool.begin().await.map_err(unavailable)?;
            lock_creator_of(&mut tx, id).await?;
            Self::set_credit(&mut tx, id, credited, false).await?;
            tx.commit().await.map_err(unavailable)?;
        }
        Ok(())
    }

    /// `false` if that isn't recorded: the order is canceled or has its credit, the credit can't start
    /// now, or the transfer has already paid another seller.
    async fn set_credit(
        tx: &mut Transaction<'_, Postgres>,
        id: Uuid,
        credited: bool,
        starts: bool,
    ) -> Result<bool, PersistenceError> {
        // A cancellation or a drain holds this lock too, so one of the two sees the other.
        lock_order_of(tx, id).await?;
        let (transfer, creator_id) = if credited {
            // Before the transfer lock, matching `cancel`, `resolve`, and `given`.
            sqlx::query("SELECT 1 FROM outbox WHERE id = $1 FOR UPDATE")
                .bind(id)
                .execute(&mut **tx)
                .await
                .map_err(unavailable)?;
            lock_transfer_and_claims_of(tx, id).await?
        } else {
            lock_transfer_of(tx, id).await?
        };
        // Neither does the order count with that, nor does a canceled one show it. Its own credit no
        // longer matters, so nothing waits for that.
        if credited && StoredProof::paid_another_seller(tx, &transfer, creator_id).await? {
            sqlx::query(
                "UPDATE usdt_proofs SET pays = FALSE, crediting = FALSE WHERE outbox_id = $1",
            )
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(unavailable)?;
            StoredProof::clear_resolved_claims(tx, &transfer).await?;
            return Ok(false);
        }
        // Another resolved order of the same seller already owns this transfer, or this order
        // itself is resolved as `refunded`: do not mark it credited, but record that Paykit issued
        // a receipt so the seller can decide on it and the order cannot be canceled.
        if credited {
            let taken_by_other =
                StoredProof::taken_by_other_resolved_order(tx, &transfer, creator_id, id).await?;
            let own_refunded = !taken_by_other && StoredProof::is_refunded_order(tx, id).await?;
            if taken_by_other || own_refunded {
                let proof_cleared = sqlx::query(
                    "UPDATE usdt_proofs SET pays = FALSE, crediting = FALSE
                     WHERE outbox_id = $1 AND (pays OR crediting)",
                )
                .bind(id)
                .execute(&mut **tx)
                .await
                .map_err(unavailable)?
                .rows_affected()
                    > 0;
                if own_refunded {
                    StoredProof::take_transfer_if_unused(tx, &transfer, creator_id, id, false)
                        .await?;
                }
                let newly_receipted = sqlx::query(
                    "UPDATE outbox
                     SET receipted_at = NOW(),
                         owed = CASE WHEN owed = 'receipt' THEN NULL ELSE owed END,
                         updated_at = NOW()
                     WHERE id = $1 AND receipted_at IS NULL",
                )
                .bind(id)
                .execute(&mut **tx)
                .await
                .map_err(unavailable)?
                .rows_affected()
                    > 0;
                if !newly_receipted {
                    sqlx::query(
                        "UPDATE outbox
                         SET owed = NULL, updated_at = NOW()
                         WHERE id = $1 AND owed = 'receipt'",
                    )
                    .bind(id)
                    .execute(&mut **tx)
                    .await
                    .map_err(unavailable)?;
                }
                if proof_cleared || newly_receipted {
                    if taken_by_other {
                        tracing::warn!(
                            event = "usdt_credit_refused_resolved_transfer",
                            "Refused USDT credit because the transfer belongs to another resolved order"
                        );
                    } else {
                        tracing::warn!(
                            event = "usdt_credit_refused_refunded_order",
                            "Refused USDT credit because the order is resolved as refunded"
                        );
                    }
                }
                return Ok(false);
            }
        }
        if starts && StoredProof::is_refunded_order(tx, id).await? {
            sqlx::query("UPDATE usdt_proofs SET pays = FALSE WHERE outbox_id = $1 AND pays")
                .bind(id)
                .execute(&mut **tx)
                .await
                .map_err(unavailable)?;
            return Ok(false);
        }
        let changed = sqlx::query(
            "UPDATE usdt_proofs proof
             SET credited = $2,
                 crediting = $3,
                 next_check_at = CASE WHEN $2 AND NOT proof.pays AND proof.next_check_at IS NULL
                                      THEN NOW()
                                      ELSE proof.next_check_at END,
                 failure_count = CASE WHEN $2 AND NOT proof.pays AND proof.next_check_at IS NULL
                                      THEN 0
                                      ELSE proof.failure_count END
             FROM outbox
             WHERE outbox.id = outbox_id AND outbox_id = $1
               AND canceled_at IS NULL AND NOT credited
               AND (NOT $3 OR (pays
                   AND NOT EXISTS (
                       SELECT 1 FROM marketplace_payment_preparations preparation
                       WHERE preparation.id = outbox.marketplace_preparation_id
                         AND preparation.business_outcome = 'refunded'
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM usdt_proofs other JOIN outbox theirs ON theirs.id = other.outbox_id
                       WHERE other.transfer_lookup_hash = proof.transfer_lookup_hash
                         AND (other.crediting OR theirs.creator_id <> outbox.creator_id
                              AND (other.credited OR other.credited_elsewhere OR other.refusals > 0))
                   )))",
        )
        .bind(id)
        .bind(credited)
        .bind(starts)
        .execute(&mut **tx)
        .await
        .map_err(unavailable)?;
        let changed = changed.rows_affected() == 1;
        if changed && credited {
            // The payment came in time, however late its credit is. An invoice of Locks says that
            // itself, for the drains.
            sqlx::query(
                "UPDATE invoices
                 SET first_amount_matched_observed_at =
                         LEAST(first_amount_matched_observed_at, payment_deadline, NOW()),
                     payment_expired_at = NULL, updated_at = NOW()
                 FROM outbox WHERE outbox.id = $1 AND invoices.id = outbox.invoice_id",
            )
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(unavailable)?;
            // The seller's Bitkit doesn't ask whether an order of another seller with the same
            // address waits for the transfer. That one no longer gets it, also if its credit has
            // just started: Paykit still asks the server whether the transfer pays it.
            sqlx::query(
                "UPDATE usdt_proofs other SET pays = FALSE
                 FROM usdt_proofs proof JOIN outbox ours ON ours.id = proof.outbox_id, outbox theirs
                 WHERE proof.outbox_id = $1 AND theirs.id = other.outbox_id
                   AND other.transfer_lookup_hash = proof.transfer_lookup_hash
                   AND theirs.creator_id <> ours.creator_id",
            )
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(unavailable)?;
            StoredProof::clear_resolved_claims_for_credited(tx, &transfer, id).await?;
        } else if credited {
            let canceled: bool =
                sqlx::query_scalar("SELECT canceled_at IS NOT NULL FROM outbox WHERE id = $1")
                    .bind(id)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(unavailable)?;
            if canceled {
                StoredProof::take_transfer(tx, &transfer, creator_id, Some(id)).await?;
            }
        } else if changed && !starts {
            StoredProof::claim_transfer_for_resolved_order(tx, &transfer, creator_id).await?;
        }
        Ok(changed)
    }

    /// Records that a buyer has got what they were owed, or never gets it. `elsewhere`: Paykit has
    /// credited their USDT transfer to something else, which counts unless it has already paid another
    /// seller with the same address.
    pub async fn given(
        &self,
        request: &OwedRequest,
        mut elsewhere: bool,
    ) -> Result<(), PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        if elsewhere || request.uncredited {
            lock_creator_of(&mut tx, request.id).await?;
        }
        if elsewhere {
            lock_order_of(&mut tx, request.id).await?;
        }
        // Before the proof, as a cancellation does.
        give_no_more(&mut *tx, request).await?;
        let locked_transfer = if elsewhere || request.uncredited {
            let (transfer, creator_id) = lock_transfer_of(&mut tx, request.id).await?;
            if elsewhere {
                elsewhere =
                    !StoredProof::paid_another_seller(&mut tx, &transfer, creator_id).await?;
            }
            Some((transfer, creator_id))
        } else {
            None
        };
        // A credit would have ended `crediting`.
        let cleared_crediting: Option<bool> = sqlx::query_scalar(
            "WITH prior AS (
                 SELECT crediting FROM usdt_proofs WHERE outbox_id = $1 AND NOT credited
             )
             UPDATE usdt_proofs
             SET crediting = FALSE, refusals = CASE WHEN crediting THEN $2 ELSE refusals END,
                 credited_elsewhere = credited_elsewhere OR $3
             WHERE outbox_id = $1 AND NOT credited
             RETURNING (SELECT crediting FROM prior)",
        )
        .bind(request.id)
        .bind(CREDIT_REFUSALS)
        .bind(elsewhere)
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        if let Some((transfer, creator_id)) = locked_transfer {
            if elsewhere {
                StoredProof::clear_resolved_claims(&mut tx, &transfer).await?;
            } else if cleared_crediting == Some(true) {
                StoredProof::claim_transfer_for_resolved_order(&mut tx, &transfer, creator_id)
                    .await?;
            }
        }
        tx.commit().await.map_err(unavailable)
    }

    /// Records that Paykit doesn't credit the payment of a request, although it could ask the
    /// seller's Dispatch, or doesn't know the request. That can pass, so it is asked again, unless it
    /// is `over`, and for a USDT transfer until it has refused nine times. `false`, and nothing
    /// recorded, if a later opening than `store` has taken over the seller's app: this one may not
    /// know the request.
    pub async fn refused(
        &self,
        store: &SellerAppStore,
        request: &OwedRequest,
        mut over: bool,
    ) -> Result<bool, PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        if request.uncredited {
            lock_creator_of(&mut tx, request.id).await?;
            // Before the proof, as a cancellation does.
            sqlx::query("SELECT 1 FROM outbox WHERE id = $1 FOR UPDATE")
                .bind(request.id)
                .execute(&mut *tx)
                .await
                .map_err(unavailable)?;
            let (transfer, creator_id) = lock_transfer_of(&mut tx, request.id).await?;
            let refusals: i32 = sqlx::query_scalar(
                "UPDATE usdt_proofs SET refusals = refusals + 1, crediting = FALSE
                 WHERE outbox_id = $1 RETURNING refusals",
            )
            .bind(request.id)
            .fetch_one(&mut *tx)
            .await
            .map_err(unavailable)?;
            over |= refusals >= CREDIT_REFUSALS;
            StoredProof::claim_transfer_for_resolved_order(&mut tx, &transfer, creator_id).await?;
        }
        if over {
            give_no_more(&mut *tx, request).await?;
        } else {
            put_off(&mut *tx, request).await?;
        }
        store.commit_changes(tx).await
    }

    /// Tries again to give a buyer what they are owed: after ten seconds, then each time after
    /// twice as long, up to an hour. `false`, and nothing recorded, if a later opening than `store`
    /// has taken over the seller's app.
    pub async fn give_later(
        &self,
        store: &SellerAppStore,
        request: &OwedRequest,
    ) -> Result<bool, PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        put_off(&mut *tx, request).await?;
        store.commit_changes(tx).await
    }

    /// Ends the pauses of the seller's orders whose buyer couldn't be given what they are owed. After
    /// another failure they go on as before. An order keeps its pause if Paykit has refused to credit
    /// its payment: that is asked nine times at most, and the pauses give the trouble time to pass.
    pub(crate) async fn try_now(&self, creator: &CreatorPubky) -> Result<(), PersistenceError> {
        sqlx::query(
            "UPDATE outbox SET next_attempt_at = NOW(), updated_at = NOW()
             WHERE id IN (
                 SELECT outbox.id FROM outbox JOIN creators ON creators.id = outbox.creator_id
                 WHERE creators.creator_lookup_hash = $1
                   AND outbox.owed IS NOT NULL AND outbox.failure_count > 0
                   AND NOT EXISTS (
                       SELECT 1 FROM usdt_proofs
                       WHERE outbox_id = outbox.id AND NOT credited AND refusals > 0
                   )
                 ORDER BY outbox.id FOR UPDATE OF outbox
             )",
        )
        .bind(self.hash(creator).as_bytes().as_slice())
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(unavailable)
    }

    /// Records that what a buyer is owed is being sent, so that nobody tries the same meanwhile. After
    /// a minute they do, because the server may have stopped. `false`, and nothing recorded, if a later
    /// opening than `store` has taken over the seller's app.
    pub(crate) async fn being_given(
        &self,
        store: &SellerAppStore,
        request: &OwedRequest,
    ) -> Result<bool, PersistenceError> {
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        sqlx::query(
            "UPDATE outbox SET next_attempt_at = NOW() + INTERVAL '1 minute', updated_at = NOW()
             WHERE id = $1 AND owed = $2",
        )
        .bind(request.id)
        .bind(request.owed.as_str())
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        store.commit_changes(tx).await
    }

    /// Whether the buyer of one of the seller's orders can still answer or pay, or send the proof
    /// of a payment, or is owed something, or it is unclear whether they have the request.
    pub async fn has_work(&self, creator: &CreatorPubky) -> Result<bool, PersistenceError> {
        sqlx::query_scalar(&format!(
            "WITH {OPEN_REQUESTS}, {AWAITED_PROOFS}, {PAID_ORDERS}, {OWED_REQUESTS}
             SELECT EXISTS (
                 SELECT 1 FROM open_requests JOIN creators ON creators.id = creator_id
                 WHERE creators.creator_lookup_hash = $1
             ) OR EXISTS (
                 SELECT 1 FROM awaited_proofs JOIN creators ON creators.id = creator_id
                 WHERE creators.creator_lookup_hash = $1
             ) OR EXISTS (
                 SELECT 1 FROM owed_requests JOIN creators ON creators.id = creator_id
                 WHERE creators.creator_lookup_hash = $1
             ) OR EXISTS (
                 SELECT 1 FROM outbox JOIN creators ON creators.id = outbox.creator_id
                 WHERE creators.creator_lookup_hash = $1 AND {UNDECIDED}
             )"
        ))
        .bind(self.hash(creator).as_bytes().as_slice())
        .fetch_one(&self.pool)
        .await
        .map_err(unavailable)
    }

    /// The apps of the sellers for whom [`Self::has_work`] holds.
    pub async fn apps_with_work(&self) -> Result<Vec<Uuid>, PersistenceError> {
        sqlx::query_scalar(&format!(
            "WITH {OPEN_REQUESTS}, {AWAITED_PROOFS}, {PAID_ORDERS}, {OWED_REQUESTS}
             SELECT id FROM seller_apps
             WHERE stage = 'ready'
               AND (creator_id IN (SELECT creator_id FROM open_requests)
                    OR creator_id IN (SELECT creator_id FROM awaited_proofs)
                    OR creator_id IN (SELECT creator_id FROM owed_requests)
                    OR creator_id IN (SELECT outbox.creator_id FROM outbox WHERE {UNDECIDED}))"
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

/// Locks the seller row in key-share mode before order/outbox/transfer locks, matching
/// `prepare`, `activate`, `resolve`, and `cancel`, so any subsequent `INSERT INTO
/// usdt_transfers_taken` foreign-key check on `creators(id)` follows canonical lock order.
async fn lock_creator(
    tx: &mut Transaction<'_, Postgres>,
    creator: LookupHash,
) -> Result<(), PersistenceError> {
    sqlx::query("SELECT 1 FROM creators WHERE creator_lookup_hash = $1 FOR KEY SHARE")
        .bind(creator.as_bytes().as_slice())
        .execute(&mut **tx)
        .await
        .map(|_| ())
        .map_err(unavailable)
}

/// As [`lock_creator`], for the seller of `request`.
async fn lock_creator_of(
    tx: &mut Transaction<'_, Postgres>,
    request: Uuid,
) -> Result<(), PersistenceError> {
    sqlx::query(
        "SELECT 1 FROM creators
         WHERE id = (SELECT creator_id FROM outbox WHERE id = $1)
         FOR KEY SHARE",
    )
    .bind(request)
    .execute(&mut **tx)
    .await
    .map(|_| ())
    .map_err(unavailable)
}

/// Locks orders as the observer does before it records their payments. Their requests come after
/// that.
async fn lock_orders(
    tx: &mut Transaction<'_, Postgres>,
    orders: &[Uuid],
) -> Result<(), PersistenceError> {
    for rows in [
        "SELECT 1 FROM marketplace_settlements WHERE preparation_id = ANY($1)
         ORDER BY preparation_id FOR UPDATE",
        "SELECT 1 FROM invoices WHERE id = ANY($1) ORDER BY id FOR UPDATE",
    ] {
        sqlx::query(rows)
            .bind(orders)
            .execute(&mut **tx)
            .await
            .map_err(unavailable)?;
    }
    Ok(())
}

/// Locks the order of this request, which comes before the request itself.
async fn lock_order_of(
    tx: &mut Transaction<'_, Postgres>,
    request: Uuid,
) -> Result<Uuid, PersistenceError> {
    let order = sqlx::query_scalar(
        "SELECT COALESCE(marketplace_preparation_id, invoice_id) FROM outbox WHERE id = $1",
    )
    .bind(request)
    .fetch_one(&mut **tx)
    .await
    .map_err(unavailable)?;
    lock_orders(tx, &[order]).await?;
    Ok(order)
}

/// Locks the transfer that the buyer's proof for this request names, after its order. Returns the
/// transfer, and the seller of the request.
async fn lock_transfer_of(
    tx: &mut Transaction<'_, Postgres>,
    request: Uuid,
) -> Result<(Vec<u8>, Uuid), PersistenceError> {
    let named: (Vec<u8>, Uuid) = sqlx::query_as(
        "SELECT transfer_lookup_hash, creator_id
         FROM usdt_proofs JOIN outbox ON outbox.id = outbox_id WHERE outbox_id = $1",
    )
    .bind(request)
    .fetch_one(&mut **tx)
    .await
    .map_err(unavailable)?;
    StoredProof::lock_transfer(tx, &named.0).await?;
    Ok(named)
}

async fn lock_transfer_and_claims_of(
    tx: &mut Transaction<'_, Postgres>,
    request: Uuid,
) -> Result<(Vec<u8>, Uuid), PersistenceError> {
    let named: (Vec<u8>, Uuid) = sqlx::query_as(
        "SELECT transfer_lookup_hash, creator_id
         FROM usdt_proofs JOIN outbox ON outbox.id = outbox_id WHERE outbox_id = $1",
    )
    .bind(request)
    .fetch_one(&mut **tx)
    .await
    .map_err(unavailable)?;
    let claimed: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT transfer_lookup_hash FROM usdt_resolved_claims WHERE outbox_id = $1",
    )
    .bind(request)
    .fetch_all(&mut **tx)
    .await
    .map_err(unavailable)?;
    let mut transfers = vec![named.0.as_slice()];
    transfers.extend(claimed.iter().map(Vec::as_slice));
    transfers.sort_unstable();
    transfers.dedup();
    for transfer in transfers {
        StoredProof::lock_transfer(tx, transfer).await?;
    }
    Ok(named)
}

/// Locks the requests of orders whose payments are recorded together, in the order in which the
/// buyers' answers lock them. Otherwise the two could wait for each other.
pub(super) async fn lock_requests(
    tx: &mut Transaction<'_, Postgres>,
    orders: &[Uuid],
) -> Result<(), PersistenceError> {
    sqlx::query(
        "SELECT 1 FROM outbox
         WHERE (marketplace_preparation_id = ANY($1) OR invoice_id = ANY($1))
           AND request_hash IS NOT NULL
         ORDER BY id FOR UPDATE",
    )
    .bind(orders)
    .execute(&mut **tx)
    .await
    .map(|_| ())
    .map_err(unavailable)
}

/// Notes a change of an order's payments. If the order is paid now, and its buyer has neither
/// declined it nor sent a proof, the payment stands for their acceptance, and the request is
/// closed, so that nobody pays it again. If their app did pay, its proof still counts after that.
///
/// If no payment is left that pays the order, and its request isn't closed yet, the buyer can pay
/// or decline it again, unless it has been withdrawn. It stays accepted.
pub(super) async fn note_payment(
    tx: &mut Transaction<'_, Postgres>,
    order: Uuid,
) -> Result<(), PersistenceError> {
    let accept = format!(
        "WITH {PAID_ORDERS}, paid AS (
             SELECT id, request_hash FROM outbox
             WHERE (marketplace_preparation_id = $1 OR invoice_id = $1)
               AND request_hash IS NOT NULL
               AND canceled_at IS NULL AND paid_unproven_at IS NULL
               AND EXISTS (SELECT 1 FROM paid_orders WHERE order_id = $1)
             FOR UPDATE
         ), accepted AS (
             UPDATE payment_request_lifecycles lifecycle
             SET request_state = 'accepted', last_event_at = NOW(), updated_at = NOW()
             FROM paid
             WHERE lifecycle.sdk_payment_request_id = ENCODE(paid.request_hash, 'hex')
               AND lifecycle.request_state IN ('proposed', 'proposal_expired', 'accepted')
             RETURNING paid.id
         )
         UPDATE outbox
         SET paid_unproven_at = NOW(), owed = 'closing',
             next_attempt_at = NOW(), failure_count = 0, updated_at = NOW()
         FROM accepted WHERE outbox.id = accepted.id"
    );
    let undo = format!(
        "WITH {PAID_ORDERS}
         UPDATE outbox
         SET paid_unproven_at = NULL, updated_at = NOW(),
             owed = CASE WHEN withdrawn_at IS NOT NULL THEN 'cancellation' END
         WHERE (marketplace_preparation_id = $1 OR invoice_id = $1) AND owed = 'closing'
           AND NOT EXISTS (SELECT 1 FROM timely_payments WHERE order_id = $1)"
    );
    for change in [accept, undo] {
        sqlx::query(&change)
            .bind(order)
            .execute(&mut **tx)
            .await
            .map_err(unavailable)?;
    }
    Ok(())
}

async fn give_no_more(
    database: impl PgExecutor<'_>,
    request: &OwedRequest,
) -> Result<(), PersistenceError> {
    sqlx::query("UPDATE outbox SET owed = NULL, updated_at = NOW() WHERE id = $1 AND owed = $2")
        .bind(request.id)
        .bind(request.owed.as_str())
        .execute(database)
        .await
        .map(|_| ())
        .map_err(unavailable)
}

/// The next try to give a buyer what they are owed comes later, see [`SellerRequests::give_later`].
async fn put_off(
    database: impl PgExecutor<'_>,
    request: &OwedRequest,
) -> Result<(), PersistenceError> {
    sqlx::query(
        "UPDATE outbox
         SET next_attempt_at = NOW() + LEAST(
                 INTERVAL '10 seconds' * POWER(2, LEAST(failure_count, 10)),
                 INTERVAL '1 hour'
             ),
             failure_count = failure_count + 1, updated_at = NOW()
         WHERE id = $1 AND owed = $2",
    )
    .bind(request.id)
    .bind(request.owed.as_str())
    .execute(database)
    .await
    .map(|_| ())
    .map_err(unavailable)
}

fn read_owed(rows: Vec<OwedRow>) -> Result<Vec<OwedRequest>, PersistenceError> {
    rows.into_iter()
        .map(|row| OwedRequest::read(row)?.ok_or(PersistenceError::CorruptOrMissing))
        .collect()
}

fn unavailable<E>(_: E) -> PersistenceError {
    PersistenceError::Unavailable
}

fn corrupt<E>(_: E) -> PersistenceError {
    PersistenceError::CorruptOrMissing
}
