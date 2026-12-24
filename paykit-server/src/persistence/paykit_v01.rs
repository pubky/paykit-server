//! What a database from Paykit v0.1 needs besides SQL, because it is encrypted.

use serde::Deserialize;
use sqlx::{PgConnection, Postgres, Transaction};
use time::OffsetDateTime;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    PersistenceError,
    bitcoin_orders::PAID_ORDERS,
    invoices::InvoicePaymentRecordV1,
    marketplace_preparations::LATE_USDT_PROOF,
    seller_apps::{CreatorRow, SELLER_VERSION, StoredSeller},
    usdt_attempts::{ProposalTimes, ReceiptOwner},
};
use crate::{
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    domain::receiving::{BitcoinAccount, UsdtAddress},
    usdt::payment_window_start,
};

/// What the server stored about a seller, with the secrets of their app.
#[derive(Deserialize)]
struct OldSeller {
    version: u8,
    creator: String,
    _session: Zeroizing<String>,
    _identity: Zeroizing<[u8; 32]>,
    _key_generation: u64,
    bitcoin_account: Option<BitcoinAccount>,
    usdt_address: Option<UsdtAddress>,
}

#[derive(sqlx::FromRow)]
struct OpenOrder {
    id: Uuid,
    is_invoice: bool,
    creator_lookup_hash: Vec<u8>,
    payment_record_envelope: Vec<u8>,
    starts_at: OffsetDateTime,
    payment_deadline: OffsetDateTime,
}

/// A USDT transfer that the server found.
#[derive(Deserialize)]
struct Transfer {
    _identity: String,
    amount: u64,
    timestamp: OffsetDateTime,
}

/// Keeps where each seller's money goes, and deletes the secrets of their old app. They have to
/// connect again.
pub(super) async fn convert_sellers(
    database: &mut PgConnection,
    crypto: &Crypto,
) -> Result<(), PersistenceError> {
    let sellers: Vec<CreatorRow> =
        sqlx::query_as("SELECT id, creator_lookup_hash, credential_envelope FROM creators")
            .fetch_all(&mut *database)
            .await
            .map_err(unavailable)?;
    for row in sellers {
        let hash = row.lookup_hash()?;
        let context = EnvelopeContext::creator_credentials(hash, row.id);
        let envelope = EncryptedEnvelope::from_bytes(row.credential_envelope);
        let old = Zeroizing::new(crypto.decrypt(&context, &envelope).map_err(corrupt)?);
        if old.first() == Some(&SELLER_VERSION) {
            continue;
        }
        let old: OldSeller = postcard::from_bytes(&old).map_err(corrupt)?;
        if old.version != 1 || crypto.lookup_hash(old.creator.as_bytes()) != hash {
            return Err(PersistenceError::CorruptOrMissing);
        }
        let seller = StoredSeller {
            version: SELLER_VERSION,
            creator: old.creator,
            label: String::new(),
            bitcoin_account: old.bitcoin_account,
            usdt_address: old.usdt_address,
        };
        let seller = Zeroizing::new(postcard::to_allocvec(&seller).map_err(corrupt)?);
        let envelope = crypto.encrypt(&context, &seller).map_err(corrupt)?;
        sqlx::query(
            "UPDATE creators SET credential_envelope = $2, updated_at = NOW() WHERE id = $1",
        )
        .bind(row.id)
        .bind(envelope.as_bytes())
        .execute(&mut *database)
        .await
        .map_err(unavailable)?;
    }
    Ok(())
}

/// The orders whose buyers the server has lost touch with. Whether one of them had sent a proof
/// isn't known any more. To be asked before the migration that leaves Paykit v0.1.
pub(super) async fn orders_out_of_reach(
    database: &mut PgConnection,
) -> Result<Vec<Uuid>, PersistenceError> {
    sqlx::query_scalar(
        "SELECT COALESCE(invoice_id, marketplace_preparation_id) FROM payment_request_lifecycles
         WHERE request_state = 'recovery_required'",
    )
    .fetch_all(database)
    .await
    .map_err(unavailable)
}

/// How many orders a buyer can still pay in USDT, or may have paid without the server's knowledge.
/// Only the buyer's proof tells of such a payment, it can come a day later, and nobody receives
/// those of Paykit v0.1 any more. An order that isn't certain to be paid or over counts.
pub(super) async fn open_usdt_orders(
    tx: &mut Transaction<'_, Postgres>,
    crypto: &Crypto,
    out_of_reach: &[Uuid],
) -> Result<u64, PersistenceError> {
    let orders: Vec<OpenOrder> = sqlx::query_as(&format!(
        "WITH {PAID_ORDERS}
         SELECT COALESCE(invoice.id, preparation.id) AS id, invoice.id IS NOT NULL AS is_invoice,
                creators.creator_lookup_hash,
                COALESCE(invoice.payment_record_envelope, settlement.payment_record_envelope)
                    AS payment_record_envelope,
                COALESCE(invoice.invoice_created_at, preparation.activated_at) AS starts_at,
                COALESCE(invoice.payment_deadline, preparation.payment_deadline)
                    AS payment_deadline
         FROM outbox
         JOIN creators ON creators.id = outbox.creator_id
         LEFT JOIN invoices invoice ON invoice.id = outbox.invoice_id
         LEFT JOIN marketplace_payment_preparations preparation
                ON preparation.id = outbox.marketplace_preparation_id
         LEFT JOIN marketplace_settlements settlement ON settlement.preparation_id = preparation.id
         CROSS JOIN LATERAL (
             SELECT ARRAY_AGG(request_state) AS states FROM payment_request_lifecycles
             WHERE invoice_id = invoice.id OR marketplace_preparation_id = preparation.id
         ) request
         WHERE outbox.intent_kind = 'payment_request_proposal' AND outbox.request_hash IS NULL
           AND (outbox.status IN ('handed_off', 'delivered') OR request.states IS NOT NULL)
           AND COALESCE(preparation.business_outcome, 'abandoned') = 'abandoned'
           AND NOT EXISTS (
               SELECT 1 FROM paid_orders WHERE order_id = COALESCE(invoice.id, preparation.id)
           )
           AND ('proof_submitted' = ANY(request.states)
                OR COALESCE(invoice.id, preparation.id) = ANY($1)
                OR COALESCE(invoice.payment_deadline, preparation.payment_deadline) > NOW() - $2
                   AND NOT COALESCE(request.states <@ ARRAY['rejected', 'canceled'], FALSE))"
    ))
    .bind(out_of_reach)
    .bind(LATE_USDT_PROOF)
    .fetch_all(&mut **tx)
    .await
    .map_err(unavailable)?;
    let mut open = 0;
    for order in orders {
        let creator = order.creator_lookup_hash.as_slice().try_into();
        let creator = creator.map(LookupHash::from_bytes).map_err(corrupt)?;
        let record = order.payment_record_envelope.clone();
        let record =
            InvoicePaymentRecordV1::of_order(crypto, creator, order.id, order.is_invoice, record)?;
        if record.has_usdt() {
            let price = record.usdt_required_amount()?;
            open += u64::from(!paid_in_usdt(tx, crypto, creator, &order, price).await?);
        }
    }
    Ok(open)
}

/// Whether one of the transfers that the server found for an order pays it.
async fn paid_in_usdt(
    tx: &mut Transaction<'_, Postgres>,
    crypto: &Crypto,
    creator: LookupHash,
    order: &OpenOrder,
    price: u64,
) -> Result<bool, PersistenceError> {
    let transfers: Vec<(Uuid, Vec<u8>)> = sqlx::query_as(
        "SELECT id, observation_envelope FROM usdt_observations
         WHERE present AND $1 IN (invoice_id, marketplace_preparation_id)",
    )
    .bind(order.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(unavailable)?;
    let owner = if order.is_invoice {
        ReceiptOwner::Invoice(order.id)
    } else {
        ReceiptOwner::Preparation(order.id)
    };
    let mut requests = ProposalTimes::new(owner);
    for (id, envelope) in transfers {
        let context = if order.is_invoice {
            EnvelopeContext::usdt_observation(creator, id, order.id)
        } else {
            EnvelopeContext::usdt_observation_for_marketplace(creator, id, order.id)
        };
        let envelope = EncryptedEnvelope::from_bytes(envelope);
        let transfer = crypto.decrypt(&context, &envelope).map_err(corrupt)?;
        let (transfer, _) = postcard::take_from_bytes::<Transfer>(&transfer).map_err(corrupt)?;
        let sent_at = requests.bound(tx, crypto, creator, id).await?;
        let starts_at = payment_window_start(order.starts_at, sent_at.proposal_recorded_at);
        if transfer.amount >= price
            && starts_at.is_some_and(|starts_at| starts_at <= transfer.timestamp)
            && transfer.timestamp <= order.payment_deadline
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn unavailable(_: sqlx::Error) -> PersistenceError {
    PersistenceError::Unavailable
}

fn corrupt<E>(_: E) -> PersistenceError {
    PersistenceError::CorruptOrMissing
}
