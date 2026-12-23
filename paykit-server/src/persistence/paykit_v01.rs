//! What a database from Paykit v0.1 needs besides SQL, because it is encrypted.

use serde::Deserialize;
use sqlx::PgConnection;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    PersistenceError,
    creators::CreatorRow,
    invoices::InvoicePaymentRecordV1,
    seller_apps::{SELLER_VERSION, StoredSeller},
};
use crate::{
    crypto::{Crypto, EncryptedEnvelope, EnvelopeContext, LookupHash},
    domain::receiving::{BitcoinAccount, UsdtAddress},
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

/// How many orders a buyer can still pay in USDT, or has paid without the server's knowledge. Only
/// the buyer's proof tells of such a payment, and nobody receives those of Paykit v0.1 any more.
pub(super) async fn open_usdt_orders(
    database: &mut PgConnection,
    crypto: &Crypto,
) -> Result<u64, PersistenceError> {
    let orders: Vec<OpenOrder> = sqlx::query_as(
        "SELECT COALESCE(invoice.id, preparation.id) AS id, invoice.id IS NOT NULL AS is_invoice,
                creators.creator_lookup_hash,
                COALESCE(invoice.payment_record_envelope, settlement.payment_record_envelope)
                    AS payment_record_envelope
         FROM outbox
         JOIN creators ON creators.id = outbox.creator_id
         LEFT JOIN invoices invoice ON invoice.id = outbox.invoice_id
         LEFT JOIN marketplace_payment_preparations preparation
                ON preparation.id = outbox.marketplace_preparation_id
         LEFT JOIN marketplace_settlements settlement ON settlement.preparation_id = preparation.id
         CROSS JOIN LATERAL (
             SELECT COALESCE(ARRAY_AGG(request_state), '{proposed}') AS states
             FROM payment_request_lifecycles
             WHERE invoice_id = invoice.id OR marketplace_preparation_id = preparation.id
         ) request
         WHERE outbox.intent_kind = 'payment_request_proposal'
           AND outbox.status IN ('handed_off', 'delivered') AND outbox.request_hash IS NULL
           AND NOT COALESCE(invoice.amount_matched, settlement.amount_matched)
           AND preparation.business_outcome IS NULL
           AND NOT EXISTS (
               SELECT 1 FROM usdt_observations transfer
               WHERE transfer.present
                 AND (transfer.invoice_id = invoice.id
                      OR transfer.marketplace_preparation_id = preparation.id)
           )
           AND ('proof_submitted' = ANY(request.states)
                OR request.states && ARRAY['proposed', 'accepted', 'active_recurring']
                   AND COALESCE(invoice.payment_deadline, preparation.payment_deadline) > NOW())",
    )
    .fetch_all(database)
    .await
    .map_err(unavailable)?;
    let mut open = 0;
    for order in orders {
        let creator = order.creator_lookup_hash.as_slice().try_into();
        let creator = creator.map(LookupHash::from_bytes).map_err(corrupt)?;
        let record = order.payment_record_envelope;
        let record =
            InvoicePaymentRecordV1::of_order(crypto, creator, order.id, order.is_invoice, record)?;
        open += u64::from(record.has_usdt());
    }
    Ok(open)
}

fn unavailable(_: sqlx::Error) -> PersistenceError {
    PersistenceError::Unavailable
}

fn corrupt<E>(_: E) -> PersistenceError {
    PersistenceError::CorruptOrMissing
}
