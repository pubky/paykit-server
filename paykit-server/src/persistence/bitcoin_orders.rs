//! Whether the order that owns a Bitcoin address is paid.

use std::sync::Arc;

use pubky_dispatch_core::enc::pubky_id;
use sqlx::PgPool;
use time::OffsetDateTime;

use super::PersistenceError;
use crate::crypto::Crypto;

/// The payments that alone reach the amount of an order of any kind and came within its payment
/// window, and the orders that are paid: such a payment is in a block. An outpoint is listed as
/// timely only with the full amount, see the observer's writes.
pub(super) const PAID_ORDERS: &str = "timely_payments AS NOT MATERIALIZED (
    SELECT observation.invoice_id AS order_id, observation.block_time, observation.confirmations
    FROM bitcoin_observations observation
    JOIN invoice_timely_amount_matched_outpoints timely
      ON timely.invoice_id = observation.invoice_id
     AND timely.outpoint_lookup_hash = observation.outpoint_lookup_hash
    WHERE observation.active AND observation.present
    UNION ALL
    SELECT observation.marketplace_preparation_id, observation.block_time,
           observation.confirmations
    FROM bitcoin_observations observation
    JOIN marketplace_timely_amount_matched_outpoints timely
      ON timely.preparation_id = observation.marketplace_preparation_id
     AND timely.outpoint_lookup_hash = observation.outpoint_lookup_hash
    WHERE observation.active AND observation.present
), paid_orders AS NOT MATERIALIZED (
    SELECT order_id, block_time FROM timely_payments WHERE confirmations > 0
)";

/// An order that is to be paid at a Bitcoin address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BitcoinOrder {
    /// Nothing arrived yet, or what did is too little, too late or in no block. An order that the
    /// seller has canceled stays so.
    Unpaid,
    /// One payment reached the amount within the payment window and is in a block.
    Paid {
        /// The time of that block, which can be after the payment window; `None` if the server
        /// didn't record it.
        block_time: Option<OffsetDateTime>,
    },
}

/// Finds the orders of every kind by their addresses.
#[derive(Clone)]
pub struct BitcoinOrders {
    pool: PgPool,
    crypto: Arc<Crypto>,
}

impl BitcoinOrders {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>) -> Self {
        Self {
            pool: pool.clone(),
            crypto,
        }
    }

    /// The order at `address` that `buyer` made with `seller`, both by their identity keys, or
    /// `None` if there is none.
    pub async fn at_address(
        &self,
        address: &str,
        buyer: &[u8; 32],
        seller: &[u8; 32],
    ) -> Result<Option<BitcoinOrder>, PersistenceError> {
        let address = self.crypto.bitcoin_address_lookup_hash(address.as_bytes());
        let [buyer, seller] = [buyer, seller].map(|identity| {
            let pubky = format!("pubky{}", pubky_id(identity));
            self.crypto.lookup_hash(pubky.as_bytes())
        });
        let order: Option<(bool, Option<OffsetDateTime>)> = sqlx::query_as(&format!(
            "WITH {PAID_ORDERS}
             SELECT paid_orders.order_id IS NOT NULL, paid_orders.block_time
             FROM bitcoin_address_owners owner
             LEFT JOIN invoices invoice ON invoice.id = owner.invoice_id
             LEFT JOIN marketplace_payment_preparations preparation
                    ON preparation.id = owner.marketplace_preparation_id
             JOIN creators ON creators.id = COALESCE(invoice.creator_id, preparation.creator_id)
             LEFT JOIN paid_orders ON paid_orders.order_id =
                       COALESCE(owner.invoice_id, owner.marketplace_preparation_id)
                   AND NOT EXISTS (
                       SELECT 1 FROM outbox
                       WHERE paid_orders.order_id IN
                             (outbox.marketplace_preparation_id, outbox.invoice_id)
                         AND outbox.intent_kind = 'payment_request_proposal'
                         AND outbox.canceled_at IS NOT NULL
                   )
             WHERE owner.bitcoin_address_lookup_hash = $1
               AND COALESCE(invoice.reader_lookup_hash, preparation.reader_lookup_hash) = $2
               AND creators.creator_lookup_hash = $3"
        ))
        .bind(address.as_bytes().as_slice())
        .bind(buyer.as_bytes().as_slice())
        .bind(seller.as_bytes().as_slice())
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| PersistenceError::Unavailable)?;
        Ok(order.map(|(paid, block_time)| {
            if paid {
                BitcoinOrder::Paid { block_time }
            } else {
                BitcoinOrder::Unpaid
            }
        }))
    }
}
