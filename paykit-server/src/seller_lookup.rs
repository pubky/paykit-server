//! Finding out what became of a request whose sending had an unclear end.
//!
//! The server can stop, or lose its database, after a request went out and before that is on its
//! order. The seller's app still knows. What it couldn't send goes out with its next read, and
//! each request that went out is in its records. So after a read to the end of the feed, an
//! order's payment reference finds its request, or shows that nothing went out.
//!
//! Another app of the seller can have used the same reference, and so can an order from before
//! each had to have its own. An order takes a request only if no other one could be meant.
//!
//! The app doesn't list a record that it can't open, and only counts it. That can be of any order
//! whose request it doesn't show. Nobody can tell then whether the request went out.
//!
//! Nor can another app than the one that was sending it be sure. An order that can be paid in USDT
//! isn't sent again then, because such a payment counts only for the request that its proof names. One
//! in Bitcoin counts whichever request the buyer pays.

use paykit_sdk_v02::{
    ActivityList, PayeeActivity, PayeeStatus, Paykit, PaykitError, PaymentReference, Refusal,
};
use time::OffsetDateTime;

use crate::{
    domain::payment_request_lifecycle::PaymentRequestLifecycleState,
    persistence::{PersistenceError, RequestDelivery, SentRequest, UnclearRequest},
    seller_app::{SellerAppError, activity},
    seller_payments::usdt_transfer,
};

/// What the seller's app knows of the request of an order.
pub(crate) enum Outcome {
    /// It went out.
    Sent(SentRequest),
    NotSent,
    /// The app can't tell, and that doesn't pass by itself.
    Unknown,
}

/// Finds out for each of the `unclear` orders what became of its request. One for which trouble
/// that can pass prevents that is left out, and the next read decides. Also returns `false` then.
///
/// `sales` are the requests in the app's records. The app must have read its feed to the end and
/// have nothing left to send again.
pub(crate) async fn look_up(
    paykit: &mut Paykit,
    unclear: Vec<UnclearRequest>,
    sales: &mut ActivityList<PayeeActivity>,
) -> Result<(Vec<(UnclearRequest, Outcome)>, bool), SellerAppError> {
    let lists_all = sales.left_out == 0;
    let mut decided = Vec::new();
    let mut looked_up_all = true;
    for order in &unclear {
        let like_it = |other: &&UnclearRequest| {
            other.buyer == order.buyer && other.payment_reference == order.payment_reference
        };
        let alone = unclear.iter().filter(like_it).count() == 1;
        let mut found = sales
            .entries
            .iter_mut()
            .filter(|sale| may_be_of(sale, order));
        let outcome = match (found.next(), found.next()) {
            (Some(sale), None) if alone => match recorded(paykit, order, sale).await {
                Ok(request) => Outcome::Sent(request),
                Err(error) if error.ends_use() => return Err(error),
                // Trouble with one order doesn't hold up the others.
                Err(error) => {
                    tracing::warn!(
                        event = "paykit_unclear_request_lookup_failed",
                        "The request of an order can't be looked up in the seller's app"
                    );
                    if error.is_wait() {
                        looked_up_all = false;
                        continue;
                    }
                    Outcome::Unknown
                }
            },
            (Some(_), _) => {
                tracing::warn!(
                    event = "paykit_unclear_request_ambiguous",
                    "A request in a seller's app could be the one of an order, or belong to another"
                );
                Outcome::Unknown
            }
            (None, _) if lists_all && !order.asked_once => Outcome::NotSent,
            (None, _) if lists_all => {
                tracing::warn!(
                    event = "paykit_unclear_request_not_listed",
                    "A seller's new app doesn't list the request of an order, which isn't sent again"
                );
                Outcome::Unknown
            }
            (None, _) => {
                tracing::warn!(
                    event = "paykit_unclear_request_unreadable",
                    "A seller's app can't open a record that could be of an order's request"
                );
                Outcome::Unknown
            }
        };
        decided.push((order.clone(), outcome));
    }
    Ok((decided, looked_up_all))
}

/// Whether `sale` can be the request of this order: one to its buyer, with its reference, and of
/// no other order.
fn may_be_of(sale: &PayeeActivity, order: &UnclearRequest) -> bool {
    let reference = sale.payment_reference.as_ref();
    reference.map(PaymentReference::as_str) == Some(order.payment_reference.as_str())
        && sale.payer == order.buyer
        && !sale
            .request_hash
            .is_some_and(|hash| order.others.iter().any(|other| *other == hash))
}

/// The request of `sale`, which is the order's. One that the buyer can no longer get is
/// withdrawn.
async fn recorded(
    paykit: &mut Paykit,
    order: &UnclearRequest,
    sale: &mut PayeeActivity,
) -> Result<SentRequest, SellerAppError> {
    let record = activity(paykit, &sale.record).await?;
    let transfer = usdt_transfer(&record);
    let request = record.request.ok_or(PersistenceError::CorruptOrMissing)?;
    let message_id = request.message().msg_id.clone();
    // The app forgets a message after 30 days, and a canceled request that never went out at
    // once. It has none of an earlier app of the seller.
    let delivery = paykit.message_delivery(&message_id).await?;
    let delivery = delivery.map_or(RequestDelivery::OnItsWay, |at| RequestDelivery::from(&at));
    if delivery == RequestDelivery::Failed && sale.status == PayeeStatus::Requested {
        // As when the server was away for so long that the app gave the message up.
        match Box::pin(paykit.cancel_sent_request(&sale.record, None)).await {
            Ok(_) | Err(PaykitError::Refused(Refusal::Cancelled)) => {
                sale.status = PayeeStatus::Cancelled;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(SentRequest {
        message_id,
        request_hash: sale
            .request_hash
            .ok_or(PersistenceError::CorruptOrMissing)?,
        sent_at: sale.created_at_ms.and_then(time),
        proposal_expires_at: order.proposal_expires_at,
        delivery,
        answer: answer(sale),
        transfer,
    })
}

/// How a request was answered, or that it is canceled.
pub(crate) const fn answer(sale: &PayeeActivity) -> Option<PaymentRequestLifecycleState> {
    match sale.status {
        PayeeStatus::Accepted => Some(PaymentRequestLifecycleState::Accepted),
        PayeeStatus::Rejected => Some(PaymentRequestLifecycleState::Rejected),
        PayeeStatus::Cancelled => Some(PaymentRequestLifecycleState::Canceled),
        PayeeStatus::ProofReceived | PayeeStatus::Receipted => {
            Some(PaymentRequestLifecycleState::ProofSubmitted)
        }
        _ => None,
    }
}

pub(crate) fn time(ms: u64) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000).ok()
}
