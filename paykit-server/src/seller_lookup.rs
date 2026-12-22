//! Finding out what became of a request whose sending had an unclear end.
//!
//! The server can stop, or lose its database, after a request went out and before that is on its
//! order. The seller's app still knows. What it couldn't send goes out with its next read, and
//! each request that went out is in its records. So after a read to the end of the feed, an
//! order's payment reference finds its request, or shows that nothing went out.

use paykit_lib_v02::records::{ActivityRecord, ActivitySide};
use paykit_sdk_v02::{PayeeActivity, PayeeStatus, Paykit, PaykitError, Refusal};
use pubky_dispatch_client::app::RecordContent;
use time::OffsetDateTime;

use crate::{
    persistence::{PersistenceError, RequestDelivery, SentRequest, UnclearRequest},
    seller_app::SellerAppError,
};

/// Decides for each of the `unclear` orders what became of its request: the request that went
/// out, or `None` if nothing did. An order that this can't tell of yet is left out, and the next
/// read decides.
///
/// `sales` are the requests in the app's records. `complete` says that the app has read its feed
/// to the end and has nothing left to send again.
pub(crate) async fn look_up(
    paykit: &mut Paykit,
    unclear: Vec<UnclearRequest>,
    sales: &mut [PayeeActivity],
    complete: bool,
) -> Result<Vec<(UnclearRequest, Option<SentRequest>)>, SellerAppError> {
    let mut decided = Vec::new();
    for order in unclear {
        let sale = sales.iter_mut().find(|sale| {
            let reference = sale.payment_reference.as_ref();
            reference.is_some_and(|reference| reference.as_str() == order.payment_reference)
        });
        match sale {
            Some(sale) => match recorded(paykit, &order, sale).await {
                Ok(request) => decided.push((order, Some(request))),
                Err(error) if error.ends_use() => return Err(error),
                // Trouble with one order doesn't hold up the others.
                Err(_) => {}
            },
            None if complete => decided.push((order, None)),
            None => {}
        }
    }
    Ok(decided)
}

/// The request of `sale`, which is the order's. One that the buyer can no longer get is
/// withdrawn.
async fn recorded(
    paykit: &mut Paykit,
    order: &UnclearRequest,
    sale: &mut PayeeActivity,
) -> Result<SentRequest, SellerAppError> {
    let message_id = message_id(paykit, &sale.record).await?;
    // The app forgets a message after 30 days, and has none of an earlier app of the seller.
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
    })
}

/// The ID of the message that carried the request in one of the app's records.
async fn message_id(paykit: &Paykit, record: &[u8; 32]) -> Result<String, SellerAppError> {
    let held = paykit.app().shared_record(record).await?;
    let Some(RecordContent::Value(content)) = held.map(|held| held.content) else {
        return Err(PersistenceError::CorruptOrMissing.into());
    };
    let record = ActivityRecord::read(&content, &paykit.identity(), ActivitySide::Payee);
    let request = record.map_err(PaykitError::Lib)?.request;
    let request = request.ok_or(PersistenceError::CorruptOrMissing)?;
    Ok(request.message().msg_id.clone())
}

fn time(ms: u64) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000).ok()
}
