//! The sellers' orders: sending each buyer the one request of their order and the receipt for
//! their payment, and serving a seller for as long as somebody can still answer or pay one.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, hash_map::Entry},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use paykit_lib_v02::{Kind, Rate, bodies::Conversion};
use paykit_sdk_v02::{
    Asset, Decimal, HistoryStep, HistoryWork, MessageDelivery, NoticeKind, PayeeActivity, Paykit,
    PaykitError, PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload,
    PaymentReference, Refusal, RequestDestination, RequestDraft, SettlementSubject,
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::{sync::Notify, task::JoinSet};
use uuid::Uuid;

use crate::{
    application::semantic_intent::DeliveryIntentV1,
    bitcoin_proof::is_bitcoin,
    domain::{
        invoice::CriterionAsset,
        locks::{CreatorPubky, parse_reader},
    },
    persistence::{
        InvoicePaymentRecordV1, Owed, OwedRequest, PersistenceError, RequestDelivery,
        SellerAppStore, SellerRequests, SentRequest, UndeliveredRequest, identity_key,
    },
    seller_app::{self, PAYKIT, SellerAppError, activity},
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_history::End,
    seller_payments::{is_refused, usdt_transfer},
    usdt_proof::is_usdt,
};

/// How often the server looks for new orders, and tries a new request again.
const SOON: Duration = Duration::from_secs(10);
/// How often it tries a request that is older than [`YOUNG`].
const LATER: Duration = Duration::from_secs(30);
const YOUNG: Duration = Duration::from_secs(120);
/// A use of an app gives at most this many buyers what they are owed, or tries as many requests again,
/// so that others get to use it in between.
const BUYERS_PER_USE: usize = 4;
/// How long after an order's deadline the block with its Bitcoin payment can come. An order is paid
/// in time if the server first sees that payment before the deadline, but Paykit goes by the
/// block's time: the payment can be mined much later, and a block can be dated two hours ahead. For
/// USDT the server goes by the block's time too.
const MINED_WITHIN: Duration = Duration::from_secs(24 * 60 * 60);
/// What the buyer's app gets to show for a request that was paid without a proof.
const PAID_OUTSIDE: &str = "Paid outside Paykit";

pub struct SellerOrders {
    feeds: Arc<SellerFeeds>,
    requests: SellerRequests,
    served: Mutex<HashMap<CreatorPubky, Seller>>,
    /// An order of a seller who isn't served yet.
    new_seller: Notify,
}

/// A seller who is being served.
struct Seller {
    /// A seller who connects again can get another.
    app: Uuid,
    new_order: Arc<Notify>,
}

impl SellerOrders {
    pub fn new(feeds: Arc<SellerFeeds>) -> Self {
        Self {
            requests: feeds.host().requests().clone(),
            feeds,
            served: Mutex::default(),
            new_seller: Notify::new(),
        }
    }

    pub fn feeds(&self) -> &Arc<SellerFeeds> {
        &self.feeds
    }

    /// Sends the seller's new order, or withdraws a canceled one, now instead of at the next look.
    pub fn new_order(&self, creator: &CreatorPubky) {
        self.served()
            .get(creator)
            .map_or(&self.new_seller, |seller| &seller.new_order)
            .notify_one();
    }

    /// Serves every seller with an open order or a buyer who is owed something, and ends the
    /// orders that can't go on, until this is dropped. `sellers` has one task for each seller.
    /// All of them can be stopped at any time: what is under way on an app still goes on to its
    /// end.
    pub async fn serve(self: &Arc<Self>, sellers: &mut JoinSet<()>) {
        loop {
            let available = self.serve_new(sellers).await.is_ok();
            self.feeds.report_available(available);
            if !available {
                tracing::warn!(
                    event = "paykit_seller_orders_unavailable",
                    "The sellers' open orders can't be looked up"
                );
            }
            tokio::select! {
                () = self.new_seller.notified() => {}
                () = tokio::time::sleep(SOON) => {}
            }
            while let Some(ended) = sellers.try_join_next() {
                if ended.is_err_and(|error| error.is_panic()) {
                    tracing::error!(
                        event = "paykit_seller_orders_panicked",
                        "Serving a seller's orders panicked"
                    );
                }
            }
        }
    }

    async fn serve_new(
        self: &Arc<Self>,
        sellers: &mut JoinSet<()>,
    ) -> Result<(), PersistenceError> {
        self.requests.expire().await?;
        for app in self.requests.apps_with_work().await? {
            let served = self.served().values().any(|seller| seller.app == app);
            if served || self.feeds.was_unreadable(app) {
                continue;
            }
            // One seller who can't be loaded holds up nobody else.
            let Ok(stored) = self.feeds.host().apps().load(app).await else {
                continue;
            };
            let creator = stored.creator;
            let new_order = Arc::<Notify>::default();
            match self.served().entry(creator.clone()) {
                // Whoever serves them goes on with the new app.
                Entry::Occupied(mut seller) => {
                    seller.get_mut().app = app;
                    continue;
                }
                Entry::Vacant(seller) => {
                    let new_order = Arc::clone(&new_order);
                    seller.insert(Seller { app, new_order });
                }
            }
            let served = Served(Arc::clone(self), creator);
            sellers.spawn(async move {
                let Served(orders, creator) = &served;
                tokio::select! {
                    // The seller has to connect again.
                    () = orders.feeds.follow(creator) => {}
                    () = orders.deliver(creator, &new_order) => {}
                    // Beside the new orders, which don't wait for it.
                    () = orders.keep_trying(creator) => {}
                }
            });
        }
        Ok(())
    }

    /// Sends the seller's requests, and gives the buyers what they are owed, until nothing is left
    /// to do.
    async fn deliver(self: &Arc<Self>, creator: &CreatorPubky, new_order: &Notify) {
        loop {
            // What fails is tried again later.
            let _ = tokio::join!(self.send(creator), self.give(creator));
            tokio::select! {
                () = new_order.notified() => {}
                () = tokio::time::sleep(SOON) => {}
            }
            if matches!(self.requests.has_work(creator).await, Ok(false)) {
                return;
            }
        }
    }

    /// Tries the seller's waiting requests again from time to time.
    async fn keep_trying(self: &Arc<Self>, creator: &CreatorPubky) {
        let mut tried_at = Instant::now();
        loop {
            let mut next = SOON;
            if let Ok(waiting) = self.requests.undelivered(creator).await {
                let due = pause(&waiting).saturating_sub(tried_at.elapsed());
                if waiting.is_empty() {
                    tried_at = Instant::now();
                } else if !due.is_zero() {
                    next = due.min(SOON);
                } else if self.send_again(creator, waiting).await.is_ok() {
                    tried_at = Instant::now();
                }
            }
            tokio::time::sleep(next).await;
        }
    }

    /// Sends the request of each new order of the seller. First withdraws those that name an account
    /// or address which the seller has left.
    pub async fn send(self: &Arc<Self>, creator: &CreatorPubky) -> Result<(), SellerFeedError> {
        self.requests.end_outdated(creator).await?;
        for id in self.requests.unsent(creator).await? {
            let (feeds, seller) = (Arc::clone(&self.feeds), creator.clone());
            let sent = self.feeds.with(creator, move |paykit| {
                Box::pin(async move { send_order(paykit, &feeds, &seller, id).await })
            });
            sent.await?;
        }
        Ok(())
    }

    /// Tries the requests again that haven't arrived, each with its first and only message. What waits
    /// in the app is sent to each buyer in a task of their own, which first cancels the requests that
    /// must not arrive any more, see [`cancel_ended`].
    ///
    /// Fails at once while the seller's Dispatch doesn't answer, see [`SellerFeeds::check_answers`].
    pub async fn send_again(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        waiting: Vec<UndeliveredRequest>,
    ) -> Result<(), SellerFeedError> {
        if waiting.is_empty() {
            return Ok(());
        }
        self.feeds.check_answers(creator)?;
        let (feeds, seller) = (Arc::clone(&self.feeds), creator.clone());
        let next = self.feeds.with(creator, move |paykit| {
            Box::pin(async move {
                // Someone else may have found that out while this waited for the app.
                feeds.check_answers(&seller)?;
                Box::pin(paykit.flush()).await?;
                Ok(paykit.messages_to_send())
            })
        });
        let next = Arc::new(next.await?);
        for waiting in waiting.chunks(BUYERS_PER_USE) {
            let (requests, next, waiting) =
                (self.requests.clone(), Arc::clone(&next), waiting.to_vec());
            let (feeds, seller) = (Arc::clone(&self.feeds), creator.clone());
            let tried = self.feeds.with(creator, move |paykit| {
                Box::pin(async move {
                    for request in waiting {
                        // One try without an answer is enough.
                        if feeds.check_answers(&seller).is_err() {
                            break;
                        }
                        match try_again(paykit, &requests, &request, &next).await {
                            Err(error) if error.ends_use() => return Err(error),
                            // Trouble with one request doesn't hold up the others.
                            _ => {}
                        }
                    }
                    Ok(())
                })
            });
            tried.await?;
        }
        Ok(())
    }

    /// Gives the seller's buyers what they are owed. What fails is tried again later.
    ///
    /// What that is counts only once the app is free: until then an order can be canceled, or its
    /// payment undone.
    ///
    /// Fails at once while the seller's Dispatch doesn't answer, see [`SellerFeeds::check_answers`].
    pub async fn give(self: &Arc<Self>, creator: &CreatorPubky) -> Result<(), SellerFeedError> {
        let owed = self.requests.owed(creator).await?;
        if owed.is_empty() {
            return Ok(());
        }
        self.feeds.check_answers(creator)?;
        let read_first = |request: &OwedRequest| {
            request.owed == Owed::Closing || request.uncredited || request.app_removed
        };
        let read = if owed.iter().any(read_first) {
            // The proof may have come in the meantime. For a USDT transfer this shows how an earlier
            // try ended, and without its Dispatch, Paykit can't tell whether the transfer has paid for
            // something else. And what a removed app sent may still come up in the present one's records.
            Some(self.feeds.read_if_answered(creator).await?)
        } else {
            None
        };
        for due in owed.chunks(BUYERS_PER_USE) {
            let due = due.iter().map(|request| request.id).collect();
            self.give_some(creator, due, read).await?;
        }
        if self.feeds.histories().is_awaited(creator) {
            // The run begins after a read. Without orders under way, the next one comes a day later.
            self.feeds.read_in_turn(creator).await;
        }
        Ok(())
    }

    /// Gives what is `due`. `read` says whether the feed was read just before, and if so, whether to
    /// its end. What needed that and has become due only after it waits for the next time.
    async fn give_some(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        due: Vec<Uuid>,
        read: Option<bool>,
    ) -> Result<(), SellerFeedError> {
        let moved = self.give_known(creator, due, read, LookUp::Due).await?;
        if moved.is_empty() {
            return Ok(());
        }
        let (due, work) = moved.into_iter().unzip();
        let look_up = match self.feeds.read_moved(creator, work).await {
            Ok(End::Done | End::Refused) => LookUp::Over,
            Ok(End::Unfinished | End::Failed) | Err(_) => LookUp::CutOff,
        };
        self.give_known(creator, due, read, look_up).await?;
        Ok(())
    }

    /// Like [`Self::give_some`], but returns each payment that may be in the seller's files, credited,
    /// with the work that reads them, if that is still due. After it, Paykit judges by what it has
    /// read of them.
    async fn give_known(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        due: Vec<Uuid>,
        read: Option<bool>,
        look_up: LookUp,
    ) -> Result<Vec<(Uuid, (HistoryWork, HistoryStep))>, SellerFeedError> {
        let (requests, seller) = (self.requests.clone(), creator.clone());
        let feeds = Arc::clone(&self.feeds);
        let given = self.feeds.with_store(creator, move |paykit, store| {
            Box::pin(async move {
                // A proof can be in what waits until its sender has been looked up.
                let read = read.filter(|_| !paykit.app().awaits_first_answers());
                let mut owed = requests.owed(&seller).await?;
                owed.retain(|request| {
                    due.contains(&request.id)
                        && match request.owed {
                            Owed::Closing => read.is_some(),
                            _ => read == Some(true) || !request.uncredited,
                        }
                });
                let sales = seller_app::sales(paykit).await?;
                let mut moved = Vec::new();
                for mut request in owed {
                    // One try without an answer is enough. The other orders haven't failed.
                    if feeds.check_answers(&seller).is_err() {
                        break;
                    }
                    let now = feeds.host().now_ms();
                    let has_read = feeds.histories().has_read(&seller, store.app(), now);
                    let Some(sale) = sale(&sales, &request.request_hash) else {
                        // It can be in a file that the app reads later.
                        if sales.not_loaded > 0 && !has_read {
                            feeds.histories().needed(&seller);
                            in_time(requests.give_later(store, &request).await?)?;
                            continue;
                        }
                        // Nobody can tell the buyer any more if the app that sent it is gone, unless
                        // it is in a record that the present one can't open yet.
                        let lists_all = read == Some(true) && sales.left_out == 0;
                        let over = request.app_removed && lists_all;
                        in_time(requests.refused(store, &request, over).await?)?;
                        continue;
                    };
                    if request.owed == Owed::Closing {
                        let closing = requests.close(store, &mut request).await?;
                        if !closing.ok_or_else(seller_app::in_use)? {
                            continue;
                        }
                    }
                    if look_up == LookUp::Due && request.owed == Owed::Receipt {
                        let mut work = HistoryWork::before_credit(&sale.record);
                        // After a failure, the credit itself says what is wrong.
                        if let Ok(Some(step)) = paykit.next_history_step(&mut work).await {
                            moved.push((request.id, (work, step)));
                            continue;
                        }
                    }
                    let mut given = give(paykit, &seller, store, &requests, sale, &request).await;
                    // While the files aren't read, Paykit can't tell whether they say that it is
                    // credited. And it also refuses if one shows a receipt for another payment of the
                    // order, which counts once the app keeps that file.
                    if let Ok(Given::Refused) = given {
                        if look_up == LookUp::CutOff {
                            given = Ok(Given::Later);
                        } else if !has_read
                            && seller_app::is_in_a_file(paykit, &sale.record)
                                .await
                                .unwrap_or(true)
                        {
                            feeds.histories().needed(&seller);
                            given = Ok(Given::Later);
                        }
                    }
                    match given {
                        Ok(Given::Done) => {}
                        Ok(Given::Queued) => {
                            in_time(requests.being_given(store, &request).await?)?;
                        }
                        Ok(Given::Refused) => {
                            in_time(requests.refused(store, &request, false).await?)?;
                        }
                        Err(error) if error.ends_use() => return Err(error),
                        // Trouble with one order doesn't hold up the others.
                        later @ (Ok(Given::Later) | Err(_)) => {
                            if later.is_err_and(|error| error.is_full()) {
                                feeds.note_full(&seller);
                            }
                            in_time(requests.give_later(store, &request).await?)?;
                        }
                    }
                }
                Ok(moved)
            })
        });
        given.await
    }

    fn served(&self) -> MutexGuard<'_, HashMap<CreatorPubky, Seller>> {
        self.served.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Whether the files on a seller's own Homeserver were read for the payments that may be in them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LookUp {
    Due,
    /// Also if the seller doesn't let the server read them.
    Over,
    /// The Homeserver gave no answer, or not in time, or the seller has left it.
    CutOff,
}

/// Takes the seller off the list, also when serving them panicked or was stopped.
struct Served(Arc<SellerOrders>, CreatorPubky);

impl Drop for Served {
    fn drop(&mut self) {
        self.0.served().remove(&self.1);
    }
}

/// Sends the request of one order. An order gets one request in its life, so one whose sending
/// had an unclear end stays `sending` until the next read of the feed finds out whether the
/// request went out.
async fn send_order(
    paykit: &mut Paykit,
    feeds: &SellerFeeds,
    creator: &CreatorPubky,
    id: Uuid,
) -> Result<(), SellerAppError> {
    let requests = feeds.host().requests();
    let Some((attempt, intent)) = requests.start(creator, id).await? else {
        return Ok(());
    };
    let (Ok((buyer, draft)), Ok(expires_at)) = (request(&intent), intent.proposal_expires_at())
    else {
        return Ok(requests.not_sent(attempt, false).await?);
    };
    match Box::pin(paykit.send_request(buyer, draft)).await {
        // The app tries that again, and can still have to drop it.
        Ok(sent) if matches!(sent.delivery, MessageDelivery::Kept { .. }) => Ok(()),
        Ok(sent) => {
            feeds.note_room(creator);
            let request = sent.request.ok_or(PersistenceError::CorruptOrMissing)?;
            let request = SentRequest {
                message_id: sent.msg_id,
                request_hash: request.request_hash,
                sent_at: None,
                proposal_expires_at: expires_at,
                delivery: (&sent.delivery).into(),
                answer: None,
                transfer: None,
            };
            Ok(requests.sent(creator, attempt, &request).await?)
        }
        Err(error) => {
            // After any other error there is no request.
            if !matches!(error, PaykitError::MaybeSent(_)) {
                requests.not_sent(attempt, can_go_later(&error)).await?;
            }
            let error = SellerAppError::from(error);
            if error.is_full() {
                feeds.note_full(creator);
            }
            // Trouble with one order doesn't hold up the others.
            if error.ends_use() { Err(error) } else { Ok(()) }
        }
    }
}

/// Whether a request that didn't go out can go another time. Paykit always refuses one that breaks
/// its rules.
fn can_go_later(error: &PaykitError) -> bool {
    !matches!(
        error,
        PaykitError::Lib(paykit_lib_v02::Error::Validation(_))
            | PaykitError::Refused(Refusal::MessageTooLarge { .. })
    )
}

/// Ends the use of an app that a later opening has taken over, so that nothing was `recorded`.
fn in_time(recorded: bool) -> Result<(), SellerAppError> {
    if recorded {
        Ok(())
    } else {
        Err(seller_app::in_use())
    }
}

/// How a try to give a buyer what they are owed has ended.
enum Given {
    /// They have it, or never get it. That is recorded.
    Done,
    /// It is sent next, and [`note_sent`] records what comes of it.
    Queued,
    Later,
    /// Paykit doesn't credit the payment now, although it could ask the seller's Dispatch.
    Refused,
}

/// Gives a buyer what they are owed, and records that. It is in the app's own records before it
/// goes out, so a repeat gives nothing twice.
async fn give(
    paykit: &mut Paykit,
    seller: &CreatorPubky,
    store: &SellerAppStore,
    requests: &SellerRequests,
    sale: &PayeeActivity,
    request: &OwedRequest,
) -> Result<Given, SellerAppError> {
    // `known`: whether the message is from an earlier try.
    let (message, known) = match request.owed {
        Owed::Receipt => {
            // One that Paykit has already stands, also if the chain takes the payment back.
            let known = activity(paykit, &sale.record).await?.receipt;
            let issuing = match &known {
                Some(_) if request.uncredited => true,
                None if request.uncredited => requests.start_credit(request).await?,
                _ => {
                    let issuing = requests.issue_receipt(store, request).await?;
                    issuing.ok_or_else(seller_app::in_use)?
                }
            };
            if !issuing {
                return Ok(Given::Later);
            }
            let receipt = match &known {
                Some(receipt) => Receipt::Issued(receipt.message().msg_id.clone()),
                None => receipt(paykit, sale).await?,
            };
            match receipt {
                Receipt::Issued(message) => {
                    // After a failure here, the next try gets the same receipt. In Bitcoin the
                    // payment itself made the order paid.
                    if request.uncredited {
                        // The files can show that it paid with another transfer than was known here.
                        let record = activity(paykit, &sale.record).await?;
                        if let Some(transfer) = usdt_transfer(&record) {
                            let credited = [(request.request_hash, transfer)];
                            requests.credited(seller, &credited).await?;
                        }
                    }
                    (message, known.is_some())
                }
                Receipt::Unclear => return Ok(Given::Later),
                Receipt::None { given, elsewhere } => {
                    let over = matches!(given, Given::Done);
                    if !request.uncredited {
                        in_time(requests.no_receipt(store, request, over).await?)?;
                    } else if over {
                        requests.given(request, elsewhere).await?;
                    }
                    return Ok(given);
                }
            }
        }
        Owed::Cancellation | Owed::Closing => {
            // If the app gave up a request that is on its way, nobody would learn that it has arrived.
            if is_being_sent(paykit, sale).await? {
                return Ok(Given::Later);
            }
            cancel(paykit, sale, request.canceled).await?
        }
    };
    // The earlier try has failed or was cut off. What waits for others has nothing to do with it.
    if known && waits(paykit, &message).await? {
        Box::pin(paykit.retry_delivery(&message)).await?;
    }
    note_given(paykit, requests, request, &message).await
}

/// Records whether the buyer has got this `message`, which is what they are owed.
async fn note_given(
    paykit: &Paykit,
    requests: &SellerRequests,
    request: &OwedRequest,
    message: &str,
) -> Result<Given, SellerAppError> {
    if is_next(paykit, message) {
        return Ok(Given::Queued);
    }
    // A request that never reached the buyer is just given up, and its cancellation isn't sent.
    if waits(paykit, message).await? {
        return Ok(Given::Later);
    }
    requests.given(request, false).await?;
    Ok(Given::Done)
}

/// What this buyer is owed and is sent next, each with its message.
pub(crate) async fn owed_next(
    paykit: &Paykit,
    requests: &SellerRequests,
    creator: &CreatorPubky,
    buyer: &[u8; 32],
) -> Result<Vec<(OwedRequest, String)>, SellerAppError> {
    let owed = requests.owed_to(creator, buyer).await?;
    if owed.is_empty() {
        return Ok(Vec::new());
    }
    let sales = seller_app::sales(paykit).await?;
    let mut next = Vec::new();
    for request in owed {
        let Some(sale) = sale(&sales, &request.request_hash) else {
            continue;
        };
        // What still has to be credited or canceled first has no message yet.
        let record = activity(paykit, &sale.record).await?;
        let message = match request.owed {
            Owed::Receipt if !request.uncredited => record.receipt,
            Owed::Cancellation => record.cancellation,
            _ => None,
        };
        let message = message.map(|message| message.message().msg_id.clone());
        next.extend(
            message
                .filter(|id| is_next(paykit, id))
                .map(|id| (request, id)),
        );
    }
    Ok(next)
}

/// Records what has become of the requests that were just sent to this buyer, and of what they were
/// `owed` before that.
pub(crate) async fn note_sent(
    paykit: &Paykit,
    store: &SellerAppStore,
    requests: &SellerRequests,
    creator: &CreatorPubky,
    buyer: &[u8; 32],
    owed: Vec<(OwedRequest, String)>,
) -> Result<(), SellerAppError> {
    for (id, message) in requests.undelivered_to(creator, buyer).await? {
        if let Some(at) = paykit.message_delivery(&message).await? {
            requests.set_delivery(id, (&at).into()).await?;
        }
    }
    // The rest is still on its way.
    let tried = |(_, message): &(_, String)| !is_next(paykit, message);
    for (request, message) in owed.into_iter().filter(tried) {
        if let Given::Later = note_given(paykit, requests, &request, &message).await? {
            in_time(requests.give_later(store, &request).await?)?;
        }
    }
    Ok(())
}

/// Whether there is a receipt for a buyer's proof.
enum Receipt {
    /// This message is it.
    Issued(String),
    /// The app doesn't know yet whether its message counts.
    Unclear,
    /// There is none, and the try has ended as `given`. `elsewhere`: the seller already has the
    /// payment for something else.
    None { given: Given, elsewhere: bool },
}

/// Makes the receipt for the proof of an order, unless there is one. For a USDT transfer that is
/// Paykit's credit.
async fn receipt(paykit: &mut Paykit, sale: &PayeeActivity) -> Result<Receipt, SellerAppError> {
    let ended = match Box::pin(paykit.confirm_payment(&sale.record)).await {
        Ok(Some(message)) => return Ok(Receipt::Issued(message)),
        // The block came too late for a receipt, although an order in Bitcoin is paid.
        Err(PaykitError::Refused(Refusal::PaymentTimeOutside { .. })) => Given::Done,
        Ok(None) => Given::Refused,
        // Whether the transfer has paid for something already can stay unclear.
        Err(PaykitError::Refused(refusal)) if is_for_the_seller(&refusal) => Given::Refused,
        Err(PaykitError::Rail(_) | PaykitError::Refused(Refusal::DispatchUnavailable(_))) => {
            Given::Later
        }
        Err(error) => return Err(error.into()),
    };
    // Paykit confirms no payment that was undone, but a receipt from before stays.
    let record = activity(paykit, &sale.record).await?;
    if let Some(receipt) = &record.receipt {
        return Ok(Receipt::Issued(receipt.message().msg_id.clone()));
    }
    // The app's records don't show a receipt whose way out was cut off.
    let queued = paykit.app().queued_messages(PAYKIT).await?;
    if queued.iter().any(|queued| {
        queued.kept_batch.is_some()
            && queued.kind == Kind::PaymentReceipt.as_str()
            && queued.to == sale.payer
    }) {
        return Ok(Receipt::Unclear);
    }
    // A request takes only one proof, so one that doesn't fit the order ends it.
    let elsewhere = credited_elsewhere(paykit, &sale.record).await?;
    let never = elsewhere || is_refused(&record);
    let given = if never { Given::Done } else { ended };
    Ok(Receipt::None { given, elsewhere })
}

/// Cancels the request of an order, which the seller has `canceled` or which is paid. Returns the
/// message that says so, and whether that is from an earlier try.
async fn cancel(
    paykit: &mut Paykit,
    sale: &PayeeActivity,
    canceled: bool,
) -> Result<(String, bool), SellerAppError> {
    let reason = (!canceled).then(|| PAID_OUTSIDE.to_owned());
    match Box::pin(paykit.cancel_sent_request(&sale.record, reason)).await {
        Ok(message) => Ok((message, false)),
        Err(PaykitError::Refused(Refusal::Cancelled)) => {
            let canceled = activity(paykit, &sale.record).await?.cancellation;
            let canceled = canceled.ok_or(PersistenceError::CorruptOrMissing)?;
            Ok((canceled.message().msg_id.clone(), true))
        }
        Err(error) => Err(error.into()),
    }
}

/// Records how far this request has come, and has it sent next, unless it is among the `next` ones
/// already.
async fn try_again(
    paykit: &mut Paykit,
    requests: &SellerRequests,
    request: &UndeliveredRequest,
    next: &BTreeSet<String>,
) -> Result<(), SellerAppError> {
    let message = &request.message_id;
    // The app forgets a message after 30 days, and a canceled request that never went out at once.
    let Some(at) = paykit.message_delivery(message).await? else {
        return Ok(());
    };
    let at = RequestDelivery::from(&at);
    if at != request.delivery {
        requests.set_delivery(request.id, at).await?;
    }
    // While a buyer hasn't allowed the seller, Paykit tries this only for some minutes, and then once
    // an hour. They can allow the seller at any time, and an order can end before that hour is over.
    if at == RequestDelivery::WaitingForBuyer && !next.contains(message) {
        Box::pin(paykit.retry_delivery(message)).await?;
    }
    Ok(())
}

/// Cancels the requests that would be sent to this buyer next although their order has been canceled or
/// paid. Returns whether there were any. [`SellerAppError::Unfinished`] if one of them can't be canceled
/// yet: nothing may be sent to the buyer then.
///
/// That includes an order whose payment is in no block yet: its buyer would pay twice, but the
/// payment can still be replaced, and a cancellation is final. So a payment with a very low fee
/// holds up what waits for this buyer, until it is in a block, is gone, or its order's payment deadline
/// has passed. Nobody else waits for it.
pub(crate) async fn cancel_ended(
    paykit: &mut Paykit,
    store: &SellerAppStore,
    requests: &SellerRequests,
    buyer: &[u8; 32],
) -> Result<bool, SellerAppError> {
    let mut ended = requests.ended_undelivered(store.app(), buyer).await?;
    // Without a message, it isn't known yet whether the request is among what is sent next.
    let is_next = |message: &String| is_next(paykit, message);
    ended.retain(|(message, _)| message.as_ref().is_none_or(is_next));
    if ended.is_empty() {
        return Ok(false);
    }
    let sales = seller_app::sales(paykit).await?;
    let mut all_canceled = true;
    for (_, request) in ended {
        match cancel_request(paykit, store, requests, &sales, request).await {
            Ok(canceled) => all_canceled &= canceled,
            Err(error) if error.ends_use() => return Err(error),
            Err(_) => all_canceled = false,
        }
    }
    if all_canceled {
        Ok(true)
    } else {
        Err(SellerAppError::Unfinished)
    }
}

/// Cancels the request of an order that has ended. `false` if it can't be canceled yet, as one that
/// [`SellerRequests::ended_undelivered`] has as `None`.
async fn cancel_request(
    paykit: &mut Paykit,
    store: &SellerAppStore,
    requests: &SellerRequests,
    sales: &[PayeeActivity],
    request: Option<OwedRequest>,
) -> Result<bool, SellerAppError> {
    let Some(mut request) = request else {
        return Ok(false);
    };
    let Some(sale) = sale(sales, &request.request_hash) else {
        return Ok(false);
    };
    // Its payment may have left its block, or a proof has come.
    if request.owed == Owed::Closing {
        let closing = requests.close(store, &mut request).await?;
        if !closing.ok_or_else(seller_app::in_use)? {
            return Ok(false);
        }
    }
    cancel(paykit, sale, request.canceled).await?;
    Ok(true)
}

fn sale<'a>(sales: &'a [PayeeActivity], request: &[u8; 32]) -> Option<&'a PayeeActivity> {
    sales
        .iter()
        .find(|sale| sale.request_hash.as_ref() == Some(request))
}

/// Whether this message is being sent, or is to be next, so that nobody knows yet what comes of it.
fn is_next(paykit: &Paykit, message: &str) -> bool {
    paykit.messages_to_send().contains(message)
}

/// Whether the request of this `sale` is being sent, or is to be next. If its order has ended, the next
/// step of that cancels it, unless it has arrived by then.
async fn is_being_sent(paykit: &Paykit, sale: &PayeeActivity) -> Result<bool, SellerAppError> {
    let request = activity(paykit, &sale.record).await?.request;
    Ok(request.is_some_and(|request| is_next(paykit, &request.message().msg_id)))
}

/// Whether this message still waits in the app.
async fn waits(paykit: &Paykit, message: &str) -> Result<bool, SellerAppError> {
    let queued = paykit.app().queued_messages(PAYKIT).await?;
    Ok(queued.iter().any(|queued| queued.msg_id == message))
}

/// Whether Paykit credits a payment after this refusal only if the seller says so.
const fn is_for_the_seller(refusal: &Refusal) -> bool {
    matches!(
        refusal,
        Refusal::MaybeCredited
            | Refusal::SettlementBucketFull { .. }
            | Refusal::HeldForUser(_)
            | Refusal::Divergent { .. }
    )
}

/// Whether the seller already has the payment in this record for something else, maybe in another
/// of their apps.
async fn credited_elsewhere(paykit: &Paykit, record: &[u8; 32]) -> Result<bool, SellerAppError> {
    let notices = paykit.notices().await?;
    Ok(notices.iter().any(|notice| {
        matches!(
            notice.settlement,
            Some(SettlementSubject::CreditedElsewhere { record: of, .. }) if of == *record
        )
    }))
}

/// Notes in the log that a buyer has reported another payment of an order, once for each order. It
/// counts for nothing: a request takes one proof, and Paykit doesn't check the other.
pub(crate) async fn note_second_payments(paykit: &mut Paykit) -> Result<(), PaykitError> {
    for notice in paykit.notices().await? {
        if notice.kind == NoticeKind::DuplicatePaymentProof {
            paykit.acknowledge_notice(&notice.id).await?;
            tracing::warn!(
                event = "paykit_order_paid_twice",
                "A buyer reports a second payment of an order. Only the first one counts for it"
            );
        }
    }
    Ok(())
}

/// The buyer and the request of an order.
///
/// It always names where to pay. An order that can be paid in one way asks for the exact amount
/// in that currency. One that can be paid in several asks for its price, with a fixed rate for
/// each other currency: a buyer's app offers no currency without one.
///
/// A buyer can start to pay it until the proposal expires, which is never after the deadline of
/// its order. In Bitcoin its own payment deadline is later, see [`MINED_WITHIN`].
fn request(intent: &DeliveryIntentV1) -> Result<([u8; 32], RequestDraft), PersistenceError> {
    let terms = intent.terms().map_err(corrupt)?;
    let buyer = parse_reader(intent.reader_pubky()).map_err(corrupt)?;
    // This fails if an offered currency has no rate.
    let record = InvoicePaymentRecordV1::from_intent(0, intent)?;
    let (amount, rates) = match (record.has_bitcoin(), record.has_usdt()) {
        (true, false) => {
            let sats = record.bitcoin_required_amount()?;
            (exact(CriterionAsset::Btc, sats)?, None)
        }
        (false, true) => {
            let units = record.usdt_required_amount()?;
            (exact(CriterionAsset::Usdt, units)?, None)
        }
        (true, true) => {
            let rates = terms.rates.iter().map(|rate| {
                let (asset, value) = (Asset::new(&rate.asset)?, Decimal::new(&rate.value)?);
                Rate::new(asset, value)
            });
            let rates = rates.collect::<Result<Vec<_>, _>>().map_err(corrupt)?;
            (amount(&terms.asset, &terms.amount)?, Some(rates))
        }
        (false, false) => return Err(PersistenceError::CorruptOrMissing),
    };
    let endpoints = terms.payment_endpoints.keys().map(|identifier| {
        let identifier = PaymentEndpointIdentifier::new(identifier).map_err(corrupt)?;
        // An order keeps every address in an object. A buyer's app takes the address alone.
        let payload = if is_bitcoin(&identifier) {
            record.bitcoin_address()?.to_owned()
        } else if !is_usdt(&identifier) {
            return Err(PersistenceError::CorruptOrMissing);
        } else {
            let address = record.usdt_address()?;
            address.ok_or(PersistenceError::CorruptOrMissing)?.payload()
        };
        let payload = PaymentEndpointPayload::new(&payload).map_err(corrupt)?;
        Ok((identifier, payload))
    });
    let endpoints = endpoints.collect::<Result<BTreeMap<_, _>, PersistenceError>>()?;
    let mut draft = RequestDraft::new(
        amount,
        PaymentReference::new(&terms.payment_reference).map_err(corrupt)?,
        RequestDestination::Endpoints(endpoints),
    );
    draft.conversion = rates.map(Conversion::Fixed);
    draft.proposal_expires_at_ms = milliseconds(terms.proposal_expires_at.as_deref())?;
    let mined_within = if record.has_bitcoin() {
        MINED_WITHIN
    } else {
        Duration::ZERO
    };
    let deadline = milliseconds(terms.payment_deadline.as_deref())?;
    draft.payment_deadline_ms = deadline.map(|at| at + mined_within.as_millis() as u64);
    if !terms.metadata.is_empty() {
        draft.metadata = Some(terms.metadata.clone());
    }
    Ok((identity_key(&buyer)?, draft))
}

fn exact(asset: CriterionAsset, units: u64) -> Result<PaymentAmount, PersistenceError> {
    amount(
        &asset.as_str().to_ascii_lowercase(),
        &asset.decimal_amount(units),
    )
}

fn amount(asset: &str, value: &str) -> Result<PaymentAmount, PersistenceError> {
    Ok(PaymentAmount {
        asset: Asset::new(asset).map_err(corrupt)?,
        value: Decimal::new(value).map_err(corrupt)?,
    })
}

fn milliseconds(time: Option<&str>) -> Result<Option<u64>, PersistenceError> {
    let Some(time) = time else {
        return Ok(None);
    };
    let time = OffsetDateTime::parse(time, &Rfc3339).map_err(corrupt)?;
    let milliseconds = time.unix_timestamp_nanos() / 1_000_000;
    milliseconds.try_into().map(Some).map_err(corrupt)
}

impl From<&MessageDelivery> for RequestDelivery {
    fn from(message: &MessageDelivery) -> Self {
        match message {
            MessageDelivery::WaitingForAdmission { .. } => Self::WaitingForBuyer,
            MessageDelivery::Accepted { .. } => Self::Delivered,
            MessageDelivery::Failed { .. } => Self::Failed,
            _ => Self::OnItsWay,
        }
    }
}

/// How long to wait between two tries. A buyer's Dispatch refuses a seller it doesn't know
/// more than once a second, and each of their orders is a try of its own.
fn pause(waiting: &[UndeliveredRequest]) -> Duration {
    let young = waiting.iter().any(|request| request.sent_ago < YOUNG);
    let mut per_buyer = HashMap::<_, u64>::new();
    for request in waiting {
        *per_buyer.entry(request.buyer.as_bytes()).or_default() += 1;
    }
    let most = per_buyer.into_values().max().unwrap_or(0);
    let pause = if young { SOON } else { LATER };
    pause.max(Duration::from_secs(most))
}

fn corrupt<E>(_: E) -> PersistenceError {
    PersistenceError::CorruptOrMissing
}

#[cfg(test)]
mod tests {
    use paykit_lib_v02::{
        Label,
        bodies::{PaymentDeadline, PaymentRequest},
        kinds::MAX_RECORDED_KIND_LEN,
    };
    use pubky_dispatch_client::app::AppError;

    use super::*;
    use crate::application::marketplace_terms::tests::{BTC_ADDRESS, intent};

    const BITCOIN: &str = "btc-bitcoin-p2wpkh";
    const USDT: &str = "usdt-arbitrum-address";
    /// The address of the test orders with its EIP-55 checksum.
    const USDT_ADDRESS: &str = "0x6813Eb9362372EEF6200f3b1dbC3f819671cBA69";

    fn draft(
        amount: &str,
        asset: &str,
        endpoints: &[&str],
        rates: &[(&str, &str)],
    ) -> RequestDraft {
        request(&intent(amount, asset, endpoints, rates)).unwrap().1
    }

    fn asks_for(draft: &RequestDraft) -> (String, &str) {
        (draft.amount.value.to_string(), draft.amount.asset.as_str())
    }

    #[test]
    fn an_order_with_one_payment_method_asks_for_the_exact_amount_in_it() {
        let rates = [("btc", "0.000012345679012346")];
        let dollars_in_bitcoin = draft("5.00", "usd", &[BITCOIN], &rates);
        assert_eq!(asks_for(&dollars_in_bitcoin), ("0.00006173".into(), "btc"));
        let bitcoin = draft("0.00000100", "btc", &[BITCOIN], &[]);
        assert_eq!(asks_for(&bitcoin), ("0.00000100".into(), "btc"));
        let dollars_in_usdt = draft("5.00", "usd", &[USDT], &[("usdt", "1")]);
        assert_eq!(asks_for(&dollars_in_usdt), ("5.000000".into(), "usdt"));
        for draft in [dollars_in_bitcoin, bitcoin, dollars_in_usdt] {
            assert_eq!(draft.conversion, None);
        }
    }

    #[test]
    fn an_order_with_two_payment_methods_asks_for_its_price_with_a_rate_for_each() {
        let bitcoin = ("btc", "0.000012345679012346");
        let rate = |(asset, value): (&str, &str)| {
            Rate::new(Asset::new(asset).unwrap(), Decimal::new(value).unwrap()).unwrap()
        };
        let both = draft("5.00", "usd", &[BITCOIN, USDT], &[bitcoin, ("usdt", "1")]);
        assert_eq!(asks_for(&both), ("5.00".into(), "usd"));
        let rates = vec![rate(bitcoin), rate(("usdt", "1"))];
        assert_eq!(both.conversion, Some(Conversion::Fixed(rates)));

        // The price's own currency needs none.
        let both = draft("5.000000", "usdt", &[BITCOIN, USDT], &[bitcoin]);
        assert_eq!(asks_for(&both), ("5.000000".into(), "usdt"));
        assert_eq!(
            both.conversion,
            Some(Conversion::Fixed(vec![rate(bitcoin)]))
        );
    }

    /// The deadline of an order is the end of its rate, so it has to be there also when the
    /// request carries no rate. The block with a Bitcoin payment can come up to 24 hours later.
    #[test]
    fn a_request_can_be_paid_until_the_deadline_of_its_order() {
        let (bitcoin, usdt) = (("btc", "0.000012345679012346"), ("usdt", "1"));
        for (endpoints, rates, deadline) in [
            (&[BITCOIN][..], &[bitcoin][..], 1_797_944_400_000),
            (&[BITCOIN, USDT], &[bitcoin, usdt], 1_797_944_400_000),
            (&[USDT], &[usdt], 1_797_858_000_000),
        ] {
            let mut order = intent("5.00", "usd", endpoints, rates);
            order
                .set_deadlines("2026-12-21T12:30:00Z".into(), "2026-12-21T13:00:00Z".into())
                .unwrap();
            let draft = request(&order).unwrap().1;
            assert_eq!(draft.conversion.is_some(), endpoints.len() > 1);
            assert_eq!(draft.proposal_expires_at_ms, Some(1_797_856_200_000));
            assert_eq!(draft.payment_deadline_ms, Some(deadline));
        }
    }

    #[test]
    fn an_order_without_a_rate_it_needs_is_never_a_request() {
        for (endpoints, rates) in [
            (&[BITCOIN][..], &[][..]),
            (&[BITCOIN, USDT], &[("btc", "0.000012345679012346")]),
            (&[BITCOIN, USDT], &[("usdt", "1")]),
        ] {
            assert!(request(&intent("5.00", "usd", endpoints, rates)).is_err());
        }
    }

    #[test]
    fn every_request_names_where_to_pay() {
        let rates = [("btc", "0.000012345679012346"), ("usdt", "1")];
        for (endpoints, rates) in [
            (&[BITCOIN][..], &rates[..1]),
            (&[USDT], &rates[1..]),
            (&[BITCOIN, USDT], &rates),
        ] {
            let offered = intent("5.00", "usd", endpoints, rates);
            let RequestDestination::Endpoints(named) = request(&offered).unwrap().1.destination
            else {
                panic!("a request without endpoints");
            };
            let named = named
                .iter()
                .map(|(identifier, payload)| (identifier.as_str(), payload.as_str()));
            // The address alone, although the order keeps it in an object.
            assert!(named.eq(endpoints.iter().map(|id| {
                let address = if *id == BITCOIN {
                    BTC_ADDRESS
                } else {
                    USDT_ADDRESS
                };
                (*id, address)
            })));
        }
    }

    /// Paykit drops a larger message without an answer.
    #[test]
    fn the_largest_request_is_far_smaller_than_paykit_allows() {
        let mut largest = draft(
            "18446744073709.55",
            "usd",
            &["btc-regtest-p2wpkh", USDT],
            &[("btc", "0.000000000345679012"), ("usdt", "1")],
        );
        largest.metadata = Some(serde_json::Map::from_iter([(
            "note".into(),
            "\u{1f6d2}".repeat(140).into(),
        )]));
        let end_of_time = 253_402_300_799_999;
        let request = PaymentRequest {
            amount: largest.amount,
            payment_reference: largest.payment_reference,
            proposal_expires_at: Some(end_of_time),
            payment_deadline: Some(PaymentDeadline::At(end_of_time)),
            recurrence: None,
            destination: largest.destination,
            per_period_endpoints: false,
            label: Some(Label::new(&"a".repeat(32)).unwrap()),
            accepted_payment_endpoint_identifiers: None,
            conversion: largest.conversion,
            metadata: largest.metadata,
        };
        let body = serde_json::to_vec(&request.to_body().unwrap()).unwrap();
        assert!(8 * body.len() < MAX_RECORDED_KIND_LEN, "{}", body.len());
    }

    #[test]
    fn a_request_that_breaks_the_rules_is_not_tried_again() {
        let validation = paykit_lib_v02::Error::Validation(String::new());
        let too_large = Refusal::MessageTooLarge {
            kind: "paykit.payment_request".to_owned(),
            rule: String::new(),
        };
        assert!(!can_go_later(&PaykitError::Lib(validation)));
        assert!(!can_go_later(&PaykitError::Refused(too_large)));
        let unreadable = paykit_lib_v02::Error::Invalid(String::new());
        assert!(can_go_later(&PaykitError::Lib(unreadable)));
        assert!(can_go_later(&AppError::ExpiredUnsent.into()));
    }

    #[test]
    fn a_new_request_is_tried_more_often_and_a_buyer_never_too_often() {
        let waiting = |buyer, seconds| UndeliveredRequest {
            id: Uuid::nil(),
            message_id: String::new(),
            delivery: RequestDelivery::WaitingForBuyer,
            buyer: crate::crypto::LookupHash::from_bytes([buyer; 32]),
            sent_ago: Duration::from_secs(seconds),
        };
        assert_eq!(pause(&[waiting(1, 119)]), SOON);
        assert_eq!(pause(&[waiting(1, 120)]), LATER);
        assert_eq!(pause(&[waiting(1, 3_600), waiting(2, 5)]), SOON);
        let mut same_buyer = vec![waiting(1, 5); 15];
        same_buyer.extend(vec![waiting(2, 5); 3]);
        assert_eq!(pause(&same_buyer), Duration::from_secs(15));
    }
}
