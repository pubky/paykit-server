//! The sellers' open apps, and reading their feeds.
//!
//! Loading an app reads every request it ever sent. So an app stays open from one use to the
//! next, and is closed only when nobody has used it for a while.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use paykit_sdk_v02::{
    HistoryStep, HistoryStepAnswer, HistoryWork, PayeeActivity, PayeeStatus, Paykit, PeerWork,
    RequestDestination, StepAnswer, StepAsk,
};
use pubky_dispatch_client::{
    app::{AppError, FeedWait, ParkReason, WaitPace, Woken},
    transport::BoxFuture,
};
use thiserror::Error;
use tokio::{
    sync::{Mutex, OwnedMutexGuard},
    time::MissedTickBehavior,
};
use uuid::Uuid;

use crate::{
    config::BitcoinNetwork,
    domain::{locks::CreatorPubky, payment_request_lifecycle::PaymentRequestLifecycleState},
    persistence::{
        PersistenceError, SellerApp, SellerAppStage, SellerAppStore, SellerRequests, UnclearRequest,
    },
    runtime::{Runtime, TaskRegistry},
    seller_addresses::{MARGIN, NextAddress},
    seller_app::{self, EarlierApp, SellerAppError, SellerAppHost},
    seller_history::{End, Histories, Run, read_moved},
    seller_lookup::{Outcome, answer, look_up},
    seller_orders::{cancel_ended, note_second_payments, note_sent, owed_next},
    seller_payments::usdt_transfer,
    seller_sendings::Sendings,
    usdt::ProvenTransfer,
    usdt_proof::is_usdt,
    workers::observer::ElectrumPort,
};

/// How long the Dispatch holds one wait for news.
const WAIT_SECONDS: u32 = 25;
/// How long an app stays open after its last use.
const IDLE: Duration = Duration::from_secs(5 * 60);
/// How often the server looks which apps it has to join, read or close.
const UPKEEP: Duration = Duration::from_secs(60);
/// How long one app may take to join, or to be read once a day, before the next one's turn.
const TURN: Duration = Duration::from_secs(15);
/// After how long an app is tried again of which the server couldn't tell whether it can be used.
const TRIED_AGAIN: Duration = Duration::from_secs(10);
/// How long the server does nothing for the orders of an app whose state it couldn't read.
const UNREADABLE_FOR: Duration = Duration::from_secs(10 * 60);
/// How long a seller gets no new orders once their Dispatch had no room for something. The next order
/// after that tries again.
const FULL_FOR: Duration = Duration::from_secs(10 * 60);
/// After how long an app that stays open tries again to send everything that hasn't got through.
const SENT_AGAIN_MS: u64 = 60 * 60 * 1000;
/// How long work that has time waits before it looks again whether an app is free.
const LET_OTHERS_GO: Duration = Duration::from_millis(100);
/// How many reads of a feed have to fail in a row before the log says so. The pauses between so many
/// take 15 seconds.
const FAILED_READS: u32 = 5;

#[derive(Debug, Error)]
pub enum SellerFeedError {
    /// The seller never connected, or their app can't go on without them.
    #[error("the seller has to connect again")]
    ReconnectRequired,
    #[error(transparent)]
    App(SellerAppError),
    /// The work on the app panicked, or the app was closed in the middle of it, or the server is
    /// shutting down or has lost its database.
    #[error("the work on the seller's app was stopped")]
    Stopped,
}

impl From<SellerAppError> for SellerFeedError {
    fn from(error: SellerAppError) -> Self {
        if error.needs_reconnect() {
            Self::ReconnectRequired
        } else {
            Self::App(error)
        }
    }
}

impl From<PersistenceError> for SellerFeedError {
    fn from(error: PersistenceError) -> Self {
        Self::App(error.into())
    }
}

/// A seller's open app. Whoever holds the lock is its only user.
type Seat = Mutex<Option<OpenApp>>;

struct OpenApp {
    id: Uuid,
    /// The app sells under this one.
    label: String,
    paykit: Paykit,
    store: Arc<SellerAppStore>,
    used_at: Instant,
    /// The buyers' answers that are on their orders, or get there along with their requests. After
    /// loading the app none is known to be, because the server can have stopped in between.
    recorded: Vec<Answer>,
    /// The requests with a proof in USDT that has been read, and whether they had a receipt then.
    proven: HashMap<[u8; 32], bool>,
    /// What the app has read and couldn't put in its records for want of room. It tries that again at
    /// every read.
    without_room: HashSet<u64>,
    /// A task waits for the app to be free, and then sends what it has kept.
    sends_kept: bool,
    /// When a read last tried to send everything that the app has queued.
    sent_at_ms: Option<u64>,
    /// The app was restored from an earlier copy of the database, and hasn't caught up yet.
    restoring: bool,
}

impl OpenApp {
    fn new(app: &SellerApp, paykit: Paykit, store: Arc<SellerAppStore>) -> Self {
        Self {
            id: app.id,
            label: app.label.clone(),
            paykit,
            store,
            used_at: Instant::now(),
            recorded: Vec::new(),
            proven: HashMap::new(),
            without_room: HashSet::new(),
            sends_kept: false,
            sent_at_ms: None,
            restoring: false,
        }
    }

    /// Whether it has nothing left to ask anybody's server.
    fn is_done(&self) -> bool {
        !self.restoring
            && self.paykit.messages_to_send().is_empty()
            && !self.paykit.kept_to_send()
            && !self.paykit.app().awaits_first_answers()
    }

    /// Takes down what it couldn't put in its records for want of room. Returns whether there is
    /// something new.
    ///
    /// Each of these counts only once, because one that is too large never gets there, however much
    /// room there is.
    async fn note_without_room(&mut self) -> bool {
        // If the store has failed, the next use finds out.
        let stored = self.paykit.app_mut().parked_entries().await;
        let Ok(stored) = stored else {
            return false;
        };
        let waiting = stored.iter().filter(|it| it.reason == ParkReason::Quota);
        let waiting: HashSet<_> = waiting.map(|it| it.stored_id).collect();
        let new = !waiting.is_subset(&self.without_room);
        self.without_room = waiting;
        new
    }

    /// Records that its feed was read to the end.
    async fn mark_read(&self) -> Result<(), SellerAppError> {
        if self.store.mark_read().await? {
            Ok(())
        } else {
            Err(seller_app::in_use())
        }
    }
}

/// What the buyer of a request has answered.
type Answer = ([u8; 32], PaymentRequestLifecycleState);

/// Why a seller's app could do nothing the last time.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unusable {
    /// This version can't read its state, however often it tries.
    State,
    /// It can't sell with its certificate. The seller can give it another one at any time.
    Certificate,
}

/// An app that could do nothing the last time.
struct Noted {
    seller: CreatorPubky,
    why: Unusable,
    at: Instant,
}

pub struct SellerFeeds {
    host: SellerAppHost,
    seats: StdMutex<HashMap<CreatorPubky, Arc<Seat>>>,
    sendings: Sendings,
    histories: Histories,
    /// The apps that could do nothing the last time. It isn't stored, so another version still serves
    /// them.
    unusable: StdMutex<HashMap<Uuid, Noted>>,
    /// The sellers whose Dispatch has no room for their payments, and when it last said so. It isn't
    /// stored, because the next new order finds out again.
    full: StdMutex<HashMap<CreatorPubky, Instant>>,
    /// The work under way on the apps.
    work: Arc<TaskRegistry>,
    /// Says whether new work may begin. Without it, it always may.
    runtime: Option<Arc<Runtime>>,
    /// Shows which addresses somebody has paid to. Without it, no app is restored.
    chain: Option<(Arc<dyn ElectrumPort>, BitcoinNetwork)>,
}

impl SellerFeeds {
    pub fn new(host: SellerAppHost) -> Self {
        Self {
            host,
            seats: StdMutex::default(),
            sendings: Sendings::default(),
            histories: Histories::default(),
            unusable: StdMutex::default(),
            full: StdMutex::default(),
            work: Arc::default(),
            runtime: None,
            chain: None,
        }
    }

    pub fn with_chain(mut self, chain: Arc<dyn ElectrumPort>, network: BitcoinNetwork) -> Self {
        self.chain = Some((chain, network));
        self
    }

    /// Begins no work once the server stops or has lost its database to another one, and lets
    /// it end the work under way.
    pub(crate) fn with_runtime(mut self, runtime: Arc<Runtime>) -> Self {
        self.work = Arc::clone(runtime.settling_children());
        self.runtime = Some(runtime);
        self
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn with_runtime_for_test(self, runtime: Arc<Runtime>) -> Self {
        self.with_runtime(runtime)
    }

    /// Works on the finished payments of only so many sellers at once, whose Homeservers have this long
    /// for an answer.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn with_histories_for_test(mut self, at_once: usize, answer: Duration) -> Self {
        self.histories = Histories::new(at_once, answer);
        self
    }

    pub fn host(&self) -> &SellerAppHost {
        &self.host
    }

    pub(crate) fn histories(&self) -> &Histories {
        &self.histories
    }

    /// Runs `work` on the seller's app, which is loaded first if it isn't open. One caller at
    /// a time uses an app; the others wait.
    ///
    /// Work that has begun goes on to its end when the caller stops waiting for it, so the next
    /// user never meets a write that is still under way. Its result counts only if no other server
    /// has opened the app meanwhile, because it may rest on what the app has read alone.
    ///
    /// An app that is being restored is only read until it has caught up. Before that, it could give
    /// a buyer something twice.
    pub async fn with<T, W>(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        work: W,
    ) -> Result<T, SellerFeedError>
    where
        T: Send + 'static,
        W: for<'a> FnOnce(&'a mut Paykit) -> BoxFuture<'a, Result<T, SellerAppError>>
            + Send
            + 'static,
    {
        self.with_store(creator, move |paykit, _| work(paykit))
            .await
    }

    /// Like [`Self::with`], for work that also records something which only the app's latest
    /// opening may record.
    pub(crate) async fn with_store<T, W>(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        work: W,
    ) -> Result<T, SellerFeedError>
    where
        T: Send + 'static,
        W: for<'a> FnOnce(
                &'a mut Paykit,
                &'a SellerAppStore,
            ) -> BoxFuture<'a, Result<T, SellerAppError>>
            + Send
            + 'static,
    {
        self.on_seat(creator, move |feeds, creator, seat| {
            Box::pin(async move {
                let work = feeds.use_app(creator, seat, |app| {
                    if app.restoring {
                        return Box::pin(async { Err(SellerAppError::Unfinished) });
                    }
                    work(&mut app.paykit, &app.store)
                });
                work.await
            })
        })
        .await
    }

    async fn use_app<T, W>(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        seat: &mut Option<OpenApp>,
        work: W,
    ) -> Result<T, SellerFeedError>
    where
        W: for<'a> FnOnce(&'a mut OpenApp) -> BoxFuture<'a, Result<T, SellerAppError>>,
    {
        let mut app = Box::pin(self.open(creator, seat)).await?;
        let result = match work(&mut app).await {
            Err(error) if error.ends_use() => Err(error),
            result => self.begin_to_ask(creator, &mut app).await.and(result),
        };
        let can_sell = seller_app::can_sell(&app.paykit, &app.label);
        self.note_usable(creator, app.id, &result, can_sell);
        match &result {
            Err(error) if error.closes_store() => {}
            // To an app that is out of date, what a later opening did can look like trouble that
            // only the seller can end.
            Err(error) if error.needs_reconnect() => {
                // Nobody opens an app that has ended, so the answers it knows come first.
                let requests = self.host.requests();
                record_news(&mut app, requests, creator, Vec::new(), false).await?;
                if !app.store.end().await? {
                    return Err(seller_app::in_use().into());
                }
            }
            _ if app.store.is_writer().await? => {
                // A use can end well although the store has closed on the way.
                if app.store.is_open() {
                    app.used_at = Instant::now();
                    *seat = Some(app);
                }
            }
            _ => return Err(seller_app::in_use().into()),
        }
        Ok(result?)
    }

    /// Begins to send what a use has queued or kept, and to look up who has written to the app, each in
    /// a task of its own.
    async fn begin_to_ask(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        app: &mut OpenApp,
    ) -> Result<(), SellerAppError> {
        if !app.restoring && !app.sends_kept && app.paykit.kept_to_send() {
            app.sends_kept = true;
            self.sendings.send_kept(self, creator);
        }
        let due = if app.restoring {
            // Until it has caught up it could send something twice.
            seller_app::look_ups_due(&mut app.paykit)
        } else {
            app.paykit.work_due()
        };
        for work in due {
            match peer_step(app, self.host.requests(), creator, &work, None).await {
                Ok(Some(ask)) => self.sendings.go_on(self, creator, work, ask),
                Err(error) if error.ends_use() => return Err(error),
                // Trouble with one buyer holds up nobody else. The next flush tries it again.
                Ok(None) | Err(_) => {}
            }
        }
        Ok(())
    }

    /// Goes on with `work` after an `answer`. Returns what to ask next.
    pub(crate) async fn peer_step(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        work: PeerWork,
        answer: StepAnswer,
    ) -> Result<Option<StepAsk>, SellerFeedError> {
        self.on_seat(creator, move |feeds, creator, seat| {
            Box::pin(async move {
                // An app that has been opened again, or not yet, knows nothing of it.
                if seat.is_none() {
                    return Ok(None);
                }
                let (requests, seller) = (feeds.host.requests().clone(), creator.clone());
                let step = feeds.use_app(creator, seat, move |app| {
                    Box::pin(async move {
                        peer_step(app, &requests, &seller, &work, Some(answer)).await
                    })
                });
                step.await
            })
        })
        .await
    }

    /// Sends what the seller's app has kept behind something that their Dispatch hadn't answered, once
    /// nobody needs the app.
    ///
    /// Whoever needs it meanwhile ends this, so nobody waits for a Dispatch that doesn't answer. It
    /// begins again after them.
    pub(crate) async fn send_kept(self: &Arc<Self>, creator: &CreatorPubky) {
        let seat = self.free_seat(creator).await;
        let sent = self.work_on(seat, creator, |feeds, creator, seat| {
            Box::pin(async move {
                // An app that has been closed sends it with its next read.
                let Some(app) = seat else {
                    return Ok(());
                };
                app.sends_kept = false;
                let (others, seller) = (Arc::clone(feeds), creator.clone());
                let send = feeds.use_app(creator, seat, move |app| {
                    Box::pin(async move {
                        let holders = Arc::strong_count(&app.store);
                        while app.paykit.kept_to_send() {
                            tokio::select! {
                                biased;
                                () = others.until_needed(&seller) => break,
                                sent = Box::pin(app.paykit.send_kept()) => sent?,
                            }
                        }
                        // A commit that this cut off goes on, and holds the store until its end. Only
                        // then can the app load what it has saved. If this closed the app instead, its
                        // next read would wait for the Dispatch, and everybody else for the app.
                        while Arc::strong_count(&app.store) > holders {
                            tokio::time::sleep(LET_OTHERS_GO).await;
                        }
                        app.paykit.app_mut().pending_duty_events().await?;
                        Ok(())
                    })
                });
                send.await
            })
        });
        // What fails goes out with the next read.
        let _ = sent.await;
    }

    /// Waits until everything that the uses so far have queued was tried, and everybody looked up who
    /// has written.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn wait_until_sent(&self) {
        self.sendings.wait_until_done().await;
    }

    /// Begins to keep the seller's finished payments on their own Homeserver. Does nothing if the last
    /// time is not long ago, or if the seller hasn't let the server into the folder.
    ///
    /// Whoever waits for the app meanwhile waits for one look at what there is to do. It can't be left
    /// for the next read, which comes a day later if the seller is quiet.
    async fn begin_history(self: &Arc<Self>, creator: &CreatorPubky, seat: &mut Option<OpenApp>) {
        let Some(app) = seat.as_ref().map(|app| app.id) else {
            return;
        };
        let Some(run) = Run::begin(self, creator, app) else {
            return;
        };
        // It is read again once the run has its turn.
        if let Err(end) = run.grant().await {
            return run.end(end);
        }
        let first = self.step_history(creator, seat, HistoryWork::idle(), None);
        match first.await {
            Ok(Some((work, step))) => run.go_on(work, step),
            Ok(None) => run.done().await,
            Err(_) => run.end(End::Failed),
        }
    }

    /// Reads what the seller's own Homeserver says about payments that are about to be credited, if
    /// the seller has let the server into the folder. Everybody can use their app meanwhile.
    /// [`End::Unfinished`] while a grant that may still come would let it in.
    pub(crate) async fn read_moved(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        work: Vec<(HistoryWork, HistoryStep)>,
    ) -> Result<End, SellerFeedError> {
        let awaits_grant = self.histories.awaits_grant(creator, self.host.now_ms());
        let apps = self.host.apps();
        let Some((app, _)) = apps.app_of(creator).await? else {
            return Ok(End::Refused);
        };
        let end = match apps.homeserver_grant(app, creator).await? {
            Some(grant) => read_moved(self, creator, grant, work).await,
            None => End::Refused,
        };
        if end == End::Refused {
            if awaits_grant {
                return Ok(End::Unfinished);
            }
            self.histories.refused(creator, app);
        }
        Ok(end)
    }

    /// Goes on with `work` after an `answer`, once nobody else needs the app. Returns the next step.
    /// Paykit ignores the answer if the seller has replaced the app since the work began.
    pub(crate) async fn history_step(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        work: HistoryWork,
        answer: HistoryStepAnswer,
    ) -> Result<Option<(HistoryWork, HistoryStep)>, SellerFeedError> {
        let seat = self.free_seat(creator).await;
        self.work_on(seat, creator, move |feeds, creator, seat| {
            Box::pin(async move {
                // An app that has been closed knows nothing of it. The next run begins again.
                if seat.is_none() {
                    return Err(SellerFeedError::Stopped);
                }
                let step = feeds.step_history(creator, seat, work, Some(answer));
                step.await
            })
        })
        .await
    }

    async fn step_history(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        seat: &mut Option<OpenApp>,
        mut work: HistoryWork,
        answer: Option<HistoryStepAnswer>,
    ) -> Result<Option<(HistoryWork, HistoryStep)>, SellerFeedError> {
        let step = self.use_app(creator, seat, |app| {
            Box::pin(async move {
                if let Some(answer) = answer {
                    app.paykit.finish_history_step(&mut work, answer).await?;
                }
                let next = app.paykit.next_history_step(&mut work).await?;
                Ok(next.map(|step| (work, step)))
            })
        });
        step.await
    }

    /// Waits until everything was tried at the sellers' Homeservers that has begun so far.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn wait_until_kept(&self) {
        self.histories.wait_until_done().await;
    }

    /// Joins with an accepted approval, or takes a renewed certificate. A failure is the app's own
    /// [`SellerFeedError::App`], also when the seller has to connect again.
    pub async fn connect(self: &Arc<Self>, id: Uuid) -> Result<(), SellerFeedError> {
        let app = self.host.apps().load(id).await?;
        let creator = app.creator.clone();
        self.on_seat(&creator, move |feeds, creator, seat| {
            Box::pin(async move {
                // Two openings of one app would shut each other out.
                *seat = None;
                let connected = Box::pin(feeds.take_over(creator, id)).await;
                if connected.is_ok() {
                    feeds.histories.connected(creator);
                }
                feeds.note_usable(creator, id, &connected, true);
                if connected.is_ok() {
                    // They can have another Dispatch now. The next order finds out whether it has room.
                    feeds.note_room(creator);
                    // What failed before says nothing about the app that they have now. If this fails,
                    // the orders are tried after their pause.
                    let _ = feeds.host.requests().try_now(creator).await;
                }
                // What the read left to send goes out now. An app that keeps something could send a
                // request that the server doesn't know of, so it goes on with its next read.
                if let Ok(true) = connected {
                    let send = feeds.use_app(creator, seat, |app| {
                        Box::pin(async move { Ok(Box::pin(app.paykit.flush()).await?) })
                    });
                    // What fails goes out with the next request that is tried again.
                    let _ = send.await;
                    if seat.as_ref().is_some_and(OpenApp::is_done) {
                        *seat = None;
                    }
                }
                if let Err(error) = &connected
                    && error.needs_reconnect()
                    && !error.is_unreadable()
                {
                    feeds.host.apps().never_joins(&app).await?;
                    // An app that has joined ends with a use, which first records what the buyers have
                    // answered. The next one could be the daily read, so a failure of this one counts:
                    // the caller tries again.
                    let read = Box::pin(feeds.read_app(creator, seat)).await;
                    if let Err(error @ SellerFeedError::App(_)) = read {
                        return Err(error);
                    }
                }
                connected.map(drop).map_err(SellerFeedError::App)
            })
        })
        .await
    }

    /// Lets an approved or renewed app go on with the seller's orders. If the seller has changed
    /// something, some of the orders end now, so what the buyers have answered and what became of
    /// the unclear requests is recorded first. Returns whether all of that is known.
    async fn take_over(&self, creator: &CreatorPubky, id: Uuid) -> Result<bool, SellerAppError> {
        let (app, paykit, store, complete) = Box::pin(self.host.connect(id)).await?;
        let mut open = OpenApp::new(&app, paykit, store);
        let requests = self.host.requests();
        let unclear = requests.unclear(creator).await?;
        let recorded = record_news(&mut open, requests, creator, unclear, complete).await?;
        let complete = complete && recorded;
        let activity = seller_app::sales(&open.paykit).await?;
        let proven = Some(PaymentRequestLifecycleState::ProofSubmitted);
        let unpaid = activity.iter().filter(|sale| answer(sale) != proven);
        let unpaid: Vec<_> = unpaid.filter_map(|sale| sale.request_hash).collect();
        let apps = self.host.apps();
        // If the database was put back, the seller can have sold to this account before, and the
        // server doesn't know. An order that is on its way can ask for an address as soon as the
        // account counts, so the used ones have to be left out by then.
        let mut next_index = 0;
        if let Some((chain, network)) = &self.chain
            && let Some((account, index)) = apps.next_account(&app, &open.store).await?
        {
            let mut next = NextAddress::new(account, network, index);
            next.skip_asked(&activity)?;
            let asked = next.index();
            next.skip_paid(chain.as_ref())
                .await
                .map_err(|_| SellerAppError::Unfinished)?;
            next_index = next.index();
            // The app doesn't know what was sold there. Some of those buyers can still pay.
            if next_index > asked {
                next_index += MARGIN;
            }
        }
        let connected = apps.connected(&app, &open.store, &unpaid, complete, next_index);
        if !connected.await? {
            return Err(seller_app::in_use());
        }
        Ok(complete)
    }

    /// Goes on with every app that still has to join, after a restart or a failure, and
    /// returns how many still haven't.
    pub async fn resume(self: &Arc<Self>) -> Result<usize, SellerFeedError> {
        let mut waiting = 0;
        for id in self.host.apps().not_joined().await? {
            let joined = tokio::time::timeout(TURN, self.connect(id)).await;
            waiting += usize::from(!matches!(joined, Ok(Ok(_))));
        }
        Ok(waiting)
    }

    /// The app of a seller who connects again. Anyone can ask for a seller's setup page, so
    /// this doesn't touch an app that is in use: whether the seller still has it, their public
    /// `identity.json` says.
    ///
    /// An approved app joins first, because the seller can't renew it before.
    pub async fn earlier_app(
        self: &Arc<Self>,
        creator: &CreatorPubky,
    ) -> Result<Option<EarlierApp>, SellerFeedError> {
        let Some((id, _)) = self.host.apps().app_of(creator).await? else {
            return Ok(None);
        };
        let app = self.host.apps().load(id).await?;
        if app.join.is_some() {
            match self.connect(id).await {
                // It has joined, and what else ended its read is no reason to refuse a link.
                Ok(_)
                | Err(SellerFeedError::App(
                    SellerAppError::Unfinished | SellerAppError::CannotSell,
                )) => {}
                Err(SellerFeedError::App(error)) if error.needs_reconnect() => {}
                Err(error) => return Err(error),
            }
        }
        Ok(Some(EarlierApp {
            id,
            // A renewal doesn't help an app whose state this version can't read.
            renewable: self.why_unusable(id) != Some(Unusable::State)
                && self.host.is_listed(&app).await?,
            keys: app.keys,
        }))
    }

    /// Reads the seller's feed, finds out which of the unclear requests went out, and records
    /// the buyers' answers on their orders. Returns whether that was all of the feed, and a wait
    /// for more. An app that can't read to the end yet can't send yet either.
    pub async fn read(
        self: &Arc<Self>,
        creator: &CreatorPubky,
    ) -> Result<(bool, FeedWait), SellerFeedError> {
        self.on_seat_to_read(creator, |feeds, creator, seat| {
            Box::pin(feeds.read_app(creator, seat))
        })
        .await
    }

    /// Like [`Self::read`], but fails if the seller's Dispatch doesn't answer by the time the app is
    /// free, see [`Self::check_answers`]. Returns whether that was all of the feed.
    pub(crate) async fn read_if_answered(
        self: &Arc<Self>,
        creator: &CreatorPubky,
    ) -> Result<bool, SellerFeedError> {
        self.on_seat(creator, |feeds, creator, seat| {
            Box::pin(async move {
                feeds.check_answers(creator)?;
                Ok(feeds.read_app(creator, seat).await?.0)
            })
        })
        .await
    }

    /// Fails as a request without an answer does if the seller's Dispatch gave their app none the last
    /// time.
    ///
    /// What goes to a buyer needs that Dispatch too: the app writes it there first, or asks there whom
    /// the seller has let in. So until it answers, a new try would get nowhere, and only keep the app
    /// from the seller's orders until the request's time limit. [`Self::follow`] goes on asking, without
    /// the app.
    pub(crate) fn check_answers(&self, creator: &CreatorPubky) -> Result<(), SellerAppError> {
        match self.host.unanswered(creator) {
            Some(error) => Err(AppError::Transport(error).into()),
            None => Ok(()),
        }
    }

    /// Asks the seller's Dispatch for the feed if it gave their app no answer the last time, and fails
    /// as a read without an answer does while there is none. The read that follows would keep the app
    /// from everybody else until its request's time limit, and this doesn't. What the answer says isn't
    /// used.
    ///
    /// An app whose reads wait for something else asks nothing, and an account that has left this
    /// Dispatch needs no answer from it.
    async fn dispatch_answers(
        self: &Arc<Self>,
        creator: &CreatorPubky,
    ) -> Result<(), SellerFeedError> {
        if self.check_answers(creator).is_ok() {
            return Ok(());
        }
        let wait = self.on_seat(creator, |feeds, creator, seat| {
            Box::pin(async move {
                if seat.is_none() {
                    return Ok(None);
                }
                let wait = feeds.use_app(creator, seat, |app| {
                    Box::pin(async move {
                        // After a failed call the app first has to load its state again. While it
                        // can't, the read says why.
                        let _ = app.paykit.app_mut().pending_duty_events().await;
                        let app = app.paykit.app();
                        Ok((app.feed_wait(0), app.own_identity().generation()))
                    })
                });
                wait.await.map(Some)
            })
        });
        let Some((wait, generation)) = wait.await?.filter(|(wait, _)| wait.seconds() > 0) else {
            return Ok(());
        };
        if wait.wait().await != Woken::ReadNow || self.check_answers(creator).is_ok() {
            return Ok(());
        }
        let newest = self.host.identity(creator).await.ok().flatten();
        if newest.is_some_and(|newest| newest.generation() > generation) {
            return Ok(());
        }
        Ok(self.check_answers(creator)?)
    }

    async fn read_app(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        seat: &mut Option<OpenApp>,
    ) -> Result<(bool, FeedWait), SellerFeedError> {
        let (feeds, seller) = (Arc::clone(self), creator.clone());
        let read = self.use_app(creator, seat, move |app| read_news(app, feeds, seller));
        let (finished, complete, wait) = read.await?;
        if let Some(app) = seat
            && app.note_without_room().await
        {
            self.note_full(creator);
        }
        let finished = match seat {
            // It can still tell that a request went out.
            Some(app) if app.restoring && !complete => false,
            Some(app) if app.restoring => {
                self.end_restore(creator, app).await?;
                // What it couldn't send until now goes out.
                let send = self.use_app(creator, seat, |_| Box::pin(async { Ok(()) }));
                send.await?;
                true
            }
            Some(app) if finished => {
                // Otherwise the daily read comes again soon, and takes in what waits.
                if !app.paykit.app().awaits_first_answers() {
                    app.mark_read().await?;
                }
                true
            }
            _ => false,
        };
        Ok((finished, wait))
    }

    /// Like [`Self::read_app`], for a read that nobody waits for. Once that was all of the feed, there
    /// is time for the seller's finished payments.
    async fn read_with_time(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        seat: &mut Option<OpenApp>,
    ) -> Result<(bool, FeedWait), SellerFeedError> {
        let read = self.read_app(creator, seat).await;
        if let Ok((true, _)) = read {
            self.begin_history(creator, seat).await;
        }
        read
    }

    /// Like [`Self::read`], but leaves the app open only if it was so before, or isn't done yet. It is
    /// closed then once nobody has used it for a while.
    async fn read_quiet(self: &Arc<Self>, creator: &CreatorPubky) -> Result<(), SellerFeedError> {
        self.on_seat_to_read(creator, |feeds, creator, seat| {
            Box::pin(async move {
                let was_open = seat.is_some();
                let read = feeds.read_with_time(creator, seat).await;
                let is_done = seat.as_ref().is_some_and(OpenApp::is_done)
                    && !feeds.histories.is_under_way(creator);
                if !was_open && is_done {
                    *seat = None;
                }
                read.map(|_| ())
            })
        })
        .await
    }

    /// Lets a restored app that has caught up go on, and the seller have new orders.
    async fn end_restore(
        &self,
        creator: &CreatorPubky,
        app: &mut OpenApp,
    ) -> Result<(), SellerAppError> {
        // What was put off meanwhile is due again.
        Box::pin(app.paykit.flush()).await?;
        let sales = seller_app::sales(&app.paykit).await?.entries;
        let requests: Vec<_> = sales.iter().filter_map(|sale| sale.request_hash).collect();
        let without_order = self.host.requests().without_order(&requests).await?;
        let (chain, network) = self.chain.as_ref().ok_or(SellerAppError::Unfinished)?;
        let apps = self.host.apps();
        if let Some((account, index)) = apps.next_address(creator).await? {
            let mut next = NextAddress::new(account, network, index);
            next.skip_asked(&sales)?;
            let unpaid = next.skip_paid(chain.as_ref()).await;
            unpaid.map_err(|_| SellerAppError::Unfinished)?;
            apps.skip_addresses(creator, next.index() + MARGIN).await?;
        }
        app.mark_read().await?;
        app.restoring = false;
        tracing::info!(
            event = "paykit_seller_restored",
            requests_without_order = without_order.len(),
            "A seller goes on after the database was put back to an earlier copy"
        );
        Ok(())
    }

    /// Reads the seller's feed whenever there is news, until the seller has to connect again.
    pub async fn follow(self: &Arc<Self>, creator: &CreatorPubky) {
        let mut pace = WaitPace::new();
        let mut trouble = Trouble::default();
        loop {
            let read = self.on_seat_to_read(creator, |feeds, creator, seat| {
                Box::pin(feeds.read_with_time(creator, seat))
            });
            let read = read.await;
            if let Err(SellerFeedError::ReconnectRequired) = read {
                break;
            }
            trouble.note(read.is_ok());
            let pause = match read {
                Ok((_, wait)) => {
                    let (asked, started) = (wait.seconds(), Instant::now());
                    let woken = wait.wait().await;
                    pace.after_wait(woken, asked, started.elapsed())
                }
                Err(_) => Some(pace.after_failed_read()),
            };
            if let Some(pause) = pause {
                tokio::time::sleep(pause).await;
            }
        }
    }

    /// Joins, reads and closes the sellers' apps when it's time, until this is dropped.
    pub async fn keep_up(self: &Arc<Self>) {
        tokio::join!(self.try_apps(), self.look_after_apps());
    }

    /// Opens every app in use once. A seller whose app this version can't read has to connect again, and
    /// this shows it from the start on. Nothing goes over the network.
    async fn try_apps(self: &Arc<Self>) {
        let mut tried = HashSet::new();
        loop {
            let apps = self.host.apps().in_use().await;
            let mut all = apps.is_ok();
            for id in apps.unwrap_or_default() {
                if tried.contains(&id) {
                    continue;
                }
                if self.try_app(id).await {
                    tried.insert(id);
                } else {
                    all = false;
                }
            }
            if all {
                return;
            }
            tokio::time::sleep(TRIED_AGAIN).await;
        }
    }

    /// Notes whether this app can be used. Returns `false` if that isn't known yet.
    async fn try_app(self: &Arc<Self>, id: Uuid) -> bool {
        let app = match self.host.apps().load(id).await {
            Ok(app) => app,
            Err(error) => return !matches!(error, PersistenceError::Unavailable),
        };
        let opened = self.on_seat(&app.creator, |feeds, creator, seat| {
            Box::pin(async move {
                if seat.is_none() {
                    feeds.open(creator, seat).await?;
                }
                Ok(())
            })
        });
        // The next one doesn't wait for an app that hangs.
        matches!(
            tokio::time::timeout(TURN, opened).await,
            Ok(Ok(()) | Err(SellerFeedError::ReconnectRequired))
        )
    }

    async fn look_after_apps(self: &Arc<Self>) {
        let mut times = tokio::time::interval(UPKEEP);
        times.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            times.tick().await;
            self.close_idle(IDLE);
            self.end_full(|_, since| since.elapsed() >= FULL_FOR);
            if self.resume().await.is_err() || self.read_quiet_sellers().await.is_err() {
                tracing::warn!(
                    event = "paykit_seller_upkeep_failed",
                    "The sellers' apps can't be looked up"
                );
            }
        }
    }

    /// Runs `work` in a task of its own, which ends once the server stops or has lost its database.
    pub(crate) fn run_apart(&self, work: impl Future<Output = ()> + Send + 'static) {
        let Some(runtime) = self.runtime.clone() else {
            tokio::spawn(work);
            return;
        };
        let Some(guard) = runtime.try_enter_background_work() else {
            return;
        };
        let ended = Arc::clone(&runtime);
        runtime.spawn_tracked_background_task_with_guard(guard, async move {
            tokio::select! {
                biased;
                () = ended.admission_revoked() => {}
                () = work => {}
            }
        });
    }

    /// Whether the server still has its database, and no other one works with it.
    pub(crate) fn owns_database(&self) -> bool {
        let runtime = self.runtime.as_ref();
        runtime.is_none_or(|runtime| runtime.owns_process_lock())
    }

    /// Tells the operators whether the sellers' orders can be looked up and sent.
    pub(crate) fn report_available(&self, available: bool) {
        if let Some(runtime) = &self.runtime {
            runtime.set_outbox_available(available);
            runtime.set_paykit_delivery_available(available);
        }
    }

    /// Stops sending, and waits for the work under way on the apps to end. New work must have stopped
    /// before.
    pub(crate) async fn settle(&self) {
        self.sendings.stop();
        self.histories.stop();
        self.work.wait_until_empty().await;
    }

    /// Reads the feed of every seller whose last read is a day old. Between two orders nothing
    /// in it is urgent: the Dispatch keeps it, and the app only renews its keys and learns
    /// whether the seller has removed it.
    ///
    /// A seller whose app can't sell with its certificate is read each time. Nobody tells the server
    /// when they give the app its rights back, and until it knows they get no orders.
    pub async fn read_quiet_sellers(self: &Arc<Self>) -> Result<(), SellerFeedError> {
        let refused = self.refused();
        for creator in &refused {
            self.read_in_turn(creator).await;
        }
        for id in self.host.apps().unread_for_a_day().await? {
            if !self.was_unreadable(id)
                && let Ok(app) = self.host.apps().load(id).await
                && !refused.contains(&app.creator)
            {
                self.read_in_turn(&app.creator).await;
            }
        }
        let sellers = self.host.apps().restores_due().await?;
        if sellers > 0 {
            tracing::warn!(
                event = "paykit_sellers_not_restored",
                sellers,
                "These sellers get no orders until their app has caught up with the restored database"
            );
        }
        self.forget_ended().await?;
        let sellers = self.unusable();
        if sellers > 0 {
            tracing::warn!(
                event = "paykit_seller_apps_unusable",
                sellers,
                "This version can't use the state or the certificate of these sellers' apps, and they \
                 have to connect again"
            );
        }
        Ok(())
    }

    /// A seller whose app or Dispatch fails or takes too long is due again at the next call, and
    /// holds up nobody else.
    pub(crate) async fn read_in_turn(self: &Arc<Self>, creator: &CreatorPubky) {
        let _ = tokio::time::timeout(TURN, self.read_quiet(creator)).await;
    }

    /// The sellers whose app couldn't sell with its certificate the last time.
    fn refused(&self) -> HashSet<CreatorPubky> {
        let unusable = lock(&self.unusable);
        let refused = unusable
            .values()
            .filter(|noted| noted.why == Unusable::Certificate);
        refused.map(|noted| noted.seller.clone()).collect()
    }

    /// How many sellers have to connect again because this version can't use the state or the
    /// certificate of their app. The start and the daily read find them all.
    pub fn unusable(&self) -> usize {
        lock(&self.unusable).len()
    }

    /// Whether this app couldn't sell with its certificate the last time.
    pub(crate) fn is_refused(&self, app: Uuid) -> bool {
        self.why_unusable(app) == Some(Unusable::Certificate)
    }

    /// Whether the seller of this app is one of [`Self::unusable`].
    pub fn is_unusable(&self, app: Uuid) -> bool {
        self.why_unusable(app).is_some()
    }

    fn why_unusable(&self, app: Uuid) -> Option<Unusable> {
        lock(&self.unusable).get(&app).map(|noted| noted.why)
    }

    /// Whether this version couldn't read the state of this app a moment ago, so that it's no use to try
    /// again already.
    pub(crate) fn was_unreadable(&self, app: Uuid) -> bool {
        lock(&self.unusable).get(&app).is_some_and(|noted| {
            noted.why == Unusable::State && noted.at.elapsed() < UNREADABLE_FOR
        })
    }

    /// Notes that the seller's Dispatch has no room for the record of a payment. Until it has, they get
    /// no new orders: the buyers wouldn't get their requests, and the seller couldn't take a payment.
    pub(crate) fn note_full(&self, creator: &CreatorPubky) {
        let mut full = lock(&self.full);
        if full.insert(creator.clone(), Instant::now()).is_none() {
            tracing::warn!(
                event = "paykit_seller_dispatch_full",
                "A seller gets no new orders until whoever runs their Dispatch gives their account more \
                 room"
            );
            self.report_full(full.len());
        }
    }

    /// Notes that the seller's Dispatch has taken the record of a new order.
    pub(crate) fn note_room(&self, creator: &CreatorPubky) {
        self.end_full(|full, _| full == creator);
    }

    /// Whether the seller's Dispatch had no room a moment ago.
    pub(crate) fn is_full(&self, creator: &CreatorPubky) -> bool {
        let full = lock(&self.full);
        full.get(creator)
            .is_some_and(|since| since.elapsed() < FULL_FOR)
    }

    /// Lets the sellers have new orders again of whom `is_over` says so.
    fn end_full(&self, is_over: impl Fn(&CreatorPubky, &Instant) -> bool) {
        let mut full = lock(&self.full);
        let before = full.len();
        full.retain(|creator, since| !is_over(creator, since));
        for _ in full.len()..before {
            tracing::info!(
                event = "paykit_seller_dispatch_tried_again",
                "A seller whose Dispatch had no room can get new orders again"
            );
        }
        if full.len() < before {
            self.report_full(full.len());
        }
    }

    fn report_full(&self, sellers: usize) {
        if let Some(runtime) = &self.runtime {
            runtime.metrics().set_sellers_without_room(sellers);
        }
    }

    /// Drops what is noted about apps that have ended, or whose place another one has taken.
    async fn forget_ended(&self) -> Result<(), PersistenceError> {
        let noted: Vec<_> = lock(&self.unusable).keys().copied().collect();
        if noted.is_empty() {
            return Ok(());
        }
        let ended = self.host.apps().ended_of(&noted).await?;
        lock(&self.unusable).retain(|app, _| !ended.contains(app));
        Ok(())
    }

    /// Notes from the `result` of a use whether the seller is one of [`Self::unusable`]. An app that
    /// can't sell with its certificate does nothing until the seller renews it.
    fn note_usable<T>(
        &self,
        creator: &CreatorPubky,
        app: Uuid,
        result: &Result<T, SellerAppError>,
        can_sell: bool,
    ) {
        let why = if !can_sell || matches!(result, Err(SellerAppError::CannotSell)) {
            Unusable::Certificate
        } else if matches!(result, Err(error) if error.is_unreadable()) {
            Unusable::State
        } else {
            if result.is_ok() {
                // Whatever app the seller had before, they have this one now.
                lock(&self.unusable).retain(|_, noted| noted.seller != *creator);
            }
            return;
        };
        let noted = Noted {
            seller: creator.clone(),
            why,
            at: Instant::now(),
        };
        lock(&self.unusable).insert(app, noted);
    }

    /// Closes every app that nobody has used for `idle`, unless it is still being restored, and
    /// forgets the seats without one.
    pub fn close_idle(&self, idle: Duration) {
        // They are dropped after the lock, because the others wait for it.
        let mut closed = Vec::new();
        lock(&self.seats).retain(|_, seat| {
            let Some(seat) = Arc::get_mut(seat) else {
                // Somebody uses it or waits for it.
                return true;
            };
            let open = seat.get_mut();
            // One that is still being restored would begin again.
            let stays = open
                .as_ref()
                .is_some_and(|open| open.restoring || open.used_at.elapsed() < idle);
            if !stays {
                closed.extend(open.take());
            }
            stays
        });
    }

    /// Runs `work` as the only user of the seller's app, to its end even if nobody waits. It
    /// begins once the app is free, unless the server is shutting down or has lost its database
    /// by then.
    async fn on_seat<T, W>(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        work: W,
    ) -> Result<T, SellerFeedError>
    where
        T: Send + 'static,
        W: for<'a> FnOnce(
                &'a Arc<Self>,
                &'a CreatorPubky,
                &'a mut Option<OpenApp>,
            ) -> BoxFuture<'a, Result<T, SellerFeedError>>
            + Send
            + 'static,
    {
        let seat = self.seat(creator).lock_owned().await;
        self.work_on(seat, creator, work).await
    }

    /// Like [`Self::on_seat`], for `work` that reads the feed, once the seller's Dispatch answers, see
    /// [`Self::dispatch_answers`]. If somebody finds out that it doesn't while this waits for the app,
    /// this fails instead of asking again with the app.
    async fn on_seat_to_read<T, W>(
        self: &Arc<Self>,
        creator: &CreatorPubky,
        work: W,
    ) -> Result<T, SellerFeedError>
    where
        T: Send + 'static,
        W: for<'a> FnOnce(
                &'a Arc<Self>,
                &'a CreatorPubky,
                &'a mut Option<OpenApp>,
            ) -> BoxFuture<'a, Result<T, SellerFeedError>>
            + Send
            + 'static,
    {
        self.dispatch_answers(creator).await?;
        // Not every read needs its answer.
        let answered = self.check_answers(creator).is_ok();
        self.on_seat(creator, move |feeds, creator, seat| {
            if answered && let Err(error) = feeds.check_answers(creator) {
                return Box::pin(async { Err(error.into()) });
            }
            work(feeds, creator, seat)
        })
        .await
    }

    /// Like [`Self::on_seat`], with the app's `seat` taken already.
    async fn work_on<T, W>(
        self: &Arc<Self>,
        mut seat: OwnedMutexGuard<Option<OpenApp>>,
        creator: &CreatorPubky,
        work: W,
    ) -> Result<T, SellerFeedError>
    where
        T: Send + 'static,
        W: for<'a> FnOnce(
                &'a Arc<Self>,
                &'a CreatorPubky,
                &'a mut Option<OpenApp>,
            ) -> BoxFuture<'a, Result<T, SellerFeedError>>
            + Send
            + 'static,
    {
        let feeds = Arc::clone(self);
        let creator = creator.clone();
        // Reserved before the look, so that a server that stops now waits for this work.
        let (id, under_way) = self.work.reserve();
        let runtime = self.runtime.as_ref();
        if runtime.is_some_and(|runtime| !runtime.admitting()) {
            return Err(SellerFeedError::Stopped);
        }
        let task = tokio::spawn(async move {
            let _under_way = under_way;
            work(&feeds, &creator, &mut seat).await
        });
        self.work.attach(id, task.abort_handle());
        task.await.map_err(|_| SellerFeedError::Stopped)?
    }

    /// Takes the seller's app out of its seat, or loads it. It goes back once its use has
    /// ended well, so nobody goes on with an app whose use panicked. An app whose read was cut short
    /// can believe that it has stored what it read, and would lose it for good.
    async fn open(
        &self,
        creator: &CreatorPubky,
        seat: &mut Option<OpenApp>,
    ) -> Result<OpenApp, SellerFeedError> {
        let Some((id, SellerAppStage::Ready)) = self.host.apps().app_of(creator).await? else {
            return Err(SellerFeedError::ReconnectRequired);
        };
        // The app that took the place of a removed one is another.
        if let Some(open) = seat.take().filter(|open| open.id == id) {
            return Ok(open);
        }
        let app = self.host.apps().load(id).await?;
        let opened = Box::pin(self.host.open(&app)).await;
        let can_sell = |(paykit, _): &(Paykit, _)| seller_app::can_sell(paykit, &app.label);
        self.note_usable(creator, id, &opened, opened.as_ref().map_or(true, can_sell));
        let (paykit, store) = opened?;
        let mut open = OpenApp::new(&app, paykit, store);
        open.restoring = app.restore_due;
        // What waited before says nothing about the room there is now.
        open.note_without_room().await;
        Ok(open)
    }

    fn seat(&self, creator: &CreatorPubky) -> Arc<Seat> {
        Arc::clone(lock(&self.seats).entry(creator.clone()).or_default())
    }

    /// Takes the seller's seat once nobody uses it or waits for it.
    async fn free_seat(&self, creator: &CreatorPubky) -> OwnedMutexGuard<Option<OpenApp>> {
        loop {
            {
                let mut seats = lock(&self.seats);
                let seat = seats.entry(creator.clone()).or_default();
                // Everybody takes a seat from this list, so nobody comes in between.
                if Arc::strong_count(seat) == 1
                    && let Ok(free) = Arc::clone(seat).try_lock_owned()
                {
                    return free;
                }
            }
            tokio::time::sleep(LET_OTHERS_GO).await;
        }
    }

    /// Waits until somebody waits for the seller's app, which is in use.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn wait_until_needed(&self, creator: &CreatorPubky) {
        self.until_needed(creator).await;
    }

    /// Ends once somebody else waits for the seller's app, which is in use, or once the server stops.
    async fn until_needed(&self, creator: &CreatorPubky) {
        loop {
            let users = lock(&self.seats).get(creator).map_or(0, Arc::strong_count);
            let runtime = self.runtime.as_ref();
            // The list counts as well, and whoever uses the app now.
            if users > 2 || runtime.is_some_and(|runtime| !runtime.admitting()) {
                return;
            }
            tokio::time::sleep(LET_OTHERS_GO).await;
        }
    }
}

/// Makes the next step of `work`, from the `answer` to the one before, and records what has arrived.
///
/// An order can have been canceled or paid while the buyer's server was asked. Its request must not
/// arrive any more, so it is canceled first. If it can't be yet, nothing more goes to the buyer now, and
/// the next flush tries again.
async fn peer_step(
    app: &mut OpenApp,
    requests: &SellerRequests,
    seller: &CreatorPubky,
    work: &PeerWork,
    answer: Option<StepAnswer>,
) -> Result<Option<StepAsk>, SellerAppError> {
    if work.looks_up() {
        return Ok(Box::pin(app.paykit.peer_step(work, answer)).await?);
    }
    let answered = answer.is_some();
    let mut next = None;
    if answered {
        // It comes before that, because it can say that the request has arrived.
        next = send_step(app, requests, seller, work, answer).await?;
    }
    let buyer = work.contact();
    let (paykit, store) = (&mut app.paykit, &app.store);
    let canceled = match cancel_ended(paykit, store, requests, &buyer).await {
        Ok(canceled) => canceled,
        Err(error) if error.ends_use() => return Err(error),
        Err(_) => {
            app.paykit.app_mut().put_off(work);
            return Ok(None);
        }
    };
    if answered && !canceled {
        return Ok(next);
    }
    // What was to go next can be the request that is canceled now.
    drop(next);
    send_step(app, requests, seller, work, None).await
}

/// Makes a step of sending to a buyer, and records what has become of the messages it was about.
async fn send_step(
    app: &mut OpenApp,
    requests: &SellerRequests,
    seller: &CreatorPubky,
    work: &PeerWork,
    answer: Option<StepAnswer>,
) -> Result<Option<StepAsk>, SellerAppError> {
    let (paykit, buyer) = (&mut app.paykit, work.contact());
    // What can't be looked up or recorded now is found out at the next try.
    let owed = owed_next(paykit, requests, seller, &buyer).await;
    let owed = owed.unwrap_or_default();
    let answered = answer.is_some();
    let next = Box::pin(paykit.peer_step(work, answer)).await?;
    if answered || next.is_none() {
        match note_sent(paykit, &app.store, requests, seller, &buyer, owed).await {
            Err(error) if error.ends_use() => return Err(error),
            _ => {}
        }
    }
    Ok(next)
}

/// Reads an app's feed, and records what is in it. Returns whether that was all of it, whether
/// also nothing waits in the app and everything is recorded, and a wait for more.
///
/// What waits for a buyer who has written is sent after this. A buyer can allow the seller long after
/// their order, and their app then writes to the seller's.
fn read_news(
    app: &mut OpenApp,
    feeds: Arc<SellerFeeds>,
    creator: CreatorPubky,
) -> BoxFuture<'_, Result<(bool, bool, FeedWait), SellerAppError>> {
    Box::pin(async move {
        let requests = feeds.host.requests();
        let mut heard = HashSet::new();
        let read = seller_app::read(&mut app.paykit, &app.label, &mut heard, false).await;
        let (unclear, complete) = match &read {
            // Nothing is being sent now, because that takes the app as well.
            Ok(complete) => (requests.unclear(&creator).await?, *complete),
            // The buyer's answer can be in what the app hasn't read. And what a removed app
            // couldn't send is gone with it, although it has a record of it.
            Err(_) => (Vec::new(), false),
        };
        // Also after a failed read, which can have taken some answers before it failed.
        let recorded = record_news(app, requests, &creator, unclear, complete).await;
        if !heard.is_empty() {
            // What fails here stays for the next message.
            let _ = note_second_payments(&mut app.paykit).await;
        }
        for buyer in &heard {
            // What fails here is tried again with everything else.
            for (_, message) in (requests.undelivered_to(&creator, buyer).await).unwrap_or_default()
            {
                let _ = Box::pin(app.paykit.retry_delivery(&message)).await;
            }
        }
        let finished = match read {
            Ok(_) => true,
            // The wait says when it's worth reading on.
            Err(SellerAppError::Unfinished | SellerAppError::CannotSell) => false,
            Err(error) => return Err(error),
        };
        let complete = recorded? && complete;
        if complete && !app.restoring {
            send_all_again(app, &feeds, &creator).await?;
        }
        let wait = app.paykit.app().feed_wait(WAIT_SECONDS);
        Ok((finished, complete, wait))
    })
}

/// Tries again to send everything that the app has queued, once an hour. The server otherwise only tries
/// what its orders need, and the app can have more that didn't get through.
///
/// What fails here is tried again an hour later, and doesn't undo what the app has read. While the
/// seller's Dispatch doesn't answer, the next read tries it, see [`SellerFeeds::check_answers`].
async fn send_all_again(
    app: &mut OpenApp,
    feeds: &SellerFeeds,
    creator: &CreatorPubky,
) -> Result<(), SellerAppError> {
    let now_ms = feeds.host.now_ms();
    let recent = |at: u64| now_ms.abs_diff(at) < SENT_AGAIN_MS;
    if app.sent_at_ms.is_some_and(recent) || feeds.check_answers(creator).is_err() {
        return Ok(());
    }
    app.sent_at_ms = Some(now_ms);
    let sent = Box::pin(app.paykit.flush()).await;
    match sent.map_err(SellerAppError::from) {
        Err(error) if error.ends_use() => Err(error),
        _ => Ok(()),
    }
}

/// Records what became of the `unclear` requests, and what the buyers have answered since the last
/// time. The app can take an answer at any use, and doesn't tell of each. Returns `false` if trouble
/// that can pass left one of those requests unclear, or the proof of a USDT payment unread.
async fn record_news(
    app: &mut OpenApp,
    requests: &SellerRequests,
    creator: &CreatorPubky,
    unclear: Vec<UnclearRequest>,
    complete: bool,
) -> Result<bool, SellerAppError> {
    let mut activity = match seller_app::sales(&app.paykit).await {
        // The app doesn't list all of the seller's requests yet.
        Err(SellerAppError::Unfinished) => return Ok(false),
        activity => activity?,
    };
    // The request of an order can still wait. Another one could look like it until then.
    let decided = if complete && !unclear.is_empty() {
        look_up(&mut app.paykit, unclear, &mut activity).await
    } else {
        Ok((Vec::new(), true))
    };
    // An app that another server has opened meanwhile may know too little.
    if !app.store.is_writer().await? {
        return Ok(false);
    }
    let mut recorded_all = true;
    for (order, outcome) in decided.iter().flat_map(|(orders, _)| orders) {
        let recorded = match outcome {
            Outcome::Sent(request) => requests.sent(creator, order.attempt, request).await,
            Outcome::NotSent => requests.not_sent(order.attempt, true).await,
            Outcome::Unknown => requests.unknown(order.attempt).await,
        };
        // Trouble with one order holds up neither the others nor the answers.
        if recorded.is_err() {
            recorded_all = false;
            tracing::warn!(
                event = "paykit_unclear_request_not_recorded",
                "What became of an order's request can't be recorded"
            );
        }
    }
    let UsdtProofs {
        proven,
        unread,
        come_later,
        transfers,
        credited,
    } = usdt_proofs(app, &activity).await;
    // Before the answers: with those alone, an order that another payment has paid would be without
    // one until its credit is recorded too.
    requests.credited(creator, &credited).await?;
    // The transfer that a proof names is recorded together with the answer.
    let answers: Vec<_> = activity
        .iter()
        .filter_map(|sale| Some((sale.request_hash?, answer(sale)?)))
        .filter(|(request, _)| !unread.contains(request))
        .collect();
    if (answers != app.recorded || !transfers.is_empty())
        && requests.answered(creator, &answers, &transfers).await?
    {
        app.recorded = answers;
    }
    requests.take_transfers(creator, &credited).await?;
    app.proven = proven;
    // Another app of the seller can have credited a transfer. And what waits in this one can still
    // become a credit, so until then a missing receipt says nothing.
    let credits: Vec<_> = activity
        .iter()
        .filter_map(|sale| Some((sale.request_hash?, sale.status == PayeeStatus::Receipted)))
        .filter(|(request, credited)| app.proven.contains_key(request) && (*credited || complete))
        .collect();
    requests.settle_credits(creator, &credits).await?;
    decided.map(|(_, looked_up_all)| looked_up_all && recorded_all && !come_later)
}

/// The requests that offer USDT and have a proof, also those that have ended.
#[derive(Default)]
struct UsdtProofs {
    proven: HashMap<[u8; 32], bool>,
    /// Those whose proof can't be read now.
    unread: HashSet<[u8; 32]>,
    /// Whether one of these can be read another time, without anybody doing something.
    come_later: bool,
    /// The transfers that the new proofs name, without those that Paykit has credited.
    transfers: Vec<([u8; 32], ProvenTransfer)>,
    /// Those that Paykit has credited to their request.
    credited: Vec<([u8; 32], ProvenTransfer)>,
}

/// A proof has to be read while the seller has the app: only it says which order a transfer is for.
async fn usdt_proofs(app: &OpenApp, activity: &[PayeeActivity]) -> UsdtProofs {
    let mut found = UsdtProofs::default();
    for sale in activity {
        let Some(request) = sale.request_hash else {
            continue;
        };
        let offers_usdt = matches!(
            &sale.destination,
            Some(RequestDestination::Endpoints(offered)) if offered.keys().any(is_usdt)
        );
        if !offers_usdt || sale.attempt_id.is_none() {
            continue;
        }
        let receipted = sale.status == PayeeStatus::Receipted;
        if app.proven.get(&request) != Some(&receipted) {
            let record = match seller_app::activity(&app.paykit, &sale.record).await {
                Ok(record) => record,
                // Trouble with one order doesn't hold up the others. It is read again the next time.
                Err(error) => {
                    found.unread.insert(request);
                    found.come_later |= error.is_wait();
                    continue;
                }
            };
            if let Some(mut transfer) = usdt_transfer(&record) {
                transfer.credited = receipted;
                if receipted {
                    found.credited.push((request, transfer));
                } else {
                    found.transfers.push((request, transfer));
                }
            }
        }
        found.proven.insert(request, receipted);
    }
    found
}

/// Tells the operators once that a seller's feed can't be read, and once that it can again.
#[derive(Default)]
struct Trouble {
    failed_reads: u32,
}

impl Trouble {
    fn note(&mut self, read: bool) {
        if !read {
            self.failed_reads = self.failed_reads.saturating_add(1);
            if self.failed_reads == FAILED_READS {
                tracing::warn!(
                    event = "paykit_seller_feed_unreadable",
                    "The feed of a seller with open orders can't be read. The server goes on trying"
                );
            }
            return;
        }
        if self.failed_reads >= FAILED_READS {
            tracing::info!(
                event = "paykit_seller_feed_readable",
                failed_reads = self.failed_reads,
                "The feed of a seller with open orders can be read again"
            );
        }
        self.failed_reads = 0;
    }
}

/// Every change under these locks is a single one, so a panic leaves nothing half done.
fn lock<T>(mutex: &StdMutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use tracing::{Event, Level, Subscriber};
    use tracing_subscriber::{Layer, layer::Context, prelude::*};

    use super::*;

    #[derive(Clone, Default)]
    struct Levels(Arc<StdMutex<Vec<Level>>>);

    impl<S: Subscriber> Layer<S> for Levels {
        fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
            lock(&self.0).push(*event.metadata().level());
        }
    }

    #[test]
    fn the_log_says_once_that_a_feed_cannot_be_read_and_once_that_it_can_again() {
        let steps: [(&[bool], &[Level]); 7] = [
            (&[false; 4], &[]),
            (&[true], &[]),
            (&[false; 5], &[Level::WARN]),
            (&[false; 20], &[]),
            (&[true], &[Level::INFO]),
            (&[true; 3], &[]),
            (&[false; 5], &[Level::WARN]),
        ];
        let levels = Levels::default();
        let subscriber = tracing_subscriber::registry().with(levels.clone());
        tracing::subscriber::with_default(subscriber, || {
            let mut trouble = Trouble::default();
            for (reads, logged) in steps {
                reads.iter().for_each(|read| trouble.note(*read));
                assert_eq!(std::mem::take(&mut *lock(&levels.0)), logged);
            }
        });
    }
}
