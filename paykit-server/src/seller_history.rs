//! Keeping the sellers' finished payments on their own Homeservers.
//!
//! Paykit says what there is to do, one step at a time. A step runs without the seller's app, which is
//! used only between two of them, and only when nobody else needs it. So neither an order nor another
//! seller waits for a Homeserver. A run that ends early loses nothing: the next one goes on from there.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError},
    time::Duration,
};

use paykit_sdk_v02::{HistoryStep, HistoryWork};
use pubky_dispatch_client::{
    app::{HistoryHomeserver, HomeserverReader, HomeserverWriter},
    transport::{BoxFuture, TransportError},
};
use tokio::{sync::Semaphore, time::timeout};
use uuid::Uuid;

use crate::{
    domain::locks::CreatorPubky,
    persistence::{HomeserverGrant, identity_key},
    runtime::TaskRegistry,
    seller_feeds::{SellerFeedError, SellerFeeds},
};

/// How many runs go on at once. The others wait for their turn. A Homeserver that doesn't answer is
/// soon left alone, so a few dozen of them hold up nobody.
const RUNS: usize = 64;
/// How long a Homeserver may take for one answer.
const ANSWER: Duration = Duration::from_secs(10);
/// How long a run may take. The next one goes on from there.
const RUN: Duration = Duration::from_secs(5 * 60);
/// The pause after a run. It doubles with each one that fails in a row.
const PAUSE_MS: u64 = 10 * 60 * 1_000;
const LONGEST_PAUSE_MS: u64 = 24 * 60 * 60 * 1_000;
/// How many runs have to fail in a row before the log says so. The pauses between so many take five
/// hours, or some minutes if an order waits for the files.
const FAILED_RUNS: u32 = 5;

/// Opens the sellers' own Homeservers with the grants that the sellers have given.
pub trait SellerHomeservers: Send + Sync {
    /// The Homeserver that the seller has now. [`TransportError::Refused`] if it doesn't take the grant
    /// any more.
    fn open(
        &self,
        seller: [u8; 32],
        grant: HomeserverGrant,
    ) -> BoxFuture<'_, Result<Box<dyn HistoryHomeserver>, TransportError>>;
}

pub(crate) struct Histories {
    sellers: StdMutex<HashMap<CreatorPubky, Seller>>,
    turns: Semaphore,
    /// [`ANSWER`], or less in a test.
    answer: Duration,
    tasks: Arc<TaskRegistry>,
}

/// It isn't stored: a server that starts tries everybody once.
#[derive(Default)]
struct Seller {
    under_way: bool,
    /// The seller has connected again or given a new grant since the run under way began. So what that
    /// comes to says nothing about the next one.
    outdated: bool,
    /// Until when the grant of a seller who has connected may still come.
    grant_until: u64,
    /// When the next run may begin, in Unix milliseconds.
    next_at: u64,
    /// An order waits for what the next run reads, or the one under way is `outdated`. So the next one
    /// needs no pause.
    awaited: bool,
    failed_runs: u32,
    /// The log says that they fail.
    logged: bool,
    /// The app with which the last run read every file that it can read. `None` while the next run may
    /// read more.
    has_read: Option<Uuid>,
}

/// What a run came to, or a part of it. Of several, the last one here counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum End {
    /// Nothing is left to do for now.
    Done,
    /// The seller doesn't let the server into the folder. They have declined it or taken the grant back,
    /// so this is no trouble that anybody has to know of.
    Refused,
    /// It had no more time, or the seller has moved to another Homeserver, whatever this one refuses.
    /// The next one goes on from there.
    Unfinished,
    Failed,
}

impl Default for Histories {
    fn default() -> Self {
        Self::new(RUNS, ANSWER)
    }
}

impl Histories {
    pub(crate) fn new(runs: usize, answer: Duration) -> Self {
        Self {
            sellers: StdMutex::default(),
            turns: Semaphore::new(runs),
            answer,
            tasks: Arc::default(),
        }
    }

    pub(crate) fn is_under_way(&self, creator: &CreatorPubky) -> bool {
        let sellers = lock(&self.sellers);
        sellers.get(creator).is_some_and(|seller| seller.under_way)
    }

    /// Lets the seller's next run begin without a pause, because they have connected again.
    pub(crate) fn connected(&self, creator: &CreatorPubky) {
        if let Some(seller) = lock(&self.sellers).get_mut(creator) {
            seller.begin_anew();
        }
    }

    /// The grant of a seller who has approved a link may come `until` then. It isn't there at once:
    /// their app posts it last.
    pub(crate) fn await_grant(&self, creator: &CreatorPubky, until: u64) {
        let mut sellers = lock(&self.sellers);
        sellers.entry(creator.clone()).or_default().grant_until = until;
    }

    /// Whether the seller may still let the server read their files.
    pub(crate) fn awaits_grant(&self, creator: &CreatorPubky, now: u64) -> bool {
        let sellers = lock(&self.sellers);
        sellers.get(creator).is_some_and(|it| now < it.grant_until)
    }

    /// Lets the seller's next run begin without a pause, because their grant has come.
    pub(crate) fn granted(&self, creator: &CreatorPubky) {
        let mut sellers = lock(&self.sellers);
        let seller = sellers.entry(creator.clone()).or_default();
        seller.grant_until = 0;
        seller.begin_anew();
    }

    /// Lets the seller's next run begin without a pause, because an order waits for what is in their
    /// files. The order's own pauses get longer with each try.
    pub(crate) fn needed(&self, creator: &CreatorPubky) {
        let mut sellers = lock(&self.sellers);
        sellers.entry(creator.clone()).or_default().awaited = true;
    }

    /// Whether the seller needs a run without a pause, and it hasn't begun.
    pub(crate) fn is_awaited(&self, creator: &CreatorPubky) -> bool {
        let sellers = lock(&self.sellers);
        sellers
            .get(creator)
            .is_some_and(|seller| seller.awaited && !seller.under_way)
    }

    /// Whether the seller needs a run that nothing holds up: the last one began before they connected
    /// again, or gave a new grant.
    fn is_overdue(&self, creator: &CreatorPubky) -> bool {
        let sellers = lock(&self.sellers);
        sellers
            .get(creator)
            .is_some_and(|seller| seller.awaited && !seller.under_way && seller.next_at == 0)
    }

    /// Whether this `app` of the seller knows all that it can learn from their files. What it lacks
    /// then is in none, or the seller doesn't let the server read it.
    pub(crate) fn has_read(&self, creator: &CreatorPubky, app: Uuid, now: u64) -> bool {
        let sellers = lock(&self.sellers);
        let seller = sellers.get(creator);
        seller.is_some_and(|it| it.has_read == Some(app) && now >= it.grant_until)
    }

    /// The seller doesn't let the server read what this `app` would need now. The next run would only
    /// find the same.
    pub(crate) fn refused(&self, creator: &CreatorPubky, app: Uuid) {
        let mut sellers = lock(&self.sellers);
        sellers.entry(creator.clone()).or_default().has_read = Some(app);
    }

    /// Begins to stop all runs, for good. A step under way on an app still goes on to its end.
    pub(crate) fn stop(&self) {
        self.tasks.abort_all();
    }

    #[cfg(feature = "test-utils")]
    pub(crate) async fn wait_until_done(&self) {
        self.tasks.wait_until_empty().await;
    }
}

/// One seller's run. It ends when this is dropped, also if its task panics or is stopped.
pub(crate) struct Run {
    feeds: Arc<SellerFeeds>,
    creator: CreatorPubky,
    app: Uuid,
    end: End,
}

impl Run {
    /// A run with this `app` of the seller. `None` while they have a run already, or a pause.
    pub(crate) fn begin(
        feeds: &Arc<SellerFeeds>,
        creator: &CreatorPubky,
        app: Uuid,
    ) -> Option<Self> {
        let mut sellers = lock(&feeds.histories().sellers);
        let seller = sellers.entry(creator.clone()).or_default();
        let pauses = feeds.host().now_ms() < seller.next_at && !seller.awaited;
        if seller.under_way || pauses {
            return None;
        }
        seller.under_way = true;
        seller.awaited = false;
        Some(Self {
            feeds: Arc::clone(feeds),
            creator: creator.clone(),
            app,
            end: End::Failed,
        })
    }

    /// The grant that is kept with the app now. Without one the run is over: it goes with the app.
    pub(crate) async fn grant(&self) -> Result<HomeserverGrant, End> {
        let apps = self.feeds.host().apps();
        let grant = apps.homeserver_grant(self.app, &self.creator).await;
        grant.map_err(|_| End::Failed)?.ok_or(End::Done)
    }

    pub(crate) fn end(mut self, end: End) {
        self.end = end;
    }

    /// Everything in the seller's files is read. If the app hadn't come so far before, the orders are
    /// tried at once that may have waited for it.
    pub(crate) async fn done(self) {
        let (feeds, creator, app) = (Arc::clone(&self.feeds), self.creator.clone(), self.app);
        let has_read = || {
            let now = feeds.host().now_ms();
            feeds.histories().has_read(&creator, app, now)
        };
        let had_read = has_read();
        self.end(End::Done);
        if !had_read && has_read() {
            // If this fails, they are tried after their pause.
            let _ = feeds.host().requests().try_now(&creator).await;
        }
    }

    /// Goes on with the run in a task of its own, from its first `step` on.
    pub(crate) fn go_on(self, work: HistoryWork, step: HistoryStep) {
        let feeds = Arc::clone(&self.feeds);
        let histories = feeds.histories();
        let (id, under_way) = histories.tasks.reserve();
        let task = tokio::spawn(async move {
            let _under_way = under_way;
            // It ends before the task does.
            let run = self;
            let (feeds, creator) = (Arc::clone(&run.feeds), run.creator.clone());
            let Ok(turn) = feeds.histories().turns.acquire().await else {
                return;
            };
            match run.run(work, step).await {
                End::Done => run.done().await,
                end => run.end(end),
            }
            drop(turn);
            if feeds.histories().is_overdue(&creator) {
                // Nobody could begin it while this one was under way.
                feeds.read_in_turn(&creator).await;
            }
        });
        histories.tasks.attach(id, task.abort_handle());
    }

    async fn run(&self, work: HistoryWork, step: HistoryStep) -> End {
        let (feeds, creator) = (&self.feeds, &self.creator);
        // The seller can have removed the app while others had their turn.
        let opened = async { open(feeds, creator, self.grant().await?).await };
        let homeserver = match opened.await {
            Ok(homeserver) => homeserver,
            Err(end) => return end,
        };
        let finished = finish(feeds, creator, &homeserver, work, step);
        match timeout(RUN, finished).await {
            Ok(Err(_)) => End::Failed,
            Ok(Ok(())) => homeserver.end(),
            Err(_) => homeserver.end().max(End::Unfinished),
        }
    }
}

/// Reads what the files on the seller's own Homeserver say about payments that are about to be
/// credited, each `work` from its first step on. It waits for no turn, and takes no longer than one
/// answer may. [`End::Failed`] if something wasn't read by then: Paykit can't tell of that yet.
pub(crate) async fn read_moved(
    feeds: &Arc<SellerFeeds>,
    creator: &CreatorPubky,
    grant: HomeserverGrant,
    work: Vec<(HistoryWork, HistoryStep)>,
) -> End {
    let read = async {
        let homeserver = match open(feeds, creator, grant).await {
            Ok(homeserver) => homeserver,
            Err(end) => return end,
        };
        for (work, step) in work {
            let read = finish(feeds, creator, &homeserver, work, step).await;
            if read.is_err() {
                return End::Failed;
            }
        }
        homeserver.end()
    };
    let read = timeout(feeds.histories().answer, read).await;
    read.unwrap_or(End::Failed)
}

async fn open(
    feeds: &SellerFeeds,
    creator: &CreatorPubky,
    grant: HomeserverGrant,
) -> Result<Patience, End> {
    let seller = identity_key(creator).map_err(|_| End::Failed)?;
    let answer = feeds.histories().answer;
    let opened = feeds.host().homeservers().open(seller, grant);
    match timeout(answer, opened).await {
        Ok(Ok(homeserver)) => Ok(Patience::new(homeserver, answer)),
        Ok(Err(TransportError::Refused(_))) => Err(End::Refused),
        Ok(Err(_)) | Err(_) => Err(End::Failed),
    }
}

/// Takes this `step` of the `work`, and all that follow.
async fn finish(
    feeds: &Arc<SellerFeeds>,
    creator: &CreatorPubky,
    homeserver: &Patience,
    work: HistoryWork,
    step: HistoryStep,
) -> Result<(), SellerFeedError> {
    let mut next = Some((work, step));
    while let Some((work, step)) = next {
        let answer = step.run(homeserver).await;
        next = feeds.history_step(creator, work, answer).await?;
    }
    Ok(())
}

impl Drop for Run {
    fn drop(&mut self) {
        let now = self.feeds.host().now_ms();
        let mut sellers = lock(&self.feeds.histories().sellers);
        let seller = sellers.entry(self.creator.clone()).or_default();
        seller.end(self.app, self.end, now);
    }
}

impl Seller {
    fn begin_anew(&mut self) {
        self.outdated = self.under_way;
        // It may have begun for an order, which still waits then.
        self.awaited |= self.under_way;
        self.next_at = 0;
        self.failed_runs = 0;
        self.has_read = None;
    }

    /// What a run with this `app` came to. Tells the operators once that a seller's runs fail, and once
    /// that they don't any more.
    fn end(&mut self, app: Uuid, end: End, now: u64) {
        self.under_way = false;
        if std::mem::take(&mut self.outdated) {
            return;
        }
        self.has_read = match end {
            End::Done | End::Refused => Some(app),
            End::Unfinished | End::Failed => None,
        };
        self.awaited &= self.has_read.is_none();
        self.failed_runs = match end {
            End::Done | End::Unfinished => 0,
            End::Refused | End::Failed => self.failed_runs.saturating_add(1),
        };
        let pause = PAUSE_MS.saturating_mul(1 << self.failed_runs.min(16));
        self.next_at = now.saturating_add(pause.min(LONGEST_PAUSE_MS));
        if end == End::Failed && self.failed_runs >= FAILED_RUNS && !self.logged {
            self.logged = true;
            tracing::warn!(
                event = "paykit_seller_history_failed",
                "A seller's finished payments can't be kept on their Homeserver. They stay where they \
                 are, and the server goes on trying"
            );
        } else if end == End::Done && self.logged {
            self.logged = false;
            tracing::info!(
                event = "paykit_seller_history_works",
                "A seller's finished payments can be kept on their Homeserver again"
            );
        }
    }
}

/// A Homeserver that has a limited time for each answer. Once it has failed to give one, the run asks
/// it for nothing more.
struct Patience {
    homeserver: Box<dyn HistoryHomeserver>,
    limit: Duration,
    /// The worst that came of its answers.
    end: StdMutex<End>,
}

impl Patience {
    fn new(homeserver: Box<dyn HistoryHomeserver>, limit: Duration) -> Self {
        Self {
            homeserver,
            limit,
            end: StdMutex::new(End::Done),
        }
    }

    async fn ask<T>(
        &self,
        answer: BoxFuture<'_, Result<T, TransportError>>,
    ) -> Result<T, TransportError> {
        if self.end() == End::Failed {
            return Err(TransportError::Timeout);
        }
        let answer = timeout(self.limit, answer).await;
        let answer = answer.unwrap_or(Err(TransportError::Timeout));
        let end = match &answer {
            // Paykit can go on with a file that is too large.
            Ok(_) | Err(TransportError::TooLarge(_)) => End::Done,
            Err(TransportError::Refused(_)) => End::Refused,
            Err(_) => End::Failed,
        };
        self.note(end);
        answer
    }

    fn note(&self, end: End) {
        let mut worst = lock(&self.end);
        *worst = end.max(*worst);
    }

    fn end(&self) -> End {
        *lock(&self.end)
    }
}

impl HomeserverReader for Patience {
    fn get(
        &self,
        identity: [u8; 32],
        path: String,
        limit_ms: Option<u64>,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        Box::pin(self.ask(self.homeserver.get(identity, path, limit_ms)))
    }
}

impl HomeserverWriter for Patience {
    fn put(
        &self,
        identity: [u8; 32],
        path: String,
        bytes: Vec<u8>,
    ) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(self.ask(self.homeserver.put(identity, path, bytes)))
    }

    fn delete(
        &self,
        identity: [u8; 32],
        path: String,
    ) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(self.ask(self.homeserver.delete(identity, path)))
    }
}

impl HistoryHomeserver for Patience {
    fn list(
        &self,
        identity: [u8; 32],
        folder: String,
    ) -> BoxFuture<'_, Result<Vec<String>, TransportError>> {
        Box::pin(self.ask(self.homeserver.list(identity, folder)))
    }

    fn is_current(&self, identity: [u8; 32]) -> BoxFuture<'_, Result<bool, TransportError>> {
        Box::pin(async move {
            let current = self.ask(self.homeserver.is_current(identity)).await;
            if let Ok(false) = current {
                self.note(End::Unfinished);
            }
            current
        })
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

    const APP: Uuid = Uuid::from_u128(1);

    #[derive(Clone, Default)]
    struct Levels(Arc<StdMutex<Vec<Level>>>);

    impl<S: Subscriber> Layer<S> for Levels {
        fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
            lock(&self.0).push(*event.metadata().level());
        }
    }

    #[test]
    fn the_pause_grows_with_each_failed_run_and_the_log_says_once_that_they_fail() {
        use End::{Done, Failed, Refused, Unfinished};
        const DAY: u64 = 24 * 60;
        // Each run with the minutes of the pause after it, and what the log says about it.
        let runs: [(End, u64, &[Level]); 21] = [
            (Done, 10, &[]),
            (Failed, 20, &[]),
            (Done, 10, &[]),
            (Failed, 20, &[]),
            (Failed, 40, &[]),
            (Failed, 80, &[]),
            (Failed, 160, &[]),
            (Failed, 320, &[Level::WARN]),
            (Failed, 640, &[]),
            (Failed, 1_280, &[]),
            (Failed, DAY, &[]),
            (Refused, DAY, &[]),
            (Unfinished, 10, &[]),
            (Done, 10, &[Level::INFO]),
            // A seller who has declined it, and later has other trouble.
            (Refused, 20, &[]),
            (Refused, 40, &[]),
            (Refused, 80, &[]),
            (Refused, 160, &[]),
            (Refused, 320, &[]),
            (Failed, 640, &[Level::WARN]),
            (Done, 10, &[Level::INFO]),
        ];
        let levels = Levels::default();
        let subscriber = tracing_subscriber::registry().with(levels.clone());
        tracing::subscriber::with_default(subscriber, || {
            let mut seller = Seller::default();
            let now = 1_000;
            for (at, (end, minutes, logged)) in runs.into_iter().enumerate() {
                seller.under_way = true;
                seller.end(APP, end, now);
                assert!(!seller.under_way);
                assert_eq!(seller.next_at - now, minutes * 60_000, "run {at}");
                assert_eq!(std::mem::take(&mut *lock(&levels.0)), logged, "run {at}");
            }
            for _ in 0..100 {
                seller.end(APP, Failed, now);
            }
            assert_eq!(seller.next_at - now, DAY * 60_000);
        });
    }

    #[test]
    fn a_run_does_not_count_if_a_grant_has_come_since_it_began() {
        for end in [End::Done, End::Unfinished, End::Refused, End::Failed] {
            let mut seller = Seller {
                under_way: true,
                ..Seller::default()
            };
            seller.begin_anew();
            seller.end(APP, end, 1_000);
            let next = (seller.under_way, seller.next_at, seller.has_read);
            assert_eq!(next, (false, 0, None), "{end:?}");
            // The next one does.
            seller.end(APP, End::Done, 1_000);
            assert_eq!(seller.has_read, Some(APP));
        }
    }
}
