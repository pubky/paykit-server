use std::{
    any::Any,
    collections::{HashMap, VecDeque},
    net::IpAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::{TryRng, rngs::SysRng};
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, Semaphore};
use url::Url;

use crate::config::BitcoinNetwork;
use crate::domain::locks::CreatorPubky;

const FLOW_LIFETIME: Duration = Duration::from_secs(5 * 60);
const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(15);
const PER_IP_RATE_WINDOW: Duration = Duration::from_secs(60);
const MAX_CREATOR_HELD_RATE_CLIENTS: usize = 65_536;

/// Opaque, secret-bearing state owned by exactly one setup flow.
pub trait SetupAttempt: Send + 'static {
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send>;
}

/// A started setup request. Its authorization URL is deliberately available only
/// to the server-owned iframe renderer; the secret-bearing attempt is never
/// exposed outside this module.
pub struct StartedSetup {
    pub authorization_url: String,
    attempt: Box<dyn SetupAttempt>,
}

impl StartedSetup {
    pub fn new(authorization_url: String, attempt: Box<dyn SetupAttempt>) -> Self {
        Self {
            authorization_url,
            attempt,
        }
    }
}

impl core::fmt::Debug for StartedSetup {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("StartedSetup")
            .field("authorization_url", &"<redacted>")
            .finish()
    }
}

#[async_trait]
pub trait SetupCompleter: Send + Sync {
    /// Starts one normal Pubky AUTH request. The returned attempt is retained
    /// within one in-memory flow, not in a process-global completer.
    async fn start(&self) -> Result<StartedSetup, Completion>;
    /// Starts a setup that only `creator` can approve, whether or not they are known.
    async fn start_for(&self, _creator: &CreatorPubky) -> Result<StartedSetup, Completion> {
        Err(Completion::DefinitiveFailure)
    }
    /// Starts reauthentication bound to an already configured creator.
    async fn start_reconnect(
        &self,
        _creator: &CreatorPubky,
        _scope: ReconnectScope,
    ) -> Result<StartedSetup, Completion> {
        Err(Completion::DefinitiveFailure)
    }
    /// Reads only whether persisted creator credentials exist.
    async fn creator_held(&self, _creator: &CreatorPubky) -> Result<bool, Completion> {
        Err(Completion::TransientUnavailable)
    }
    /// Consumes the exact per-flow attempt after the iframe asks to complete.
    async fn complete(&self, attempt: Box<dyn SetupAttempt>) -> Completion;
}

/// What a reconnect asks Bitkit to share besides Paykit access.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReconnectScope {
    /// The Bitcoin account, plus the USDT address when USDT is enabled.
    #[default]
    Full,
    /// The USDT address alone; the Bitcoin account is not requested and stays bound.
    UsdtOnly,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Completion {
    DurableSuccess,
    /// This creator is known already and approved a link that names nobody. Only a link for
    /// them can connect them again.
    ReconnectRequired(CreatorPubky),
    DefinitiveFailure,
    TransientOverload,
    TransientUnavailable,
}

pub trait Clock: Send + Sync {
    fn now(&self) -> Duration;
}

/// Monotonic production clock scoped to this process lifetime.
#[derive(Debug)]
pub struct SystemClock(Instant);

impl Default for SystemClock {
    fn default() -> Self {
        Self(Instant::now())
    }
}

impl Clock for SystemClock {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
}

#[derive(Default)]
pub struct ManualClock(AtomicU64);

impl ManualClock {
    pub fn advance(&self, duration: Duration) {
        self.0
            .fetch_add(duration.as_millis() as u64, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Duration {
        Duration::from_millis(self.0.load(Ordering::SeqCst))
    }
}

#[derive(Clone)]
pub struct SetupService {
    inner: Arc<Inner>,
    bitcoin_network: Option<BitcoinNetwork>,
    runtime: Option<Arc<crate::runtime::Runtime>>,
}

struct Inner {
    allowed_origins: Vec<String>,
    log_authorization_url: bool,
    completer: Arc<dyn SetupCompleter>,
    clock: Arc<dyn Clock>,
    poll_timeout: Duration,
    max_polls_per_flow: usize,
    max_polls: usize,
    setup_capacity: Arc<Semaphore>,
    setup_rate: Mutex<PerIpRateLimiter>,
    creator_held_rate: Mutex<PerIpRateLimiter>,
    state: Mutex<State>,
    active_polls: AtomicUsize,
    changed: Notify,
}

struct State {
    flows: HashMap<String, Flow>,
    /// Retains only the fact that a recently expired flow existed. The flow and
    /// its secret-bearing AUTH attempt are removed immediately, while callers
    /// still receive the protocol's terminal `Expired` result.
    expired: HashMap<String, Duration>,
}

struct Flow {
    attempt: Option<Box<dyn SetupAttempt>>,
    reservation: Option<OwnedSemaphorePermit>,
    expires_at: Duration,
    status: FlowStatus,
    /// Whether the page went on with a link for the creator who is known already.
    followed: bool,
    active_polls: Arc<AtomicUsize>,
}

struct CompletionLease {
    inner: Arc<Inner>,
    flow_id: String,
    _reservation: OwnedSemaphorePermit,
    armed: bool,
}

impl CompletionLease {
    fn new(inner: Arc<Inner>, flow_id: String, reservation: OwnedSemaphorePermit) -> Self {
        Self {
            inner,
            flow_id,
            _reservation: reservation,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for CompletionLease {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(mut state) = self.inner.state.try_lock() {
            fail_cancelled_completion(&mut state, &self.flow_id);
            self.inner.changed.notify_waiters();
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let inner = self.inner.clone();
        let flow_id = self.flow_id.clone();
        drop(runtime.spawn(async move {
            let mut state = inner.state.lock().await;
            fail_cancelled_completion(&mut state, &flow_id);
            inner.changed.notify_waiters();
        }));
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum FlowStatus {
    Pending,
    Completing,
    Completed,
    ReconnectRequired(CreatorPubky),
    Failed,
}

/// Who a new setup is for.
#[derive(Clone, Copy)]
enum SetupFor<'a> {
    Anyone,
    /// With the flow whose page goes on with this setup, if there is one.
    Creator(&'a CreatorPubky, Option<&'a str>),
    KnownCreator(&'a CreatorPubky, ReconnectScope),
}

#[derive(Debug, PartialEq, Eq)]
pub enum BeginError {
    InvalidRequest,
    RateLimited,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SetupLimits {
    pub max_polls_per_flow: usize,
    pub max_polls: usize,
    pub setup_per_ip_per_minute: usize,
    pub creator_held_per_ip_per_minute: usize,
    pub max_pending_setup_flows: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CreatorHeldError {
    RateLimited,
    Unavailable,
}

struct PerIpRateLimiter {
    limit: usize,
    max_clients: usize,
    windows: HashMap<IpAddr, PerIpRateWindow>,
    expirations: VecDeque<(Duration, IpAddr)>,
}

struct PerIpRateWindow {
    started_at: Duration,
    count: usize,
}

impl PerIpRateLimiter {
    fn with_max_clients(limit: usize, max_clients: usize) -> Self {
        Self {
            limit,
            max_clients,
            windows: HashMap::new(),
            expirations: VecDeque::new(),
        }
    }

    fn permit(&mut self, peer_ip: IpAddr, now: Duration) -> bool {
        while self
            .expirations
            .front()
            .is_some_and(|(expires_at, _)| now >= *expires_at)
        {
            let (_, expired_ip) = self.expirations.pop_front().expect("front exists");
            if self
                .windows
                .get(&expired_ip)
                .is_some_and(|window| now.saturating_sub(window.started_at) >= PER_IP_RATE_WINDOW)
            {
                self.windows.remove(&expired_ip);
            }
        }
        if let Some(window) = self.windows.get_mut(&peer_ip) {
            if window.count >= self.limit {
                return false;
            }
            window.count += 1;
            return true;
        }
        if self.windows.len() >= self.max_clients {
            return false;
        }
        self.windows.insert(
            peer_ip,
            PerIpRateWindow {
                started_at: now,
                count: 1,
            },
        );
        self.expirations
            .push_back((now.saturating_add(PER_IP_RATE_WINDOW), peer_ip));
        true
    }
}

#[derive(PartialEq, Eq)]
pub struct StartedFlow {
    pub flow_id: String,
    pub state: String,
    pub origin: String,
    pub authorization_url: String,
}

impl core::fmt::Debug for StartedFlow {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("StartedFlow")
            .field("flow_id", &self.flow_id)
            .field("state", &self.state)
            .field("origin", &self.origin)
            .field("authorization_url", &"<redacted>")
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PollResult {
    Complete,
    ReconnectRequired(CreatorPubky),
    PendingTimeout,
    Unknown,
    Expired,
    Failed,
    Overloaded,
    Unavailable,
}

impl SetupService {
    pub fn new(
        allowed_origins: Vec<String>,
        completer: Arc<dyn SetupCompleter>,
        clock: Arc<dyn Clock>,
        limits: SetupLimits,
    ) -> Self {
        Self::with_poll_timeout(
            allowed_origins,
            completer,
            clock,
            limits,
            DEFAULT_POLL_TIMEOUT,
        )
    }

    pub fn new_with_authorization_url_logging(
        allowed_origins: Vec<String>,
        completer: Arc<dyn SetupCompleter>,
        clock: Arc<dyn Clock>,
        limits: SetupLimits,
        log_authorization_url: bool,
    ) -> Self {
        Self::with_poll_timeout_and_logging(
            allowed_origins,
            completer,
            clock,
            limits,
            DEFAULT_POLL_TIMEOUT,
            log_authorization_url,
        )
    }

    pub fn with_poll_timeout(
        allowed_origins: Vec<String>,
        completer: Arc<dyn SetupCompleter>,
        clock: Arc<dyn Clock>,
        limits: SetupLimits,
        poll_timeout: Duration,
    ) -> Self {
        Self::with_poll_timeout_and_logging(
            allowed_origins,
            completer,
            clock,
            limits,
            poll_timeout,
            false,
        )
    }

    pub fn with_poll_timeout_and_logging(
        allowed_origins: Vec<String>,
        completer: Arc<dyn SetupCompleter>,
        clock: Arc<dyn Clock>,
        limits: SetupLimits,
        poll_timeout: Duration,
        log_authorization_url: bool,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                allowed_origins,
                log_authorization_url,
                completer,
                clock,
                poll_timeout,
                max_polls_per_flow: limits.max_polls_per_flow,
                max_polls: limits.max_polls,
                setup_capacity: Arc::new(Semaphore::new(limits.max_pending_setup_flows)),
                setup_rate: Mutex::new(PerIpRateLimiter::with_max_clients(
                    limits.setup_per_ip_per_minute,
                    usize::MAX,
                )),
                creator_held_rate: Mutex::new(PerIpRateLimiter::with_max_clients(
                    limits.creator_held_per_ip_per_minute,
                    MAX_CREATOR_HELD_RATE_CLIENTS,
                )),
                state: Mutex::new(State {
                    flows: HashMap::new(),
                    expired: HashMap::new(),
                }),
                active_polls: AtomicUsize::new(0),
                changed: Notify::new(),
            }),
            bitcoin_network: None,
            runtime: None,
        }
    }

    /// Names the Bitcoin network of the Bitkit build that completes setup, so the
    /// iframe can address that build directly on Android.
    pub fn with_bitcoin_network(mut self, network: BitcoinNetwork) -> Self {
        self.bitcoin_network = Some(network);
        self
    }

    /// Binds this setup service to `runtime` so detached completion tasks are
    /// tracked for drain accounting and aborted on lock loss.
    pub fn with_runtime(mut self, runtime: Arc<crate::runtime::Runtime>) -> Self {
        self.runtime = Some(runtime);
        self
    }

    pub fn bitcoin_network(&self) -> Option<&BitcoinNetwork> {
        self.bitcoin_network.as_ref()
    }

    /// The origin of `return_to`, if its pages may embed a setup.
    pub fn allowed_origin(&self, return_to: &str) -> Option<String> {
        validated_origin(return_to, &self.inner.allowed_origins)
    }

    pub async fn creator_held(
        &self,
        peer_ip: IpAddr,
        creator: &CreatorPubky,
    ) -> Result<bool, CreatorHeldError> {
        if !self.permit_creator_read(peer_ip).await {
            return Err(CreatorHeldError::RateLimited);
        }
        self.inner
            .completer
            .creator_held(creator)
            .await
            .map_err(|_| CreatorHeldError::Unavailable)
    }

    /// Counts a request whose answer shows whether a creator is known.
    async fn permit_creator_read(&self, peer_ip: IpAddr) -> bool {
        let now = self.inner.clock.now();
        self.inner
            .creator_held_rate
            .lock()
            .await
            .permit(peer_ip, now)
    }

    pub async fn begin(
        &self,
        peer_ip: IpAddr,
        return_to: &str,
        state: &str,
    ) -> Result<StartedFlow, BeginError> {
        self.begin_for(peer_ip, return_to, state, SetupFor::Anyone)
            .await
    }

    /// Starts a setup that only `creator` can approve: their first one or a reconnect. The page
    /// of a flow that ended with [`PollResult::ReconnectRequired`] goes on with one, and names
    /// that flow in `after`. It has counted against the limits already.
    pub async fn begin_for_creator(
        &self,
        peer_ip: IpAddr,
        return_to: &str,
        state: &str,
        creator: &CreatorPubky,
        after: Option<&str>,
    ) -> Result<StartedFlow, BeginError> {
        let who = SetupFor::Creator(creator, after);
        self.begin_for(peer_ip, return_to, state, who).await
    }

    /// Starts an explicit reconnect bound to an existing creator.
    pub async fn begin_reconnect(
        &self,
        peer_ip: IpAddr,
        return_to: &str,
        state: &str,
        creator: &CreatorPubky,
    ) -> Result<StartedFlow, BeginError> {
        self.begin_scoped_reconnect(peer_ip, return_to, state, creator, ReconnectScope::Full)
            .await
    }

    /// Starts a reconnect that asks Bitkit only for what `scope` names.
    pub async fn begin_scoped_reconnect(
        &self,
        peer_ip: IpAddr,
        return_to: &str,
        state: &str,
        creator: &CreatorPubky,
        scope: ReconnectScope,
    ) -> Result<StartedFlow, BeginError> {
        let who = SetupFor::KnownCreator(creator, scope);
        self.begin_for(peer_ip, return_to, state, who).await
    }

    async fn begin_for(
        &self,
        peer_ip: IpAddr,
        return_to: &str,
        state: &str,
        who: SetupFor<'_>,
    ) -> Result<StartedFlow, BeginError> {
        let origin = self
            .allowed_origin(return_to)
            .ok_or(BeginError::InvalidRequest)?;
        if !valid_state(state) {
            return Err(BeginError::InvalidRequest);
        }
        if !self.permit_setup(peer_ip, who).await {
            return Err(BeginError::RateLimited);
        }
        {
            let mut guard = self.inner.state.lock().await;
            cleanup_expired(&mut guard, self.inner.clock.now());
        }
        let reservation = self
            .inner
            .setup_capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| BeginError::Unavailable)?;
        let completer = &self.inner.completer;
        let started_setup = match who {
            SetupFor::Anyone => completer.start().await,
            SetupFor::Creator(creator, _) => completer.start_for(creator).await,
            SetupFor::KnownCreator(creator, scope) => {
                completer.start_reconnect(creator, scope).await
            }
        }
        .map_err(|error| match error {
            Completion::DefinitiveFailure => BeginError::InvalidRequest,
            _ => BeginError::Unavailable,
        })?;
        let flow_id = random_token().map_err(|_| BeginError::Unavailable)?;
        let started = StartedFlow {
            flow_id: flow_id.clone(),
            state: state.to_owned(),
            origin,
            authorization_url: started_setup.authorization_url.clone(),
        };
        let mut guard = self.inner.state.lock().await;
        cleanup_expired(&mut guard, self.inner.clock.now());
        guard.flows.insert(
            flow_id,
            Flow {
                attempt: Some(started_setup.attempt),
                reservation: Some(reservation),
                expires_at: self.inner.clock.now() + FLOW_LIFETIME,
                status: FlowStatus::Pending,
                followed: false,
                active_polls: Arc::new(AtomicUsize::new(0)),
            },
        );
        drop(guard);
        if self.inner.log_authorization_url {
            tracing::info!(
                event = "paykit_setup_authorization_url",
                authorization_url = %started.authorization_url,
                "setup authorization URL"
            );
        }
        Ok(started)
    }

    /// Counts a new setup against the limits, or takes the one place that a flow which ended
    /// for a known creator leaves for the setup after it.
    async fn permit_setup(&self, peer_ip: IpAddr, who: SetupFor<'_>) -> bool {
        if let SetupFor::Creator(creator, after) = who {
            let mut guard = self.inner.state.lock().await;
            cleanup_expired(&mut guard, self.inner.clock.now());
            let flow = after.and_then(|flow_id| guard.flows.get_mut(flow_id));
            if let Some(flow) = flow
                && flow.status == FlowStatus::ReconnectRequired(creator.clone())
                && !std::mem::replace(&mut flow.followed, true)
            {
                return true;
            }
            drop(guard);
            if !self.permit_creator_read(peer_ip).await {
                return false;
            }
        }
        let now = self.inner.clock.now();
        self.inner.setup_rate.lock().await.permit(peer_ip, now)
    }

    /// Runs real completion for precisely this flow. A completion attempt is
    /// consumed once because Pubky AUTH approval is one-shot.
    ///
    /// Runs in its own task so a dropped request does not cancel it: a touch
    /// browser is backgrounded while the creator approves in Bitkit. Same rule
    /// as pubky/pubky-app#1411: the hand-off must not cancel the approval wait.
    pub async fn trigger_completion(&self, flow_id: &str) -> PollResult {
        let work_guard = match &self.runtime {
            Some(runtime) => match runtime.try_enter_background_work() {
                Some(guard) => Some((runtime.clone(), guard)),
                None => return PollResult::Unavailable,
            },
            None => None,
        };
        let (attempt, reservation, remaining) = {
            let mut guard = self.inner.state.lock().await;
            let now = self.inner.clock.now();
            cleanup_expired(&mut guard, now);
            let Some(flow) = guard.flows.get_mut(flow_id) else {
                return expired_or_unknown(&guard, flow_id);
            };
            match &flow.status {
                FlowStatus::Completed => return PollResult::Complete,
                FlowStatus::ReconnectRequired(creator) => {
                    return PollResult::ReconnectRequired(creator.clone());
                }
                FlowStatus::Failed => return PollResult::Failed,
                FlowStatus::Completing => return PollResult::PendingTimeout,
                FlowStatus::Pending => {}
            }
            flow.status = FlowStatus::Completing;
            (
                flow.attempt
                    .take()
                    .expect("pending flow has an auth attempt"),
                flow.reservation
                    .take()
                    .expect("pending flow has a setup reservation"),
                flow.expires_at.saturating_sub(now),
            )
        };
        let completion_lease =
            CompletionLease::new(self.inner.clone(), flow_id.to_owned(), reservation);
        let inner = self.inner.clone();
        let flow_id = flow_id.to_owned();
        let task_future = async move {
            // No request bounds this task, so an approval that never arrives
            // must stop at flow expiry.
            let completion = tokio::time::timeout(remaining, inner.completer.complete(attempt))
                .await
                .unwrap_or(Completion::DefinitiveFailure);
            let mut guard = inner.state.lock().await;
            let now = inner.clock.now();
            cleanup_expired(&mut guard, now);
            let result = match guard.flows.get_mut(&flow_id) {
                None => expired_or_unknown(&guard, &flow_id),
                Some(flow) => match completion {
                    Completion::DurableSuccess => {
                        flow.status = FlowStatus::Completed;
                        PollResult::Complete
                    }
                    Completion::ReconnectRequired(creator) => {
                        flow.status = FlowStatus::ReconnectRequired(creator.clone());
                        PollResult::ReconnectRequired(creator)
                    }
                    // One-shot auth requests cannot safely be replayed after any
                    // completion failure. Fail closed rather than falsely retaining
                    // a consumed request as pending.
                    Completion::DefinitiveFailure
                    | Completion::TransientOverload
                    | Completion::TransientUnavailable => {
                        flow.status = FlowStatus::Failed;
                        PollResult::Failed
                    }
                },
            };
            drop(guard);
            inner.changed.notify_waiters();
            completion_lease.disarm();
            result
        };
        let completion = match work_guard {
            Some((runtime, guard)) => {
                runtime.spawn_tracked_background_task_with_guard(guard, task_future)
            }
            None => tokio::spawn(task_future),
        };
        // A panicked or aborted task drops its armed lease, which fails the flow.
        completion.await.unwrap_or(PollResult::Failed)
    }

    pub async fn poll(&self, flow_id: &str) -> PollResult {
        let lease = match self.acquire_poll(flow_id).await {
            Ok(lease) => lease,
            Err(result) => return result,
        };
        let notified = self.inner.changed.notified();
        let initial = self.status(flow_id).await;
        if initial != PollResult::PendingTimeout {
            drop(lease);
            return initial;
        }
        let _ = tokio::time::timeout(self.inner.poll_timeout, notified).await;
        drop(lease);
        self.status(flow_id).await
    }

    /// Handles the completion endpoint through the same bounded poll path used
    /// by an iframe retry. If another request already initiated one-shot AUTH,
    /// this waits at most one poll interval and applies the normal poll limits.
    pub async fn complete_and_poll(&self, flow_id: &str) -> PollResult {
        match self.trigger_completion(flow_id).await {
            PollResult::PendingTimeout => self.poll(flow_id).await,
            result => result,
        }
    }

    pub async fn flow_exists(&self, flow_id: &str) -> bool {
        let mut guard = self.inner.state.lock().await;
        cleanup_expired(&mut guard, self.inner.clock.now());
        guard.flows.contains_key(flow_id)
    }

    async fn status(&self, flow_id: &str) -> PollResult {
        let mut guard = self.inner.state.lock().await;
        cleanup_expired(&mut guard, self.inner.clock.now());
        match guard.flows.get(flow_id) {
            None => expired_or_unknown(&guard, flow_id),
            Some(Flow {
                status: FlowStatus::Pending | FlowStatus::Completing,
                ..
            }) => PollResult::PendingTimeout,
            Some(Flow {
                status: FlowStatus::Completed,
                ..
            }) => PollResult::Complete,
            Some(Flow {
                status: FlowStatus::ReconnectRequired(creator),
                ..
            }) => PollResult::ReconnectRequired(creator.clone()),
            Some(Flow {
                status: FlowStatus::Failed,
                ..
            }) => PollResult::Failed,
        }
    }

    async fn acquire_poll(&self, flow_id: &str) -> Result<PollLease<'_>, PollResult> {
        let mut guard = self.inner.state.lock().await;
        let now = self.inner.clock.now();
        cleanup_expired(&mut guard, now);
        let Some(flow) = guard.flows.get(flow_id) else {
            return Err(expired_or_unknown(&guard, flow_id));
        };
        match &flow.status {
            FlowStatus::Failed => return Err(PollResult::Failed),
            FlowStatus::Completed => return Err(PollResult::Complete),
            FlowStatus::ReconnectRequired(creator) => {
                return Err(PollResult::ReconnectRequired(creator.clone()));
            }
            FlowStatus::Pending | FlowStatus::Completing => {}
        }
        let flow_polls = flow.active_polls.clone();
        drop(guard);
        if !reserve_poll(&flow_polls, self.inner.max_polls_per_flow) {
            return Err(PollResult::Overloaded);
        }
        if !reserve_poll(&self.inner.active_polls, self.inner.max_polls) {
            flow_polls.fetch_sub(1, Ordering::SeqCst);
            return Err(PollResult::Unavailable);
        }
        Ok(PollLease {
            flow_polls,
            total_polls: &self.inner.active_polls,
        })
    }
}

struct PollLease<'a> {
    flow_polls: Arc<AtomicUsize>,
    total_polls: &'a AtomicUsize,
}

impl Drop for PollLease<'_> {
    fn drop(&mut self) {
        self.flow_polls.fetch_sub(1, Ordering::SeqCst);
        self.total_polls.fetch_sub(1, Ordering::SeqCst);
    }
}

fn reserve_poll(counter: &AtomicUsize, maximum: usize) -> bool {
    counter
        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
            (current < maximum).then_some(current + 1)
        })
        .is_ok()
}

fn random_token() -> Result<String, ()> {
    let mut bytes = [0_u8; 32];
    SysRng.try_fill_bytes(&mut bytes).map_err(|_| ())?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn cleanup_expired(state: &mut State, now: Duration) {
    state.expired.retain(|_, until| now < *until);
    let expired_ids = state
        .flows
        .iter()
        .filter(|(_, flow)| now >= flow.expires_at)
        .map(|(flow_id, _)| flow_id.clone())
        .collect::<Vec<_>>();
    for flow_id in expired_ids {
        // Removing the flow drops its secret-bearing setup attempt before the
        // tombstone is recorded. Tombstones retain no flow secrets.
        state.flows.remove(&flow_id);
        state.expired.insert(flow_id, now + FLOW_LIFETIME);
    }
}

fn fail_cancelled_completion(state: &mut State, flow_id: &str) {
    if let Some(flow) = state.flows.get_mut(flow_id)
        && flow.status == FlowStatus::Completing
    {
        flow.status = FlowStatus::Failed;
    }
}

fn expired_or_unknown(state: &State, flow_id: &str) -> PollResult {
    if state.expired.contains_key(flow_id) {
        PollResult::Expired
    } else {
        PollResult::Unknown
    }
}

fn valid_state(state: &str) -> bool {
    (1..=512).contains(&state.len()) && !state.chars().any(char::is_control)
}

fn validated_origin(return_to: &str, allowed_origins: &[String]) -> Option<String> {
    if return_to.len() > 2048 {
        return None;
    }
    let url = Url::parse(return_to).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || url.cannot_be_a_base()
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    let origin = url.origin().ascii_serialization();
    allowed_origins
        .iter()
        .any(|allowed| allowed == "*" || allowed == &origin)
        .then_some(origin)
}

#[cfg(test)]
mod rate_limit_tests {
    use super::*;

    #[test]
    fn per_ip_limiter_bounds_client_state_and_evicts_expired_windows() {
        let mut limiter = PerIpRateLimiter::with_max_clients(2, 2);
        let first = "192.0.2.1".parse().unwrap();
        let second = "192.0.2.2".parse().unwrap();
        let third = "192.0.2.3".parse().unwrap();

        assert!(limiter.permit(first, Duration::ZERO));
        assert!(limiter.permit(second, Duration::ZERO));
        assert!(!limiter.permit(third, Duration::ZERO));
        assert!(limiter.permit(first, Duration::ZERO));
        assert!(!limiter.permit(first, Duration::ZERO));

        assert!(limiter.permit(third, PER_IP_RATE_WINDOW));
        assert_eq!(limiter.windows.len(), 1);
    }
}
