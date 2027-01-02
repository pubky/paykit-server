//! The sellers' Paykit v0.2 apps: joining with an approval, taking a renewed one, and opening.
//!
//! The SDK's futures are large, so each is boxed instead of growing its caller's.

use std::{
    collections::HashSet,
    fmt::Display,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use paykit_lib_v02::{
    Label, PaykitScope,
    collections::Collection,
    records::{ActivityRecord, ActivitySide},
    scopes::holds,
};
use paykit_sdk_v02::{
    ActivityList, AppEnv, AppScopes, PayeeActivity, Paykit, PaykitConfig, PaykitError, PeerWork,
    ReconcileFinish, Refusal as PaykitRefusal, RequestedScopes, Timer, rail::Rail,
};
use pubky_dispatch_client::{
    ClientError,
    app::{AppError, AppEvent, EventId, HomeserverReader, Moved, RecordContent, Refusal},
    clock::Clock,
    store::{StoreError, StoreHandle, client_namespace},
    transport::{Transport, TransportError},
};
use pubky_dispatch_core::{
    http::ErrorCode,
    json::parse_json,
    keys::AppKeys,
    records::{AppRecord, IDENTITY_PATH, IdentityDoc, ListedApp, app_record_path},
    sig::SignedDoc,
};
use sqlx::PgPool;
use thiserror::Error;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::{
    application::{
        create_invoice::{ReaderWallet, ReaderWalletError, ReaderWallets},
        marketplace_preparation::{BuyerWalletUnknown, BuyerWallets},
    },
    crypto::Crypto,
    domain::locks::{CreatorPubky, ReaderPubky, parse_creator},
    own_dispatch::{OwnDispatch, Unanswered},
    persistence::{
        PersistenceError, SellerApp, SellerAppStore, SellerApps, SellerRequests, identity_key,
    },
    seller_history::SellerHomeservers,
};

/// The name of Paykit among an app's protocols.
pub(crate) const PAYKIT: &str = "paykit";
/// The right of an app that pays for its owner (Paykit spec 3.1).
const RIGHT_TO_PAY: &str = "paykit_pay";
/// The client's reason not to restore an app whose join has no answer yet. It refuses others for other
/// reasons, and those may have sold since, so they must not be loaded.
///
/// `device_keys` doesn't tell: after a Dispatch has lost its data, `registered` is `false` there also
/// for an app that has joined. If the client words the reason differently one day, the app isn't
/// loaded and goes on waiting.
const NOT_REGISTERED: &str = "the app isn't registered";
/// The limits of an account that each new record of a payment counts against.
const RECORD_LIMITS: [&str; 2] = ["storage", "record_keys"];
/// How long a read goes on while the Dispatch has more, before others can use the app.
const LONGEST_READ: Duration = Duration::from_secs(60);

#[derive(Debug, Error)]
pub enum SellerAppError {
    #[error(transparent)]
    Persistence(#[from] PersistenceError),
    /// The app misses a key, its newest certificate or a list of the seller's requests, or the
    /// seller's Dispatch is moving or lost their account, or its feed is long. A later read goes on
    /// from there.
    #[error("the app can't read its feed to the end yet")]
    Unfinished,
    /// The app can't sell with its certificate, and does nothing until the seller renews it.
    #[error("the app can't sell with its certificate")]
    CannotSell,
    #[error(transparent)]
    Paykit(#[from] PaykitError),
}

impl SellerAppError {
    /// What went wrong in the app, also with a batch that it keeps to send it again.
    fn in_app(&self) -> Option<&AppError> {
        let error: &PaykitError = match self {
            // The store has failed as well, while the app noted that a credit waits.
            Self::Paykit(PaykitError::SettlementNoticeUnavailable { storage, .. }) => storage,
            Self::Paykit(error) => error,
            _ => return None,
        };
        match error {
            PaykitError::Client(error) => Some(error.unkept()),
            _ => None,
        }
    }

    /// Whether the app can't go on before the seller connects again.
    pub(crate) fn needs_reconnect(&self) -> bool {
        // An expired certificate, or an app that has left its seller or stopped on an alarm.
        self.is_removal()
            || matches!(self, Self::Paykit(error) if has_expired(error))
            || matches!(
                self.in_app(),
                Some(AppError::Alarm(_) | AppError::Refused(Refusal::Left | Refusal::Stopped))
            )
            || self.is_unreadable()
    }

    /// Whether the seller has removed the app. A Dispatch that only refuses it may have lost the
    /// seller's data.
    pub(crate) fn is_removal(&self) -> bool {
        matches!(
            self,
            Self::Paykit(PaykitError::Refused(PaykitRefusal::AppRemoved))
        )
    }

    /// Whether nothing more can be done with the app as it is open.
    pub(crate) fn ends_use(&self) -> bool {
        self.needs_reconnect() || self.closes_store()
    }

    /// Whether the app's store has failed. It takes nothing more if its last write is in doubt.
    pub(crate) fn closes_store(&self) -> bool {
        matches!(self.in_app(), Some(AppError::Store(_)))
            || matches!(self, Self::Paykit(PaykitError::MaybeSent(_)))
    }

    /// Whether the same call can go well later, without anybody doing something.
    pub(crate) fn is_wait(&self) -> bool {
        match self {
            Self::Persistence(error) => *error == PersistenceError::Unavailable,
            Self::Unfinished => true,
            Self::CannotSell => false,
            Self::Paykit(error) => error.is_wait(),
        }
    }

    /// Whether the seller's Dispatch has no room for a record that the app wanted to store there.
    pub(crate) fn is_full(&self) -> bool {
        let Some(AppError::Dispatch(ClientError::Dispatch { code, current, .. })) = self.in_app()
        else {
            return false;
        };
        // The same code also stands for limits that end by themselves.
        let limit = current.get("limit").and_then(|limit| limit.as_str());
        *code == ErrorCode::QuotaExceeded
            && limit.is_some_and(|limit| RECORD_LIMITS.contains(&limit))
    }

    /// Whether this version can't read the state that another one stored.
    pub(crate) fn is_unreadable(&self) -> bool {
        matches!(self.in_app(), Some(AppError::Store(StoreError::Corrupt)))
    }
}

impl From<AppError> for SellerAppError {
    fn from(error: AppError) -> Self {
        Self::Paykit(PaykitError::Client(error))
    }
}

/// Makes a way to Dispatches that shares no connection with the ones made before.
pub type NewTransport = Arc<dyn Fn() -> Result<Arc<dyn Transport>, TransportError> + Send + Sync>;

/// What every seller's app runs on.
#[derive(Clone)]
pub struct SellerAppEnv {
    /// Makes the way of one open app to its seller's own Dispatch. Over HTTP/2 everything there
    /// shares one connection, on which a server allows only so many requests at once, and each
    /// seller's long poll is one of them.
    pub own_transport: NewTransport,
    /// The way to other people's Dispatches, which all sellers' apps share.
    pub transport: Arc<dyn Transport>,
    pub homeserver: Arc<dyn HomeserverReader>,
    /// The sellers' own folders.
    pub homeservers: Arc<dyn SellerHomeservers>,
    pub clock: Arc<dyn Clock>,
    pub rail: Arc<dyn Rail>,
    pub timer: Arc<dyn Timer>,
}

/// The app of a seller who connects again.
pub struct EarlierApp {
    pub id: Uuid,
    pub keys: AppKeys,
    /// Whether an approval can renew it. An app that the seller has removed can't come back.
    pub renewable: bool,
}

/// Opens the sellers' apps.
#[derive(Clone)]
pub struct SellerAppHost {
    pool: PgPool,
    crypto: Arc<Crypto>,
    apps: SellerApps,
    requests: SellerRequests,
    env: SellerAppEnv,
    unanswered: Arc<Unanswered>,
}

impl SellerAppHost {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>, env: SellerAppEnv) -> Self {
        Self {
            pool: pool.clone(),
            apps: SellerApps::new(pool, Arc::clone(&crypto)),
            requests: SellerRequests::new(pool, Arc::clone(&crypto)),
            crypto,
            env,
            unanswered: Arc::default(),
        }
    }

    pub fn apps(&self) -> &SellerApps {
        &self.apps
    }

    pub fn requests(&self) -> &SellerRequests {
        &self.requests
    }

    pub fn now_ms(&self) -> u64 {
        self.env.clock.now_ms()
    }

    /// Why the last request of the seller's app to their own Dispatch got no answer; `None` after an
    /// answer.
    pub(crate) fn unanswered(&self, creator: &CreatorPubky) -> Option<TransportError> {
        self.unanswered.of(creator)
    }

    /// Everybody's public files.
    pub fn homeserver(&self) -> &Arc<dyn HomeserverReader> {
        &self.env.homeserver
    }

    pub(crate) fn homeservers(&self) -> &Arc<dyn SellerHomeservers> {
        &self.env.homeservers
    }

    /// Joins with an accepted approval, or takes the certificate of a renewed one, and reads
    /// the app's feed. Returns the app, and whether that read left nothing waiting, as [`read`]
    /// says. It still has to be [`SellerApps::connected`].
    pub(crate) async fn connect(
        &self,
        id: Uuid,
    ) -> Result<(SellerApp, Paykit, Arc<SellerAppStore>, bool), SellerAppError> {
        let app = self.apps.load(id).await?;
        let (mut paykit, store) = Box::pin(self.join(&app)).await?;
        // The certificate of a renewal comes with the feed, and a new app knows the seller's
        // earlier requests only after its first read. What waits for a buyer who has written goes out
        // once the app is connected.
        let read = read(&mut paykit, &app.label, &mut HashSet::new(), true).await;
        // To an app that is out of date, what a later opening did can look like trouble that only
        // the seller can end.
        if !store.is_writer().await? {
            return Err(in_use());
        }
        let complete = match read {
            // An app that has joined goes on once a renewal is in its feed.
            Err(SellerAppError::Paykit(error)) if app.join.is_none() && has_expired(&error) => {
                return Err(SellerAppError::Unfinished);
            }
            read => read?,
        };
        // The app can read its feed to the end before a renewal is in it.
        let certificate = paykit.app().cert();
        if certificate.issued_at() < app.certified_at
            || !same_rights(certificate.scopes(), &rights(&app.label)?.scopes)
        {
            return Err(SellerAppError::Unfinished);
        }
        Ok((app, paykit, store, complete))
    }

    /// Whether the seller's public `identity.json` still lists an app. A seller without that
    /// file lists none: their Dispatch account is gone.
    pub(crate) async fn is_listed(&self, app: &SellerApp) -> Result<bool, SellerAppError> {
        let identity = self.identity(&app.creator).await?;
        let app = app.keys.app_id_bytes();
        Ok(identity.is_some_and(|identity| identity.listed_cert(&app).is_some()))
    }

    /// Somebody's public `identity.json`; `None` if they have none.
    pub(crate) async fn identity(
        &self,
        pubky: &impl Display,
    ) -> Result<Option<IdentityDoc>, SellerAppError> {
        let key = identity_key(pubky)?;
        let file = self.env.homeserver.get(key, IDENTITY_PATH.into(), None);
        let Some(file) = file.await.map_err(AppError::from)? else {
            return Ok(None);
        };
        let signed: SignedDoc = parse_json(&file).map_err(AppError::from)?;
        let identity = IdentityDoc::verify(&signed, &key).map_err(AppError::from)?;
        Ok(Some(identity))
    }

    /// The App ID of the app with which this server sells for somebody.
    async fn selling_app(&self, pubky: &impl Display) -> Result<Option<[u8; 16]>, SellerAppError> {
        let creator =
            parse_creator(&pubky.to_string()).map_err(|_| PersistenceError::InvalidInput)?;
        let Some((id, _)) = self.apps.app_of(&creator).await? else {
            return Ok(None);
        };
        Ok(Some(self.apps.load(id).await?.keys.app_id_bytes()))
    }

    /// Whether an app of this identity may pay. Only its public record can deny that, and no app
    /// has to have one.
    async fn may_pay(
        &self,
        identity: &IdentityDoc,
        app: &ListedApp,
    ) -> Result<bool, TransportError> {
        let identity = identity.identity();
        let file = self
            .env
            .homeserver
            .get(identity, app_record_path(&app.app_id), None);
        let Some(file) = file.await? else {
            return Ok(true);
        };
        let Ok(record) = parse_json(&file).and_then(|record| AppRecord::verify(&record, &identity))
        else {
            return Ok(true);
        };
        let cert = record.cert();
        Ok(cert.hash() != app.cert || cert.scopes().iter().any(|right| right == RIGHT_TO_PAY))
    }

    /// Opens an app that has joined. An earlier opening of the same app can't write any more.
    ///
    /// Only this opens a stored app. After the database was put back to an earlier copy, the first
    /// opening restores the app: a load would take what the app did later for another one's work.
    /// An app that stopped while it was joining has nothing to restore yet, and goes on with that.
    pub async fn open(
        &self,
        app: &SellerApp,
    ) -> Result<(Paykit, Arc<SellerAppStore>), SellerAppError> {
        let (env, store) = self.app_env(app).await?;
        let (config, id) = (config(app)?, app.keys.app_id_bytes());
        let (rail, timer) = (Arc::clone(&self.env.rail), Arc::clone(&self.env.timer));
        if app.restore_due {
            let (env, config) = (env.clone(), config.clone());
            let (rail, timer) = (Arc::clone(&rail), Arc::clone(&timer));
            let restored = Paykit::restore_from_store(env, config, id, rail, timer);
            match Box::pin(restored).await {
                Err(error) if app.join.is_some() && is_not_registered(&error) => {}
                restored => return Ok((restored?, store)),
            }
        }
        let paykit = Box::pin(Paykit::load(env, config, id, rail, timer)).await?;
        Ok((paykit, store))
    }

    async fn join(&self, app: &SellerApp) -> Result<(Paykit, Arc<SellerAppStore>), SellerAppError> {
        let loaded = Box::pin(self.open(app)).await;
        let not_joined = matches!(
            loaded,
            Err(SellerAppError::Paykit(PaykitError::Client(
                AppError::Refused(Refusal::NotJoined)
            )))
        );
        let Some(join) = app.join.clone().filter(|_| not_joined) else {
            return loaded;
        };
        let (env, store) = self.app_env(app).await?;
        let paykit = Paykit::join(
            env,
            config(app)?,
            join,
            Arc::clone(&self.env.rail),
            Arc::clone(&self.env.timer),
        );
        match paykit.await {
            // What the app saved before it asked opens, and the next read finds out why.
            Err(error) if is_not_current(&error) => Box::pin(self.open(app)).await,
            joined => Ok((joined?, store)),
        }
    }

    async fn app_env(
        &self,
        app: &SellerApp,
    ) -> Result<(AppEnv, Arc<SellerAppStore>), SellerAppError> {
        let store = SellerAppStore::open(
            &self.pool,
            Arc::clone(&self.crypto),
            &app.creator,
            app.id,
            client_namespace(&app.keys.app_id_bytes()),
        )
        .await?;
        let store = Arc::new(store);
        let own = (self.env.own_transport)().map_err(AppError::from)?;
        let others = Arc::clone(&self.env.transport);
        let unanswered = Arc::clone(&self.unanswered);
        let transport = OwnDispatch::of(&app.creator, own, others, unanswered)?;
        let env = AppEnv {
            store: StoreHandle::blocking(Arc::clone(&store) as _),
            transport: Arc::new(transport),
            clock: Arc::clone(&self.env.clock),
            homeserver: Arc::clone(&self.env.homeserver),
            // The server has no public payment endpoint, so it publishes no app record.
            homeserver_writer: None,
        };
        Ok((env, store))
    }
}

#[async_trait]
impl BuyerWallets for SellerAppHost {
    /// A buyer with an app on their Dispatch can receive a request. Which app pays is up to them,
    /// but the one with which this server sells for them can't.
    async fn has_wallet(&self, buyer: &ReaderPubky) -> Result<bool, BuyerWalletUnknown> {
        let identity = self.identity(buyer).await.map_err(|_| BuyerWalletUnknown)?;
        let Some(identity) = identity else {
            return Ok(false);
        };
        let selling = self.selling_app(buyer).await;
        let selling = selling.map_err(|_| BuyerWalletUnknown)?;
        let mut apps = identity.body().apps.iter();
        Ok(apps.any(|app| Some(app.app_id) != selling))
    }
}

#[async_trait]
impl ReaderWallets for SellerAppHost {
    async fn wallet(&self, reader: &ReaderPubky) -> Result<ReaderWallet, ReaderWalletError> {
        let identity = self.identity(reader).await.map_err(|error| match error {
            SellerAppError::Paykit(PaykitError::Client(AppError::Transport(_))) => {
                ReaderWalletError::Unavailable
            }
            _ => ReaderWalletError::Malformed,
        })?;
        let Some(identity) = identity.filter(|identity| !identity.body().apps.is_empty()) else {
            return Ok(ReaderWallet::Missing);
        };
        // The one with which this server sells for them can't pay, and nothing public says so.
        let selling = self.selling_app(reader).await;
        let selling = selling.map_err(|_| ReaderWalletError::Unavailable)?;
        let mut wallet = Ok(ReaderWallet::CannotPay);
        for app in &identity.body().apps {
            if Some(app.app_id) == selling {
                continue;
            }
            match self.may_pay(&identity, app).await {
                Ok(true) => return Ok(ReaderWallet::Ready),
                Ok(false) => {}
                Err(_) => wallet = Err(ReaderWalletError::Unavailable),
            }
        }
        wallet
    }
}

/// What the server asks a seller for: to sell under one label, with the two rights that this
/// one requires (Paykit spec 3.1).
pub(crate) fn rights(label: &str) -> Result<RequestedScopes, PaykitError> {
    let label = Label::parse(label)?;
    AppScopes::new().request_label(&label).build()
}

/// The SDK doesn't compare the rights with those asked for. A missing one would fail later,
/// and the server doesn't hold one it didn't ask for.
pub(crate) fn same_rights(approved: &[String], asked: &[String]) -> bool {
    approved.len() == asked.len() && asked.iter().all(|right| approved.contains(right))
}

/// Whether the app can sell under its `label` with its certificate. The seller can give it another
/// one at any time, with fewer or more rights than the server asked for.
///
/// Selling takes the three of `rights`. Paykit refuses a certificate with a right to sell but
/// without the two others, and takes one without a right to sell under this label.
pub fn can_sell(paykit: &Paykit, label: &str) -> bool {
    let held = paykit.app().cert().scopes();
    let sells = |label| holds(held, &PaykitScope::RequestLabel(label));
    !paykit.app().record_waits_for_renewal() && Label::parse(label).is_ok_and(sells)
}

fn config(app: &SellerApp) -> Result<PaykitConfig, SellerAppError> {
    let label = Label::parse(&app.label).map_err(PaykitError::Lib)?;
    Ok(PaykitConfig::default().with_selling_label(label))
}

/// The requests and payments that the app has a record of. [`SellerAppError::Unfinished`] while some can
/// be missing, or behind, as before a restored app has listed them: nothing can be decided by them.
pub(crate) async fn sales(paykit: &Paykit) -> Result<ActivityList<PayeeActivity>, SellerAppError> {
    let sales = paykit.payee_activity().await?;
    if sales.complete {
        Ok(sales)
    } else {
        Err(SellerAppError::Unfinished)
    }
}

/// What the app shows of its record `key` of a request. As in its lists, a payment that was moved to
/// the seller's Homeserver is as the files there have it, whatever the Dispatch still has of it.
pub(crate) async fn activity(
    paykit: &Paykit,
    key: &[u8; 32],
) -> Result<ActivityRecord, SellerAppError> {
    let (app, seller) = (paykit.app(), paykit.identity());
    let read = |value: &[u8]| ActivityRecord::read(value, &seller, ActivitySide::Payee);
    let moved = app
        .filed_record(Collection::PayeeActivity.name(), key)
        .await?;
    let mut moved = moved.iter().filter_map(|copy| read(&copy.value).ok());
    if let Some(credited) = moved.find(|record| record.receipt.is_some()) {
        return Ok(credited);
    }
    let held = app.shared_record(key).await?;
    let Some(RecordContent::Value(content)) = held.map(|held| held.content) else {
        return Err(PersistenceError::CorruptOrMissing.into());
    };
    Ok(read(&content).map_err(PaykitError::Lib)?)
}

/// Whether a file on the seller's Homeserver may show more of the app's record `key` of a request:
/// their history lists it, or the app hasn't been able to read that yet.
pub(crate) async fn is_in_a_file(paykit: &Paykit, key: &[u8; 32]) -> Result<bool, SellerAppError> {
    let app = paykit.app();
    let Some(held) = app.shared_record(key).await? else {
        return Ok(false);
    };
    let moved = app.moved(&held.collection, &held.policy, key, 0).await?;
    Ok(matches!(
        moved,
        Moved::Listed(_) | Moved::CantTell { later: true }
    ))
}

/// A later opening has taken the app over.
pub(crate) fn in_use() -> SellerAppError {
    AppError::Store(StoreError::InUse).into()
}

/// Whether the Dispatch no longer takes the app, or its certificate.
fn is_not_current(error: &PaykitError) -> bool {
    error.code() == Some(ErrorCode::NotCurrent)
}

/// Whether an app can't be restored because the Dispatch hasn't answered its join yet.
fn is_not_registered(error: &PaykitError) -> bool {
    matches!(
        error,
        PaykitError::Client(AppError::Refused(Refusal::NotNow(reason))) if reason == NOT_REGISTERED
    )
}

fn has_expired(error: &PaykitError) -> bool {
    error.code() == Some(ErrorCode::CertExpired)
}

/// Reads the feed of an app that sells under `label` to its end, and until the app has taken its
/// newest certificate and lists the seller's requests under it. Adds everybody who has written to the
/// app to `heard`.
///
/// Some of these people have to be looked up before the app takes in what they wrote. With `look_up`,
/// the read does that itself. Otherwise somebody else has to, and the next read takes it in.
///
/// A read first sends again what the app couldn't send earlier. Returns whether all of that got
/// through and the app has taken in all that it read. Until then something that its lists don't
/// have may still exist.
pub(crate) async fn read(
    paykit: &mut Paykit,
    label: &str,
    heard: &mut HashSet<[u8; 32]>,
    look_up: bool,
) -> Result<bool, SellerAppError> {
    let mut read_again = false;
    // A long read comes in parts, and only one of them tells of a message that it left waiting.
    let mut waiting = false;
    let started = Instant::now();
    loop {
        // The app takes over these events and those that the read reports. One that comes up
        // later in the read has to wait for the next one.
        let mut events = paykit.unacknowledged_events().await?;
        let summary = Box::pin(paykit.receive(None)).await?;
        let app = paykit.app();
        let listed = app.own_identity().listed_cert(&app.app_id());
        let report = &summary.report;
        heard.extend(report.events.iter().filter_map(|event| match event {
            AppEvent::MessageReceived { sender, .. } => Some(*sender),
            _ => None,
        }));
        // The app reports this only once.
        let differ = |event: &&AppEvent| matches!(event, AppEvent::ListsDiffer { .. });
        report.events.iter().filter(differ).for_each(note);
        let has = |event: &AppEvent| report.events.contains(event);
        // A read that waits for a key says so only with the event.
        if summary.account_gone || report.stopped || has(&AppEvent::ListingWaitsForKey) {
            return Err(SellerAppError::Unfinished);
        }
        waiting |= report.events.iter().any(tells_of_waiting);
        if report.more {
            if started.elapsed() < LONGEST_READ {
                continue;
            }
            return Err(SellerAppError::Unfinished);
        }
        if look_up && paykit.app().awaits_first_answers() {
            if started.elapsed() < LONGEST_READ {
                let longest = LONGEST_READ.saturating_sub(started.elapsed());
                look_up_senders(paykit, longest).await?;
                continue;
            }
            return Err(SellerAppError::Unfinished);
        }
        // An app that already knows of its renewal when the certificate arrives takes it only
        // at the start of its next read.
        if listed == Some(app.cert().hash()) {
            if !can_sell(paykit, label) {
                return Err(SellerAppError::CannotSell);
            }
            if summary.records_unlisted.is_some() || summary.scope_keys_awaited {
                return Err(SellerAppError::Unfinished);
            }
            // After a loss, or more than 30 days away, the app counts what it knows as uncertain
            // and credits no payment, until this says that it has caught up.
            if paykit.finish_reconcile().await? != ReconcileFinish::Later {
                events.extend(summary.report.events);
                acknowledge(paykit, &events).await?;
                return Ok(!waiting && !paykit.app().awaits_first_answers());
            }
        }
        if read_again {
            return Err(SellerAppError::Unfinished);
        }
        read_again = true;
        waiting = false;
    }
}

/// Looks up everybody whose message waits for that, many at the same time. Whoever hasn't answered
/// after `longest` is asked again another time.
async fn look_up_senders(paykit: &mut Paykit, longest: Duration) -> Result<(), SellerAppError> {
    let started = Instant::now();
    let mut asked = JoinSet::new();
    loop {
        for work in look_ups_due(paykit) {
            if let Some(ask) = Box::pin(paykit.peer_step(&work, None)).await? {
                asked.spawn(async move { (work, ask.ask().await) });
            }
        }
        let left = longest.saturating_sub(started.elapsed());
        let Ok(Some(answered)) = tokio::time::timeout(left, asked.join_next()).await else {
            return Ok(());
        };
        if let Ok((work, answer)) = answered {
            Box::pin(paykit.peer_step(&work, Some(answer))).await?;
        }
    }
}

/// Whom the app has to look up now, for a caller who sends nothing. What it has to send is put off until
/// its next flush: a message that is due and doesn't go out can take the place of somebody who has to be
/// looked up.
pub(crate) fn look_ups_due(paykit: &mut Paykit) -> Vec<PeerWork> {
    loop {
        let due = paykit.work_due();
        if due.iter().all(PeerWork::looks_up) {
            return due;
        }
        // Nothing gets due meanwhile, so each round leaves fewer messages.
        for message in due.iter().filter(|work| !work.looks_up()) {
            paykit.app_mut().put_off(message);
        }
    }
}

/// Whether an event says that the app still has to send something, or to take in something that it
/// has read.
const fn tells_of_waiting(event: &AppEvent) -> bool {
    matches!(
        event,
        AppEvent::KeptBatchesWaiting { .. } | AppEvent::ProtocolDeferred { .. }
    )
}

/// Notes in the log what the app tells its host until that is acknowledged, also what a read that
/// failed or an earlier run of the server left. The server acts on none of it: it goes by the
/// app's records, and nobody is there to be shown anything.
async fn acknowledge(paykit: &mut Paykit, events: &[AppEvent]) -> Result<(), SellerAppError> {
    let ids = events.iter().filter_map(AppEvent::id);
    let Some(last) = ids.max_by_key(EventId::counter) else {
        return Ok(());
    };
    for event in events.iter().filter(|event| event.is_duty()) {
        note(event);
    }
    Ok(paykit.app_mut().ack_events_for(PAYKIT, last).await?)
}

/// Notes something in the log that an app has reported: how much its lists differ from those of
/// the Dispatch or are unverified, and of anything else only the name. The rest can tell who the
/// seller's buyers are.
fn note(event: &AppEvent) {
    match event {
        AppEvent::ListsDiffer {
            added,
            unverified_kept_peers,
            withdrawn_codes,
        } => tracing::info!(
            event = "paykit_seller_app_event",
            name = "ListsDiffer",
            added,
            unverified_kept_peers,
            withdrawn_codes,
            "A seller's app has reported something"
        ),
        AppEvent::ListsUnverified {
            kept,
            replies,
            contributed,
            left_out,
            ..
        } => tracing::info!(
            event = "paykit_seller_app_event",
            name = "ListsUnverified",
            kept,
            replies,
            contributed,
            ?left_out,
            "A seller's app has reported something"
        ),
        _ => {
            let event = format!("{event:?}");
            let name = event.split(|c: char| !c.is_alphanumeric()).next();
            tracing::info!(
                event = "paykit_seller_app_event",
                name,
                "A seller's app has reported something"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fmt::{Debug, Write as _},
        sync::Mutex,
    };

    use pubky_dispatch_client::app::{EVENT_ID_LEN, ListsLeftOut};
    use tracing::{
        Event, Subscriber,
        field::{Field, Visit},
    };
    use tracing_subscriber::{Layer, layer::Context, prelude::*};

    use super::*;

    /// What is in the log, a line for each entry.
    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<String>>>);

    impl<S: Subscriber> Layer<S> for Log {
        fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
            let mut line = Line(String::new());
            event.record(&mut line);
            self.0.lock().unwrap().push(line.0);
        }
    }

    struct Line(String);

    impl Visit for Line {
        fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
            if !["event", "message"].contains(&field.name()) {
                write!(self.0, "{field}={value:?} ").unwrap();
            }
        }
    }

    #[test]
    fn an_app_that_cannot_be_restored_for_another_reason_counts_as_registered() {
        let refused = |reason: &str| {
            let refusal = Refusal::NotNow(reason.to_owned());
            is_not_registered(&PaykitError::Client(refusal.into()))
        };
        assert!(refused(NOT_REGISTERED));
        assert!(!refused(
            "the backup predates the installation's list recovery"
        ));
    }

    #[test]
    fn a_message_that_the_app_has_not_taken_in_waits_like_one_it_could_not_send() {
        let deferred = AppEvent::ProtocolDeferred {
            seq: 1,
            stored_id: None,
            protocol: PAYKIT.to_owned(),
            reason: "records not listed",
        };
        let kept = AppEvent::KeptBatchesWaiting {
            kept: 1,
            code: None,
        };
        assert!(tells_of_waiting(&deferred) && tells_of_waiting(&kept));
        assert!(!tells_of_waiting(&AppEvent::RenewalSeen));
    }

    #[test]
    fn the_log_has_the_counts_of_the_lists_and_only_the_name_of_anything_else() {
        let id = EventId::from_bytes(&[7; EVENT_ID_LEN]).unwrap();
        let events = [
            AppEvent::ListsDiffer {
                added: 1,
                unverified_kept_peers: 2,
                withdrawn_codes: 3,
            },
            AppEvent::ListsUnverified {
                id,
                kept: 4,
                replies: 5,
                contributed: true,
                left_out: ListsLeftOut::KeptAndReplies,
            },
            AppEvent::RecoveryNoticeCleared { id, generation: 6 },
        ];
        let log = Log::default();
        let subscriber = tracing_subscriber::registry().with(log.clone());
        tracing::subscriber::with_default(subscriber, || events.iter().for_each(note));
        assert_eq!(
            *log.0.lock().unwrap(),
            [
                r#"name="ListsDiffer" added=1 unverified_kept_peers=2 withdrawn_codes=3 "#,
                r#"name="ListsUnverified" kept=4 replies=5 contributed=true left_out=KeptAndReplies "#,
                r#"name="RecoveryNoticeCleared" "#,
            ]
        );
    }
}
