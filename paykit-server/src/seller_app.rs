//! The sellers' Paykit v0.2 apps: joining with an approval, taking a renewed one, and opening.
//!
//! The SDK's futures are large, so each is boxed instead of growing its caller's.

use std::{sync::Arc, time::Duration};

use paykit_lib_v02::Label;
use paykit_sdk_v02::{AppEnv, AppScopes, Paykit, PaykitConfig, PaykitError, Timer, rail::Rail};
use pubky_dispatch_client::{
    app::{AppError, AppEvent, HomeserverReader, Refusal},
    clock::Clock,
    store::{StoreHandle, client_namespace},
    transport::Transport,
};
use pubky_dispatch_core::{http::ErrorCode, keys::AppKeys};
use sqlx::PgPool;
use thiserror::Error;
use uuid::Uuid;

use crate::{
    crypto::Crypto,
    domain::locks::CreatorPubky,
    persistence::{PersistenceError, SellerApp, SellerAppStore, SellerApps},
};

/// How long one app may take to join before the next one's turn.
const JOIN_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Error)]
pub enum SellerAppError {
    #[error(transparent)]
    Persistence(#[from] PersistenceError),
    #[error("the seller has removed the app")]
    Removed,
    /// The app misses a key, its newest certificate or a list of the seller's requests, or can't
    /// use that certificate, or the seller's Dispatch is moving or lost their account. A later
    /// read goes on from there.
    #[error("the app can't read its feed to the end yet")]
    Unfinished,
    #[error(transparent)]
    Paykit(#[from] PaykitError),
}

impl SellerAppError {
    /// Whether the app is over: the seller removed it, its approval expired before it joined,
    /// or it stopped on an alarm.
    pub(crate) fn is_final(&self) -> bool {
        let Self::Paykit(error) = self else {
            return matches!(self, Self::Removed);
        };
        has_expired(error)
            || matches!(
                error,
                PaykitError::Client(
                    AppError::Alarm(_)
                        | AppError::Refused(Refusal::Gone | Refusal::Left | Refusal::Stopped)
                )
            )
    }
}

impl From<AppError> for SellerAppError {
    fn from(error: AppError) -> Self {
        Self::Paykit(PaykitError::Client(error))
    }
}

/// What every seller's app runs on.
#[derive(Clone)]
pub struct SellerAppEnv {
    pub transport: Arc<dyn Transport>,
    pub homeserver: Arc<dyn HomeserverReader>,
    pub clock: Arc<dyn Clock>,
    pub rail: Arc<dyn Rail>,
    pub timer: Arc<dyn Timer>,
}

/// The app of a seller who connects again.
pub struct EarlierApp {
    pub id: Uuid,
    pub keys: AppKeys,
    /// Whether an approval can renew it. An app that is over can't come back.
    pub renewable: bool,
}

/// Opens the sellers' apps.
#[derive(Clone)]
pub struct SellerAppHost {
    pool: PgPool,
    crypto: Arc<Crypto>,
    apps: SellerApps,
    env: SellerAppEnv,
}

impl SellerAppHost {
    pub fn new(pool: &PgPool, crypto: Arc<Crypto>, env: SellerAppEnv) -> Self {
        Self {
            pool: pool.clone(),
            apps: SellerApps::new(pool, Arc::clone(&crypto)),
            crypto,
            env,
        }
    }

    pub fn apps(&self) -> &SellerApps {
        &self.apps
    }

    pub fn now_ms(&self) -> u64 {
        self.env.clock.now_ms()
    }

    /// Joins with an accepted approval, or takes the certificate of a renewed one, and reads
    /// the app's feed. Returns when the certificate that the app has now was issued.
    pub async fn connect(&self, id: Uuid) -> Result<u64, SellerAppError> {
        let app = self.apps.load(id).await?;
        let mut paykit = Box::pin(self.join(&app)).await?;
        // The certificate of a renewal comes with the feed, and a new app knows the seller's
        // earlier requests only after its first read.
        match read(&mut paykit).await {
            // An app that has joined goes on once a renewal is in its feed.
            Err(SellerAppError::Paykit(error)) if app.join.is_none() && has_expired(&error) => {
                return Err(SellerAppError::Unfinished);
            }
            read => read?,
        }
        if !same_rights(paykit.app().cert().scopes(), &rights(&app.label)?) {
            return Err(SellerAppError::Unfinished);
        }
        if app.join.is_some() {
            self.apps.joined(&app).await?;
        }
        Ok(paykit.app().cert().issued_at())
    }

    /// Goes on with every app that still has to join, after a restart or a failure, and
    /// returns how many still haven't.
    pub async fn resume(&self) -> Result<usize, SellerAppError> {
        let mut waiting = 0;
        for id in self.apps.not_joined().await? {
            let joined = tokio::time::timeout(JOIN_TIMEOUT, Box::pin(self.connect(id))).await;
            waiting += usize::from(!matches!(joined, Ok(Ok(_))));
        }
        Ok(waiting)
    }

    /// The app of a seller who connects again. It joins first if it hasn't yet, because the
    /// seller can't renew it before, and reads whether the seller has removed it.
    pub async fn earlier_app(
        &self,
        creator: &CreatorPubky,
    ) -> Result<Option<EarlierApp>, SellerAppError> {
        let Some(id) = self.apps.app_of(creator).await? else {
            return Ok(None);
        };
        let renewable = match Box::pin(self.connect(id)).await {
            // Connecting again brings the app the keys it misses. What else ends a read early
            // is no reason to refuse a link either.
            Ok(_) | Err(SellerAppError::Unfinished) => true,
            Err(error) if error.is_final() => false,
            Err(error) => return Err(error),
        };
        let keys = self.apps.load(id).await?.keys;
        Ok(Some(EarlierApp {
            id,
            keys,
            renewable,
        }))
    }

    /// Opens an app that has joined. An earlier opening of the same app can't write any more.
    pub async fn open(&self, app: &SellerApp) -> Result<Paykit, SellerAppError> {
        let paykit = Paykit::load(
            self.app_env(app).await?,
            config(app)?,
            app.keys.app_id_bytes(),
            Arc::clone(&self.env.rail),
            Arc::clone(&self.env.timer),
        );
        Ok(paykit.await?)
    }

    async fn join(&self, app: &SellerApp) -> Result<Paykit, SellerAppError> {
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
        let paykit = Paykit::join(
            self.app_env(app).await?,
            config(app)?,
            join,
            Arc::clone(&self.env.rail),
            Arc::clone(&self.env.timer),
        );
        match paykit.await {
            // What the app saved before it asked opens, and the next read finds out why.
            Err(error) if is_not_current(&error) => Box::pin(self.open(app)).await,
            joined => Ok(joined?),
        }
    }

    async fn app_env(&self, app: &SellerApp) -> Result<AppEnv, SellerAppError> {
        let store = SellerAppStore::open(
            &self.pool,
            Arc::clone(&self.crypto),
            &app.creator,
            app.id,
            client_namespace(&app.keys.app_id_bytes()),
        )
        .await?;
        Ok(AppEnv {
            store: StoreHandle::blocking(Arc::new(store)),
            transport: Arc::clone(&self.env.transport),
            clock: Arc::clone(&self.env.clock),
            homeserver: Arc::clone(&self.env.homeserver),
            // The server has no public payment endpoint, so it publishes no app record.
            homeserver_writer: None,
        })
    }
}

/// What the server asks a seller for: to sell under one label, with the two rights that this
/// one requires (Paykit spec 3.1).
pub(crate) fn rights(label: &str) -> Result<Vec<String>, PaykitError> {
    let label = Label::parse(label)?;
    Ok(AppScopes::new().request_label(&label).build()?.scopes)
}

/// The SDK doesn't compare the rights with those asked for. A missing one would fail later,
/// and the server doesn't hold one it didn't ask for.
pub(crate) fn same_rights(approved: &[String], asked: &[String]) -> bool {
    approved.len() == asked.len() && asked.iter().all(|right| approved.contains(right))
}

fn config(app: &SellerApp) -> Result<PaykitConfig, SellerAppError> {
    let label = Label::parse(&app.label).map_err(PaykitError::Lib)?;
    Ok(PaykitConfig::default().with_selling_label(label))
}

/// Whether the Dispatch no longer takes the app, or its certificate.
fn is_not_current(error: &PaykitError) -> bool {
    error.code() == Some(ErrorCode::NotCurrent)
}

fn has_expired(error: &PaykitError) -> bool {
    error.code() == Some(ErrorCode::CertExpired)
}

/// Reads an app's feed to its end, and until the app has taken its newest certificate and lists
/// the seller's requests under it.
async fn read(paykit: &mut Paykit) -> Result<(), SellerAppError> {
    let mut refused = false;
    let mut read_again = false;
    loop {
        let received = Box::pin(paykit.receive(None)).await;
        let app = paykit.app();
        let listed = app.own_identity().listed_cert(&app.app_id());
        // Even if the read failed, because the app can learn this from the seller's Homeserver.
        if listed.is_none() {
            return Err(SellerAppError::Removed);
        }
        let summary = match received {
            Ok(summary) => summary,
            // Once the seller has removed the app, one read fails like this, and the next one
            // reports it.
            Err(error) if !refused && is_not_current(&error) => {
                refused = true;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        let report = &summary.report;
        let has = |event: &AppEvent| report.events.contains(event);
        if has(&AppEvent::Removed) {
            return Err(SellerAppError::Removed);
        }
        // A read that waits for a key says so only with the event.
        if summary.account_gone || report.stopped || has(&AppEvent::ListingWaitsForKey) {
            return Err(SellerAppError::Unfinished);
        }
        if report.more {
            continue;
        }
        // An app that already knows of its renewal when the certificate arrives takes it only
        // at the start of its next read.
        if listed == Some(app.cert().hash()) {
            // With a certificate that Paykit refuses, the app does nothing until the seller
            // renews it.
            return if summary.records_unlisted.is_some()
                || summary.scope_keys_awaited
                || paykit.certificate_refused().is_some()
            {
                Err(SellerAppError::Unfinished)
            } else {
                Ok(())
            };
        }
        if read_again {
            return Err(SellerAppError::Unfinished);
        }
        read_again = true;
    }
}
