//! The sellers' Paykit v0.2 apps: joining with an approval, taking a renewed one, and opening.
//!
//! The SDK's futures are large, so each is boxed instead of growing its caller's.

use std::sync::Arc;

use paykit_lib_v02::Label;
use paykit_sdk_v02::{AppEnv, Paykit, PaykitConfig, PaykitError, Timer, rail::Rail};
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

#[derive(Debug, Error)]
pub enum SellerAppError {
    #[error(transparent)]
    Persistence(#[from] PersistenceError),
    #[error("the seller has removed the app")]
    Removed,
    #[error(transparent)]
    Paykit(#[from] PaykitError),
}

impl SellerAppError {
    /// Whether the app is over: the seller removed it, or it stopped on an alarm.
    fn is_final(&self) -> bool {
        matches!(
            self,
            Self::Removed
                | Self::Paykit(PaykitError::Client(
                    AppError::Alarm(_)
                        | AppError::Refused(Refusal::Gone | Refusal::Left | Refusal::Stopped)
                ))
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
    /// the app's feed.
    pub async fn connect(&self, id: Uuid) -> Result<(), SellerAppError> {
        let app = self.apps.load(id).await?;
        let mut paykit = Box::pin(self.join(&app)).await?;
        // The certificate of a renewal comes with the feed, and a new app knows the seller's
        // earlier requests only after its first read.
        read(&mut paykit).await?;
        if app.join.is_some() {
            self.apps.joined(&app).await?;
        }
        Ok(())
    }

    /// Goes on with every app that still has to join, after a restart or a failure, and
    /// returns how many still haven't.
    pub async fn resume(&self) -> Result<usize, SellerAppError> {
        let mut waiting = 0;
        for id in self.apps.not_joined().await? {
            waiting += usize::from(Box::pin(self.connect(id)).await.is_err());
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
            Ok(()) => true,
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

fn config(app: &SellerApp) -> Result<PaykitConfig, SellerAppError> {
    let label = Label::parse(&app.label).map_err(PaykitError::Lib)?;
    Ok(PaykitConfig::default().with_selling_label(label))
}

/// Whether the Dispatch no longer takes the app, or its certificate.
fn is_not_current(error: &PaykitError) -> bool {
    error.code() == Some(ErrorCode::NotCurrent)
}

/// Reads an app's feed to its end.
async fn read(paykit: &mut Paykit) -> Result<(), SellerAppError> {
    let mut refused = false;
    loop {
        let report = match Box::pin(paykit.receive(None)).await {
            Ok(summary) => summary.report,
            // Once the seller has removed the app, one read fails like this, and the next one
            // reports it.
            Err(error) if !refused && is_not_current(&error) => {
                refused = true;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        if report
            .events
            .iter()
            .any(|event| matches!(event, AppEvent::Removed))
        {
            return Err(SellerAppError::Removed);
        }
        if report.stopped || !report.more {
            return Ok(());
        }
    }
}
