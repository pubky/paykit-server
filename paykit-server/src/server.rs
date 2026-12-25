//! Explicit production composition root for one multi-Creator Paykit Server process.

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use crate::{
    application::{
        create_invoice::{LockFetchError, LockFetcher},
        marketplace_lifecycle::MarketplaceLifecycleService,
        marketplace_status::MarketplaceStatusService,
        payment_drain::{
            PaymentDrainCleanupToken, PaymentDrainError, PaymentDrainOperations,
            PaymentDrainSummary,
        },
        payment_request_status::PaymentRequestStatusOperations,
        payment_status::PaymentStatusService,
    },
    config::{Config, OutboxConfig, PaykitNetwork},
    crypto::Crypto,
    domain::locks::PubkyLockResource,
    http::{self, auth::SignedServiceAuth},
    persistence::{
        InvoiceStore, MarketplacePreparationStore, PaymentDrainStore, PersistenceError,
        ProcessLock, ProcessLockLoss, ProcessLockState, ProcessLockTiming, ProcessOwnership,
        SellerAppStage, identity_key, release_process_ownership,
    },
    runtime::{PostgresDependency, Runtime, operational_router},
    seller_app::{SellerAppEnv, SellerAppError, SellerAppHost},
    seller_connections::{
        SellerConnections, seller_connection_status, seller_invoices, seller_invoices_v2,
        seller_preparation, seller_status,
    },
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_orders::SellerOrders,
    seller_payments::SellerPayments,
    seller_setup::SellerSetups,
    setup::{SetupCompleter, SetupLimits, SetupService, SystemClock},
    setup_orchestration::PubkyCompanionRelay,
    workers::observer::{
        ElectrumAdapter, ElectrumPort, ObserverError, observe_marketplace_once, observe_once,
    },
};
use async_trait::async_trait;
use axum::{Extension, Router};
use locks_core::lock_policy::ContentLock;
use pubky::Pubky;
use pubky_dispatch_client::{app::HomeserverReader, transport::TransportError};
use sqlx::PgPool;
use thiserror::Error;
use tokio::{task::JoinSet, time::MissedTickBehavior};
use url::Url;
use uuid::Uuid;

/// The AUTH relay that carries the answers to a setup link.
fn setup_relay(network: PaykitNetwork, configured: Option<&Url>) -> Url {
    let default = match network {
        PaykitNetwork::Mainnet => pubky::DEFAULT_HTTP_RELAY_INBOX,
        PaykitNetwork::Testnet => "http://127.0.0.1:15412/inbox",
    };
    configured
        .cloned()
        .unwrap_or_else(|| Url::parse(default).expect("the default relays are valid URLs"))
}

/// Fail-fast, secret-free construction errors.
#[derive(Debug, Error)]
pub enum ServerBuildError {
    #[error("could not construct the configured Pubky client")]
    Pubky,
    #[error("could not construct the Electrum adapter")]
    Electrum,
    #[error("could not construct server cryptography")]
    Crypto,
    #[error("could not construct Arbitrum verification")]
    Arbitrum,
    #[error("could not construct exchange-rate client")]
    ExchangeRates,
    #[error("could not construct the Pubky Dispatch client")]
    Dispatch,
}

/// Longest drain after the process lock is lost for good. Another process may already
/// hold the lock and serve the database, so admitted work gets only this long.
pub const LOST_PROCESS_LOCK_DRAIN_LIMIT: Duration = Duration::from_secs(5);

/// How often the sellers' apps look whether the server owns the database again.
const SELLER_APPS_RETRY: Duration = Duration::from_secs(1);

/// How often the chain is asked about the USDT transfers from Paykit v0.1.
const USDT_OBSERVATIONS_INTERVAL: Duration = Duration::from_secs(60);

/// Why a server holding the database's process lock stopped with an error.
#[derive(Debug, Error)]
pub enum RunError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("database process lock lost")]
    ProcessLockLost(ProcessLockLoss),
}

#[cfg(feature = "test-utils")]
type TestSettlingWorker =
    Box<dyn FnOnce(Arc<Runtime>) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

/// Concrete process-owned server components.
pub struct Server {
    config: Config,
    pool: PgPool,
    router: Router,
    runtime: Arc<Runtime>,
    workers: WorkerComponents,
    #[cfg(feature = "test-utils")]
    extra_settling: Vec<TestSettlingWorker>,
}

struct WorkerComponents {
    invoices: InvoiceStore,
    marketplace_preparations: Arc<MarketplacePreparationStore>,
    electrum: Arc<dyn ElectrumPort>,
    usdt: Option<crate::usdt::ArbitrumVerifier>,
    bitcoin_network: crate::config::BitcoinNetwork,
    outbox_poll_interval: Duration,
    outbox_batch_size: i64,
    electrum_poll_interval: Duration,
    seller_orders: Arc<SellerOrders>,
}

impl Server {
    /// Builds every required production adapter and all public routes.
    pub async fn build(config: Config, pool: PgPool) -> Result<Self, ServerBuildError> {
        let pubky = configured_pubky(config.paykit.network)?;
        Self::build_with_client(config, pool, pubky).await
    }

    /// Builds the production composition with a controlled Pubky client for E2E tests.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn build_with_pubky(
        config: Config,
        pool: PgPool,
        pubky: Pubky,
    ) -> Result<Self, ServerBuildError> {
        Self::build_with_client(config, pool, pubky).await
    }

    /// Builds the production composition with controlled transport ports for E2E tests.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn build_with_transports(
        config: Config,
        pool: PgPool,
        pubky: Pubky,
        electrum: Arc<dyn ElectrumPort>,
    ) -> Result<Self, ServerBuildError> {
        Self::build_with_clients(config, pool, pubky, electrum, None, None).await
    }

    /// Builds the production composition with the sellers' Paykit v0.2 apps on another network,
    /// for E2E tests.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn build_with_sellers(
        config: Config,
        pool: PgPool,
        sellers: SellerAppHost,
        electrum: Arc<dyn ElectrumPort>,
    ) -> Result<Self, ServerBuildError> {
        let pubky = configured_pubky(config.paykit.network)?;
        Self::build_with_clients(config, pool, pubky, electrum, Some(sellers), None).await
    }

    /// Builds the production composition with an injected setup completer for E2E tests.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn build_with_setup_completer(
        config: Config,
        pool: PgPool,
        completer: Arc<dyn SetupCompleter>,
    ) -> Result<Self, ServerBuildError> {
        let pubky = configured_pubky(config.paykit.network)?;
        let electrum = ElectrumAdapter::configured(
            config.electrum.endpoint(),
            config.deployment_invariants().bitcoin_network.clone(),
            config.electrum.request_timeout,
            config.electrum.connect_retries,
        )
        .map_err(map_electrum_error)?;
        let electrum = Arc::new(electrum);
        Self::build_with_clients(config, pool, pubky, electrum, None, Some(completer)).await
    }

    async fn build_with_client(
        config: Config,
        pool: PgPool,
        pubky: Pubky,
    ) -> Result<Self, ServerBuildError> {
        let electrum = ElectrumAdapter::configured(
            config.electrum.endpoint(),
            config.deployment_invariants().bitcoin_network.clone(),
            config.electrum.request_timeout,
            config.electrum.connect_retries,
        )
        .map_err(map_electrum_error)?;
        Self::build_with_clients(config, pool, pubky, Arc::new(electrum), None, None).await
    }

    async fn build_with_clients(
        config: Config,
        pool: PgPool,
        pubky: Pubky,
        electrum: Arc<dyn ElectrumPort>,
        custom_sellers: Option<SellerAppHost>,
        custom_setup_completer: Option<Arc<dyn SetupCompleter>>,
    ) -> Result<Self, ServerBuildError> {
        let runtime = Arc::new(Runtime::new(
            Arc::new(PostgresDependency::new(pool.clone())),
            64,
        ));
        let crypto = Arc::new(
            Crypto::from_master_key(config.master_key().as_bytes())
                .map_err(|_| ServerBuildError::Crypto)?,
        );
        let sellers = match custom_sellers {
            Some(sellers) => sellers,
            None => {
                let payments = Arc::new(SellerPayments::new(&pool, crypto.clone()));
                let env = SellerAppEnv::new(config.paykit.network, &pubky, payments)
                    .map_err(|_| ServerBuildError::Dispatch)?;
                SellerAppHost::new(&pool, crypto.clone(), env)
            }
        };
        let network = config.deployment_invariants().bitcoin_network.clone();
        let seller_feeds = SellerFeeds::new(sellers)
            .with_runtime(runtime.clone())
            .with_chain(Arc::clone(&electrum), network);
        let seller_feeds = Arc::new(seller_feeds);
        let seller_orders = Arc::new(SellerOrders::new(seller_feeds.clone()));
        let invoices = InvoiceStore::new(&pool, crypto.clone());
        let payment_drains = PaymentDrainStore::new(&pool, crypto.clone());
        let marketplace_preparations =
            Arc::new(MarketplacePreparationStore::new(&pool, crypto.clone()));

        let usdt = config
            .usdt
            .as_ref()
            .map(|config| crate::usdt::ArbitrumVerifier::new(config.rpc_url.clone()))
            .transpose()
            .map_err(|_| ServerBuildError::Arbitrum)?;
        let offers_usdt = config.usdt.as_ref().is_some_and(|usdt| usdt.new_invoices);
        let setup_completer: Arc<dyn SetupCompleter> = match custom_setup_completer {
            Some(completer) => completer,
            None => Arc::new(SellerConnections::new(SellerSetups {
                feeds: seller_feeds.clone(),
                client_id: config.paykit.client_id.clone(),
                relay: setup_relay(config.paykit.network, config.setup.auth_relay.as_ref()),
                network: config.deployment_invariants().bitcoin_network.clone(),
                usdt: usdt.is_some(),
                http: reqwest::Client::builder()
                    .timeout(PUBKY_REQUEST_TIMEOUT)
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .map_err(|_| ServerBuildError::Pubky)?,
                companion: Arc::new(PubkyCompanionRelay::new(pubky.client().clone())),
            })),
        };
        let setup = SetupService::new_with_authorization_url_logging(
            config.setup.allowed_origins.clone(),
            setup_completer,
            Arc::new(SystemClock::default()),
            SetupLimits {
                max_polls_per_flow: usize::try_from(
                    config.rate_limits.max_completion_polls_per_flow,
                )
                .expect("validated completion poll limit fits usize"),
                max_polls: usize::try_from(config.rate_limits.max_completion_polls)
                    .expect("validated completion poll limit fits usize"),
                setup_per_ip_per_minute: usize::try_from(
                    config.rate_limits.setup_per_ip_per_minute,
                )
                .expect("validated setup rate limit fits usize"),
                creator_held_per_ip_per_minute: usize::try_from(
                    config.rate_limits.creator_held_per_ip_per_minute,
                )
                .expect("validated creator-held rate limit fits usize"),
                max_pending_setup_flows: config.rate_limits.max_pending_setup_flows(),
            },
            config.setup.log_authorization_url,
        )
        .with_bitcoin_network(config.deployment_invariants().bitcoin_network.clone())
        .with_runtime(runtime.clone());

        let exchange_rates: Arc<dyn crate::application::invoice_pricing::ExchangeRates> = Arc::new(
            crate::application::invoice_pricing::FeedRates::new(&config.exchange_rate)
                .map_err(|_| ServerBuildError::ExchangeRates)?,
        );
        let network = &config.deployment_invariants().bitcoin_network;
        let invoice_service = Arc::new(
            seller_invoices(
                seller_orders.clone(),
                Arc::new(PublicLocks {
                    files: seller_feeds.host().homeserver().clone(),
                    max_bytes: config.limits.lock_resource_bytes,
                    timeout: config.limits.lock_fetch_timeout,
                }),
                invoices.clone(),
                &config.paykit,
                network.clone(),
            )
            .with_usdt(offers_usdt)
            .with_exchange_rates(exchange_rates.clone()),
        );
        let provider_v2_service = Arc::new(
            seller_invoices_v2(
                seller_orders.clone(),
                invoices.clone(),
                &config.paykit,
                network.clone(),
            )
            .with_usdt(offers_usdt)
            .with_exchange_rates(exchange_rates.clone()),
        );
        let marketplace_preparation_service = Arc::new(
            seller_preparation(
                seller_feeds.clone(),
                marketplace_preparations.clone(),
                &config.paykit,
                network.clone(),
            )
            .with_usdt(offers_usdt)
            .with_exchange_rates(exchange_rates),
        );
        let marketplace_lifecycle_service = Arc::new(
            MarketplaceLifecycleService::new(marketplace_preparations.clone())
                .with_orders(seller_orders.clone()),
        );
        let marketplace_status_service = Arc::new(MarketplaceStatusService::new(
            marketplace_preparations.clone(),
        ));
        let connection_status_service = Arc::new(seller_connection_status(
            seller_feeds.clone(),
            invoices.clone(),
        ));
        let status_service = Arc::new(PaymentStatusService::new(Arc::new(invoices.clone())));
        let payment_drain_operations: Arc<dyn PaymentDrainOperations> =
            Arc::new(ProductionPaymentDrainOperations {
                crypto: crypto.clone(),
                drains: payment_drains,
                orders: seller_orders.clone(),
                invoices: invoices.clone(),
                electrum: electrum.clone(),
                bitcoin_network: config.deployment_invariants().bitcoin_network.clone(),
                awaited: Arc::default(),
            });
        let payment_request_status_operations: Arc<dyn PaymentRequestStatusOperations> =
            Arc::new(invoices.clone());
        let setup_status_service = Arc::new(seller_status(seller_feeds, usdt.is_some()));
        let signed_auth = Arc::new(SignedServiceAuth::from_config(&config));
        let business_routes = http::setup::setup_router_with_trusted_proxy_hops(
            setup,
            config.http.trusted_proxy_hops(),
        )
        .merge(
            http::invoices::invoices_router(invoice_service)
                .merge(http::connection_status::connection_status_router(
                    connection_status_service,
                ))
                .merge(
                    http::marketplace_preparation::marketplace_preparation_router(
                        marketplace_preparation_service,
                    ),
                )
                .merge(http::marketplace_lifecycle::marketplace_lifecycle_router(
                    marketplace_lifecycle_service,
                ))
                .merge(http::marketplace_status::marketplace_status_router(
                    marketplace_status_service,
                ))
                .merge(http::status::status_router(status_service))
                .merge(http::payment_drains::payment_drains_router(
                    payment_drain_operations,
                ))
                .merge(http::payment_requests::payment_requests_router(
                    payment_request_status_operations,
                ))
                .merge(http::provider_v2::provider_v2_router(provider_v2_service))
                .merge(http::setup_status::setup_status_router(
                    setup_status_service,
                ))
                .layer(Extension(signed_auth)),
        );

        let router = operational_router(business_routes, runtime.clone());
        let workers = WorkerComponents {
            invoices,
            marketplace_preparations,
            electrum,
            usdt,
            bitcoin_network: config.deployment_invariants().bitcoin_network.clone(),
            outbox_poll_interval: config.outbox.poll_interval,
            outbox_batch_size: outbox_batch_size(&config.outbox),
            electrum_poll_interval: config.electrum.poll_interval,
            seller_orders,
        };

        Ok(Self {
            config,
            pool,
            router,
            runtime,
            workers,
            #[cfg(feature = "test-utils")]
            extra_settling: Vec::new(),
        })
    }

    /// Adds work that settles like the work on the sellers' apps.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn with_test_settling_pass<F, Fut>(mut self, pass: F) -> Self
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.extra_settling.push(Box::new(move |runtime| {
            Box::pin(async move {
                settle(&runtime, pass());
                runtime.cancelled().await;
                settled(&runtime).await;
            })
        }));
        self
    }

    pub fn router(&self) -> Router {
        self.router.clone()
    }

    pub fn runtime(&self) -> Arc<Runtime> {
        self.runtime.clone()
    }

    pub async fn run(self, listener: tokio::net::TcpListener) -> std::io::Result<()> {
        self.run_with_shutdown(listener, crate::runtime::shutdown_signal())
            .await
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub async fn run_until<F>(
        self,
        listener: tokio::net::TcpListener,
        shutdown: F,
    ) -> std::io::Result<()>
    where
        F: Future<Output = ()> + Send,
    {
        self.run_with_shutdown(listener, shutdown).await
    }

    /// Serves like [`Server::run`] while holding the database's process lock and
    /// durable ownership lease.
    ///
    /// Business HTTP admission and worker claims remain closed until durable
    /// ownership is claimed (including any takeover quarantine after an unclean
    /// prior owner). On the first lock-session failure, admission is revoked
    /// immediately before attempting to retake the lock and reconfirm the same
    /// unfenced ownership generation. If another process took ownership or
    /// PostgreSQL stays unreachable for `timing.reacquire_within`, complete
    /// termination, including active settling work, is bounded by
    /// [`LOST_PROCESS_LOCK_DRAIN_LIMIT`] and returns [`RunError::ProcessLockLost`].
    /// After a clean shutdown, durable ownership and the advisory lock are released.
    pub fn run_holding_process_lock(
        self,
        listener: tokio::net::TcpListener,
        lock: ProcessLock,
        timing: ProcessLockTiming,
    ) -> impl Future<Output = Result<(), RunError>> + Send {
        self.run_holding_process_lock_with_shutdown(
            listener,
            lock,
            timing,
            crate::runtime::shutdown_signal(),
        )
    }

    /// Serves like [`Server::run_holding_process_lock`] using a caller-owned
    /// latched shutdown future so signal handlers remain continuously registered
    /// from startup through shutdown.
    pub fn run_holding_process_lock_with_shutdown<F>(
        self,
        listener: tokio::net::TcpListener,
        lock: ProcessLock,
        timing: ProcessLockTiming,
        shutdown: F,
    ) -> impl Future<Output = Result<(), RunError>> + Send
    where
        F: Future<Output = ()> + Send,
    {
        self.runtime.suspend_admission();
        self.run_holding(listener, lock, timing, shutdown)
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn run_holding_process_lock_until<F>(
        self,
        listener: tokio::net::TcpListener,
        lock: ProcessLock,
        timing: ProcessLockTiming,
        shutdown: F,
    ) -> impl Future<Output = Result<(), RunError>> + Send
    where
        F: Future<Output = ()> + Send,
    {
        self.run_holding_process_lock_with_shutdown(listener, lock, timing, shutdown)
    }

    async fn run_holding<F>(
        self,
        listener: tokio::net::TcpListener,
        mut lock: ProcessLock,
        timing: ProcessLockTiming,
        shutdown: F,
    ) -> Result<(), RunError>
    where
        F: Future<Output = ()> + Send,
    {
        let drain_timeout = self.config.shutdown.drain_timeout;
        let lock_loss_drain_limit = drain_timeout.min(LOST_PROCESS_LOCK_DRAIN_LIMIT);
        let pool = self.pool.clone();
        let runtime = self.runtime.clone();

        runtime.suspend_admission();
        let serving = crate::runtime::serve(listener, self.router, runtime.clone());
        tokio::pin!(serving);
        tokio::pin!(shutdown);

        let mut ownership = {
            enum ClaimOutcome {
                Claimed(Result<ProcessOwnership, ProcessLockLoss>),
                Shutdown,
                Served(std::io::Result<()>),
            }
            let pre_claimed = lock.take_claimed_ownership();
            let owner_id = pre_claimed
                .map(|owned| owned.owner_id())
                .unwrap_or_else(Uuid::new_v4);
            let outcome = {
                let claim = async {
                    match pre_claimed {
                        Some(mut owned) => {
                            lock.renew_claimed_ownership(&mut owned, timing).await?;
                            Ok(owned)
                        }
                        None => {
                            lock.claim_ownership(owner_id, timing, lock_loss_drain_limit)
                                .await
                        }
                    }
                };
                tokio::pin!(claim);
                tokio::select! {
                    biased;
                    () = &mut shutdown => ClaimOutcome::Shutdown,
                    _ = runtime.cancelled() => ClaimOutcome::Shutdown,
                    result = &mut serving => ClaimOutcome::Served(result),
                    claimed = &mut claim => ClaimOutcome::Claimed(claimed),
                }
            };
            match outcome {
                ClaimOutcome::Claimed(Ok(ownership)) => ownership,
                ClaimOutcome::Claimed(Err(loss)) => {
                    tracing::error!(
                        ?loss,
                        "database process lock lost before ownership claim; shutting down"
                    );
                    runtime.begin_shutdown();
                    let _ = tokio::time::timeout(lock_loss_drain_limit, async {
                        let _ = tokio::join!(&mut serving, runtime.wait_for_idle());
                    })
                    .await;
                    return Err(RunError::ProcessLockLost(loss));
                }
                ClaimOutcome::Shutdown => {
                    runtime.begin_shutdown();
                    let served = match tokio::time::timeout(drain_timeout, async {
                        let (serving_result, ()) =
                            tokio::join!(&mut serving, runtime.wait_for_idle());
                        serving_result
                    })
                    .await
                    {
                        Ok(result) => result,
                        Err(_) => Ok(()),
                    };
                    let _ = lock.clear_owner_with_fallback(owner_id, Some(&pool)).await;
                    if lock.release().await.is_err() {
                        tracing::warn!(
                            "database process lock release failed; closing its session releases it"
                        );
                    }
                    served?;
                    return Ok(());
                }
                ClaimOutcome::Served(result) => {
                    runtime.begin_shutdown();
                    let _ = lock.clear_owner_with_fallback(owner_id, Some(&pool)).await;
                    if lock.release().await.is_err() {
                        tracing::warn!(
                            "database process lock release failed; closing its session releases it"
                        );
                    }
                    result?;
                    return Ok(());
                }
            }
        };

        runtime.grant_ownership_until(ownership.local_valid_until());
        let (mut tasks, mut settling) = spawn_owned_workers(
            self.workers,
            runtime.clone(),
            #[cfg(feature = "test-utils")]
            self.extra_settling,
        );

        let outcome = {
            let state_runtime = runtime.clone();
            let lock_monitor = lock.hold_owned(&mut ownership, timing, move |state| match state {
                ProcessLockState::Active { local_valid_until } => {
                    state_runtime.grant_ownership_until(local_valid_until);
                }
                ProcessLockState::Suspended => {
                    state_runtime.suspend_admission();
                }
            });
            run_serving_loop(
                serving,
                &mut tasks,
                &mut settling,
                &runtime,
                drain_timeout,
                lock_loss_drain_limit,
                &mut shutdown,
                lock_monitor,
            )
            .await
        };

        if let Some(loss) = outcome.lock_loss {
            if outcome.clean_drain
                && loss == ProcessLockLoss::HeldElsewhere
                && let Some(deadline) = outcome.lock_loss_deadline
                && tokio::time::Instant::now() < deadline
            {
                let _ =
                    tokio::time::timeout_at(deadline, release_process_ownership(&pool, &ownership))
                        .await;
            }
            return Err(RunError::ProcessLockLost(loss));
        }

        if outcome.clean_drain && outcome.result.is_ok() && runtime.owns_process_lock() {
            if lock
                .clear_owner_with_fallback(ownership.owner_id(), Some(&pool))
                .await
                .is_err()
            {
                tracing::warn!("database process ownership clear failed during clean shutdown");
            }
            if lock.release().await.is_err() {
                tracing::warn!(
                    "database process lock release failed; closing its session releases it"
                );
            }
        } else if lock.release().await.is_err() {
            tracing::warn!("database process lock release failed; closing its session releases it");
        }
        outcome.result?;
        Ok(())
    }

    /// Serves until `shutdown` completes, then drains admitted work gracefully.
    async fn run_with_shutdown<F>(
        self,
        listener: tokio::net::TcpListener,
        shutdown: F,
    ) -> std::io::Result<()>
    where
        F: Future<Output = ()> + Send,
    {
        let drain_timeout = self.config.shutdown.drain_timeout;
        let lock_loss_drain_limit = drain_timeout.min(LOST_PROCESS_LOCK_DRAIN_LIMIT);
        let (mut tasks, mut settling) = spawn_owned_workers(
            self.workers,
            self.runtime.clone(),
            #[cfg(feature = "test-utils")]
            self.extra_settling,
        );
        let serving = crate::runtime::serve(listener, self.router, self.runtime.clone());
        tokio::pin!(serving);
        run_serving_loop(
            serving,
            &mut tasks,
            &mut settling,
            &self.runtime,
            drain_timeout,
            lock_loss_drain_limit,
            shutdown,
            std::future::pending::<ProcessLockLoss>(),
        )
        .await
        .result
    }
}

struct ServingOutcome {
    result: std::io::Result<()>,
    clean_drain: bool,
    lock_loss: Option<ProcessLockLoss>,
    lock_loss_deadline: Option<tokio::time::Instant>,
}

async fn drive_serving<S>(serving: &mut Option<std::pin::Pin<&mut S>>) -> std::io::Result<()>
where
    S: Future<Output = std::io::Result<()>> + Send,
{
    match serving.as_mut() {
        Some(future) => {
            let result = future.await;
            *serving = None;
            result
        }
        None => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_serving_loop<S, F, M>(
    serving: std::pin::Pin<&mut S>,
    tasks: &mut JoinSet<()>,
    settling: &mut JoinSet<()>,
    runtime: &Runtime,
    drain_timeout: Duration,
    lock_loss_drain_limit: Duration,
    shutdown: F,
    lock_monitor: M,
) -> ServingOutcome
where
    S: Future<Output = std::io::Result<()>> + Send,
    F: Future<Output = ()> + Send,
    M: Future<Output = ProcessLockLoss> + Send,
{
    let mut serving = Some(serving);
    tokio::pin!(shutdown);
    tokio::pin!(lock_monitor);
    enum Stop {
        GracefulShutdown,
        LockLost(ProcessLockLoss),
        Served(std::io::Result<()>),
        WorkerExited,
        SettlingExited,
    }
    let stop = tokio::select! {
        biased;
        lost = &mut lock_monitor => Stop::LockLost(lost),
        () = &mut shutdown => Stop::GracefulShutdown,
        _ = runtime.cancelled() => Stop::GracefulShutdown,
        result = drive_serving(&mut serving) => Stop::Served(result),
        _ = tasks.join_next() => Stop::WorkerExited,
        () = settling_exited(settling) => Stop::SettlingExited,
    };
    match stop {
        Stop::LockLost(loss) => {
            tracing::error!(?loss, "database process lock lost; shutting down");
            finish_lock_loss_drain(
                &mut serving,
                tasks,
                settling,
                runtime,
                lock_loss_drain_limit,
                loss,
                false,
            )
            .await
        }
        Stop::Served(result) => {
            if !runtime.owns_process_lock() {
                return finish_lock_loss_drain(
                    &mut serving,
                    tasks,
                    settling,
                    runtime,
                    lock_loss_drain_limit,
                    ProcessLockLoss::Unreachable,
                    true,
                )
                .await;
            }
            runtime.begin_shutdown();
            let had_background_tasks = runtime.has_background_tasks();
            let bg_deadline = tokio::time::Instant::now() + lock_loss_drain_limit;
            let escalated = {
                let draining = async {
                    let (bg_unwound, settling_clean) = tokio::join!(
                        runtime.abort_and_join_background_tasks(bg_deadline),
                        abort_owned_workers(runtime, tasks, settling),
                    );
                    (bg_unwound, settling_clean)
                };
                tokio::pin!(draining);
                tokio::select! {
                    biased;
                    lost = &mut lock_monitor => Err(lost),
                    () = runtime.ownership_lost() => Err(ProcessLockLoss::Unreachable),
                    (bg_unwound, settling_clean) = &mut draining => Ok((bg_unwound, settling_clean)),
                }
            };
            match escalated {
                Ok((bg_unwound, settling_clean)) if runtime.owns_process_lock() => ServingOutcome {
                    clean_drain: result.is_ok()
                        && !had_background_tasks
                        && bg_unwound
                        && settling_clean
                        && runtime.in_flight() == 0
                        && !runtime.has_background_tasks()
                        && runtime.settling_children().is_empty(),
                    result,
                    lock_loss: None,
                    lock_loss_deadline: None,
                },
                Ok(_) => {
                    finish_lock_loss_drain(
                        &mut serving,
                        tasks,
                        settling,
                        runtime,
                        lock_loss_drain_limit,
                        ProcessLockLoss::Unreachable,
                        true,
                    )
                    .await
                }
                Err(loss) => {
                    finish_lock_loss_drain(
                        &mut serving,
                        tasks,
                        settling,
                        runtime,
                        lock_loss_drain_limit,
                        loss,
                        true,
                    )
                    .await
                }
            }
        }
        Stop::WorkerExited | Stop::SettlingExited => {
            if !runtime.owns_process_lock() {
                let mut outcome = finish_lock_loss_drain(
                    &mut serving,
                    tasks,
                    settling,
                    runtime,
                    lock_loss_drain_limit,
                    ProcessLockLoss::Unreachable,
                    true,
                )
                .await;
                outcome.result = Err(std::io::Error::other("owned worker exited unexpectedly"));
                return outcome;
            }
            runtime.begin_shutdown();
            let bg_deadline = tokio::time::Instant::now() + lock_loss_drain_limit;
            let escalated = {
                let draining = async {
                    let _ = tokio::join!(
                        runtime.abort_and_join_background_tasks(bg_deadline),
                        abort_owned_workers(runtime, tasks, settling),
                    );
                };
                tokio::pin!(draining);
                tokio::select! {
                    biased;
                    lost = &mut lock_monitor => Err(lost),
                    () = runtime.ownership_lost() => Err(ProcessLockLoss::Unreachable),
                    () = &mut draining => Ok(()),
                }
            };
            match escalated {
                Ok(()) if runtime.owns_process_lock() => ServingOutcome {
                    result: Err(std::io::Error::other("owned worker exited unexpectedly")),
                    clean_drain: false,
                    lock_loss: None,
                    lock_loss_deadline: None,
                },
                Ok(()) => {
                    let mut outcome = finish_lock_loss_drain(
                        &mut serving,
                        tasks,
                        settling,
                        runtime,
                        lock_loss_drain_limit,
                        ProcessLockLoss::Unreachable,
                        true,
                    )
                    .await;
                    outcome.result = Err(std::io::Error::other("owned worker exited unexpectedly"));
                    outcome
                }
                Err(loss) => {
                    let mut outcome = finish_lock_loss_drain(
                        &mut serving,
                        tasks,
                        settling,
                        runtime,
                        lock_loss_drain_limit,
                        loss,
                        true,
                    )
                    .await;
                    outcome.result = Err(std::io::Error::other("owned worker exited unexpectedly"));
                    outcome
                }
            }
        }
        Stop::GracefulShutdown => {
            if !runtime.owns_process_lock() {
                tracing::error!(
                    "shutdown arrived while process lock ownership was suspended or expired; \
                     using bounded lock-loss termination"
                );
                return finish_lock_loss_drain(
                    &mut serving,
                    tasks,
                    settling,
                    runtime,
                    lock_loss_drain_limit,
                    ProcessLockLoss::Unreachable,
                    true,
                )
                .await;
            }
            runtime.begin_shutdown();
            enum GracefulStep {
                Drained(std::io::Result<()>, bool, bool, bool),
                Escalated(ProcessLockLoss),
            }
            let step = {
                let graceful = async {
                    let graceful_deadline = tokio::time::Instant::now() + drain_timeout;
                    let cooperative_deadline =
                        if runtime.has_background_tasks() || runtime.in_flight() > 0 {
                            let unwind_reserve = (drain_timeout / 5)
                                .clamp(Duration::from_millis(25), Duration::from_millis(250))
                                .min(drain_timeout / 2);
                            graceful_deadline
                                .checked_sub(unwind_reserve)
                                .unwrap_or(graceful_deadline)
                        } else {
                            graceful_deadline
                        };
                    let joined = async {
                        let (serving_result, worker_result, ()) = tokio::join!(
                            drive_serving(&mut serving),
                            join_owned_workers(tasks),
                            runtime.wait_for_idle(),
                        );
                        serving_result?;
                        worker_result
                    };
                    let (result, timed_out) =
                        match tokio::time::timeout_at(cooperative_deadline, joined).await {
                            Ok(result) => (result, false),
                            Err(_) => (Ok(()), true),
                        };
                    // Cancel and join any remaining tracked setup background tasks strictly
                    // within graceful_deadline (never extending past drain_timeout).
                    let background_clean = if runtime.has_background_tasks() {
                        let _ = runtime
                            .abort_and_join_background_tasks(graceful_deadline)
                            .await;
                        false
                    } else {
                        true
                    };
                    let settling_clean = abort_owned_workers(runtime, tasks, settling).await;
                    (result, timed_out, background_clean, settling_clean)
                };
                tokio::pin!(graceful);
                tokio::select! {
                    biased;
                    lost = &mut lock_monitor => GracefulStep::Escalated(lost),
                    () = runtime.ownership_lost() => {
                        GracefulStep::Escalated(ProcessLockLoss::Unreachable)
                    }
                    (result, timed_out, background_clean, settling_clean) = &mut graceful => {
                        GracefulStep::Drained(result, timed_out, background_clean, settling_clean)
                    }
                }
            };
            match step {
                GracefulStep::Drained(result, timed_out, background_clean, settling_clean) => {
                    if !runtime.owns_process_lock() {
                        return finish_lock_loss_drain(
                            &mut serving,
                            tasks,
                            settling,
                            runtime,
                            lock_loss_drain_limit,
                            ProcessLockLoss::Unreachable,
                            true,
                        )
                        .await;
                    }
                    let clean_drain = !timed_out
                        && background_clean
                        && result.is_ok()
                        && settling_clean
                        && runtime.in_flight() == 0
                        && !runtime.has_background_tasks()
                        && runtime.settling_children().is_empty();
                    ServingOutcome {
                        result,
                        clean_drain,
                        lock_loss: None,
                        lock_loss_deadline: None,
                    }
                }
                GracefulStep::Escalated(loss) => {
                    tracing::error!(
                        ?loss,
                        "database process lock lost during graceful shutdown; \
                         escalating to bounded lock-loss termination"
                    );
                    finish_lock_loss_drain(
                        &mut serving,
                        tasks,
                        settling,
                        runtime,
                        lock_loss_drain_limit,
                        loss,
                        true,
                    )
                    .await
                }
            }
        }
    }
}

async fn finish_lock_loss_drain<S>(
    serving: &mut Option<std::pin::Pin<&mut S>>,
    tasks: &mut JoinSet<()>,
    settling: &mut JoinSet<()>,
    runtime: &Runtime,
    drain_limit: Duration,
    loss: ProcessLockLoss,
    force_unclean: bool,
) -> ServingOutcome
where
    S: Future<Output = std::io::Result<()>> + Send,
{
    let deadline = tokio::time::Instant::now() + drain_limit;
    let unwind_reserve = (drain_limit / 5)
        .clamp(Duration::from_millis(25), Duration::from_millis(250))
        .min(drain_limit / 2);
    let cooperative_deadline = deadline.checked_sub(unwind_reserve).unwrap_or(deadline);
    runtime.begin_shutdown();
    let joined = async {
        let (serving_result, worker_result, (), settling_joined_clean) = tokio::join!(
            drive_serving(serving),
            join_owned_workers(tasks),
            runtime.wait_for_idle(),
            join_settling_workers(settling),
        );
        let result = serving_result.and(worker_result);
        (result, settling_joined_clean)
    };
    let (result, settling_joined_clean, timed_out) =
        match tokio::time::timeout_at(cooperative_deadline, joined).await {
            Ok((result, settling_joined_clean)) => (result, settling_joined_clean, false),
            Err(_) => (Ok(()), false, true),
        };
    let terminated_cleanly =
        terminate_owned_workers_on_lock_loss(runtime, tasks, settling, deadline).await;
    let clean_drain = !force_unclean
        && !timed_out
        && result.is_ok()
        && settling_joined_clean
        && terminated_cleanly
        && runtime.in_flight() == 0
        && !runtime.has_background_tasks()
        && runtime.settling_children().is_empty();
    ServingOutcome {
        result,
        clean_drain,
        lock_loss: Some(loss),
        lock_loss_deadline: Some(deadline),
    }
}

async fn join_owned_workers(tasks: &mut JoinSet<()>) -> std::io::Result<()> {
    while let Some(result) = tasks.join_next().await {
        result.map_err(|_| std::io::Error::other("owned worker exited unexpectedly"))?;
    }
    Ok(())
}

async fn join_settling_workers(settling: &mut JoinSet<()>) -> bool {
    let mut all_ok = true;
    while let Some(result) = settling.join_next().await {
        if result.is_err() {
            all_ok = false;
        }
    }
    all_ok
}

/// Completes when the root task of a settling worker ends, by returning or
/// panicking; never, when none runs. The ended task leaves the set.
async fn settling_exited(settling: &mut JoinSet<()>) {
    if settling.is_empty() {
        std::future::pending::<()>().await;
    }
    let _ = settling.join_next().await;
}

/// Aborts the abortable owned workers, then waits for the settling ones, which
/// are never aborted during clean shutdown: their running passes are SDK calls
/// that must settle, and they start no new one once shutdown has begun. Then waits for what is still
/// under way on the sellers' apps, whoever began it: it can still write, and the worker that waits
/// for it can have panicked. Returns `true` only when every settling root exited cleanly without
/// panicking.
async fn abort_owned_workers(
    runtime: &Runtime,
    tasks: &mut JoinSet<()>,
    settling: &mut JoinSet<()>,
) -> bool {
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    let clean = join_settling_workers(settling).await;
    runtime.settling_children().wait_until_empty().await;
    clean
}

/// Bounds complete worker and background-task termination after lock loss to one
/// shared absolute `deadline`.
///
/// Abortable workers, settling roots, registered per-Creator settling children,
/// and detached background setup tasks are aborted and awaited up to `deadline`.
/// Returns `true` only when no remaining work had to be terminated.
async fn terminate_owned_workers_on_lock_loss(
    runtime: &Runtime,
    tasks: &mut JoinSet<()>,
    settling: &mut JoinSet<()>,
    deadline: tokio::time::Instant,
) -> bool {
    let had_remaining_work = !tasks.is_empty()
        || !settling.is_empty()
        || !runtime.settling_children().is_empty()
        || runtime.has_background_tasks();
    if !had_remaining_work {
        return true;
    }
    tasks.abort_all();
    if !settling.is_empty() || !runtime.settling_children().is_empty() {
        tracing::error!(
            remaining_roots = settling.len(),
            "active settling work exceeded lock-loss drain limit; terminating"
        );
        runtime.begin_force_abort_settling();
    }
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if !settling.is_empty() && !remaining.is_zero() {
        let cooperative_slice = tokio::time::Instant::now() + remaining / 2;
        let _ = tokio::time::timeout_at(cooperative_slice, async {
            while settling.join_next().await.is_some() {}
        })
        .await;
    }
    if !settling.is_empty() {
        settling.abort_all();
    }
    let _ = tokio::time::timeout_at(deadline, async {
        let ((), (), _children_ok, _bg_ok) = tokio::join!(
            async { while tasks.join_next().await.is_some() {} },
            async { while settling.join_next().await.is_some() {} },
            runtime.settling_children().abort_all_and_wait(deadline),
            runtime.abort_and_join_background_tasks(deadline),
        );
    })
    .await;
    false
}

/// Spawns the owned workers. The sellers' Paykit v0.2 apps run outside the abortable set, so a
/// graceful drain deadline never drops a running SDK call.
fn spawn_owned_workers(
    workers: WorkerComponents,
    runtime: Arc<Runtime>,
    #[cfg(feature = "test-utils")] extra_settling: Vec<TestSettlingWorker>,
) -> (JoinSet<()>, JoinSet<()>) {
    let mut tasks = JoinSet::new();
    let workers = Arc::new(workers);
    let mut settling = JoinSet::new();
    settling.spawn(seller_apps_loop(
        workers.seller_orders.clone(),
        runtime.clone(),
    ));
    #[cfg(feature = "test-utils")]
    for worker in extra_settling {
        settling.spawn(worker(runtime.clone()));
    }
    if let Some(verifier) = workers.usdt.clone() {
        tasks.spawn(usdt_observations_loop(
            verifier.clone(),
            workers.clone(),
            runtime.clone(),
        ));
        tasks.spawn(usdt_proofs_loop(verifier, workers.clone(), runtime.clone()));
    }
    tasks.spawn(observer_loop(workers, runtime));
    (tasks, settling)
}

/// Runs `work` like the work on the sellers' apps, which ends by itself.
#[cfg(any(test, feature = "test-utils"))]
fn settle(runtime: &Runtime, work: impl Future<Output = ()> + Send + 'static) {
    let (id, under_way) = runtime.settling_children().reserve();
    let task = tokio::spawn(async move {
        let _under_way = under_way;
        work.await;
    });
    runtime.settling_children().attach(id, task.abort_handle());
}

/// Waits for that work, unless it has to stop at once.
#[cfg(any(test, feature = "test-utils"))]
async fn settled(runtime: &Runtime) {
    tokio::select! {
        () = runtime.force_abort_settling() => {}
        () = runtime.settling_children().wait_until_empty() => {}
    }
}

/// Runs the sellers' Paykit v0.2 apps: sends their orders, follows their feeds, and joins,
/// reads and closes the apps when it's time. Without ownership of the database it starts
/// nothing. What is under way on an app at the end is never cut short, because it can be a
/// request going out.
async fn seller_apps_loop(orders: Arc<SellerOrders>, runtime: Arc<Runtime>) {
    while !runtime.stopping() {
        if !runtime.may_start_worker_claim() {
            tokio::select! {
                () = runtime.cancelled() => {}
                () = tokio::time::sleep(SELLER_APPS_RETRY) => {}
            }
            continue;
        }
        let mut sellers = JoinSet::new();
        tokio::select! {
            () = runtime.admission_revoked() => {}
            () = orders.serve(&mut sellers) => {}
            () = orders.feeds().keep_up() => {}
        }
        sellers.shutdown().await;
    }
    tokio::select! {
        () = runtime.force_abort_settling() => {}
        () = orders.feeds().settle() => {}
    }
}

fn outbox_batch_size(config: &OutboxConfig) -> i64 {
    i64::from(config.batch_size)
}

/// How long the drain of a lock waits for a reader who has written something that the creator's app
/// can't take in before it has looked them up. After an answer that didn't help, the app asks again
/// only a minute later.
const READER_LOOKED_UP_WITHIN_MS: u64 = 90_000;

/// How soon after the last try a drain has to be tried again to go on with its wait. Later than that, a
/// reader can have written something new, so it begins again. Locks tries again after five minutes at most.
const DRAIN_TRIED_WITHIN_MS: u64 = 10 * 60 * 1_000;

/// The drains that wait for readers.
type Awaited = HashMap<PubkyLockResource, DrainWait>;

/// When a drain was tried last, and since when it waits for each reader, by the clock of the sellers'
/// apps.
#[derive(Default)]
struct DrainWait {
    tried_at: u64,
    since: HashMap<[u8; 32], u64>,
}

#[derive(Clone)]
struct ProductionPaymentDrainOperations {
    crypto: Arc<Crypto>,
    drains: PaymentDrainStore,
    orders: Arc<SellerOrders>,
    invoices: InvoiceStore,
    electrum: Arc<dyn ElectrumPort>,
    bitcoin_network: crate::config::BitcoinNetwork,
    awaited: Arc<Mutex<Awaited>>,
}

#[async_trait]
impl PaymentDrainOperations for ProductionPaymentDrainOperations {
    async fn create(
        &self,
        lock_resource: &PubkyLockResource,
    ) -> Result<PaymentDrainSummary, PaymentDrainError> {
        let creator = lock_resource.creator();
        if let Some(replay) = self.lookup(lock_resource).await? {
            return Ok(replay);
        }
        let feed_read = self.read_answers(lock_resource).await?;
        self.look_for_payments(lock_resource).await?;
        let drain = self.drains.create(lock_resource, feed_read).await;
        let drain = drain.map_err(|error| match error {
            PersistenceError::Conflict => PaymentDrainError::Conflict,
            _ => PaymentDrainError::Unavailable,
        })?;
        self.awaited().remove(lock_resource);
        // The readers hear of the withdrawn requests now.
        self.orders.new_order(creator);
        Ok(self.summary(drain))
    }

    async fn lookup(
        &self,
        lock_resource: &PubkyLockResource,
    ) -> Result<Option<PaymentDrainSummary>, PaymentDrainError> {
        self.drains
            .exact_replay(lock_resource)
            .await
            .map(|snapshot| snapshot.map(|snapshot| self.summary(snapshot)))
            .map_err(|_| PaymentDrainError::Unavailable)
    }

    async fn cleanup(
        &self,
        lock_resource: &PubkyLockResource,
        cleanup_token: PaymentDrainCleanupToken,
    ) -> Result<(), PaymentDrainError> {
        self.drains
            .cleanup_completed(lock_resource, cleanup_token.as_bytes())
            .await
            .map_err(|error| match error {
                PersistenceError::Conflict => PaymentDrainError::Conflict,
                _ => PaymentDrainError::Unavailable,
            })
    }
}

impl ProductionPaymentDrainOperations {
    /// Reads the creator's feed to its end, because an answer of a reader of this lock can still be
    /// waiting there. An approved app joins first. Returns `false` without a working app, or with one
    /// that can't sell with its certificate: nobody can read the feed to its end, and the lock goes
    /// all the same.
    async fn read_answers(
        &self,
        lock_resource: &PubkyLockResource,
    ) -> Result<bool, PaymentDrainError> {
        let (feeds, creator) = (self.orders.feeds(), lock_resource.creator());
        let app = feeds.host().apps().app_of(creator).await;
        let Some((id, stage)) = app.map_err(|_| PaymentDrainError::Unavailable)? else {
            return Ok(false);
        };
        if stage == SellerAppStage::Approved {
            match feeds.connect(id).await {
                Ok(_) => {}
                // It can't join any more.
                Err(SellerFeedError::App(error)) if error.needs_reconnect() => {}
                Err(SellerFeedError::App(SellerAppError::CannotSell)) => {}
                Err(_) => return Err(PaymentDrainError::Unavailable),
            }
        }
        let readers = feeds.host().requests().unanswered_by(lock_resource).await;
        let readers = readers.map_err(|_| PaymentDrainError::Unavailable)?;
        let read = feeds.read_answers(creator, readers).await;
        // The wait for a reader also begins while the feed isn't read to its end.
        let waited = matches!(&read, Ok((_, waiting)) if self.waited_for(lock_resource, waiting));
        match read {
            Ok((true, _)) if waited => Ok(true),
            Ok((false, _)) if feeds.is_refused(id) => Ok(false),
            Err(SellerFeedError::ReconnectRequired) => Ok(false),
            Ok(_) | Err(_) => Err(PaymentDrainError::Unavailable),
        }
    }

    /// Whether the drain of this lock has waited long enough for each of these `readers`, so that
    /// nobody whose Homeserver can't be reached holds it up for good.
    fn waited_for(&self, lock_resource: &PubkyLockResource, readers: &[[u8; 32]]) -> bool {
        let now = self.orders.feeds().host().now_ms();
        let mut awaited = self.awaited();
        awaited.retain(|_, wait| now.saturating_sub(wait.tried_at) <= DRAIN_TRIED_WITHIN_MS);
        let DrainWait { tried_at, since } = awaited.entry(lock_resource.clone()).or_default();
        *tried_at = now;
        since.retain(|reader, _| readers.contains(reader));
        for reader in readers {
            since.entry(*reader).or_insert(now);
        }
        let long_enough = |since: &u64| now.saturating_sub(*since) >= READER_LOOKED_UP_WITHIN_MS;
        since.values().all(long_enough)
    }

    fn awaited(&self) -> MutexGuard<'_, Awaited> {
        self.awaited.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Looks for the payments of the lock's invoices. One that a reader has just made can be on the
    /// chain and nowhere else, and their request would be withdrawn.
    async fn look_for_payments(
        &self,
        lock_resource: &PubkyLockResource,
    ) -> Result<(), PaymentDrainError> {
        let targets = self.invoices.observation_targets_of(lock_resource).await;
        let targets = targets.map_err(|_| PaymentDrainError::Unavailable)?;
        if targets.is_empty() {
            return Ok(());
        }
        let (electrum, network) = (self.electrum.as_ref(), &self.bitcoin_network);
        observe_once(electrum, &self.invoices, network, &targets)
            .await
            .map(|_| ())
            .map_err(|_| PaymentDrainError::Unavailable)
    }

    fn summary(&self, snapshot: crate::persistence::PaymentDrainSnapshot) -> PaymentDrainSummary {
        let token = self.crypto.payment_drain_cleanup_token(snapshot.drain_id());
        PaymentDrainSummary::from_snapshot(
            snapshot,
            PaymentDrainCleanupToken::from_bytes(*token.as_bytes()),
        )
    }
}

/// A single failed tick is routine for a remote Electrum server. Readiness turns
/// degraded only once failures persist for both a tick count and a wall-clock
/// span, so a short `poll_interval` cannot turn a blip into a withdrawn rail.
const ELECTRUM_DEGRADED_AFTER_FAILURES: u32 = 3;
const ELECTRUM_DEGRADED_AFTER: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ElectrumTick {
    /// No observation target, so Electrum was not called.
    Idle,
    Succeeded,
    Failed,
}

#[derive(Debug, Default)]
struct ElectrumReadiness {
    last_success: Option<tokio::time::Instant>,
    consecutive_failures: u32,
}

fn log_electrum_observation_failure(
    step: &'static str,
    category: &'static str,
    consecutive_failures: u32,
    degraded: bool,
) {
    if is_routine_electrum_observation_failure(step, category) {
        tracing::debug!(
            stage = "electrum_observation",
            step,
            category,
            consecutive_failures,
            degraded,
            "Electrum observation tick failed"
        );
    } else {
        tracing::warn!(
            stage = "electrum_observation",
            step,
            category,
            consecutive_failures,
            degraded,
            "Electrum observation tick failed"
        );
    }
}

fn is_routine_electrum_observation_failure(step: &str, category: &str) -> bool {
    matches!(step, "invoice_observation" | "marketplace_observation") && category == "unavailable"
}

fn record_electrum_observation_failure(
    failure: &mut Option<(&'static str, &'static str)>,
    step: &'static str,
    category: &'static str,
) {
    // Retain the first failure unless a later one must remain visible at INFO.
    if failure.is_none_or(|(existing_step, existing_category)| {
        is_routine_electrum_observation_failure(existing_step, existing_category)
            && !is_routine_electrum_observation_failure(step, category)
    }) {
        *failure = Some((step, category));
    }
}

impl ElectrumReadiness {
    /// Records one observer tick and returns whether Electrum counts as available.
    /// Only a completed observation is evidence of Electrum success; an idle tick
    /// keeps the no-work readiness without establishing any. Before any success a
    /// failure is reported immediately.
    fn record(&mut self, tick: ElectrumTick, now: tokio::time::Instant) -> bool {
        match tick {
            ElectrumTick::Idle => true,
            ElectrumTick::Succeeded => {
                self.last_success = Some(now);
                self.consecutive_failures = 0;
                true
            }
            ElectrumTick::Failed => {
                self.consecutive_failures = self.consecutive_failures.saturating_add(1);
                match self.last_success {
                    None => false,
                    Some(last_success) => {
                        self.consecutive_failures < ELECTRUM_DEGRADED_AFTER_FAILURES
                            || now.saturating_duration_since(last_success) < ELECTRUM_DEGRADED_AFTER
                    }
                }
            }
        }
    }
}

/// Follows the USDT transfers that the server saw on Paykit v0.1, until all of them are final.
async fn usdt_observations_loop(
    verifier: crate::usdt::ArbitrumVerifier,
    workers: Arc<WorkerComponents>,
    runtime: Arc<Runtime>,
) {
    let mut interval = tokio::time::interval(USDT_OBSERVATIONS_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = runtime.cancelled() => break,
            _ = interval.tick() => {}
        }
        if !runtime.may_start_worker_claim() {
            if runtime.stopping() {
                break;
            }
            continue;
        }
        let orders = &workers.marketplace_preparations;
        tokio::select! {
            biased;
            _ = runtime.cancelled() => break,
            () = runtime.admission_revoked() => {}
            left = orders.check_usdt_observations(&verifier) => match left {
                Ok(true) => {}
                // The server stops when one of its workers ends.
                Ok(false) => {
                    runtime.cancelled().await;
                    break;
                }
                Err(_) => tracing::warn!(
                    event = "usdt_transfers_unavailable",
                    "The USDT transfers from Paykit v0.1 can't be looked up"
                ),
            }
        }
    }
}

/// Asks the chain about the USDT transfers that the buyers' proofs name.
async fn usdt_proofs_loop(
    verifier: crate::usdt::ArbitrumVerifier,
    workers: Arc<WorkerComponents>,
    runtime: Arc<Runtime>,
) {
    let mut interval = tokio::time::interval(workers.outbox_poll_interval);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = runtime.cancelled() => break,
            _ = interval.tick() => {}
        }
        if !runtime.may_start_worker_claim() {
            if runtime.stopping() {
                break;
            }
            continue;
        }
        let orders = &workers.marketplace_preparations;
        tokio::select! {
            biased;
            _ = runtime.cancelled() => break,
            () = runtime.admission_revoked() => {}
            checked = orders.check_usdt_proofs(&verifier, workers.outbox_batch_size) => {
                if checked.is_err() {
                    tracing::warn!(
                        event = "usdt_proofs_unavailable",
                        "The buyers' USDT proofs can't be looked up"
                    );
                }
            }
        }
    }
}

async fn observer_loop(workers: Arc<WorkerComponents>, runtime: Arc<Runtime>) {
    let mut interval = tokio::time::interval(workers.electrum_poll_interval);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut readiness = ElectrumReadiness::default();
    loop {
        tokio::select! {
            biased;
            _ = runtime.cancelled() => break,
            _ = interval.tick() => {}
        }
        if !runtime.may_start_worker_claim() {
            if runtime.stopping() {
                break;
            }
            continue;
        }
        let started = Instant::now();
        let mut failure: Option<(&'static str, &'static str)> = None;
        let mut observed = false;
        match workers.invoices.observation_targets().await {
            Ok(targets) if !targets.is_empty() => {
                observed = true;
                if let Err(error) = observe_once(
                    workers.electrum.as_ref(),
                    &workers.invoices,
                    &workers.bitcoin_network,
                    &targets,
                )
                .await
                {
                    record_electrum_observation_failure(
                        &mut failure,
                        "invoice_observation",
                        error.diagnostic_label(),
                    );
                }
            }
            Ok(_) => {}
            Err(error) => {
                record_electrum_observation_failure(
                    &mut failure,
                    "invoice_targets_load",
                    error.diagnostic_label(),
                );
            }
        }
        match workers.marketplace_preparations.observation_targets().await {
            Ok(targets) if !targets.is_empty() => {
                observed = true;
                if let Err(error) = observe_marketplace_once(
                    workers.electrum.as_ref(),
                    workers.marketplace_preparations.as_ref(),
                    &workers.bitcoin_network,
                    &targets,
                )
                .await
                {
                    record_electrum_observation_failure(
                        &mut failure,
                        "marketplace_observation",
                        error.diagnostic_label(),
                    );
                }
            }
            Ok(_) => {}
            Err(error) => {
                record_electrum_observation_failure(
                    &mut failure,
                    "marketplace_targets_load",
                    error.diagnostic_label(),
                );
            }
        }
        let tick = match (failure, observed) {
            (Some(_), _) => ElectrumTick::Failed,
            (None, true) => ElectrumTick::Succeeded,
            (None, false) => ElectrumTick::Idle,
        };
        let now = tokio::time::Instant::now();
        let available = readiness.record(tick, now);
        if let Some((step, category)) = failure {
            log_electrum_observation_failure(
                step,
                category,
                readiness.consecutive_failures,
                !available,
            );
        }
        if tick == ElectrumTick::Succeeded {
            runtime.metrics().record_electrum_success(now.into_std());
        }
        if tick != ElectrumTick::Idle {
            crate::diagnostics::timing(
                "worker",
                "observer",
                if tick == ElectrumTick::Succeeded {
                    crate::diagnostics::TimingOutcome::Completed
                } else {
                    crate::diagnostics::TimingOutcome::RoutineFailure
                },
                started,
            );
        }
        runtime.set_electrum_available(available);
    }
}

/// Longest any one Pubky HTTP request may take. An SDK call that writes
/// shared state is never dropped mid-flight, so this is what bounds a call on
/// a stalled homeserver: the request fails and the SDK settles its write
/// lock. The companion relay sets its own timeout on each poll.
const PUBKY_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

fn configured_pubky(network: PaykitNetwork) -> Result<Pubky, ServerBuildError> {
    let mut builder = pubky::PubkyHttpClient::builder();
    if network == PaykitNetwork::Testnet {
        builder.testnet();
    }
    let client = builder
        .request_timeout(PUBKY_REQUEST_TIMEOUT)
        .build()
        .map_err(|_| ServerBuildError::Pubky)?;
    Ok(Pubky::with_client(client))
}

fn map_electrum_error(_: ObserverError) -> ServerBuildError {
    ServerBuildError::Electrum
}

/// Reads locks from the Creators' public files.
struct PublicLocks {
    files: Arc<dyn HomeserverReader>,
    max_bytes: u64,
    timeout: Duration,
}

#[async_trait]
impl LockFetcher for PublicLocks {
    async fn fetch(&self, resource: &PubkyLockResource) -> Result<ContentLock, LockFetchError> {
        let failure = |stage, class, error| {
            crate::diagnostics::failure("invoice_create", stage, class);
            error
        };
        let creator = resource.creator();
        let invalid = |_| LockFetchError::Invalid;
        let key = identity_key(creator).map_err(invalid)?;
        let address = resource.to_string();
        let path = address
            .strip_prefix(&creator.to_string())
            .ok_or(LockFetchError::Invalid)?;
        let file = tokio::time::timeout(self.timeout, self.files.get(key, path.to_owned()))
            .await
            .map_err(|_| failure("lock_fetch", "timeout", LockFetchError::Unavailable))?;
        let too_large = || {
            failure(
                "lock_body_read",
                "payload_too_large",
                LockFetchError::Invalid,
            )
        };
        let bytes = match file {
            Ok(Some(bytes)) if bytes.len() as u64 > self.max_bytes => return Err(too_large()),
            Err(TransportError::TooLarge(_)) => return Err(too_large()),
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Err(failure("lock_fetch", "not_found", LockFetchError::NotFound)),
            Err(_) => {
                return Err(failure(
                    "lock_fetch",
                    "unavailable",
                    LockFetchError::Unavailable,
                ));
            }
        };
        let lock: ContentLock = serde_json::from_slice(&bytes)
            .map_err(|_| failure("lock_parse", "invalid_json", LockFetchError::Invalid))?;
        let locks_path = lock
            .content_lock_path()
            .map_err(|_| failure("lock_parse", "invalid_path", LockFetchError::Invalid))?;
        if locks_path.to_string() != path {
            return Err(failure(
                "lock_validation",
                "resource_mismatch",
                LockFetchError::Invalid,
            ));
        }
        Ok(lock)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::{Event, Level, Subscriber};
    use tracing_subscriber::{EnvFilter, Layer, layer::Context, prelude::*};

    #[derive(Clone, Default)]
    struct TimingCapture(Arc<Mutex<Vec<Level>>>);

    impl<S: Subscriber> Layer<S> for TimingCapture {
        fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
            self.0.lock().unwrap().push(*event.metadata().level());
        }
    }

    #[test]
    fn mixed_observer_failure_keeps_non_allowlisted_warn_under_production_filter() {
        let capture = TimingCapture::default();
        let subscriber = tracing_subscriber::registry()
            .with(EnvFilter::new("off,paykit_server=info"))
            .with(capture.clone());

        tracing::subscriber::with_default(subscriber, || {
            let mut failure = None;
            record_electrum_observation_failure(&mut failure, "invoice_observation", "unavailable");
            record_electrum_observation_failure(
                &mut failure,
                "marketplace_targets_load",
                "storage",
            );
            let (step, category) = failure.expect("mixed tick must retain a failure");
            log_electrum_observation_failure(step, category, 1, false);
        });

        assert_eq!(*capture.0.lock().unwrap(), vec![Level::WARN]);
    }

    #[test]
    fn expected_worker_retry_events_are_debug_but_other_failures_remain_warn() {
        let capture = TimingCapture::default();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        tracing::subscriber::with_default(subscriber, || {
            log_electrum_observation_failure("invoice_observation", "unavailable", 1, false);
            log_electrum_observation_failure("marketplace_observation", "unavailable", 1, false);
            log_electrum_observation_failure("invoice_targets_load", "storage", 1, false);
            log_electrum_observation_failure("invoice_targets_load", "unavailable", 1, false);
            log_electrum_observation_failure(
                "invoice_observation",
                "invalid_observation",
                1,
                false,
            );
        });

        assert_eq!(
            *capture.0.lock().unwrap(),
            vec![
                Level::DEBUG,
                Level::DEBUG,
                Level::WARN,
                Level::WARN,
                Level::WARN,
            ]
        );
    }

    #[test]
    fn setup_auth_relay_matches_the_configured_pubky_network() {
        let configured = Url::parse("https://relay.shop.example/inbox").unwrap();
        for (network, default) in [
            (PaykitNetwork::Testnet, "http://127.0.0.1:15412/inbox"),
            (PaykitNetwork::Mainnet, "https://httprelay.pubky.app/inbox"),
        ] {
            assert_eq!(setup_relay(network, None).as_str(), default);
            assert_eq!(setup_relay(network, Some(&configured)), configured);
        }
    }
    use crate::config::ConfigEnvironment;

    const CONFIG_KEY: &str = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
    const CONFIG_MASTER_KEY: &str = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";

    #[test]
    fn electrum_blips_do_not_degrade_until_failures_persist() {
        use ElectrumTick::{Failed, Succeeded};
        let start = tokio::time::Instant::now();
        let mut readiness = ElectrumReadiness::default();
        assert!(readiness.record(Succeeded, start));

        // Second-scale bursts as seen on a 1 s poll interval stay available.
        for second in 1..=5 {
            assert!(readiness.record(Failed, start + Duration::from_secs(second)));
        }
        assert!(readiness.record(Succeeded, start + Duration::from_secs(6)));
        assert_eq!(readiness.consecutive_failures, 0);

        // Long-interval polling needs the tick count as well as the span.
        let last_success = start + Duration::from_secs(6);
        assert!(readiness.record(Failed, last_success + Duration::from_secs(40)));
        assert!(readiness.record(Failed, last_success + Duration::from_secs(80)));
        assert!(!readiness.record(Failed, last_success + Duration::from_secs(120)));

        // A sustained outage on a short interval degrades once the span elapses.
        let mut readiness = ElectrumReadiness::default();
        assert!(readiness.record(Succeeded, start));
        for second in 1..30 {
            assert!(readiness.record(Failed, start + Duration::from_secs(second)));
        }
        assert!(!readiness.record(Failed, start + Duration::from_secs(30)));
        assert!(readiness.record(Succeeded, start + Duration::from_secs(31)));
    }

    #[test]
    fn electrum_failure_before_any_success_is_reported_immediately() {
        let start = tokio::time::Instant::now();
        let mut readiness = ElectrumReadiness::default();
        assert!(!readiness.record(ElectrumTick::Failed, start));
        assert!(readiness.record(ElectrumTick::Succeeded, start + Duration::from_secs(1)));
    }

    #[test]
    fn idle_electrum_ticks_never_establish_success() {
        let start = tokio::time::Instant::now();
        let mut readiness = ElectrumReadiness::default();
        for second in 0..60 {
            assert!(readiness.record(ElectrumTick::Idle, start + Duration::from_secs(second)));
        }
        assert_eq!(readiness.last_success, None);
        assert!(!readiness.record(ElectrumTick::Failed, start + Duration::from_secs(60)));
    }

    #[tokio::test]
    async fn production_spawn_path_owns_all_workers() {
        let server = test_server().await;
        let runtime = server.runtime.clone();
        let (mut tasks, mut settling) = spawn_owned_workers(
            server.workers,
            server.runtime,
            #[cfg(feature = "test-utils")]
            Vec::new(),
        );
        // The test server has no Arbitrum node.
        assert_eq!(tasks.len(), 1);
        // The sellers' apps run outside the abortable set.
        assert_eq!(settling.len(), 1);
        runtime.begin_shutdown();
        assert!(abort_owned_workers(&runtime, &mut tasks, &mut settling).await);
    }

    #[tokio::test]
    async fn work_on_the_sellers_apps_ends_before_the_server_does() {
        let server = test_server().await;
        let runtime = server.runtime.clone();
        let (_, under_way) = runtime.settling_children().reserve();
        let mut sellers = tokio::spawn(seller_apps_loop(
            server.workers.seller_orders,
            runtime.clone(),
        ));
        runtime.begin_shutdown();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut sellers)
                .await
                .is_err(),
            "a request can be going out"
        );
        drop(under_way);
        tokio::time::timeout(Duration::from_secs(5), sellers)
            .await
            .expect("nothing is under way any more")
            .unwrap();
    }

    #[tokio::test]
    async fn the_server_never_stops_before_the_work_on_the_sellers_apps_has_ended() {
        enum End {
            Shutdown,
            Served,
            WorkerExits,
            SellerAppsPanic,
        }
        for end in [
            End::Shutdown,
            End::Served,
            End::WorkerExits,
            End::SellerAppsPanic,
        ] {
            let runtime = test_server().await.runtime;
            let (_, under_way) = runtime.settling_children().reserve();
            let (mut tasks, mut settling) = (JoinSet::new(), JoinSet::new());
            let (mut shutdown, mut served, mut clean) = (false, false, false);
            match end {
                End::Shutdown => (shutdown, clean) = (true, true),
                End::Served => (served, clean) = (true, true),
                End::WorkerExits => _ = tasks.spawn(async {}),
                End::SellerAppsPanic => _ = settling.spawn(async { panic!("sellers' apps") }),
            }
            let serving = async {
                if !served {
                    runtime.cancelled().await;
                }
                Ok(())
            };
            let shutdown = async {
                if !shutdown {
                    std::future::pending::<()>().await;
                }
            };
            tokio::pin!(serving);
            let stopping = run_serving_loop(
                serving,
                &mut tasks,
                &mut settling,
                &runtime,
                Duration::from_secs(5),
                Duration::from_secs(5),
                shutdown,
                std::future::pending::<ProcessLockLoss>(),
            );
            tokio::pin!(stopping);
            let early = tokio::time::timeout(Duration::from_millis(200), &mut stopping).await;
            assert!(early.is_err(), "the work can still write");
            drop(under_way);
            let outcome = tokio::time::timeout(Duration::from_secs(5), stopping).await;
            let outcome = outcome.expect("nothing is under way any more");
            assert_eq!(outcome.clean_drain, clean);
            assert_eq!(outcome.lock_loss, None);
        }
    }

    #[tokio::test]
    async fn no_work_on_the_sellers_apps_begins_once_their_loop_has_ended() {
        let server = test_server().await;
        let runtime = server.runtime.clone();
        let orders = server.workers.seller_orders;
        runtime.begin_shutdown();
        seller_apps_loop(orders.clone(), runtime).await;
        // For a request or a setup that the server still finishes.
        let creator = crate::domain::locks::parse_creator(CONFIG_KEY).unwrap();
        let read = orders.feeds().read(&creator).await;
        assert!(matches!(
            read,
            Err(crate::seller_feeds::SellerFeedError::Stopped)
        ));
    }

    #[tokio::test]
    async fn a_settling_root_that_returns_or_panics_is_noticed_while_serving() {
        let mut off = JoinSet::new();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), settling_exited(&mut off))
                .await
                .is_err(),
            "no settling worker never counts as exited"
        );
        let mut running = JoinSet::new();
        running.spawn(std::future::pending::<()>());
        assert!(
            tokio::time::timeout(Duration::from_millis(50), settling_exited(&mut running))
                .await
                .is_err()
        );
        running.abort_all();
        for panics in [false, true] {
            let mut settling = JoinSet::new();
            settling.spawn(async move {
                if panics {
                    panic!("settling root panicked");
                }
            });
            tokio::time::timeout(Duration::from_secs(5), settling_exited(&mut settling))
                .await
                .expect("the exit was noticed");
            // The spent task is never awaited again at shutdown.
            assert!(settling.is_empty());
        }
    }

    #[tokio::test]
    async fn a_drain_deadline_never_aborts_running_work_on_a_sellers_app() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let mut tasks = JoinSet::new();
        // An ordinary worker that would run forever: aborted at the deadline.
        tasks.spawn(std::future::pending::<()>());
        // Work on a seller's app that is still running when the drain deadline
        // passes; it must settle rather than be dropped.
        let settled = Arc::new(AtomicBool::new(false));
        let mut settling = JoinSet::new();
        settling.spawn({
            let settled = settled.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                settled.store(true, Ordering::SeqCst);
            }
        });
        let drained = tokio::time::timeout(Duration::from_millis(10), std::future::pending::<()>());
        assert!(drained.await.is_err(), "the drain deadline passed");

        let runtime = test_server().await.runtime;
        abort_owned_workers(&runtime, &mut tasks, &mut settling).await;

        assert!(
            settled.load(Ordering::SeqCst),
            "the work on the app was dropped"
        );
        assert!(tasks.is_empty());
    }

    #[tokio::test]
    async fn lock_loss_lets_settling_finish_within_limit_and_bounds_stuck_settling() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        // Case 1: Active settling finishes before lock-loss drain limit for a clean drain.
        let runtime = test_server().await.runtime;
        let settled = Arc::new(AtomicBool::new(false));
        let entered = Arc::new(tokio::sync::Notify::new());
        let mut tasks = JoinSet::new();
        let mut settling = JoinSet::new();
        settling.spawn({
            let runtime = runtime.clone();
            let settled = settled.clone();
            let entered = entered.clone();
            async move {
                settle(&runtime, {
                    let settled = settled.clone();
                    let entered = entered.clone();
                    async move {
                        entered.notify_one();
                        tokio::time::sleep(Duration::from_millis(80)).await;
                        settled.store(true, Ordering::SeqCst);
                    }
                });
                runtime.cancelled().await;
                super::settled(&runtime).await;
            }
        });
        entered.notified().await;
        let serving = async {
            runtime.cancelled().await;
            Ok(())
        };
        tokio::pin!(serving);
        let outcome = run_serving_loop(
            serving,
            &mut tasks,
            &mut settling,
            &runtime,
            Duration::from_secs(10),
            Duration::from_millis(500),
            std::future::pending::<()>(),
            async { ProcessLockLoss::HeldElsewhere },
        )
        .await;
        assert!(outcome.result.is_ok());
        assert!(outcome.clean_drain);
        assert_eq!(outcome.lock_loss, Some(ProcessLockLoss::HeldElsewhere));
        assert!(settled.load(Ordering::SeqCst));
        assert!(settling.is_empty());

        // Case 2: Active settling outlives lock-loss drain limit, requiring bounded termination
        // and child task fully unwound; clean_drain is false so takeover stays quarantined.
        let runtime = test_server().await.runtime;
        let dropped = Arc::new(AtomicBool::new(false));
        let entered = Arc::new(tokio::sync::Notify::new());
        let mut tasks = JoinSet::new();
        tasks.spawn(std::future::pending::<()>());
        let mut settling = JoinSet::new();
        settling.spawn({
            let runtime = runtime.clone();
            let dropped = dropped.clone();
            let entered = entered.clone();
            async move {
                settle(&runtime, {
                    let dropped = dropped.clone();
                    let entered = entered.clone();
                    async move {
                        let _guard = DropFlag(dropped);
                        entered.notify_one();
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                });
                runtime.cancelled().await;
                super::settled(&runtime).await;
            }
        });
        entered.notified().await;
        let serving = async {
            runtime.cancelled().await;
            Ok(())
        };
        tokio::pin!(serving);
        let started = Instant::now();
        let outcome = run_serving_loop(
            serving,
            &mut tasks,
            &mut settling,
            &runtime,
            Duration::from_secs(10),
            Duration::from_millis(150),
            std::future::pending::<()>(),
            async { ProcessLockLoss::HeldElsewhere },
        )
        .await;
        assert!(outcome.result.is_ok());
        assert!(!outcome.clean_drain);
        assert_eq!(outcome.lock_loss, Some(ProcessLockLoss::HeldElsewhere));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "lock-loss termination must be bounded even with stuck settling work: {:?}",
            started.elapsed()
        );
        assert!(
            dropped.load(Ordering::SeqCst),
            "stuck settling child task must have unwound before return"
        );
        assert!(tasks.is_empty());
        assert!(settling.is_empty());
        assert!(runtime.settling_children().is_empty());
    }

    #[tokio::test]
    async fn panicked_settling_root_with_active_child_marks_drain_unclean_and_unwinds_child() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let runtime = test_server().await.runtime;
        let child_entered = Arc::new(tokio::sync::Notify::new());
        let child_unwound = Arc::new(AtomicBool::new(false));
        let mut tasks = JoinSet::new();
        let mut settling = JoinSet::new();
        settling.spawn({
            let runtime = runtime.clone();
            let entered = child_entered.clone();
            let unwound = child_unwound.clone();
            async move {
                settle(&runtime, {
                    let entered = entered.clone();
                    let unwound = unwound.clone();
                    async move {
                        let _guard = DropFlag(unwound);
                        entered.notify_one();
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                });
                runtime.cancelled().await;
                panic!("settling root panicked while child was still active");
            }
        });
        child_entered.notified().await;
        let serving = async {
            runtime.cancelled().await;
            Ok(())
        };
        tokio::pin!(serving);
        let outcome = run_serving_loop(
            serving,
            &mut tasks,
            &mut settling,
            &runtime,
            Duration::from_secs(10),
            Duration::from_millis(200),
            std::future::pending::<()>(),
            async { ProcessLockLoss::HeldElsewhere },
        )
        .await;
        assert!(
            !outcome.clean_drain,
            "panicked settling root must never classify lock-loss drain as clean"
        );
        assert!(
            child_unwound.load(Ordering::SeqCst),
            "orphaned settling child must have unwound before return"
        );
        assert!(runtime.settling_children().is_empty());
    }

    #[tokio::test]
    async fn fallback_root_abort_unwinds_registered_settling_child_within_single_deadline() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let runtime = test_server().await.runtime;
        let child_entered = Arc::new(tokio::sync::Notify::new());
        let child_unwound = Arc::new(AtomicBool::new(false));
        let mut tasks = JoinSet::new();
        let mut settling = JoinSet::new();
        settling.spawn({
            let runtime = runtime.clone();
            let entered = child_entered.clone();
            let unwound = child_unwound.clone();
            async move {
                settle(&runtime, {
                    let entered = entered.clone();
                    let unwound = unwound.clone();
                    async move {
                        let _guard = DropFlag(unwound);
                        entered.notify_one();
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                });
                // Deliberately ignore force_abort_settling to exercise fallback root abort.
                std::future::pending::<()>().await;
            }
        });
        child_entered.notified().await;
        let serving = async {
            runtime.cancelled().await;
            Ok(())
        };
        tokio::pin!(serving);
        let started = Instant::now();
        let outcome = run_serving_loop(
            serving,
            &mut tasks,
            &mut settling,
            &runtime,
            Duration::from_secs(10),
            Duration::from_millis(200),
            std::future::pending::<()>(),
            async { ProcessLockLoss::HeldElsewhere },
        )
        .await;
        assert!(!outcome.clean_drain);
        assert!(
            started.elapsed() < Duration::from_millis(450),
            "fallback settling abort must stay within one shared deadline: {:?}",
            started.elapsed()
        );
        assert!(
            child_unwound.load(Ordering::SeqCst),
            "registered settling child must have unwound before return"
        );
        assert!(runtime.settling_children().is_empty());
    }

    #[tokio::test]
    async fn sigterm_while_suspended_escalates_to_bounded_lock_loss_and_retains_quarantine() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let runtime = test_server().await.runtime;
        let child_entered = Arc::new(tokio::sync::Notify::new());
        let child_unwound = Arc::new(AtomicBool::new(false));
        let mut tasks = JoinSet::new();
        let mut settling = JoinSet::new();
        settling.spawn({
            let runtime = runtime.clone();
            let entered = child_entered.clone();
            let unwound = child_unwound.clone();
            async move {
                settle(&runtime, {
                    let entered = entered.clone();
                    let unwound = unwound.clone();
                    async move {
                        let _guard = DropFlag(unwound);
                        entered.notify_one();
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                });
                runtime.cancelled().await;
                settled(&runtime).await;
            }
        });
        child_entered.notified().await;

        // Admission is suspended (lock session failed and hold_owned is reacquiring)
        // when SIGTERM arrives.
        runtime.suspend_admission();
        let serving = async {
            runtime.cancelled().await;
            Ok(())
        };
        tokio::pin!(serving);
        let started = Instant::now();
        let outcome = run_serving_loop(
            serving,
            &mut tasks,
            &mut settling,
            &runtime,
            Duration::from_secs(60),
            Duration::from_millis(200),
            async {},
            std::future::pending::<ProcessLockLoss>(),
        )
        .await;
        assert!(outcome.lock_loss.is_some());
        assert!(!outcome.clean_drain);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(child_unwound.load(Ordering::SeqCst));
        assert!(runtime.settling_children().is_empty());
    }

    #[tokio::test]
    async fn graceful_drain_escalates_to_bounded_lock_loss_when_ownership_drops_mid_drain() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let runtime = test_server().await.runtime;
        runtime.grant_ownership_until(tokio::time::Instant::now() + Duration::from_secs(30));
        let child_entered = Arc::new(tokio::sync::Notify::new());
        let child_unwound = Arc::new(AtomicBool::new(false));
        let mut tasks = JoinSet::new();
        let mut settling = JoinSet::new();
        settling.spawn({
            let runtime = runtime.clone();
            let entered = child_entered.clone();
            let unwound = child_unwound.clone();
            async move {
                settle(&runtime, {
                    let entered = entered.clone();
                    let unwound = unwound.clone();
                    async move {
                        let _guard = DropFlag(unwound);
                        entered.notify_one();
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                });
                runtime.cancelled().await;
                settled(&runtime).await;
            }
        });
        child_entered.notified().await;

        let serving = async {
            runtime.cancelled().await;
            Ok(())
        };
        tokio::pin!(serving);
        let started = Instant::now();
        let monitor_runtime = runtime.clone();
        let outcome = run_serving_loop(
            serving,
            &mut tasks,
            &mut settling,
            &runtime,
            Duration::from_secs(60),
            Duration::from_millis(200),
            async {},
            async move {
                // Healthy when SIGTERM begins, then lock session suspends 100 ms into drain.
                tokio::time::sleep(Duration::from_millis(100)).await;
                monitor_runtime.suspend_admission();
                std::future::pending::<ProcessLockLoss>().await
            },
        )
        .await;
        assert!(outcome.lock_loss.is_some());
        assert!(!outcome.clean_drain);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "mid-drain lock loss must escalate out of 60 s graceful drain: {:?}",
            started.elapsed()
        );
        assert!(child_unwound.load(Ordering::SeqCst));
        assert!(runtime.settling_children().is_empty());
    }

    async fn test_server() -> Server {
        let config = Config::from_toml_and_environment(
            &format!(
                r#"
[http]
listen_addr = "127.0.0.1:0"
[signed_services]
trusted_public_keys = ["{CONFIG_KEY}"]
[setup]
allowed_origins = ["https://app.example"]
[paykit]
client_id = "app.paykit.server"
app_id = "paykit-server"
network = "testnet"
[bitcoin]
network = "testnet"
[electrum]
endpoint = "tcp://127.0.0.1:1"
request_timeout = "1s"
connect_retries = 0
[outbox]
poll_interval = "1s"
"#
            ),
            ConfigEnvironment {
                database_url: Some("postgres://127.0.0.1:1/paykit".into()),
                master_key: Some(CONFIG_MASTER_KEY.into()),
            },
        )
        .unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://127.0.0.1:1/paykit")
            .unwrap();
        Server::build(config, pool).await.unwrap()
    }
}
