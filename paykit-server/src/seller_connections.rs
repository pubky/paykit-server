//! The setup addresses, the readiness check, new Shop orders and new invoices on the sellers'
//! Paykit v0.2 apps.

use std::{any::Any, sync::Arc, time::Duration};

use async_trait::async_trait;

use crate::{
    application::{
        connection_status::ConnectionStatusService,
        create_invoice::{
            CreateInvoiceService, LockFetcher, PaykitIntentBuilder, SessionValidationError,
            SessionValidator,
        },
        marketplace_preparation::PrepareMarketplaceService,
        provider_v2::ProviderV2Service,
        setup_status::SetupStatusService,
    },
    config::{BitcoinNetwork, PaykitConfig},
    domain::locks::CreatorPubky,
    persistence::{InvoiceStore, MarketplacePreparationStore, PersistenceError, SellerAppStage},
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_orders::SellerOrders,
    seller_setup::{SellerSetup, SellerSetupError, SellerSetups},
    setup::{Completion, ReconnectScope, SetupAttempt, SetupCompleter, StartedSetup},
    setup_diagnostics::{SetupFailureClass, SetupOutcome, SetupStage, emit_setup_stage},
};

/// How long one wait for the seller's answers takes. The setup waits again until its link
/// expires.
const ANSWER_WAIT: Duration = Duration::from_secs(25);
/// The pause before the next try when the relay, the database or the seller's Dispatch failed.
const RETRY_PAUSE: Duration = Duration::from_secs(2);
/// A link for a known seller waits for that seller's Homeserver. Pages that embed the setup
/// give it 20 seconds to appear.
const START_TIMEOUT: Duration = Duration::from_secs(15);

/// Connects sellers through the setup page.
pub struct SellerConnections {
    setups: SellerSetups,
}

impl SellerConnections {
    pub fn new(setups: SellerSetups) -> Self {
        Self { setups }
    }

    async fn begin(&self, creator: Option<&CreatorPubky>) -> Result<StartedSetup, Completion> {
        let begun = tokio::time::timeout(START_TIMEOUT, Box::pin(self.setups.begin(creator)))
            .await
            .unwrap_or(Err(SellerSetupError::Unavailable));
        let setup = begun.map_err(|error| {
            emit_failure(SetupStage::LinkCreate, error);
            Completion::TransientUnavailable
        })?;
        let url = setup.url().to_owned();
        let for_anyone = creator.is_none();
        let attempt = SellerAttempt { setup, for_anyone };
        Ok(StartedSetup::new(url, Box::new(attempt)))
    }
}

struct SellerAttempt {
    setup: SellerSetup,
    /// Whether the link names no seller.
    for_anyone: bool,
}

impl SetupAttempt for SellerAttempt {
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
}

#[async_trait]
impl SetupCompleter for SellerConnections {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        self.begin(None).await
    }

    async fn start_for(&self, creator: &CreatorPubky) -> Result<StartedSetup, Completion> {
        self.begin(Some(creator)).await
    }

    async fn start_reconnect(
        &self,
        creator: &CreatorPubky,
        scope: ReconnectScope,
    ) -> Result<StartedSetup, Completion> {
        // On Paykit v0.2 Bitkit shares no USDT address without the account.
        if scope == ReconnectScope::UsdtOnly || !self.creator_held(creator).await? {
            return Err(Completion::DefinitiveFailure);
        }
        self.begin(Some(creator)).await
    }

    async fn creator_held(&self, creator: &CreatorPubky) -> Result<bool, Completion> {
        let seller = self.setups.feeds.host().apps().seller(creator).await;
        seller
            .map(|seller| seller.is_some())
            .map_err(|_| Completion::TransientUnavailable)
    }

    async fn complete(&self, attempt: Box<dyn SetupAttempt>) -> Completion {
        let Ok(attempt) = attempt.into_any().downcast::<SellerAttempt>() else {
            return Completion::DefinitiveFailure;
        };
        let SellerAttempt {
            mut setup,
            for_anyone,
        } = *attempt;
        loop {
            match Box::pin(self.setups.complete(&mut setup, ANSWER_WAIT)).await {
                Ok(Some(_)) => {
                    emit_setup_stage(
                        SetupStage::SellerConnect,
                        SetupOutcome::Succeeded,
                        SetupFailureClass::None,
                    );
                    return Completion::DurableSuccess;
                }
                Ok(None) => {}
                Err(SellerSetupError::Unavailable) => {
                    emit_failure(SetupStage::SellerConnect, SellerSetupError::Unavailable);
                    tokio::time::sleep(RETRY_PAUSE).await;
                }
                Err(error) => {
                    emit_failure(SetupStage::SellerConnect, error);
                    // A link for anyone brings a label of its own, so it can't connect a seller
                    // who has one. A link for that seller can.
                    return match setup.approved_by() {
                        Some(creator) if for_anyone && error == SellerSetupError::OtherBinding => {
                            Completion::ReconnectRequired(creator.clone())
                        }
                        _ => Completion::DefinitiveFailure,
                    };
                }
            }
        }
    }
}

fn emit_failure(stage: SetupStage, error: SellerSetupError) {
    let class = match error {
        SellerSetupError::InvalidApproval => SetupFailureClass::Authentication,
        SellerSetupError::OtherSeller => SetupFailureClass::InvalidIdentity,
        SellerSetupError::OtherRights => SetupFailureClass::Policy,
        SellerSetupError::InvalidAccount => SetupFailureClass::InvalidPayload,
        SellerSetupError::OtherBinding => SetupFailureClass::AccountMismatch,
        SellerSetupError::StillConnected => SetupFailureClass::StillConnected,
        SellerSetupError::AlreadyUsed => SetupFailureClass::Conflict,
        SellerSetupError::Expired => SetupFailureClass::Expired,
        SellerSetupError::Unavailable => SetupFailureClass::Transport,
    };
    emit_setup_stage(stage, SetupOutcome::Failed, class);
}

/// Whether sellers can take payments, from what the server knows about them. Nothing is read
/// over the network.
struct KnownSellers(Arc<SellerFeeds>);

/// `POST /setup/status` for sellers on Paykit v0.2.
pub fn seller_status(feeds: Arc<SellerFeeds>, usdt: bool) -> SetupStatusService {
    let sellers = Arc::new(feeds.host().apps().clone());
    SetupStatusService::new(Arc::new(KnownSellers(feeds))).with_receiving(sellers, usdt)
}

/// `POST /connections/status` for creators on Paykit v0.2.
pub fn seller_connection_status(
    feeds: Arc<SellerFeeds>,
    invoices: InvoiceStore,
) -> ConnectionStatusService {
    ConnectionStatusService::new(Arc::new(invoices), Arc::new(KnownSellers(feeds)))
}

/// `POST /marketplace/payment-requests/prepare` for sellers on Paykit v0.2.
pub fn seller_preparation(
    feeds: Arc<SellerFeeds>,
    orders: Arc<MarketplacePreparationStore>,
    paykit: &PaykitConfig,
    network: BitcoinNetwork,
) -> PrepareMarketplaceService {
    let buyers = Arc::new(feeds.host().clone());
    let sellers = Arc::new(feeds.host().apps().clone());
    PrepareMarketplaceService::new(
        Arc::new(SellingSellers(feeds)),
        buyers,
        sellers,
        orders,
        paykit.app_id.clone(),
        network,
        paykit.payment_window,
        paykit.marketplace_prepare_ttl,
    )
    .with_conversion_payment_window(paykit.conversion_payment_window)
}

/// `POST /invoices` for sellers on Paykit v0.2.
pub fn seller_invoices(
    orders: Arc<SellerOrders>,
    locks: Arc<dyn LockFetcher>,
    invoices: InvoiceStore,
    paykit: &PaykitConfig,
    network: BitcoinNetwork,
) -> CreateInvoiceService {
    let feeds = orders.feeds();
    CreateInvoiceService::with_invoice_windows(
        Arc::new(SellingSellers(Arc::clone(feeds))),
        locks,
        Arc::new(feeds.host().clone()),
        paykit.app_id.clone(),
        Arc::new(feeds.host().apps().clone()),
        network.clone(),
        Arc::new(invoices),
        Arc::new(PaykitIntentBuilder::new(network)),
        paykit.payment_window,
    )
    .with_conversion_payment_window(paykit.conversion_payment_window)
    .with_orders(orders)
}

/// `POST /v2/invoices` for sellers on Paykit v0.2.
pub fn seller_invoices_v2(
    orders: Arc<SellerOrders>,
    invoices: InvoiceStore,
    paykit: &PaykitConfig,
    network: BitcoinNetwork,
) -> ProviderV2Service {
    let feeds = orders.feeds();
    ProviderV2Service::new(
        Arc::new(SellingSellers(Arc::clone(feeds))),
        Arc::new(feeds.host().clone()),
        Arc::new(feeds.host().apps().clone()),
        invoices,
        paykit.app_id.clone(),
        network,
    )
    .with_conversion_payment_window(paykit.conversion_payment_window)
    .with_orders(orders)
}

/// Whether a new order can go to a seller. Their feed is read first, because it shows whether
/// they have removed the app, or whether it can't send anything for now. It also shows whether the
/// seller has given an app its rights back that couldn't sell the last time.
struct SellingSellers(Arc<SellerFeeds>);

#[async_trait]
impl SessionValidator for SellingSellers {
    async fn validate(&self, creator: &CreatorPubky) -> Result<(), SessionValidationError> {
        // First, because another app can take the place of a refused one right after the check.
        let app = self.0.host().apps().app_of(creator).await;
        let app = app.map_err(|_| SessionValidationError::Unavailable)?;
        let app = app.map(|(id, _)| id);
        match KnownSellers(Arc::clone(&self.0)).validate(creator).await {
            Err(SessionValidationError::ReconnectRequired)
                if app.is_some_and(|app| self.0.is_refused(app)) => {}
            known => known?,
        }
        match self.0.read(creator).await {
            _ if app.is_some_and(|app| self.0.is_unusable(app)) => {
                Err(SessionValidationError::ReconnectRequired)
            }
            Ok((true, _)) if !self.0.is_full(creator) => Ok(()),
            Err(SellerFeedError::ReconnectRequired) => {
                Err(SessionValidationError::ReconnectRequired)
            }
            Ok(_) | Err(_) => Err(SessionValidationError::Unavailable),
        }
    }
}

#[async_trait]
impl SessionValidator for KnownSellers {
    async fn validate(&self, creator: &CreatorPubky) -> Result<(), SessionValidationError> {
        let unavailable = |_: PersistenceError| SessionValidationError::Unavailable;
        let apps = self.0.host().apps();
        if apps.seller(creator).await.map_err(unavailable)?.is_none() {
            return Err(SessionValidationError::Invalid);
        }
        match apps.app_of(creator).await.map_err(unavailable)? {
            Some((app, _)) if self.0.is_unusable(app) => {
                Err(SessionValidationError::ReconnectRequired)
            }
            // An approved app joins without the seller, so they have nothing to do.
            Some((_, SellerAppStage::Approved)) => Err(SessionValidationError::Unavailable),
            Some((_, SellerAppStage::Ready)) if self.0.is_full(creator) => {
                Err(SessionValidationError::Unavailable)
            }
            Some((_, SellerAppStage::Ready)) => Ok(()),
            _ => Err(SessionValidationError::ReconnectRequired),
        }
    }
}
