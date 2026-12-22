//! The setup addresses and the readiness check on the sellers' Paykit v0.2 apps.

use std::{any::Any, sync::Arc, time::Duration};

use async_trait::async_trait;

use crate::{
    application::{
        create_invoice::{
            CreatorReceivingProvider, ReceivingDetails, SessionValidationError, SessionValidator,
        },
        setup_status::SetupStatusService,
    },
    domain::locks::CreatorPubky,
    persistence::{PersistenceError, SellerAppStage},
    seller_feeds::SellerFeeds,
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
        // Sellers on Paykit v0.2 share only a Bitcoin account.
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
pub fn seller_status(feeds: Arc<SellerFeeds>) -> SetupStatusService {
    let sellers = Arc::new(KnownSellers(feeds));
    SetupStatusService::new(Arc::clone(&sellers) as _).with_receiving(sellers, false)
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
            // An approved app joins without the seller, so they have nothing to do.
            Some((_, SellerAppStage::Approved)) => Err(SessionValidationError::Unavailable),
            Some((_, SellerAppStage::Ready)) if !self.0.is_unreadable(creator) => Ok(()),
            _ => Err(SessionValidationError::ReconnectRequired),
        }
    }
}

#[async_trait]
impl CreatorReceivingProvider for KnownSellers {
    async fn receiving(
        &self,
        creator: &CreatorPubky,
    ) -> Result<ReceivingDetails, PersistenceError> {
        let seller = self.0.host().apps().seller(creator).await?;
        let seller = seller.ok_or(PersistenceError::InvalidInput)?;
        Ok(ReceivingDetails {
            bitcoin: seller.bitcoin_account,
            usdt: seller.usdt_address,
            // The status only asks which details there are.
            bitcoin_account_generation: 0,
        })
    }
}
