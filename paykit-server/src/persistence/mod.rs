//! PostgreSQL persistence primitives.

mod bitcoin_orders;
mod deployment;
mod invoices;
mod marketplace_preparations;
mod migrations;
mod paykit_v01;
mod payment_drains;
mod process_lock;
mod seller_app_state;
mod seller_apps;
mod seller_requests;
mod usdt_attempts;
mod usdt_orders;

pub use bitcoin_orders::{BitcoinOrder, BitcoinOrders};
pub use deployment::{DeploymentStore, PersistenceError};
pub use invoices::{
    AtomicInvoiceInput, AtomicInvoiceResult, DeadlineLook, InvoicePayloadFactory, InvoicePayloads,
    InvoicePreflight, InvoiceStore, ProviderV2AtomicInvoiceInput, ProviderV2CreateResult,
    ProviderV2Status,
};
pub(crate) use invoices::{BitcoinObservationInput, InvoicePaymentRecordV1};
pub use marketplace_preparations::{
    MarketplaceActivationInput, MarketplaceActivationResult, MarketplaceCancelResult,
    MarketplaceLifecyclePersistenceError, MarketplacePreparationInput,
    MarketplacePreparationPayloadFactory, MarketplacePreparationPayloads,
    MarketplacePreparationPreflight, MarketplacePreparationResult, MarketplacePreparationStore,
    MarketplaceResolutionOutcome, MarketplaceResolutionResult, MarketplaceVoidResult,
};
#[cfg(feature = "test-utils")]
pub use migrations::run_migrations;
pub use migrations::{MIGRATION_ADVISORY_LOCK_KEY, MigrationError, migrate};
pub use payment_drains::{PaymentDrainSnapshot, PaymentDrainStore};
pub use process_lock::{
    PROCESS_ADVISORY_LOCK_KEY, PROCESS_LOCK_APPLICATION_NAME, ProcessLock, ProcessLockLoss,
    ProcessLockState, ProcessLockTiming, ProcessOwnership, clear_process_owner_if_claimed,
    release_process_ownership,
};
pub use seller_app_state::SellerAppStore;
use seller_apps::identity_lookup_hash;
pub use seller_apps::{
    ApprovedApp, HomeserverGrant, Seller, SellerApp, SellerAppStage, SellerApps, identity_key,
};
pub use seller_requests::{
    Attempt, Owed, OwedRequest, RequestDelivery, SellerRequests, SentRequest, UnclearRequest,
    UndeliveredRequest,
};
pub use usdt_orders::UsdtOrders;
