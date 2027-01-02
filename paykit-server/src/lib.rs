#![recursion_limit = "256"]

/// The account that a seller's Bitkit signs with its own key, for Paykit v0.2.
mod account_statement;
/// Application services and explicit side-effect ports.
pub mod application;
/// Bitcoin output observation values and injected transport boundary.
pub mod bitcoin;
/// The check of a payer's Bitcoin payment proof for Paykit v0.2.
pub mod bitcoin_proof;
/// Bitkit's server-owned companion claim receiver protocol.
pub mod bitkit_claim;
pub mod config;
/// Versioned authenticated encryption for persisted private state.
pub mod crypto;
mod diagnostics;
/// Side-effect-free protocol and business value objects.
pub mod domain;
pub mod http;
/// Identifier-free operational metrics.
pub mod metrics;
mod own_dispatch;
/// PostgreSQL persistence primitives and migrations.
pub mod persistence;
/// Server lifecycle, dependency checks, admission control, and shutdown.
pub mod runtime;
/// The address of a seller's next order after the database was put back to an earlier copy.
mod seller_addresses;
/// The sellers' Paykit v0.2 apps.
pub mod seller_app;
/// The setup addresses and the readiness check on the sellers' Paykit v0.2 apps.
pub mod seller_connections;
/// What the sellers' apps run on in a running server.
mod seller_environment;
/// The sellers' open apps, and reading their feeds.
pub mod seller_feeds;
/// Keeping the sellers' finished payments on their own Homeservers.
pub mod seller_history;
/// The folders on a seller's Homeserver that they let the server into.
mod seller_homeserver;
/// Finding out what became of a request whose sending had an unclear end.
mod seller_lookup;
/// Sending the sellers' orders to their buyers.
pub mod seller_orders;
/// What Paykit asks the server about payments.
pub mod seller_payments;
mod seller_sendings;
/// Connecting a seller for Paykit v0.2.
pub mod seller_setup;
pub mod server;
pub mod setup;
mod setup_diagnostics;
/// Relay receive/ack boundary and durable-before-ack setup orchestration.
pub mod setup_orchestration;
/// Fail-closed database and Creator-state initialization before HTTP bind.
pub mod startup;
/// Looking up the orders' Bitcoin payments.
pub mod workers;

pub use server::Server;

pub mod usdt;
/// The check of a payer's USDT payment proof for Paykit v0.2.
pub mod usdt_proof;
