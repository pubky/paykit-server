use std::{fmt, net::SocketAddr, str::FromStr, time::Duration};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ed25519_dalek::VerifyingKey;
use paykit_lib::PaykitAppId;
use pubky::{ClientId, PublicKey};
use rustls_pki_types::ServerName;
use serde::{Deserialize, de::IgnoredAny};
use sqlx::postgres::PgConnectOptions;
use thiserror::Error;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use url::Url;

/// Stable Pubky grant client ID owned by this Paykit Server application.
pub const PAYKIT_CLIENT_ID: &str = "app.paykit.server";

/// Paykit App owning server endpoints and Payment Requests.
pub const PAYKIT_APP_ID: &str = "paykit-server";

/// Largest accepted `http.trusted_proxy_hops`. Real proxy chains are a few hops long; a larger
/// value is a misconfiguration that would key per-IP policy by client-supplied entries.
pub const MAX_TRUSTED_PROXY_HOPS: u8 = 8;

/// The environment variable with which the operator says that the database was put back to an
/// earlier copy: a time between that and the first start with it. Each seller is restored once for
/// it, however often the server starts.
pub const DATABASE_RESTORED_AT: &str = "PAYKIT_DATABASE_RESTORED_AT";

#[derive(Debug)]
pub struct Config {
    pub http: HttpConfig,
    pub signed_services: SignedServicesConfig,
    pub setup: SetupConfig,
    pub paykit: PaykitConfig,
    pub electrum: ElectrumConfig,
    pub usdt: Option<UsdtConfig>,
    pub exchange_rate: ExchangeRateConfig,
    pub outbox: OutboxConfig,
    pub limits: LimitsConfig,
    pub rate_limits: RateLimitsConfig,
    pub shutdown: ShutdownConfig,
    /// The time in [`DATABASE_RESTORED_AT`], if the operator has set it.
    pub database_restored_at: Option<OffsetDateTime>,
    database_url: DatabaseUrl,
    master_key: MasterKey,
    deployment_invariants: DeploymentInvariants,
}

impl Config {
    pub fn from_toml_and_environment(
        toml_source: &str,
        environment: ConfigEnvironment,
    ) -> Result<Self, ConfigError> {
        let value: toml::Value = toml::from_str(toml_source).map_err(|_| ConfigError::Toml)?;
        if value
            .get("locks")
            .and_then(toml::Value::as_table)
            .is_some_and(|locks| locks.contains_key("trusted_public_key"))
        {
            return Err(ConfigError::LegacyLocksTrustedPublicKey);
        }
        let raw: RawConfig = value.try_into().map_err(|_| ConfigError::Toml)?;
        let database_url = DatabaseUrl::parse(environment.database_url)?;
        let master_key = MasterKey::parse(environment.master_key)?;
        let signed_services = SignedServicesConfig::parse(raw.signed_services)?;
        let app_id = PaykitAppId::new(raw.paykit.app_id).map_err(|_| ConfigError::InvalidAppId)?;
        if app_id.as_str() != PAYKIT_APP_ID {
            return Err(ConfigError::InvalidAppId);
        }
        let raw_client_id = raw
            .paykit
            .client_id
            .ok_or(ConfigError::MissingPaykitClientId)?;
        let client_id =
            ClientId::new(&raw_client_id).map_err(|_| ConfigError::InvalidPaykitClientId)?;
        if client_id.as_str() != PAYKIT_CLIENT_ID {
            return Err(ConfigError::UnsupportedPaykitClientId);
        }
        let bitcoin_network = BitcoinNetwork::parse(&raw.bitcoin.network)?;

        let listen_addr = raw
            .http
            .listen_addr
            .parse::<SocketAddr>()
            .map_err(|_| ConfigError::InvalidListenAddress)?;
        let electrum_endpoint = ElectrumEndpoint::parse(raw.electrum.endpoint)?;
        let allowed_origins = validate_allowed_origins(raw.setup.allowed_origins)?;

        let config = Self {
            http: HttpConfig {
                listen_addr,
                trusted_proxy_hops: raw.http.trusted_proxy_hops,
            },
            signed_services,
            setup: SetupConfig {
                allowed_origins,
                log_authorization_url: raw.setup.log_authorization_url,
                auth_relay: raw
                    .setup
                    .auth_relay
                    .as_deref()
                    .map(validate_auth_relay)
                    .transpose()?,
            },
            paykit: PaykitConfig {
                client_id: client_id.clone(),
                app_id: app_id.clone(),
                network: PaykitNetwork::parse(&raw.paykit.network)?,
                payment_window: raw.paykit.payment_window,
                conversion_payment_window: raw.paykit.conversion_payment_window,
                marketplace_prepare_ttl: raw.paykit.marketplace_prepare_ttl,
                allowance_intake: raw.paykit.allowance_intake,
                marketplace_seller_receipts: raw.paykit.marketplace_seller_receipts,
            },
            electrum: ElectrumConfig {
                endpoint: electrum_endpoint,
                poll_interval: raw.electrum.poll_interval,
                request_timeout: raw.electrum.request_timeout,
                connect_retries: raw.electrum.connect_retries,
            },
            usdt: raw.usdt.map(UsdtConfig::try_from).transpose()?,
            exchange_rate: raw
                .exchange_rate
                .map(ExchangeRateConfig::try_from)
                .transpose()?
                .unwrap_or_default(),
            outbox: OutboxConfig::from(raw.outbox),
            limits: LimitsConfig::from(raw.limits),
            rate_limits: RateLimitsConfig::from(raw.rate_limits),
            shutdown: ShutdownConfig::from(raw.shutdown),
            database_restored_at: None,
            database_url,
            master_key,
            deployment_invariants: DeploymentInvariants {
                bitcoin_network,
                paykit_client_id: client_id,
                app_id,
            },
        };
        config.validate_operational_values()?;
        Ok(config)
    }

    pub fn master_key(&self) -> &MasterKey {
        &self.master_key
    }

    /// Takes the value of [`DATABASE_RESTORED_AT`].
    pub fn set_database_restored_at(&mut self, value: &str) -> Result<(), ConfigError> {
        let at = OffsetDateTime::parse(value, &Rfc3339);
        let at = at.ok().filter(|at| *at <= OffsetDateTime::now_utc());
        self.database_restored_at = Some(at.ok_or(ConfigError::InvalidDatabaseRestoredAt)?);
        Ok(())
    }

    pub(crate) fn database_options(&self) -> &PgConnectOptions {
        self.database_url.options()
    }

    pub fn deployment_invariants(&self) -> &DeploymentInvariants {
        &self.deployment_invariants
    }

    pub fn redacted_effective_config(&self) -> String {
        format!("{self:#?}")
    }

    fn validate_operational_values(&self) -> Result<(), ConfigError> {
        for (name, value) in [
            ("electrum.poll_interval", self.electrum.poll_interval),
            ("electrum.request_timeout", self.electrum.request_timeout),
            ("outbox.poll_interval", self.outbox.poll_interval),
            ("outbox.lease_duration", self.outbox.lease_duration),
            ("outbox.retry_initial", self.outbox.retry_initial),
            ("outbox.retry_max", self.outbox.retry_max),
            (
                "outbox.rapid_link_retry_interval_ms",
                self.outbox.rapid_link_retry_interval,
            ),
            ("limits.lock_fetch_timeout", self.limits.lock_fetch_timeout),
            (
                "limits.request_body_read_timeout",
                self.limits.request_body_read_timeout,
            ),
            ("shutdown.drain_timeout", self.shutdown.drain_timeout),
        ] {
            if value.is_zero() {
                return Err(ConfigError::ZeroDuration(name));
            }
        }
        for (name, value) in [
            ("outbox.batch_size", u64::from(self.outbox.batch_size)),
            (
                "outbox.rapid_link_retry_attempts",
                u64::from(self.outbox.rapid_link_retry_attempts),
            ),
            ("limits.request_body_bytes", self.limits.request_body_bytes),
            (
                "limits.lock_resource_bytes",
                self.limits.lock_resource_bytes,
            ),
            (
                "rate_limits.signed_requests_per_second",
                self.rate_limits.signed_requests_per_second,
            ),
            ("rate_limits.signed_burst", self.rate_limits.signed_burst),
            (
                "rate_limits.setup_per_ip_per_minute",
                self.rate_limits.setup_per_ip_per_minute,
            ),
            (
                "rate_limits.creator_held_per_ip_per_minute",
                self.rate_limits.creator_held_per_ip_per_minute,
            ),
            (
                "rate_limits.max_pending_setup_flows",
                self.rate_limits.max_pending_setup_flows,
            ),
            (
                "rate_limits.max_completion_polls_per_flow",
                self.rate_limits.max_completion_polls_per_flow,
            ),
            (
                "rate_limits.max_completion_polls",
                self.rate_limits.max_completion_polls,
            ),
        ] {
            if value == 0 {
                return Err(ConfigError::ZeroValue(name));
            }
        }
        for (name, value) in [
            ("outbox.lease_duration", self.outbox.lease_duration),
            ("outbox.retry_initial", self.outbox.retry_initial),
            ("outbox.retry_max", self.outbox.retry_max),
        ] {
            if value < Duration::from_secs(1) {
                return Err(ConfigError::SubsecondPersistenceDuration(name));
            }
        }
        if self.outbox.retry_initial > self.outbox.retry_max {
            return Err(ConfigError::InconsistentRetries("outbox"));
        }
        if self.outbox.rapid_link_retry_attempts > i32::MAX as u32 {
            return Err(ConfigError::ValueTooLarge(
                "outbox.rapid_link_retry_attempts",
            ));
        }
        if self.paykit.conversion_payment_window.as_secs() < 2
            || self.paykit.conversion_payment_window.subsec_nanos() != 0
            || self.paykit.payment_window.as_secs() < 2
            || self.paykit.payment_window.subsec_nanos() != 0
            || self.paykit.marketplace_prepare_ttl.is_zero()
            || self.paykit.marketplace_prepare_ttl.subsec_nanos() != 0
        {
            return Err(ConfigError::InvalidInvoiceWindows);
        }
        if self.rate_limits.max_pending_setup_flows > tokio::sync::Semaphore::MAX_PERMITS as u64 {
            return Err(ConfigError::ValueTooLarge(
                "rate_limits.max_pending_setup_flows",
            ));
        }
        if self.http.trusted_proxy_hops > MAX_TRUSTED_PROXY_HOPS {
            return Err(ConfigError::ValueTooLarge("http.trusted_proxy_hops"));
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct ConfigEnvironment {
    pub database_url: Option<String>,
    pub master_key: Option<String>,
}

impl fmt::Debug for ConfigEnvironment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConfigEnvironment")
            .field("database_url", &"<redacted>")
            .field("master_key", &"<redacted>")
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeploymentInvariants {
    pub bitcoin_network: BitcoinNetwork,
    pub paykit_client_id: ClientId,
    pub app_id: PaykitAppId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BitcoinNetwork {
    Mainnet,
    Testnet,
    Signet,
    Regtest,
}

impl BitcoinNetwork {
    fn parse(value: &str) -> Result<Self, ConfigError> {
        match value {
            "mainnet" => Ok(Self::Mainnet),
            "testnet" => Ok(Self::Testnet),
            "signet" => Ok(Self::Signet),
            "regtest" => Ok(Self::Regtest),
            _ => Err(ConfigError::InvalidNetwork),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Mainnet => "mainnet",
            Self::Testnet => "testnet",
            Self::Signet => "signet",
            Self::Regtest => "regtest",
        }
    }

    pub(crate) const fn as_bitcoin_network(&self) -> bitcoin::Network {
        match self {
            Self::Mainnet => bitcoin::Network::Bitcoin,
            Self::Testnet => bitcoin::Network::Testnet,
            Self::Signet => bitcoin::Network::Signet,
            Self::Regtest => bitcoin::Network::Regtest,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct TrustedServicePublicKey([u8; 32]);

impl TrustedServicePublicKey {
    fn parse(value: String) -> Result<Self, ConfigError> {
        let public_key = PublicKey::try_from(value.as_str())
            .map_err(|_| ConfigError::InvalidTrustedServicePublicKey)?;
        if public_key.to_string() != value {
            return Err(ConfigError::InvalidTrustedServicePublicKey);
        }
        let bytes = public_key.to_bytes();
        let verifying_key = VerifyingKey::from_bytes(&bytes)
            .map_err(|_| ConfigError::InvalidTrustedServicePublicKey)?;
        if verifying_key.is_weak() {
            return Err(ConfigError::InvalidTrustedServicePublicKey);
        }
        Ok(Self(bytes))
    }

    pub(crate) fn verifying_key(&self) -> VerifyingKey {
        VerifyingKey::from_bytes(&self.0).expect("validated trusted service public key")
    }
}

impl fmt::Debug for TrustedServicePublicKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct MasterKey([u8; 32]);

impl MasterKey {
    fn parse(value: Option<String>) -> Result<Self, ConfigError> {
        let value = value.ok_or(ConfigError::MissingMasterKey)?;
        let bytes = decode_base64url_no_pad(&value, ConfigError::InvalidMasterKey)?;
        let bytes: [u8; 32] = bytes
            .try_into()
            .map_err(|_| ConfigError::InvalidMasterKey)?;
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for MasterKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}

#[derive(Debug)]
pub struct HttpConfig {
    listen_addr: SocketAddr,
    trusted_proxy_hops: u8,
}

impl HttpConfig {
    pub fn listen_addr(&self) -> SocketAddr {
        self.listen_addr
    }

    /// Reverse proxies in front of the listener that each append one `X-Forwarded-For` entry.
    pub fn trusted_proxy_hops(&self) -> u8 {
        self.trusted_proxy_hops
    }
}

#[derive(Debug)]
pub struct SignedServicesConfig {
    pub trusted_public_keys: Vec<TrustedServicePublicKey>,
}

impl SignedServicesConfig {
    fn parse(raw: RawSignedServicesConfig) -> Result<Self, ConfigError> {
        if raw.trusted_public_keys.is_empty() {
            return Err(ConfigError::EmptyTrustedServicePublicKeys);
        }
        let trusted_public_keys = raw
            .trusted_public_keys
            .into_iter()
            .map(TrustedServicePublicKey::parse)
            .collect::<Result<Vec<_>, _>>()?;
        let mut unique = std::collections::HashSet::with_capacity(trusted_public_keys.len());
        if trusted_public_keys.iter().any(|key| !unique.insert(key.0)) {
            return Err(ConfigError::DuplicateTrustedServicePublicKey);
        }
        Ok(Self {
            trusted_public_keys,
        })
    }
}

#[derive(Debug)]
pub struct SetupConfig {
    pub allowed_origins: Vec<String>,
    pub log_authorization_url: bool,
    /// Pubky AUTH relay inbox for setup approvals; `None` keeps the network default.
    pub auth_relay: Option<Url>,
}

/// Optional direct Arbitrum USDT observation and receiving permissions.
#[derive(Clone)]
pub struct UsdtConfig {
    pub rpc_url: Url,
}

impl fmt::Debug for UsdtConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UsdtConfig")
            .field("rpc_url", &"<redacted>")
            .finish()
    }
}

/// BTC/USD rate source for invoices that convert between BTC and a USD asset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExchangeRateConfig {
    pub url: Url,
    pub format: ExchangeRateFormat,
}

impl Default for ExchangeRateConfig {
    fn default() -> Self {
        Self {
            url: Url::parse(BLOCKTANK_RATES_URL).expect("Blocktank rates URL is valid"),
            format: ExchangeRateFormat::Blocktank,
        }
    }
}

/// Response format served by the configured rate source.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum ExchangeRateFormat {
    /// `{"tickers":[{"base","quote","lastPrice","lastUpdatedAt"}]}`, as Blocktank serves.
    #[default]
    Blocktank,
    /// The BTC-USD product ticker, with `price` and an RFC 3339 `time`, as Coinbase Exchange
    /// serves at [`COINBASE_EXCHANGE_BTC_USD_TICKER_PATH`]. The body doesn't name its product,
    /// so the URL path must.
    CoinbaseExchange,
}

/// The only URL path accepted with [`ExchangeRateFormat::CoinbaseExchange`].
pub const COINBASE_EXCHANGE_BTC_USD_TICKER_PATH: &str = "/products/BTC-USD/ticker";

/// Rate source used when `[exchange_rate]` is omitted: the feed Bitkit uses.
pub const BLOCKTANK_RATES_URL: &str = "https://api1.blocktank.to/api/fx/rates/btc";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawExchangeRateConfig {
    url: String,
    #[serde(default)]
    format: ExchangeRateFormat,
}

impl TryFrom<RawExchangeRateConfig> for ExchangeRateConfig {
    type Error = ConfigError;
    fn try_from(value: RawExchangeRateConfig) -> Result<Self, Self::Error> {
        let url = Url::parse(&value.url).map_err(|_| ConfigError::InvalidExchangeRateUrl)?;
        if url.scheme() != "https"
            || url.cannot_be_a_base()
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(ConfigError::InvalidExchangeRateUrl);
        }
        if value.format == ExchangeRateFormat::CoinbaseExchange
            && url.path() != COINBASE_EXCHANGE_BTC_USD_TICKER_PATH
        {
            return Err(ConfigError::InvalidCoinbaseExchangeRatePath);
        }
        Ok(Self {
            url,
            format: value.format,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawUsdtConfig {
    rpc_url: String,
}

impl TryFrom<RawUsdtConfig> for UsdtConfig {
    type Error = ConfigError;
    fn try_from(value: RawUsdtConfig) -> Result<Self, Self::Error> {
        let rpc_url = Url::parse(&value.rpc_url).map_err(|_| ConfigError::InvalidUsdtRpc)?;
        let local = matches!(
            rpc_url.host_str(),
            Some("localhost" | "127.0.0.1" | "[::1]")
        );
        if (rpc_url.scheme() != "https" && !(local && rpc_url.scheme() == "http"))
            || rpc_url.host_str().is_none()
            || rpc_url.fragment().is_some()
            || !rpc_url.username().is_empty()
            || rpc_url.password().is_some()
        {
            return Err(ConfigError::InvalidUsdtRpc);
        }
        Ok(Self { rpc_url })
    }
}

#[derive(Clone, Debug)]
pub struct PaykitConfig {
    pub client_id: ClientId,
    pub app_id: PaykitAppId,
    pub network: PaykitNetwork,
    pub payment_window: Duration,
    pub conversion_payment_window: Duration,
    pub marketplace_prepare_ttl: Duration,
    /// Whether the server accepts the Allowance proposals its invoiced readers
    /// send. Off by default. Each read is one SDK call whose work is bounded
    /// by a per-link record cap.
    pub allowance_intake: bool,
    /// Has no effect any more. A config file that still sets it starts the server, which logs that.
    pub marketplace_seller_receipts: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaykitNetwork {
    Mainnet,
    Testnet,
}

impl PaykitNetwork {
    fn parse(value: &str) -> Result<Self, ConfigError> {
        match value {
            "mainnet" => Ok(Self::Mainnet),
            "testnet" => Ok(Self::Testnet),
            _ => Err(ConfigError::InvalidPaykitNetwork),
        }
    }
}

#[derive(Debug)]
pub struct ElectrumConfig {
    endpoint: ElectrumEndpoint,
    pub poll_interval: Duration,
    pub request_timeout: Duration,
    pub connect_retries: u8,
}

impl ElectrumConfig {
    pub fn endpoint(&self) -> &str {
        self.endpoint.as_str()
    }
}

#[derive(Debug)]
pub struct OutboxConfig {
    pub poll_interval: Duration,
    pub batch_size: u32,
    pub lease_duration: Duration,
    pub retry_initial: Duration,
    pub retry_max: Duration,
    pub rapid_link_retry_attempts: u32,
    pub rapid_link_retry_interval: Duration,
}

#[derive(Debug)]
pub struct LimitsConfig {
    pub request_body_bytes: u64,
    pub lock_resource_bytes: u64,
    pub lock_fetch_timeout: Duration,
    /// Total time allowed to receive a signed request body before its
    /// signature is verified. Bounds how long an unauthenticated client can
    /// hold a capacity slot. The 5s default is generous: signed bodies are at
    /// most `request_body_bytes` and normally arrive in milliseconds.
    pub request_body_read_timeout: Duration,
}

#[derive(Debug)]
pub struct RateLimitsConfig {
    pub signed_requests_per_second: u64,
    pub signed_burst: u64,
    pub setup_per_ip_per_minute: u64,
    pub creator_held_per_ip_per_minute: u64,
    max_pending_setup_flows: u64,
    pub max_completion_polls_per_flow: u64,
    pub max_completion_polls: u64,
}

impl RateLimitsConfig {
    pub fn max_pending_setup_flows(&self) -> usize {
        usize::try_from(self.max_pending_setup_flows)
            .expect("validated pending setup limit fits usize")
    }
}

#[derive(Debug)]
pub struct ShutdownConfig {
    pub drain_timeout: Duration,
}

struct DatabaseUrl(PgConnectOptions);

impl DatabaseUrl {
    fn parse(value: Option<String>) -> Result<Self, ConfigError> {
        let value = value.ok_or(ConfigError::MissingDatabaseUrl)?;
        let parsed = validate_url("PAYKIT_DATABASE_URL", &value)?;
        if !matches!(parsed.scheme(), "postgres" | "postgresql") {
            return Err(ConfigError::InvalidDatabaseUrlScheme);
        }
        if parsed
            .query_pairs()
            .any(|(key, _)| !supported_postgres_query_key(&key))
        {
            return Err(ConfigError::InvalidDatabaseUrl);
        }
        let options =
            PgConnectOptions::from_str(&value).map_err(|_| ConfigError::InvalidDatabaseUrl)?;
        Ok(Self(options))
    }

    fn options(&self) -> &PgConnectOptions {
        &self.0
    }
}

fn supported_postgres_query_key(key: &str) -> bool {
    matches!(
        key,
        "sslmode"
            | "ssl-mode"
            | "sslrootcert"
            | "ssl-root-cert"
            | "ssl-ca"
            | "sslcert"
            | "ssl-cert"
            | "sslkey"
            | "ssl-key"
            | "statement-cache-capacity"
            | "host"
            | "hostaddr"
            | "port"
            | "dbname"
            | "user"
            | "password"
            | "application_name"
            | "options"
    ) || key
        .strip_prefix("options[")
        .and_then(|key| key.strip_suffix(']'))
        .is_some_and(|key| !key.is_empty())
}

impl fmt::Debug for DatabaseUrl {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}

struct ElectrumEndpoint(String);

impl ElectrumEndpoint {
    fn parse(value: String) -> Result<Self, ConfigError> {
        validate_electrum_endpoint(&value)?;
        Ok(Self(value))
    }

    fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ElectrumEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("invalid Arbitrum RPC configuration")]
    InvalidUsdtRpc,
    #[error("exchange_rate.url must be an https URL without credentials, query, or fragment")]
    InvalidExchangeRateUrl,
    #[error(
        "exchange_rate.url path must be /products/BTC-USD/ticker when format is coinbase-exchange"
    )]
    InvalidCoinbaseExchangeRatePath,
    #[error("configuration TOML is invalid")]
    Toml,
    #[error("[locks] trusted_public_key was replaced by [signed_services] trusted_public_keys")]
    LegacyLocksTrustedPublicKey,
    #[error(
        "{DATABASE_RESTORED_AT} must be a time in the past, such as 2027-01-31T18:00:00Z. Nothing \
         was changed"
    )]
    InvalidDatabaseRestoredAt,
    #[error("PAYKIT_DATABASE_URL is required")]
    MissingDatabaseUrl,
    #[error("PAYKIT_MASTER_KEY is required")]
    MissingMasterKey,
    #[error("PAYKIT_DATABASE_URL must use postgres:// or postgresql://")]
    InvalidDatabaseUrlScheme,
    #[error("PAYKIT_DATABASE_URL is invalid")]
    InvalidDatabaseUrl,
    #[error("PAYKIT_MASTER_KEY must be unpadded base64url encoding of exactly 32 bytes")]
    InvalidMasterKey,
    #[error(
        "signed_services.trusted_public_keys entries must be valid canonical pubky-prefixed public keys"
    )]
    InvalidTrustedServicePublicKey,
    #[error("signed_services.trusted_public_keys must contain at least one key")]
    EmptyTrustedServicePublicKeys,
    #[error("signed_services.trusted_public_keys must not contain duplicates")]
    DuplicateTrustedServicePublicKey,
    #[error("bitcoin.network must be mainnet, testnet, signet, or regtest")]
    InvalidNetwork,
    #[error("{0} must be a valid absolute URL")]
    InvalidUrl(&'static str),
    #[error("http.listen_addr must be a valid socket address")]
    InvalidListenAddress,
    #[error(
        "electrum.endpoint must be an exact tcp://host:nonzero-port or ssl://DNS-or-IPv4:nonzero-port URL"
    )]
    InvalidElectrumEndpoint,
    #[error(
        "setup.allowed_origins must contain exact HTTP(S) origins or the sole wildcard value *"
    )]
    InvalidOrigin,
    #[error(
        "setup.auth_relay must be an https URL, or http on localhost, without credentials, query, or fragment"
    )]
    InvalidAuthRelay,
    #[error("paykit.app_id must be paykit-server")]
    InvalidAppId,
    #[error("paykit.client_id must be a valid non-empty Pubky client ID")]
    InvalidPaykitClientId,
    #[error("paykit.client_id is required")]
    MissingPaykitClientId,
    #[error("paykit.client_id must be app.paykit.server")]
    UnsupportedPaykitClientId,
    #[error("paykit.network must be mainnet or testnet")]
    InvalidPaykitNetwork,
    #[error("paykit.receiver_path_priority entries must be canonical Paykit receiver app segments")]
    InvalidReceiverPathPriority,
    #[error("paykit.receiver_path_priority must not be empty")]
    EmptyReceiverPathPriority,
    #[error("paykit.receiver_path_priority must not contain duplicates")]
    DuplicateReceiverPathPriority,
    #[error(
        "paykit windows must use whole seconds; Marketplace prepare TTL must be positive, and payment and conversion must be at least two seconds"
    )]
    InvalidInvoiceWindows,
    #[error("{0} must be greater than zero")]
    ZeroDuration(&'static str),
    #[error("{0} must be greater than zero")]
    ZeroValue(&'static str),
    #[error("{0} exceeds the supported maximum")]
    ValueTooLarge(&'static str),
    #[error("{0} must be at least one second")]
    SubsecondPersistenceDuration(&'static str),
    #[error("{0}.retry_initial must not exceed {0}.retry_max")]
    InconsistentRetries(&'static str),
}

fn decode_base64url_no_pad(value: &str, error: ConfigError) -> Result<Vec<u8>, ConfigError> {
    if value.contains('=') {
        return Err(error);
    }
    URL_SAFE_NO_PAD.decode(value).map_err(|_| error)
}

fn validate_url(field: &'static str, value: &str) -> Result<Url, ConfigError> {
    let parsed = Url::parse(value).map_err(|_| ConfigError::InvalidUrl(field))?;
    if parsed.cannot_be_a_base() || parsed.host_str().is_none() {
        return Err(ConfigError::InvalidUrl(field));
    }
    Ok(parsed)
}

fn validate_auth_relay(value: &str) -> Result<Url, ConfigError> {
    let relay = Url::parse(value).map_err(|_| ConfigError::InvalidAuthRelay)?;
    let local = matches!(relay.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if (relay.scheme() != "https" && !(local && relay.scheme() == "http"))
        || relay.cannot_be_a_base()
        || relay.host_str().is_none()
        || !relay.username().is_empty()
        || relay.password().is_some()
        || relay.query().is_some()
        || relay.fragment().is_some()
    {
        return Err(ConfigError::InvalidAuthRelay);
    }
    Ok(relay)
}

pub(crate) fn validate_electrum_endpoint(value: &str) -> Result<(), ConfigError> {
    let parsed = Url::parse(value).map_err(|_| ConfigError::InvalidElectrumEndpoint)?;
    if !matches!(parsed.scheme(), "tcp" | "ssl")
        || parsed.host_str().is_none()
        || parsed.port().is_none()
        || parsed.port() == Some(0)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || !parsed.path().is_empty()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.as_str() != value
        || (parsed.scheme() == "ssl" && matches!(parsed.host(), Some(url::Host::Ipv6(_))))
    {
        return Err(ConfigError::InvalidElectrumEndpoint);
    }
    if parsed.scheme() == "ssl"
        && ServerName::try_from(parsed.host_str().expect("validated host").to_owned()).is_err()
    {
        return Err(ConfigError::InvalidElectrumEndpoint);
    }
    Ok(())
}

fn validate_origin(value: &str) -> Result<Url, ConfigError> {
    let parsed =
        validate_url("setup.allowed_origins", value).map_err(|_| ConfigError::InvalidOrigin)?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.username() != ""
        || parsed.password().is_some()
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.host_str().is_some_and(|host| host.contains('*'))
    {
        return Err(ConfigError::InvalidOrigin);
    }
    Ok(parsed)
}

fn validate_allowed_origins(values: Vec<String>) -> Result<Vec<String>, ConfigError> {
    if values.iter().any(|value| value == "*") {
        return (values.len() == 1)
            .then(|| vec!["*".to_owned()])
            .ok_or(ConfigError::InvalidOrigin);
    }

    values
        .into_iter()
        .map(|origin| validate_origin(&origin).map(|_| origin))
        .collect()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    http: RawHttpConfig,
    signed_services: RawSignedServicesConfig,
    setup: RawSetupConfig,
    paykit: RawPaykitConfig,
    bitcoin: RawBitcoinConfig,
    electrum: RawElectrumConfig,
    usdt: Option<RawUsdtConfig>,
    exchange_rate: Option<RawExchangeRateConfig>,
    outbox: RawOutboxConfig,
    #[serde(default)]
    limits: RawLimitsConfig,
    #[serde(default)]
    rate_limits: RawRateLimitsConfig,
    #[serde(default)]
    shutdown: RawShutdownConfig,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawHttpConfig {
    listen_addr: String,
    #[serde(default)]
    trusted_proxy_hops: u8,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSignedServicesConfig {
    trusted_public_keys: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSetupConfig {
    allowed_origins: Vec<String>,
    #[serde(default)]
    log_authorization_url: bool,
    #[serde(default)]
    auth_relay: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPaykitConfig {
    client_id: Option<String>,
    app_id: String,
    network: String,
    /// Has no effect any more. A config file that still sets it starts the server.
    #[serde(default, rename = "proposal_acceptance_window")]
    _proposal_acceptance_window: IgnoredAny,
    #[serde(default = "default_payment_window", with = "humantime_serde")]
    payment_window: Duration,
    #[serde(
        default = "default_conversion_payment_window",
        with = "humantime_serde"
    )]
    conversion_payment_window: Duration,
    #[serde(default = "default_marketplace_prepare_ttl", with = "humantime_serde")]
    marketplace_prepare_ttl: Duration,
    #[serde(default)]
    allowance_intake: bool,
    #[serde(default)]
    marketplace_seller_receipts: bool,
}

const fn default_conversion_payment_window() -> Duration {
    Duration::from_secs(60 * 60)
}

const fn default_payment_window() -> Duration {
    Duration::from_secs(24 * 60 * 60)
}

const fn default_marketplace_prepare_ttl() -> Duration {
    Duration::from_secs(15 * 60)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBitcoinConfig {
    network: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawElectrumConfig {
    endpoint: String,
    #[serde(default = "default_electrum_poll_interval", with = "humantime_serde")]
    poll_interval: Duration,
    #[serde(default = "default_electrum_request_timeout", with = "humantime_serde")]
    request_timeout: Duration,
    #[serde(default = "default_electrum_connect_retries")]
    connect_retries: u8,
}

fn default_electrum_request_timeout() -> Duration {
    Duration::from_secs(10)
}

fn default_electrum_connect_retries() -> u8 {
    1
}

fn default_outbox_batch_size() -> u32 {
    16
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawOutboxConfig {
    #[serde(with = "humantime_serde")]
    poll_interval: Duration,
    #[serde(default = "default_outbox_batch_size")]
    batch_size: u32,
    #[serde(default = "default_lease_duration", with = "humantime_serde")]
    lease_duration: Duration,
    #[serde(default = "default_retry_initial", with = "humantime_serde")]
    retry_initial: Duration,
    #[serde(default = "default_outbox_retry_max", with = "humantime_serde")]
    retry_max: Duration,
    #[serde(default = "default_rapid_link_retry_attempts")]
    rapid_link_retry_attempts: u32,
    #[serde(default = "default_rapid_link_retry_interval_ms")]
    rapid_link_retry_interval_ms: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLimitsConfig {
    #[serde(default = "default_request_body_bytes")]
    request_body_bytes: u64,
    #[serde(default = "default_lock_resource_bytes")]
    lock_resource_bytes: u64,
    #[serde(default = "default_lock_fetch_timeout", with = "humantime_serde")]
    lock_fetch_timeout: Duration,
    #[serde(
        default = "default_request_body_read_timeout",
        with = "humantime_serde"
    )]
    request_body_read_timeout: Duration,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRateLimitsConfig {
    #[serde(default = "default_signed_requests_per_second")]
    signed_requests_per_second: u64,
    #[serde(default = "default_signed_burst")]
    signed_burst: u64,
    #[serde(default = "default_setup_per_ip_per_minute")]
    setup_per_ip_per_minute: u64,
    #[serde(default = "default_creator_held_per_ip_per_minute")]
    creator_held_per_ip_per_minute: u64,
    #[serde(default = "default_max_pending_setup_flows")]
    max_pending_setup_flows: u64,
    #[serde(default = "default_max_completion_polls_per_flow")]
    max_completion_polls_per_flow: u64,
    #[serde(default = "default_max_completion_polls")]
    max_completion_polls: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawShutdownConfig {
    #[serde(default = "default_shutdown_drain_timeout", with = "humantime_serde")]
    drain_timeout: Duration,
}

impl Default for RawLimitsConfig {
    fn default() -> Self {
        Self {
            request_body_bytes: default_request_body_bytes(),
            lock_resource_bytes: default_lock_resource_bytes(),
            lock_fetch_timeout: default_lock_fetch_timeout(),
            request_body_read_timeout: default_request_body_read_timeout(),
        }
    }
}

impl Default for RawRateLimitsConfig {
    fn default() -> Self {
        Self {
            signed_requests_per_second: default_signed_requests_per_second(),
            signed_burst: default_signed_burst(),
            setup_per_ip_per_minute: default_setup_per_ip_per_minute(),
            creator_held_per_ip_per_minute: default_creator_held_per_ip_per_minute(),
            max_pending_setup_flows: default_max_pending_setup_flows(),
            max_completion_polls_per_flow: default_max_completion_polls_per_flow(),
            max_completion_polls: default_max_completion_polls(),
        }
    }
}

impl Default for RawShutdownConfig {
    fn default() -> Self {
        Self {
            drain_timeout: default_shutdown_drain_timeout(),
        }
    }
}

impl From<RawOutboxConfig> for OutboxConfig {
    fn from(value: RawOutboxConfig) -> Self {
        Self {
            poll_interval: value.poll_interval,
            batch_size: value.batch_size,
            lease_duration: value.lease_duration,
            retry_initial: value.retry_initial,
            retry_max: value.retry_max,
            rapid_link_retry_attempts: value.rapid_link_retry_attempts,
            rapid_link_retry_interval: Duration::from_millis(u64::from(
                value.rapid_link_retry_interval_ms,
            )),
        }
    }
}

impl From<RawLimitsConfig> for LimitsConfig {
    fn from(value: RawLimitsConfig) -> Self {
        Self {
            request_body_bytes: value.request_body_bytes,
            lock_resource_bytes: value.lock_resource_bytes,
            lock_fetch_timeout: value.lock_fetch_timeout,
            request_body_read_timeout: value.request_body_read_timeout,
        }
    }
}

impl From<RawRateLimitsConfig> for RateLimitsConfig {
    fn from(value: RawRateLimitsConfig) -> Self {
        Self {
            signed_requests_per_second: value.signed_requests_per_second,
            signed_burst: value.signed_burst,
            setup_per_ip_per_minute: value.setup_per_ip_per_minute,
            creator_held_per_ip_per_minute: value.creator_held_per_ip_per_minute,
            max_pending_setup_flows: value.max_pending_setup_flows,
            max_completion_polls_per_flow: value.max_completion_polls_per_flow,
            max_completion_polls: value.max_completion_polls,
        }
    }
}

impl From<RawShutdownConfig> for ShutdownConfig {
    fn from(value: RawShutdownConfig) -> Self {
        Self {
            drain_timeout: value.drain_timeout,
        }
    }
}

const fn default_electrum_poll_interval() -> Duration {
    Duration::from_secs(10)
}
const fn default_lease_duration() -> Duration {
    Duration::from_secs(30)
}
const fn default_retry_initial() -> Duration {
    Duration::from_secs(1)
}
const fn default_outbox_retry_max() -> Duration {
    Duration::from_secs(5 * 60)
}
const fn default_rapid_link_retry_attempts() -> u32 {
    120
}
const fn default_rapid_link_retry_interval_ms() -> u32 {
    1_000
}

const fn default_request_body_bytes() -> u64 {
    16 * 1024
}
const fn default_lock_resource_bytes() -> u64 {
    256 * 1024
}
const fn default_lock_fetch_timeout() -> Duration {
    Duration::from_secs(10)
}
const fn default_request_body_read_timeout() -> Duration {
    Duration::from_secs(5)
}
const fn default_signed_requests_per_second() -> u64 {
    100
}
const fn default_signed_burst() -> u64 {
    200
}
const fn default_setup_per_ip_per_minute() -> u64 {
    10
}
const fn default_creator_held_per_ip_per_minute() -> u64 {
    600
}
const fn default_max_pending_setup_flows() -> u64 {
    100
}
const fn default_max_completion_polls_per_flow() -> u64 {
    2
}
const fn default_max_completion_polls() -> u64 {
    200
}
const fn default_shutdown_drain_timeout() -> Duration {
    Duration::from_secs(30)
}
