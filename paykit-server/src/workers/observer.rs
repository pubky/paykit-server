//! Polling-independent direct Bitcoin observation worker boundary.

use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use bdk_electrum::{
    BdkElectrumClient,
    bdk_core::{BlockId, CheckPoint, spk_client::SyncRequest},
    electrum_client::{Client, ConfigBuilder, ElectrumApi, Error as ElectrumError},
};
use bitcoin::{Address, Network, OutPoint, ScriptBuf, Txid, constants::genesis_block};
use time::OffsetDateTime;

use crate::{
    bitcoin::{ObservationTarget, ObservedOutput},
    config::{BitcoinNetwork, validate_electrum_endpoint},
    domain::payment::BitcoinOutpoint,
    persistence::{
        BitcoinObservationInput, InvoiceStore, MarketplacePreparationStore, PersistenceError,
    },
};

/// How many addresses one request asks an Electrum server about.
const HISTORY_BATCH: usize = 100;

/// The coins that each transaction spends.
pub type SpentCoins = HashMap<Txid, Vec<OutPoint>>;

/// Production Electrum adapters are injected here. This boundary deliberately
/// does not prescribe an Electrum wire protocol or invent payer messages.
#[async_trait]
pub trait ElectrumPort: Send + Sync {
    async fn observations(
        &self,
        targets: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError>;

    /// The same with the coins that their transactions spend. One with a higher fee spends those of
    /// the one that it replaces.
    async fn payments(
        &self,
        targets: &[ObservationTarget],
    ) -> Result<(Vec<ObservedOutput>, SpentCoins), ObserverError> {
        Ok((self.observations(targets).await?, SpentCoins::new()))
    }

    /// The addresses of these targets that somebody has paid to.
    async fn paid(&self, targets: &[ObservationTarget]) -> Result<HashSet<String>, ObserverError> {
        let outputs = self.observations(targets).await?;
        Ok(outputs.into_iter().map(|output| output.address).collect())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObserverError {
    Unavailable,
    WrongNetwork,
    InvalidObservation,
    Persistence,
}

impl ObserverError {
    pub(crate) const fn diagnostic_label(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::WrongNetwork => "wrong_network",
            Self::InvalidObservation => "invalid_observation",
            Self::Persistence => "persistence",
        }
    }
}

/// Concrete synchronous Electrum client isolated behind the async observation port.
pub struct ElectrumAdapter {
    endpoint: Arc<str>,
    network: BitcoinNetwork,
    timeout: Duration,
    retries: u8,
}

impl ElectrumAdapter {
    /// Constructs a production adapter without requiring the remote endpoint to be online.
    pub fn configured(
        endpoint: impl Into<String>,
        network: BitcoinNetwork,
        timeout: Duration,
        retries: u8,
    ) -> Result<Self, ObserverError> {
        let endpoint = endpoint.into();
        validate_electrum_endpoint(&endpoint).map_err(|_| ObserverError::Unavailable)?;
        Ok(Self {
            endpoint: endpoint.into(),
            network,
            timeout,
            retries,
        })
    }

    pub async fn connect(
        endpoint: impl Into<String>,
        network: BitcoinNetwork,
        timeout: Duration,
        retries: u8,
    ) -> Result<Self, ObserverError> {
        let adapter = Self::configured(endpoint, network, timeout, retries)?;
        adapter.client().await?;
        Ok(adapter)
    }

    async fn client(&self) -> Result<Arc<BdkElectrumClient<Client>>, ObserverError> {
        let config = ConfigBuilder::new()
            .timeout(Some(self.timeout))
            .retry(self.retries)
            .build();
        let endpoint = self.endpoint.clone();
        let client = tokio::task::spawn_blocking(move || Client::from_config(&endpoint, config))
            .await
            .map_err(|_| ObserverError::Unavailable)?
            .map_err(|_| ObserverError::Unavailable)?;
        Ok(Arc::new(BdkElectrumClient::new(client)))
    }
}

#[async_trait]
impl ElectrumPort for ElectrumAdapter {
    async fn observations(
        &self,
        targets: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError> {
        Ok(self.payments(targets).await?.0)
    }

    async fn payments(
        &self,
        targets: &[ObservationTarget],
    ) -> Result<(Vec<ObservedOutput>, SpentCoins), ObserverError> {
        let client = self.client().await?;
        let network = self.network.clone();
        let targets = targets.to_vec();
        tokio::task::spawn_blocking(move || observe_blocking(&client, &network, &targets))
            .await
            .map_err(|_| ObserverError::Unavailable)?
    }

    /// Fetches no transaction, which would be a request for each payment.
    async fn paid(&self, targets: &[ObservationTarget]) -> Result<HashSet<String>, ObserverError> {
        let client = self.client().await?;
        let network = self.network.as_bitcoin_network();
        let targets = targets.to_vec();
        tokio::task::spawn_blocking(move || paid_blocking(&client.inner, network, &targets))
            .await
            .map_err(|_| ObserverError::Unavailable)?
    }
}

fn paid_blocking(
    client: &Client,
    network: Network,
    targets: &[ObservationTarget],
) -> Result<HashSet<String>, ObserverError> {
    let genesis = client.block_header(0).map_err(map_electrum)?;
    if genesis.block_hash() != genesis_block(network).block_hash() {
        return Err(ObserverError::WrongNetwork);
    }
    let mut paid = HashSet::new();
    for targets in targets.chunks(HISTORY_BATCH) {
        let scripts = targets
            .iter()
            .map(|target| Ok(parse_address(target.address(), network)?.script_pubkey()))
            .collect::<Result<Vec<_>, ObserverError>>()?;
        let scripts = scripts.iter().map(ScriptBuf::as_script);
        let histories = client.batch_script_get_history(scripts);
        let histories = histories.map_err(map_electrum)?;
        let used = targets.iter().zip(histories);
        let used = used.filter(|(_, history)| !history.is_empty());
        paid.extend(used.map(|(target, _)| target.address().to_owned()));
    }
    Ok(paid)
}

fn observe_blocking(
    client: &BdkElectrumClient<Client>,
    network: &BitcoinNetwork,
    targets: &[ObservationTarget],
) -> Result<(Vec<ObservedOutput>, SpentCoins), ObserverError> {
    let expected_network = network.as_bitcoin_network();
    let mut parsed_targets = Vec::with_capacity(targets.len());
    for target in targets {
        let address = parse_address(target.address(), expected_network)?;
        parsed_targets.push((
            address.to_string(),
            address.script_pubkey(),
            target.current(),
        ));
    }

    let genesis = CheckPoint::new(BlockId {
        height: 0,
        hash: genesis_block(expected_network).block_hash(),
    });
    let scripts = parsed_targets
        .iter()
        .map(|(_, script, _)| script.clone())
        .collect::<Vec<_>>();
    let expected_txids = parsed_targets
        .iter()
        .filter_map(|(_, script, current)| {
            current.map(|current| (script.clone(), current.outpoint().txid))
        })
        .collect::<Vec<_>>();
    let request = SyncRequest::builder()
        .chain_tip(genesis)
        .spks(scripts)
        .expected_spk_txids(expected_txids)
        .build();
    let response = client
        .sync(request, HISTORY_BATCH, false)
        .map_err(map_electrum)?;
    let tip_height = response
        .chain_update
        .as_ref()
        .ok_or(ObserverError::Unavailable)?
        .height();
    let mut confirmations_by_txid = response
        .tx_update
        .seen_ats
        .iter()
        .map(|(txid, _)| (*txid, (0, None)))
        .collect::<HashMap<_, _>>();
    for (anchor, txid) in &response.tx_update.anchors {
        let confirmations = tip_height
            .checked_sub(anchor.block_id.height)
            .and_then(|distance| distance.checked_add(1))
            .ok_or(ObserverError::Unavailable)?;
        let block_time = i64::try_from(anchor.confirmation_time)
            .ok()
            .and_then(|seconds| OffsetDateTime::from_unix_timestamp(seconds).ok())
            .ok_or(ObserverError::InvalidObservation)?;
        confirmations_by_txid.insert(*txid, (confirmations, Some(block_time)));
    }
    let targets_by_script = parsed_targets
        .iter()
        .map(|(address, script, _)| (script.clone(), address.as_str()))
        .collect::<HashMap<_, _>>();
    let mut seen_outpoints = HashSet::new();
    let mut spent = SpentCoins::new();
    let mut observations = Vec::new();
    for transaction in response.tx_update.txs {
        let txid = transaction.compute_txid();
        let inputs = transaction.input.iter().map(|input| input.previous_output);
        // A coinbase spends no coin.
        let coins = inputs.filter(|input| !input.is_null());
        if spent.insert(txid, coins.collect()).is_some() {
            continue;
        }
        let (confirmations, block_time) = confirmations_by_txid
            .get(&txid)
            .copied()
            .ok_or(ObserverError::InvalidObservation)?;
        for (vout, output) in transaction.output.iter().enumerate() {
            if let Some(address) = targets_by_script.get(&output.script_pubkey) {
                let outpoint = bitcoin::OutPoint::new(
                    txid,
                    u32::try_from(vout).map_err(|_| ObserverError::InvalidObservation)?,
                );
                seen_outpoints.insert(outpoint);
                observations.push(ObservedOutput {
                    network: network.clone(),
                    address: (*address).to_owned(),
                    outpoint,
                    sats: output.value.to_sat(),
                    confirmations,
                    block_time,
                    present: true,
                });
            }
        }
    }
    for (address, _, current) in parsed_targets {
        if let Some(current) = current
            && !seen_outpoints.contains(&current.outpoint())
        {
            observations.push(ObservedOutput {
                network: network.clone(),
                address,
                outpoint: current.outpoint(),
                sats: current.sats(),
                confirmations: 0,
                block_time: None,
                present: false,
            });
        }
    }
    Ok((observations, spent))
}

fn map_electrum(error: ElectrumError) -> ObserverError {
    match error {
        ElectrumError::Message(message)
            if message.contains("cannot find agreement block with server") =>
        {
            ObserverError::WrongNetwork
        }
        _ => ObserverError::Unavailable,
    }
}

fn parse_address(address: &str, network: Network) -> Result<Address, ObserverError> {
    Address::from_str(address)
        .map_err(|_| ObserverError::InvalidObservation)?
        .require_network(network)
        .map_err(|_| ObserverError::WrongNetwork)
}

/// Applies one fetched batch, which counts for the invoices whose deadline is later than its start.
/// Invalid networks or unrequested addresses fail before any database write.
pub async fn observe_once(
    port: &dyn ElectrumPort,
    invoices: &InvoiceStore,
    network: &BitcoinNetwork,
    targets: &[ObservationTarget],
) -> Result<usize, ObserverError> {
    let started_at = invoices.now().await.map_err(map_persistence)?;
    let (observations, spent) = port.payments(targets).await?;
    let observations = validate_batch(observations, &spent, network, targets)?;
    invoices
        .apply_bitcoin_observation_batch(&observations, started_at)
        .await
        .map_err(map_persistence)
}

/// Applies one fetched batch to Marketplace-owned settlements.
pub async fn observe_marketplace_once(
    port: &dyn ElectrumPort,
    marketplace: &MarketplacePreparationStore,
    network: &BitcoinNetwork,
    targets: &[ObservationTarget],
) -> Result<usize, ObserverError> {
    let observations = port.observations(targets).await?;
    let observations = validate_batch(observations, &SpentCoins::new(), network, targets)?;
    marketplace
        .apply_bitcoin_observation_batch(&observations)
        .await
        .map_err(map_persistence)
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn observe_marketplace_once_at(
    port: &dyn ElectrumPort,
    marketplace: &MarketplacePreparationStore,
    network: &BitcoinNetwork,
    targets: &[ObservationTarget],
    observed_at: OffsetDateTime,
) -> Result<usize, ObserverError> {
    let observations = port.observations(targets).await?;
    let observations = validate_batch(observations, &SpentCoins::new(), network, targets)?;
    marketplace
        .apply_bitcoin_observation_batch_at(&observations, observed_at)
        .await
        .map_err(map_persistence)
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn observe_once_at(
    port: &dyn ElectrumPort,
    invoices: &InvoiceStore,
    network: &BitcoinNetwork,
    targets: &[ObservationTarget],
    observed_at: OffsetDateTime,
) -> Result<usize, ObserverError> {
    observe_once_with_clock(port, invoices, network, targets, || observed_at).await
}

#[cfg(any(test, feature = "test-utils"))]
async fn observe_once_with_clock(
    port: &dyn ElectrumPort,
    invoices: &InvoiceStore,
    network: &BitcoinNetwork,
    targets: &[ObservationTarget],
    clock: impl FnOnce() -> OffsetDateTime,
) -> Result<usize, ObserverError> {
    let (observations, spent) = port.payments(targets).await?;
    let observations = validate_batch(observations, &spent, network, targets)?;
    invoices
        .apply_bitcoin_observation_batch_at(&observations, clock())
        .await
        .map_err(map_persistence)
}

fn validate_batch(
    observations: Vec<ObservedOutput>,
    spent: &SpentCoins,
    network: &BitcoinNetwork,
    targets: &[ObservationTarget],
) -> Result<Vec<BitcoinObservationInput>, ObserverError> {
    let expected_network = network.as_bitcoin_network();
    let mut targets_by_address = HashMap::with_capacity(targets.len());
    for target in targets {
        let address = parse_address(target.address(), expected_network)?;
        if address.to_string() != target.address()
            || targets_by_address
                .insert(target.address(), target)
                .is_some()
        {
            return Err(ObserverError::InvalidObservation);
        }
    }
    let mut outpoints = HashSet::with_capacity(observations.len());
    let mut validated = observations
        .into_iter()
        .map(|output| {
            if &output.network != network {
                return Err(ObserverError::WrongNetwork);
            }
            if i32::try_from(output.confirmations).is_err()
                || (!output.present && output.confirmations != 0)
                || (output.confirmations == 0 && output.block_time.is_some())
            {
                return Err(ObserverError::InvalidObservation);
            }
            let address = parse_address(&output.address, expected_network)?;
            if address.to_string() != output.address {
                return Err(ObserverError::InvalidObservation);
            }
            let target = targets_by_address
                .get(output.address.as_str())
                .ok_or(ObserverError::InvalidObservation)?;
            if !output.present
                && !target.current().is_some_and(|current| {
                    current.outpoint() == output.outpoint && current.sats() == output.sats
                })
            {
                return Err(ObserverError::InvalidObservation);
            }
            if !outpoints.insert(output.outpoint) {
                return Err(ObserverError::InvalidObservation);
            }
            let outpoint = BitcoinOutpoint::from_bitcoin(output.outpoint);
            let spent = spent.get(&output.outpoint.txid);
            Ok(BitcoinObservationInput {
                address: output.address,
                outpoint,
                spent: spent.cloned().unwrap_or_default(),
                observed_sats: output.sats,
                confirmations: output.confirmations,
                block_time: output.block_time,
                present: output.present,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    validated.sort_by(|left, right| left.cmp_for_batch(right));
    Ok(validated)
}

fn map_persistence(_: PersistenceError) -> ObserverError {
    ObserverError::Persistence
}
