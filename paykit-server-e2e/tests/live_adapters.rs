use std::{env, str::FromStr, time::Duration};

use bitcoin::{OutPoint, Txid};
use paykit_server::{
    bitcoin::{ObservationTarget, TrackedOutput},
    config::BitcoinNetwork,
    workers::observer::{ElectrumAdapter, ElectrumPort},
};

#[tokio::test]
#[ignore = "requires a public Electrum endpoint and known confirmed output"]
async fn live_electrum_observes_known_output_and_confirmations() {
    let endpoint = env::var("PAYKIT_LIVE_ELECTRUM_ENDPOINT").unwrap();
    let network = match env::var("PAYKIT_LIVE_BITCOIN_NETWORK").unwrap().as_str() {
        "mainnet" => BitcoinNetwork::Mainnet,
        "testnet" => BitcoinNetwork::Testnet,
        "signet" => BitcoinNetwork::Signet,
        other => panic!("unsupported PAYKIT_LIVE_BITCOIN_NETWORK: {other}"),
    };
    let address = env::var("PAYKIT_LIVE_BITCOIN_ADDRESS").unwrap();
    let txid = Txid::from_str(&env::var("PAYKIT_LIVE_BITCOIN_TXID").unwrap()).unwrap();
    let vout = env::var("PAYKIT_LIVE_BITCOIN_VOUT")
        .unwrap()
        .parse::<u32>()
        .unwrap();
    let sats = env::var("PAYKIT_LIVE_BITCOIN_SATS")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let minimum_confirmations = env::var("PAYKIT_LIVE_MIN_CONFIRMATIONS")
        .unwrap()
        .parse::<u32>()
        .unwrap();
    let outpoint = OutPoint::new(txid, vout);
    let adapter = ElectrumAdapter::connect(endpoint, network, Duration::from_secs(15), 1)
        .await
        .unwrap();
    let observations = adapter
        .observations(&[ObservationTarget::new(
            address,
            Some(TrackedOutput::new(outpoint, sats)),
        )])
        .await
        .unwrap();

    let observation = observations
        .iter()
        .find(|observation| observation.outpoint == outpoint)
        .expect("known output must be present in the address history");
    assert_eq!(observation.sats, sats);
    assert!(observation.present);
    assert!(observation.confirmations >= minimum_confirmations);
    println!(
        "live Electrum smoke: known output observed with {} confirmations in {} address-history outputs",
        observation.confirmations,
        observations.len()
    );
}
