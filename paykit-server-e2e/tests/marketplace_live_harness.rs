//! A whole server on Paykit v0.2 for tests of the Marketplace service in another process.
//!
//! This ignored test owns a disposable PostgreSQL database, a Dispatch network of its own, a
//! connected seller, a buyer who has allowed them, and the server's production routes and
//! workers. It writes a JSON handoff to the file named by `PAYKIT_HARNESS_HANDOFF`, then serves
//! until `<handoff>.stop` exists or `PAYKIT_HARNESS_SERVE_SECONDS` have passed.
#![recursion_limit = "256"]

use std::{
    fs::OpenOptions, io::Write, os::unix::fs::OpenOptionsExt, path::Path, sync::Arc, time::Duration,
};

use async_trait::async_trait;
use orders::market;
use paykit_server::{
    Server,
    bitcoin::{ObservationTarget, ObservedOutput},
    runtime::ComponentState,
    workers::observer::{ElectrumPort, ObserverError},
};
use sellers::run;
use tokio::{net::TcpListener, sync::oneshot, time::Instant};

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;

struct EmptyChain;

#[async_trait]
impl ElectrumPort for EmptyChain {
    async fn observations(
        &self,
        _targets: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError> {
        Ok(Vec::new())
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The seed of the key that the Marketplace service signs with.
fn trusted_seed() -> [u8; 32] {
    let seed = std::env::var("PAYKIT_HARNESS_TRUSTED_SEED")
        .expect("PAYKIT_HARNESS_TRUSTED_SEED names the trusted signing seed (hex)");
    assert_eq!(seed.len(), 64, "trusted seed is 64 hex characters");
    let bytes = (0..seed.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&seed[index..index + 2], 16).expect("trusted seed is hex"))
        .collect::<Vec<_>>();
    bytes.try_into().expect("trusted seed is 32 bytes")
}

#[test]
#[ignore = "serves a whole server for the Marketplace service; run explicitly"]
fn serve_for_marketplace() {
    run(async |world| {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("paykit_server=debug")
            .with_test_writer()
            .try_init();
        let handoff = std::env::var("PAYKIT_HARNESS_HANDOFF")
            .expect("PAYKIT_HARNESS_HANDOFF names the handoff file");
        let stop = format!("{handoff}.stop");
        let _ = std::fs::remove_file(&handoff);
        let _ = std::fs::remove_file(&stop);
        let serve_seconds = std::env::var("PAYKIT_HARNESS_SERVE_SECONDS")
            .ok()
            .map(|value| value.parse::<u64>().expect("serve seconds"))
            .unwrap_or(1800);

        let (seller, mut buyer, _) = market(&world).await;
        let config = world.config_for(&trusted_seed());
        let pool = world.database.pool().clone();
        let server = Server::build_with_sellers(config, pool, world.host(), Arc::new(EmptyChain))
            .await
            .unwrap();
        let runtime = server.runtime();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown, stopped) = oneshot::channel::<()>();
        let running = tokio::spawn(server.run_until(listener, async move {
            let _ = stopped.await;
        }));
        let deadline = Instant::now() + Duration::from_secs(20);
        while runtime.readiness().await.status != ComponentState::Ready {
            assert!(Instant::now() < deadline, "Paykit never became ready");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let buyer_key = world.dispatch.identity("buyer").unwrap();
        let body = serde_json::json!({
            "base_url": format!("http://{address}"),
            "paykit_database_url": world.database.database_url(),
            "creator_secret_hex": hex_encode(&seller.identity.key().secret_bytes()),
            "reader_secret_hex": hex_encode(&buyer_key.key().secret_bytes()),
        });
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&handoff)
            .unwrap()
            .write_all(&serde_json::to_vec_pretty(&body).unwrap())
            .unwrap();
        eprintln!("the Marketplace harness is ready at http://{address}");

        let serve_until = Instant::now() + Duration::from_secs(serve_seconds);
        while Instant::now() < serve_until && !Path::new(&stop).exists() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if Path::new(&stop).exists() {
            assert_eq!(buyer.requests().await.len(), 1);
            let sent: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM outbox
                 WHERE intent_kind = 'payment_request_proposal' AND status = 'delivered'",
            )
            .fetch_one(world.database.pool())
            .await
            .unwrap();
            assert_eq!(sent, 1);
        }

        shutdown.send(()).unwrap();
        running.await.unwrap().unwrap();
        world.database.cleanup().await;
        let _ = std::fs::remove_file(&handoff);
        let _ = std::fs::remove_file(&stop);
    });
}
