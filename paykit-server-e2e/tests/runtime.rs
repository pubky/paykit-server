use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

mod common;
use paykit_server::{
    Server,
    config::{Config, ConfigEnvironment},
    crypto::Crypto,
    domain::{
        locks::{ReaderPubky, parse_creator, parse_reader},
        receiving::BitcoinAccount,
    },
    persistence::{
        AtomicInvoiceInput, InvoicePayloadFactory, InvoicePayloads, InvoiceStore, PersistenceError,
        SellerApps, run_migrations,
    },
    runtime::ComponentState,
};
use paykit_server_e2e::postgres::TestDatabase;
use pubky_testnet::{EphemeralTestnet, pubky::Keypair};

const MASTER_KEY: &str = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";
const TRUSTED_KEY: &str = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
static PUBKY_TESTNET_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn build_pubky_testnet() -> EphemeralTestnet {
    let postgres = std::env::var("TEST_DATABASE_URL").unwrap();
    let postgres = pubky_testnet::pubky_homeserver::ConnectionString::new(&postgres).unwrap();
    EphemeralTestnet::builder()
        .postgres(postgres)
        .build()
        .await
        .unwrap()
}

fn config(database_url: &str, electrum_endpoint: &str, drain_timeout: &str) -> Config {
    let source = format!(
        r#"
[http]
listen_addr = "127.0.0.1:0"

[signed_services]
trusted_public_keys = ["{TRUSTED_KEY}"]

[setup]
allowed_origins = ["https://app.example"]

[paykit]
client_id = "app.paykit.server"
app_id = "paykit-server"
network = "testnet"

[bitcoin]
network = "testnet"

[electrum]
endpoint = "{electrum_endpoint}"
poll_interval = "1s"
request_timeout = "1s"
connect_retries = 0

[outbox]
poll_interval = "1s"
batch_size = 16

[shutdown]
drain_timeout = "{drain_timeout}"
"#
    );
    Config::from_toml_and_environment(
        &source,
        ConfigEnvironment {
            database_url: Some(database_url.to_owned()),
            master_key: Some(MASTER_KEY.to_owned()),
        },
    )
    .unwrap()
}

async fn unavailable_electrum_endpoint() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("tcp://{}", listener.local_addr().unwrap());
    drop(listener);
    endpoint
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_workers_publish_startup_evidence_before_readiness() {
    let _testnet_guard = PUBKY_TESTNET_LOCK.lock().await;
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let testnet = build_pubky_testnet().await;
    let endpoint = unavailable_electrum_endpoint().await;
    let server = Server::build_with_pubky(
        config(database.database_url(), &endpoint, "1s"),
        database.pool().clone(),
        testnet.sdk().unwrap(),
    )
    .await
    .unwrap();
    let runtime = server.runtime();
    assert_eq!(runtime.readiness().await.status, ComponentState::NotReady);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(server.run_until(listener, async move {
        let _ = shutdown_rx.await;
    }));

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let report = runtime.readiness().await;
            if report.status == ComponentState::Ready {
                assert_eq!(report.electrum, ComponentState::Ready);
                assert_eq!(report.paykit_delivery, ComponentState::Ready);
                assert_eq!(report.outbox, ComponentState::Ready);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("all owned workers must publish startup evidence");

    shutdown_tx.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(runtime.readiness().await.status, ComponentState::NotReady);
    database.cleanup().await;
}

#[derive(Clone, Default)]
struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Workers run on spawned tasks, so only a process-wide subscriber sees their events.
fn captured_worker_logs() -> CapturedLogs {
    static LOGS: OnceLock<CapturedLogs> = OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = CapturedLogs::default();
        let writer = logs.clone();
        tracing_subscriber::fmt()
            .with_env_filter("paykit_server::server=debug")
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .try_init()
            .expect("the runtime suite installs the only global subscriber");
        logs
    })
    .clone()
}

impl CapturedLogs {
    fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    fn contains_since(&self, offset: usize, needle: &str) -> bool {
        String::from_utf8_lossy(&self.0.lock().unwrap()[offset..]).contains(needle)
    }
}

struct Payloads(ReaderPubky);

impl InvoicePayloadFactory for Payloads {
    fn for_child_index(
        &self,
        child_index: i64,
        _: &str,
    ) -> Result<InvoicePayloads, PersistenceError> {
        Ok(InvoicePayloads {
            payment_request_intent: common::payment_intent(
                &self.0,
                format!("unreachable-creator-address-{child_index}"),
            ),
        })
    }
}

/// Seeds a seller who hasn't connected, with one invoice. Its address is watched all the same.
async fn seed_order_that_never_went_out(database: &TestDatabase) {
    let crypto = Arc::new(Crypto::from_master_key(&[1; 32]).unwrap());
    let creator = parse_creator(TRUSTED_KEY).unwrap();
    SellerApps::new(database.pool(), crypto.clone())
        .add_seller(
            &creator,
            Some(BitcoinAccount {
                xpub: "unused-xpub".to_owned().into(),
                account_index: 0,
            }),
            None,
        )
        .await
        .unwrap();
    let reader = Keypair::random().public_key();
    let reader = parse_reader(&format!("pubky{}", reader.z32())).unwrap();
    let invoice = InvoiceStore::new(database.pool(), crypto)
        .create_atomic(AtomicInvoiceInput {
            creator: &creator,
            reader: &reader,
            bundle_binding: b"runtime-history-bundle",
            lock_resource_binding: b"runtime-history-lock",
            payment_request_binding: b"runtime-history-request",
            invoice_payloads: &Payloads(reader.clone()),
            proposal_acceptance_seconds: 60 * 60,
            payment_window_seconds: 24 * 60 * 60,
        })
        .await
        .unwrap();
    sqlx::query(
        "UPDATE outbox SET status = 'permanently_failed', error_class = 'permanent' \
         WHERE id = $1",
    )
    .bind(invoice.payment_request_outbox_id())
    .execute(database.pool())
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_observer_ticks_do_not_grant_the_first_electrum_failure_grace() {
    let logs = captured_worker_logs();
    let _testnet_guard = PUBKY_TESTNET_LOCK.lock().await;
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let testnet = build_pubky_testnet().await;
    let endpoint = unavailable_electrum_endpoint().await;
    let server = Server::build_with_pubky(
        config(database.database_url(), &endpoint, "1s"),
        database.pool().clone(),
        testnet.sdk().unwrap(),
    )
    .await
    .unwrap();
    let runtime = server.runtime();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(server.run_until(listener, async move {
        let _ = shutdown_rx.await;
    }));

    // With no observation target the observer never calls Electrum.
    tokio::time::timeout(Duration::from_secs(5), async {
        while runtime.readiness().await.electrum != ComponentState::Ready {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("idle observer ticks must keep the no-work readiness");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(runtime.readiness().await.electrum, ComponentState::Ready);

    let logged_from = logs.len();
    seed_order_that_never_went_out(&database).await;
    // The first real observation fails; well inside the 30 s grace, so only the
    // absence of any prior success can make it degrade.
    tokio::time::timeout(Duration::from_secs(5), async {
        while runtime.readiness().await.electrum != ComponentState::Degraded {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a first failed observation after idle ticks must degrade immediately");
    assert!(logs.contains_since(logged_from, "Electrum observation tick failed"));
    let metrics = runtime.metrics().encode().unwrap();
    assert!(metrics.contains("paykit_electrum_success_observed 0"));
    assert!(!metrics.contains("paykit_electrum_last_success_age_seconds"));

    shutdown_tx.send(()).unwrap();
    task.await.unwrap().unwrap();
    database.cleanup().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_waits_for_the_database_does_not_hold_up_the_shutdown() {
    let _testnet_guard = PUBKY_TESTNET_LOCK.lock().await;
    let database = TestDatabase::create().await;
    run_migrations(database.pool()).await.unwrap();
    let testnet = build_pubky_testnet().await;
    let endpoint = unavailable_electrum_endpoint().await;
    let server = Server::build_with_pubky(
        config(database.database_url(), &endpoint, "100ms"),
        database.pool().clone(),
        testnet.sdk().unwrap(),
    )
    .await
    .unwrap();
    let runtime = server.runtime();

    let mut lock = database.acquire_connection().await;
    sqlx::query("BEGIN").execute(&mut *lock).await.unwrap();
    sqlx::query("LOCK TABLE invoices IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(server.run_until(listener, async move {
        let _ = shutdown_rx.await;
    }));

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let blocked: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_stat_activity \
                 WHERE datname = current_database() \
                 AND wait_event_type = 'Lock' \
                 AND query LIKE '%FROM invoices%'",
            )
            .fetch_one(database.pool())
            .await
            .unwrap();
            if blocked > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the observer must wait for the locked table");

    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("complete server/worker join must be deadline-bounded")
        .unwrap()
        .unwrap();
    assert_eq!(runtime.readiness().await.status, ComponentState::NotReady);

    sqlx::query("ROLLBACK").execute(&mut *lock).await.unwrap();
    drop(lock);
    database.cleanup().await;
}
