//! The store of a seller's Paykit v0.2 app, on PostgreSQL.

use std::{
    collections::BTreeMap,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    time::Duration,
};

use paykit_sdk::PaykitIdentitySecretKey;
use paykit_sdk_v02::{
    AppScopes, Asset, Decimal, JoinRequest, MessageDelivery, PayOptions, PayOutcome, PayeeStatus,
    Paykit, PaykitConfig, PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload,
    PaymentReference, RequestDestination, RequestDraft, Timer, rail::FakeRail,
};
use paykit_server::{
    crypto::Crypto,
    domain::locks::{CreatorPubky, parse_creator},
    persistence::{
        CreatorCredentials, CreatorStore, PersistenceError, SellerAppStore, run_migrations,
    },
};
use paykit_server_e2e::postgres::TestDatabase;
use pubky_dispatch_client::{
    app::AppEnv,
    clock::TestClock,
    store::{MemoryStore, StateStore, StoreError, StoreHandle, WriteBatch, client_namespace},
    testing::{
        AppSpec, ProtocolSpec, Router, START_MS, Seeds, TestHomeserver, TestIdentity, TestSigner,
    },
    transport::BoxFuture,
};
use sqlx::PgPool;
use uuid::Uuid;

const SELLER: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
const OTHER_SELLER: &str = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
const NS: &str = "client/app";

type Entry = (Vec<u8>, Vec<u8>);

/// A database with two sellers.
struct World {
    database: TestDatabase,
    crypto: Arc<Crypto>,
}

impl World {
    async fn new() -> Self {
        let database = TestDatabase::create().await;
        run_migrations(database.pool()).await.unwrap();
        let crypto = Arc::new(Crypto::from_master_key(&[1; 32]).unwrap());
        let creators = CreatorStore::new(database.pool(), Arc::clone(&crypto));
        for seller in [SELLER, OTHER_SELLER] {
            creators
                .create(&CreatorCredentials::new(
                    creator(seller),
                    "session".into(),
                    PaykitIdentitySecretKey::new([7; 32], 1).unwrap(),
                    None,
                    None,
                ))
                .await
                .unwrap();
        }
        Self { database, crypto }
    }

    fn pool(&self) -> &PgPool {
        self.database.pool()
    }

    /// Adds an app without its approval, which the store never reads.
    async fn add_app(&self, seller: &str) -> Uuid {
        let id = Uuid::new_v4();
        let seller = creator(seller).to_string();
        sqlx::query(
            "INSERT INTO seller_apps (id, creator_id, stage, app_envelope)
             SELECT $1, id, 'approved', '' FROM creators WHERE creator_lookup_hash = $2",
        )
        .bind(id)
        .bind(
            self.crypto
                .lookup_hash(seller.as_bytes())
                .as_bytes()
                .as_slice(),
        )
        .execute(self.pool())
        .await
        .unwrap();
        id
    }

    async fn try_open(&self, seller: &str, app: Uuid) -> Result<SellerAppStore, PersistenceError> {
        SellerAppStore::open(
            self.pool(),
            Arc::clone(&self.crypto),
            &creator(seller),
            app,
            NS.into(),
        )
        .await
    }

    async fn open(&self, seller: &str, app: Uuid) -> StoreHandle {
        StoreHandle::blocking(Arc::new(self.try_open(seller, app).await.unwrap()))
    }

    /// Waits until a session of this database waits for a lock, and returns its process ID.
    async fn blocked_session(&self) -> i32 {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let blocked: Option<i32> = sqlx::query_scalar(
                    "SELECT pid FROM pg_stat_activity
                     WHERE datname = current_database() AND wait_event_type = 'Lock'",
                )
                .fetch_optional(self.pool())
                .await
                .unwrap();
                if let Some(pid) = blocked {
                    return pid;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a session waits for a lock")
    }
}

fn creator(seller: &str) -> CreatorPubky {
    parse_creator(seller).unwrap()
}

fn put(key: &str, value: &str) -> WriteBatch {
    let mut batch = WriteBatch::new();
    batch.put(NS, key, value).unwrap();
    batch
}

fn entries(expected: &[(&str, &str)]) -> Vec<Entry> {
    expected
        .iter()
        .map(|(key, value)| (key.as_bytes().to_vec(), value.as_bytes().to_vec()))
        .collect()
}

async fn all(store: &StoreHandle) -> Vec<Entry> {
    store.scan(NS, b"", None, u32::MAX).await.unwrap()
}

#[tokio::test]
async fn a_batch_applies_in_order_and_survives_a_restart() {
    let world = World::new().await;
    let app = world.add_app(SELLER).await;
    let store = world.open(SELLER, app).await;
    let mut first = WriteBatch::new();
    first.put(NS, "a/1", "old").unwrap();
    first.put(NS, "a/2", "old").unwrap();
    first.put(NS, "b", "kept").unwrap();
    store.commit(first).await.unwrap();

    let mut second = WriteBatch::new();
    second.put(NS, "a/3", "gone with its prefix").unwrap();
    second.delete_prefix(NS, "a/").unwrap();
    second.put(NS, "a/2", "new").unwrap();
    second.put(NS, "c", "deleted").unwrap();
    second.delete(NS, "c").unwrap();
    second.delete(NS, "never there").unwrap();
    second.put(NS, "d", "first").unwrap();
    second.put(NS, "d", "last").unwrap();
    store.commit(second).await.unwrap();

    let expected = entries(&[("a/2", "new"), ("b", "kept"), ("d", "last")]);
    assert_eq!(all(&store).await, expected);
    assert_eq!(store.get(NS, b"b").await.unwrap(), Some(b"kept".to_vec()));
    assert_eq!(store.get(NS, b"a/1").await.unwrap(), None);
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM seller_app_state")
        .fetch_one(world.pool())
        .await
        .unwrap();
    assert_eq!(rows, 3);

    drop(store);
    assert_eq!(all(&world.open(SELLER, app).await).await, expected);
    world.database.cleanup().await;
}

#[tokio::test]
async fn a_scan_pages_through_one_prefix_in_key_order() {
    let world = World::new().await;
    let app = world.add_app(SELLER).await;
    let store = world.open(SELLER, app).await;
    let mut batch = WriteBatch::new();
    for key in ["b/3", "a", "b/1", "c", "b/2", "b"] {
        batch.put(NS, key, key).unwrap();
    }
    batch.put(NS, vec![0xff, 0xff], "highest").unwrap();
    store.commit(batch).await.unwrap();

    let scan = async |prefix: &[u8], after: Option<&[u8]>, limit| {
        store.scan(NS, prefix, after, limit).await.unwrap()
    };
    assert_eq!(
        scan(b"b/", None, 2).await,
        entries(&[("b/1", "b/1"), ("b/2", "b/2")])
    );
    assert_eq!(
        scan(b"b/", Some(b"b/2"), 2).await,
        entries(&[("b/3", "b/3")])
    );
    assert_eq!(scan(b"b/", Some(b"a"), 1).await, entries(&[("b/1", "b/1")]));
    assert_eq!(scan(b"b/", Some(b"c"), 9).await, []);
    assert_eq!(scan(b"b/", None, 0).await, []);
    assert_eq!(
        scan(&[0xff], None, 9).await,
        [(vec![0xff, 0xff], b"highest".to_vec())]
    );
    world.database.cleanup().await;
}

#[tokio::test]
async fn a_batch_for_another_namespace_changes_nothing() {
    let world = World::new().await;
    let app = world.add_app(SELLER).await;
    let store = world.open(SELLER, app).await;
    let mut batch = put("key", "value");
    batch.put("client/other", "key", "value").unwrap();

    assert!(matches!(
        store.commit(batch).await,
        Err(StoreError::Other(_))
    ));
    assert!(matches!(
        store.get("client/other", b"key").await,
        Err(StoreError::Other(_))
    ));
    assert_eq!(all(&store).await, []);
    world.database.cleanup().await;
}

#[tokio::test]
async fn sellers_are_kept_apart() {
    let world = World::new().await;
    let mut stores = Vec::new();
    for (seller, value) in [(SELLER, "one"), (OTHER_SELLER, "other")] {
        let app = world.add_app(seller).await;
        let store = world.open(seller, app).await;
        store.commit(put("key", value)).await.unwrap();
        stores.push((app, store, value));
    }
    for (_, store, value) in &stores {
        assert_eq!(all(store).await, entries(&[("key", value)]));
    }

    let (app, ..) = stores[0];
    assert!(matches!(
        world.try_open(OTHER_SELLER, app).await,
        Err(PersistenceError::CorruptOrMissing)
    ));
    assert_eq!(all(&stores[0].1).await, entries(&[("key", "one")]));

    sqlx::query("DELETE FROM seller_apps WHERE id = $1")
        .bind(app)
        .execute(world.pool())
        .await
        .unwrap();
    assert!(matches!(
        world.try_open(SELLER, app).await,
        Err(PersistenceError::CorruptOrMissing)
    ));
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM seller_app_state")
        .fetch_one(world.pool())
        .await
        .unwrap();
    assert_eq!(rows, 1);
    world.database.cleanup().await;
}

/// The SDK also reads the store directly on its async task, when it applies a message.
#[tokio::test]
async fn a_read_never_waits_for_the_database() {
    let world = World::new().await;
    let app = world.add_app(SELLER).await;
    let handle = world.open(SELLER, app).await;
    handle.commit(put("key", "old")).await.unwrap();
    let store = Arc::clone(handle.store());

    let mut hold = world.pool().begin().await.unwrap();
    sqlx::query("SELECT 1 FROM seller_app_state FOR UPDATE")
        .execute(&mut *hold)
        .await
        .unwrap();
    let commit = tokio::spawn(async move { handle.commit(put("key", "new")).await });
    world.blocked_session().await;
    assert_eq!(store.get(NS, b"key").unwrap(), Some(b"old".to_vec()));
    assert_eq!(
        store.scan(NS, b"", None, 9).unwrap(),
        entries(&[("key", "old")])
    );

    hold.commit().await.unwrap();
    commit.await.unwrap().unwrap();
    assert_eq!(store.get(NS, b"key").unwrap(), Some(b"new".to_vec()));
    world.database.cleanup().await;
}

#[tokio::test]
async fn a_second_opening_shuts_out_the_first() {
    let world = World::new().await;
    let app = world.add_app(SELLER).await;
    let first = world.open(SELLER, app).await;
    first.commit(put("key", "first")).await.unwrap();

    let second = world.open(SELLER, app).await;
    assert_eq!(all(&second).await, entries(&[("key", "first")]));
    second.commit(put("key", "second")).await.unwrap();
    second.commit(put("new", "second")).await.unwrap();
    // The first goes on reading its own state, until one of its commits is refused.
    assert_eq!(all(&first).await, entries(&[("key", "first")]));
    assert_eq!(first.get(NS, b"new").await, Ok(None));
    assert_eq!(
        first.commit(put("key", "late")).await,
        Err(StoreError::InUse)
    );
    for refused in [
        first.get(NS, b"key").await.err(),
        first.get(NS, b"new").await.err(),
        first.scan(NS, b"none", None, 9).await.err(),
        first.scan(NS, b"", None, 0).await.err(),
        first.commit(put("key", "later")).await.err(),
        first.store().commit(WriteBatch::new()).err(),
    ] {
        assert_eq!(refused, Some(StoreError::InUse));
    }
    assert_eq!(
        all(&second).await,
        entries(&[("key", "second"), ("new", "second")])
    );
    world.database.cleanup().await;
}

#[tokio::test]
async fn an_opening_waits_for_a_commit_under_way() {
    let world = World::new().await;
    let app = world.add_app(SELLER).await;
    let first = world.open(SELLER, app).await;
    first.commit(put("key", "old")).await.unwrap();

    // Holds the entry, so the commit stops in the middle, its caller already gone.
    let mut hold = world.pool().begin().await.unwrap();
    sqlx::query("SELECT 1 FROM seller_app_state FOR UPDATE")
        .execute(&mut *hold)
        .await
        .unwrap();
    let store = first.clone();
    let commit = tokio::spawn(async move { store.commit(put("key", "new")).await });
    world.blocked_session().await;
    commit.abort();

    let mut opening = Box::pin(world.open(SELLER, app));
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut opening)
            .await
            .is_err()
    );
    hold.commit().await.unwrap();
    assert_eq!(all(&opening.await).await, entries(&[("key", "new")]));
    world.database.cleanup().await;
}

#[tokio::test]
async fn an_opening_that_fails_shuts_nobody_out() {
    for failure in ["read refused", "caller gone", "state corrupt"] {
        let world = World::new().await;
        let app = world.add_app(SELLER).await;
        let store = world.open(SELLER, app).await;
        store.commit(put("key", "old")).await.unwrap();

        if failure == "state corrupt" {
            sqlx::query("UPDATE seller_app_state SET value_envelope = key_envelope")
                .execute(world.pool())
                .await
                .unwrap();
            assert!(matches!(
                world.try_open(SELLER, app).await,
                Err(PersistenceError::CorruptOrMissing)
            ));
        } else {
            // Stops the opening at its read, after it has marked the app.
            let mut hold = world.pool().begin().await.unwrap();
            sqlx::query("LOCK TABLE seller_app_state")
                .execute(&mut *hold)
                .await
                .unwrap();
            let mut opening = Box::pin(world.try_open(SELLER, app));
            let session = tokio::select! {
                _ = &mut opening => panic!("the opening waits for the table"),
                session = world.blocked_session() => session,
            };
            if failure == "read refused" {
                sqlx::query("SELECT pg_cancel_backend($1)")
                    .bind(session)
                    .execute(world.pool())
                    .await
                    .unwrap();
                assert!(matches!(opening.await, Err(PersistenceError::Unavailable)));
            } else {
                drop(opening);
            }
            hold.commit().await.unwrap();
        }

        assert_eq!(store.commit(put("key", "new")).await, Ok(()), "{failure}");
        let reopened = world.open(SELLER, app).await;
        assert_eq!(all(&reopened).await, entries(&[("key", "new")]));
        world.database.cleanup().await;
    }
}

#[tokio::test]
async fn an_unclear_commit_needs_a_new_opening() {
    for (stop, answer, usable) in [
        ("pg_cancel_backend", StoreError::Unavailable, true),
        ("pg_terminate_backend", StoreError::Unknown, false),
    ] {
        let world = World::new().await;
        let app = world.add_app(SELLER).await;
        let store = world.open(SELLER, app).await;
        store.commit(put("key", "old")).await.unwrap();

        let mut hold = world.pool().begin().await.unwrap();
        sqlx::query("SELECT 1 FROM seller_apps FOR UPDATE")
            .execute(&mut *hold)
            .await
            .unwrap();
        let writer = store.clone();
        let commit = tokio::spawn(async move { writer.commit(put("key", "new")).await });
        let session = world.blocked_session().await;
        sqlx::query(&format!("SELECT {stop}($1)"))
            .bind(session)
            .execute(world.pool())
            .await
            .unwrap();
        assert_eq!(commit.await.unwrap(), Err(answer), "{stop}");
        hold.commit().await.unwrap();

        if usable {
            assert_eq!(all(&store).await, entries(&[("key", "old")]));
            store.commit(put("key", "again")).await.unwrap();
        } else {
            for refused in [
                store.get(NS, b"key").await.err(),
                store.get(NS, b"absent").await.err(),
                store.scan(NS, b"", None, 9).await.err(),
                store.commit(put("key", "again")).await.err(),
            ] {
                assert_eq!(refused, Some(StoreError::Unavailable));
            }
            let reopened = world.open(SELLER, app).await;
            assert_eq!(all(&reopened).await, entries(&[("key", "old")]));
        }
        world.database.cleanup().await;
    }
}

#[tokio::test]
async fn a_panic_during_a_commit_closes_the_store() {
    let world = World::new().await;
    let app = world.add_app(SELLER).await;
    let store = world.try_open(SELLER, app).await.unwrap();
    // A commit panics on an async task, which `StoreHandle::blocking` keeps it away from.
    let commit = AssertUnwindSafe(|| store.commit(put("key", "value")));
    assert!(catch_unwind(commit).is_err());
    for refused in [
        store.get(NS, b"key").err(),
        store.scan(NS, b"", None, 9).err(),
        store.commit(WriteBatch::new()).err(),
    ] {
        assert_eq!(refused, Some(StoreError::Unavailable));
    }
    assert_eq!(all(&world.open(SELLER, app).await).await, []);
    world.database.cleanup().await;
}

#[tokio::test]
async fn rows_are_sealed_and_can_not_be_moved() {
    let world = World::new().await;
    let app = world.add_app(SELLER).await;
    let store = world.open(SELLER, app).await;
    let mut batch = put("key-sentinel", "value-sentinel");
    batch.put(NS, "other", "other").unwrap();
    store.commit(batch).await.unwrap();

    let stored: Vec<(Vec<u8>, Vec<u8>)> =
        sqlx::query_as("SELECT key_envelope, value_envelope FROM seller_app_state")
            .fetch_all(world.pool())
            .await
            .unwrap();
    assert_eq!(stored.len(), 2);
    for column in stored.iter().flat_map(|(key, value)| [key, value]) {
        assert!(!column.windows(8).any(|part| part == b"sentinel"));
    }

    let swap = async |column: &str| {
        sqlx::query(&format!(
            "UPDATE seller_app_state one SET {column} = two.{column}
             FROM seller_app_state two WHERE one.id <> two.id"
        ))
        .execute(world.pool())
        .await
        .unwrap();
    };
    for column in ["key_envelope", "value_envelope"] {
        swap(column).await;
        assert!(matches!(
            world.try_open(SELLER, app).await,
            Err(PersistenceError::CorruptOrMissing)
        ));
        swap(column).await;
        assert_eq!(all(&world.open(SELLER, app).await).await.len(), 2);
    }
    world.database.cleanup().await;
}

struct TestTimer(Arc<TestClock>);

impl Timer for TestTimer {
    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        self.0.advance_ms(ms);
        Box::pin(async {})
    }
}

/// Runs `test` on a stack that holds the SDK's futures in a debug build.
fn with_large_stack<F: Future<Output = ()>>(test: impl FnOnce() -> F + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(test());
        })
        .unwrap()
        .join()
        .unwrap();
}

/// What the apps of a test share.
struct Network {
    clock: Arc<TestClock>,
    homeserver: Arc<TestHomeserver>,
    router: Arc<Router>,
    rail: Arc<FakeRail>,
}

/// An identity with a Dispatch of its own, and an app it has approved.
struct Party {
    signer: TestSigner,
    join: JoinRequest,
}

impl Network {
    fn new() -> Self {
        let clock = Arc::new(TestClock::new(START_MS));
        Self {
            homeserver: Arc::new(TestHomeserver::new()),
            router: Arc::new(Router::new()),
            rail: Arc::new(FakeRail::with_clock(Arc::clone(&clock) as _)),
            clock,
        }
    }

    fn party(&self, name: &str, rights: AppScopes) -> Party {
        let rights = rights.build().unwrap();
        let signer = TestSigner::at(
            TestIdentity::new(&Seeds::default(), name),
            &format!("https://{name}-dispatch.example"),
            Arc::clone(&self.clock),
            Arc::clone(&self.homeserver),
            ProtocolSpec {
                keyed_scopes: rights.scopes.clone(),
                ..ProtocolSpec::default()
            },
        );
        self.router.add_dispatch(signer.origin(), signer.dispatch());
        let names = rights.scopes.iter().map(String::as_str).collect::<Vec<_>>();
        let join = signer
            .approve(
                &signer.identity().app_keys("app"),
                &AppSpec::new(&names).with_permissions(&rights.permissions),
            )
            .unwrap();
        Party { signer, join }
    }

    fn env(&self, party: &Party, store: Arc<dyn StateStore>) -> AppEnv {
        let router = Arc::clone(&self.router);
        let mut env = party.signer.env_with(Arc::clone(&store), router as _);
        env.store = StoreHandle::blocking(store);
        env
    }

    async fn join(&self, party: &Party, store: Arc<dyn StateStore>) -> Paykit {
        Box::pin(Paykit::join(
            self.env(party, store),
            PaykitConfig::default(),
            party.join.clone(),
            Arc::clone(&self.rail) as _,
            Arc::new(TestTimer(Arc::clone(&self.clock))),
        ))
        .await
        .unwrap()
    }

    async fn load(&self, party: &Party, store: Arc<dyn StateStore>) -> Paykit {
        Box::pin(Paykit::load(
            self.env(party, store),
            PaykitConfig::default(),
            party.join.keys.app_id_bytes(),
            Arc::clone(&self.rail) as _,
            Arc::new(TestTimer(Arc::clone(&self.clock))),
        ))
        .await
        .unwrap()
    }
}

/// Reads the app's feed to its end.
async fn read_all(app: &mut Paykit) {
    while Box::pin(app.receive(None)).await.unwrap().report.more {}
}

fn request(reference: &str) -> RequestDraft {
    let endpoint = (
        PaymentEndpointIdentifier::new("btc-lightning-bolt11").unwrap(),
        PaymentEndpointPayload::new(&format!("invoice-{reference}")).unwrap(),
    );
    RequestDraft::new(
        PaymentAmount {
            asset: Asset::new("btc").unwrap(),
            value: Decimal::new("0.00025").unwrap(),
        },
        PaymentReference::new(reference).unwrap(),
        RequestDestination::Endpoints(BTreeMap::from([endpoint])),
    )
}

#[test]
fn a_paykit_app_sells_and_goes_on_after_a_restart() {
    with_large_stack(|| async {
        let world = World::new().await;
        let network = Network::new();
        let seller = network.party("seller", AppScopes::new().request());
        let buyer = network.party("buyer", AppScopes::new().pay().manage_contacts());
        let app = world.add_app(SELLER).await;
        let open = async || {
            let store = SellerAppStore::open(
                world.pool(),
                Arc::clone(&world.crypto),
                &creator(SELLER),
                app,
                client_namespace(&seller.join.keys.app_id_bytes()),
            )
            .await
            .unwrap();
            Arc::new(store) as Arc<dyn StateStore>
        };

        let mut wallet = network.join(&buyer, Arc::new(MemoryStore::new())).await;
        let mut shop = network.join(&seller, open().await).await;
        read_all(&mut wallet).await;
        read_all(&mut shop).await;
        // Without this the buyer's Dispatch doesn't take the seller's request.
        wallet.app_mut().invite(&shop.identity()).await.unwrap();
        // Applying a message, an app reads the store on its async task.
        for reference in ["first", "second"] {
            let sent = shop.send_request(wallet.identity(), request(reference));
            let sent = sent.await.unwrap();
            assert!(matches!(sent.delivery, MessageDelivery::Accepted { .. }));
            read_all(&mut wallet).await;
            let sent = sent.request.unwrap();
            let paid = Box::pin(wallet.pay_request(&sent, PayOptions::default())).await;
            assert!(matches!(paid.outcome, Ok(PayOutcome::Paid { .. })));
            read_all(&mut shop).await;
        }
        let sales = shop.payee_activity().await.unwrap();
        assert_eq!(sales.len(), 2);
        assert!(
            sales
                .iter()
                .all(|sale| sale.status == PayeeStatus::ProofReceived)
        );
        drop(shop);

        let mut shop = network.load(&seller, open().await).await;
        assert_eq!(shop.identity(), seller.signer.identity().public());
        read_all(&mut shop).await;
        assert_eq!(shop.payee_activity().await.unwrap(), sales);
        drop(shop);
        world.database.cleanup().await;
    });
}
