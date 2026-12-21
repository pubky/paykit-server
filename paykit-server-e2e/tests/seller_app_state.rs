//! The store of a seller's Paykit v0.2 app, on PostgreSQL.

use std::{future::Future, sync::Arc, time::Duration};

use paykit_sdk::PaykitIdentitySecretKey;
use paykit_sdk_v02::{AppScopes, Paykit, PaykitConfig, Timer, rail::FakeRail};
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
    store::{StateStore, StoreError, StoreHandle, WriteBatch, client_namespace},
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

    async fn add_app(&self, seller: &str) -> Uuid {
        SellerAppStore::add_app(self.pool(), &self.crypto, &creator(seller))
            .await
            .unwrap()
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
async fn sellers_and_their_apps_are_kept_apart() {
    let world = World::new().await;
    let mut stores = Vec::new();
    for (seller, value) in [
        (SELLER, "first app"),
        (SELLER, "second app"),
        (OTHER_SELLER, "other"),
    ] {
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
    assert_eq!(all(&stores[0].1).await, entries(&[("key", "first app")]));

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
    assert_eq!(rows, 2);
    world.database.cleanup().await;
}

#[tokio::test]
async fn an_app_needs_a_known_seller() {
    let world = World::new().await;
    sqlx::query("DELETE FROM creators")
        .execute(world.pool())
        .await
        .unwrap();

    assert!(matches!(
        SellerAppStore::add_app(world.pool(), &world.crypto, &creator(SELLER)).await,
        Err(PersistenceError::CorruptOrMissing)
    ));
    world.database.cleanup().await;
}

#[tokio::test]
async fn a_second_opening_shuts_out_the_first() {
    let world = World::new().await;
    let app = world.add_app(SELLER).await;
    let first = world.open(SELLER, app).await;
    first.commit(put("key", "first")).await.unwrap();

    let second = world.open(SELLER, app).await;
    assert_eq!(
        first.commit(put("key", "late")).await,
        Err(StoreError::InUse)
    );
    assert_eq!(first.get(NS, b"key").await, Err(StoreError::InUse));
    assert_eq!(all(&second).await, entries(&[("key", "first")]));
    second.commit(put("key", "second")).await.unwrap();
    assert_eq!(all(&second).await, entries(&[("key", "second")]));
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
    swap("value_envelope").await;
    assert_eq!(store.get(NS, b"other").await, Err(StoreError::Corrupt));
    swap("value_envelope").await;
    assert_eq!(
        store.get(NS, b"other").await.unwrap(),
        Some(b"other".to_vec())
    );
    swap("key_envelope").await;
    assert!(matches!(
        world.try_open(SELLER, app).await,
        Err(PersistenceError::CorruptOrMissing)
    ));

    sqlx::query("DELETE FROM seller_app_state")
        .execute(world.pool())
        .await
        .unwrap();
    let store = world.open(SELLER, app).await;
    store.commit(put("key", "value")).await.unwrap();
    sqlx::query("DELETE FROM seller_app_state")
        .execute(world.pool())
        .await
        .unwrap();
    assert_eq!(store.get(NS, b"key").await, Err(StoreError::Corrupt));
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

#[test]
fn a_paykit_app_joins_and_loads_after_a_restart() {
    with_large_stack(|| async {
        let world = World::new().await;
        let app = world.add_app(SELLER).await;
        let clock = Arc::new(TestClock::new(START_MS));
        let scopes = AppScopes::new().request().build().unwrap();
        let signer = TestSigner::at(
            TestIdentity::new(&Seeds::default(), "seller"),
            "https://seller-dispatch.example",
            Arc::clone(&clock),
            Arc::new(TestHomeserver::new()),
            ProtocolSpec {
                keyed_scopes: scopes.scopes.clone(),
                ..ProtocolSpec::default()
            },
        );
        let router = Arc::new(Router::new());
        router.add_dispatch(signer.origin(), signer.dispatch());
        let names = scopes.scopes.iter().map(String::as_str).collect::<Vec<_>>();
        let request = signer
            .approve(
                &signer.identity().app_keys("shop"),
                &AppSpec::new(&names).with_permissions(&scopes.permissions),
            )
            .unwrap();
        let app_id = request.keys.app_id_bytes();
        let open = async || -> AppEnv {
            let store: Arc<dyn StateStore> = Arc::new(
                SellerAppStore::open(
                    world.pool(),
                    Arc::clone(&world.crypto),
                    &creator(SELLER),
                    app,
                    client_namespace(&app_id),
                )
                .await
                .unwrap(),
            );
            let mut env = signer.env_with(Arc::clone(&store), Arc::clone(&router) as _);
            env.store = StoreHandle::blocking(store);
            env
        };
        let rail = Arc::new(FakeRail::with_clock(Arc::clone(&clock) as _));
        let timer = Arc::new(TestTimer(Arc::clone(&clock)));

        let mut joined = Paykit::join(
            open().await,
            PaykitConfig::default(),
            request,
            Arc::clone(&rail) as _,
            Arc::clone(&timer) as _,
        )
        .await
        .unwrap();
        joined.receive(None).await.unwrap();
        drop(joined);

        let mut loaded = Paykit::load(
            open().await,
            PaykitConfig::default(),
            app_id,
            rail as _,
            timer as _,
        )
        .await
        .unwrap();
        assert_eq!(loaded.identity(), signer.identity().public());
        loaded.receive(None).await.unwrap();
        drop(loaded);
        world.database.cleanup().await;
    });
}
