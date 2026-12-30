//! Keeping sellers' Paykit v0.2 apps open, and reading their feeds.
#![recursion_limit = "256"]

use std::{
    sync::{
        Arc, Mutex as StdMutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use paykit_sdk_v02::PaykitError;
use paykit_server::{
    application::setup_status::SetupStatus,
    bitcoin::{ObservationTarget, ObservedOutput},
    config::BitcoinNetwork,
    domain::locks::CreatorPubky,
    runtime::{PostgresDependency, Runtime},
    seller_app::SellerAppError,
    seller_connections::seller_status,
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_setup::SellerSetupError,
    workers::observer::{ElectrumPort, ObserverError},
};
use pubky_dispatch_client::{
    app::{Alarm, AppError},
    store::StoreError,
    transport::{BoxFuture, FirstSend, Request, Response, TimeoutClass, Transport, TransportError},
};
use pubky_dispatch_core::records::{IDENTITY_PATH, IdentityDoc};
use sellers::{SellerWallet, WAIT, World, as_time_passes, occupy, run, soon, until_held_back};
use sqlx::Executor as _;
use tokio::sync::Notify;
use uuid::Uuid;

#[path = "fixtures/sellers.rs"]
mod sellers;

/// Names the last opening of the app: each opening puts a new value there.
async fn opening(world: &World) -> Uuid {
    sqlx::query_scalar("SELECT writer FROM seller_apps")
        .fetch_one(world.database.pool())
        .await
        .unwrap()
}

/// What the Shop learns about the seller.
async fn status(world: &World, seller: &SellerWallet) -> SetupStatus {
    let status = seller_status(Arc::clone(&world.setups.feeds), false);
    status.status(&seller.creator).await
}

/// An Electrum server that knows of no payment. It can be away.
#[derive(Default)]
struct Electrum {
    away: AtomicBool,
}

#[async_trait]
impl ElectrumPort for Electrum {
    async fn observations(
        &self,
        _: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError> {
        if self.away.load(Ordering::SeqCst) {
            return Err(ObserverError::Unavailable);
        }
        Ok(Vec::new())
    }
}

/// Makes the last read of every feed a day old.
async fn let_a_day_pass(world: &World) {
    sqlx::query("UPDATE seller_apps SET read_at = read_at - INTERVAL '1 day'")
        .execute(world.database.pool())
        .await
        .unwrap();
}

#[test]
fn an_app_stays_open_until_it_is_idle() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        feeds.read(&seller.creator).await.unwrap();
        let first = opening(&world).await;
        feeds.close_idle(Duration::from_secs(60));
        feeds.read(&seller.creator).await.unwrap();
        assert_eq!(opening(&world).await, first);

        feeds.close_idle(Duration::ZERO);
        feeds.read(&seller.creator).await.unwrap();
        assert_ne!(opening(&world).await, first);
        world.database.cleanup().await;
    });
}

/// A way to a Dispatch that passes everything on.
struct OneWay(Arc<dyn Transport>);

impl Transport for OneWay {
    fn send(&self, request: Request) -> BoxFuture<'_, Result<Response, TransportError>> {
        self.0.send(request)
    }

    fn send_before<'a>(
        &'a self,
        request: Request,
        first: &'a FirstSend,
    ) -> BoxFuture<'a, Result<Response, TransportError>> {
        self.0.send_before(request, first)
    }

    fn limit_ms(&self, class: TimeoutClass) -> Option<u64> {
        self.0.limit_ms(class)
    }

    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        self.0.sleep(ms)
    }
}

#[test]
fn each_open_app_has_a_way_of_its_own_to_its_dispatch() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let mut other = world.seller("other", 1).await;
        world.connect(&mut other).await;
        let (made, shared) = (
            Arc::<StdMutex<Vec<Weak<OneWay>>>>::default(),
            world.dispatch.transport(),
        );
        let new_way = Arc::clone(&made);
        let feeds = Arc::new(SellerFeeds::new(world.host_opening(Arc::new(move || {
            let way = Arc::new(OneWay(Arc::clone(&shared)));
            new_way.lock().unwrap().push(Arc::downgrade(&way));
            Ok(way)
        }))));
        let held = || -> Vec<bool> {
            let made = made.lock().unwrap();
            made.iter().map(|way| way.upgrade().is_some()).collect()
        };

        feeds.read(&seller.creator).await.unwrap();
        feeds.read(&other.creator).await.unwrap();
        feeds.read(&seller.creator).await.unwrap();
        assert_eq!(held(), [true, true]);

        // A closed app lets go of its way, and the next one gets a new one.
        feeds.wait_until_sent().await;
        feeds.close_idle(Duration::ZERO);
        assert_eq!(held(), [false, false]);
        feeds.read(&seller.creator).await.unwrap();
        assert_eq!(held(), [false, false, true]);
        world.database.cleanup().await;
    });
}

#[test]
fn work_ends_before_the_next_begins_even_if_nobody_waits_for_it() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        let go_on = occupy(feeds, &seller).await;
        let mut next = Box::pin(feeds.read(&seller.creator));
        let early = tokio::time::timeout(Duration::from_millis(200), &mut next).await;
        assert!(early.is_err(), "the first work still uses the app");
        go_on.notify_one();
        next.await.unwrap();
        world.database.cleanup().await;
    });
}

#[test]
fn work_that_nobody_waits_for_any_more_does_not_begin() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        let go_on = occupy(feeds, &seller).await;
        let begun = Arc::new(AtomicBool::new(false));
        let left = feeds.with(&seller.creator, {
            let begun = Arc::clone(&begun);
            move |_| {
                begun.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }
        });
        let left = tokio::time::timeout(Duration::from_millis(200), left).await;
        assert!(left.is_err(), "the first work still uses the app");
        go_on.notify_one();
        feeds.read(&seller.creator).await.unwrap();
        assert!(!begun.load(Ordering::SeqCst));
        world.database.cleanup().await;
    });
}

#[test]
fn work_does_not_begin_once_the_server_stops_or_has_lost_its_database() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        for end in [Runtime::begin_shutdown, Runtime::suspend_admission] {
            let postgres = PostgresDependency::new(world.database.pool().clone());
            let runtime = Arc::new(Runtime::new(Arc::new(postgres), 1));
            let feeds = SellerFeeds::new(world.host()).with_runtime_for_test(Arc::clone(&runtime));
            let feeds = &Arc::new(feeds);
            let go_on = occupy(feeds, &seller).await;
            let mut next = Box::pin(feeds.read(&seller.creator));
            let early = tokio::time::timeout(Duration::from_millis(200), &mut next).await;
            assert!(early.is_err(), "the first work still uses the app");
            end(&runtime);
            go_on.notify_one();
            assert!(matches!(next.await, Err(SellerFeedError::Stopped)));
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_app_whose_use_panicked_is_opened_again() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        feeds.read(&seller.creator).await.unwrap();
        let first = opening(&world).await;
        let panicked = feeds.with(&seller.creator, |_| -> BoxFuture<'_, Result<(), _>> {
            Box::pin(async { panic!("the work fails") })
        });
        assert!(matches!(panicked.await, Err(SellerFeedError::Stopped)));

        feeds.read(&seller.creator).await.unwrap();
        assert_ne!(opening(&world).await, first);
        world.database.cleanup().await;
    });
}

#[test]
fn a_new_link_leaves_an_app_in_use_alone() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        let (started, go_on) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let work = feeds.with(&seller.creator, {
            let (started, go_on) = (Arc::clone(&started), Arc::clone(&go_on));
            move |paykit| {
                Box::pin(async move {
                    started.notify_one();
                    go_on.notified().await;
                    Ok(paykit.payee_activity().await?.len())
                })
            }
        });
        // Anyone can ask for the seller's setup page, also while the app sends a request.
        let ask = async {
            started.notified().await;
            let before = opening(&world).await;
            world.begin(Some(&seller.creator)).await;
            assert_eq!(opening(&world).await, before);
            go_on.notify_one();
        };
        let (worked, ()) = tokio::join!(work, ask);
        assert_eq!(worked.unwrap(), 0);
        world.database.cleanup().await;
    });
}

#[test]
fn an_open_app_goes_on_after_a_reconnect() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        feeds.read(&seller.creator).await.unwrap();
        let first = opening(&world).await;

        world.connect_again(&mut seller).await;
        feeds.read(&seller.creator).await.unwrap();
        assert_ne!(opening(&world).await, first);
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_who_removed_the_app_has_to_connect_again() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        let feeds = &world.setups.feeds;
        let unknown = feeds.read(&seller.creator).await;
        assert!(matches!(unknown, Err(SellerFeedError::ReconnectRequired)));

        world.connect(&mut seller).await;
        let (id, _) = world.apps().await[0].clone();
        seller.remove(world.app_id(id).await).await;
        assert_eq!(status(&world, &seller).await, SetupStatus::Ready);
        // Following the feed ends by itself.
        feeds.follow(&seller.creator).await;
        assert_eq!(world.apps().await, [(id, "ended".to_owned())]);
        assert_eq!(
            status(&world, &seller).await,
            SetupStatus::ReconnectRequired
        );
        let removed = feeds.read(&seller.creator).await;
        assert!(matches!(removed, Err(SellerFeedError::ReconnectRequired)));

        world.connect_again(&mut seller).await;
        feeds.read(&seller.creator).await.unwrap();
        assert_ne!(world.assert_one_working_app().await, id);
        world.database.cleanup().await;
    });
}

#[test]
fn an_app_that_is_lost_before_it_has_joined_has_ended() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        // The app's record, with which it joins, doesn't reach the Dispatch.
        let mut setup = world.begin(None).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("POST", "/ops");
        let failed = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(failed, Err(SellerSetupError::Unavailable));
        let (id, stage) = world.apps().await[0].clone();
        assert_eq!(stage, "approved");
        assert_eq!(status(&world, &seller).await, SetupStatus::Unavailable);

        seller.remove(world.app_id(id).await).await;
        let feeds = &world.setups.feeds;
        feeds.resume().await.unwrap();
        assert_eq!(world.apps().await, [(id, "ended".to_owned())]);
        assert_eq!(feeds.resume().await.unwrap(), 0);
        assert_eq!(
            status(&world, &seller).await,
            SetupStatus::ReconnectRequired
        );

        world.connect_again(&mut seller).await;
        assert_ne!(world.assert_one_working_app().await, id);
        world.database.cleanup().await;
    });
}

/// `error` while a batch that the app keeps goes out again.
fn kept(error: AppError) -> AppError {
    AppError::Kept {
        batch_id: [7; 16],
        error: Box::new(error),
    }
}

/// Fails a use of the app with `error`.
async fn fail(
    feeds: &Arc<SellerFeeds>,
    seller: &SellerWallet,
    error: impl Into<SellerAppError>,
) -> SellerFeedError {
    let error = error.into();
    let failed = feeds.with(&seller.creator, |_| -> BoxFuture<'_, Result<(), _>> {
        Box::pin(async { Err(error) })
    });
    failed.await.unwrap_err()
}

#[test]
fn what_ends_the_use_of_an_app_does_so_also_from_a_batch_it_has_kept() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        let (id, _) = world.apps().await[0].clone();

        // The store takes nothing more, so the app is opened again. It can also fail while the app
        // notes that a credit waits for room at the Dispatch.
        let lost = || AppError::Store(StoreError::Unknown);
        let no_notice = PaykitError::SettlementNoticeUnavailable {
            bucket: 0,
            submission: Box::new(kept(AppError::Transport(TransportError::Timeout))),
            storage: Box::new(PaykitError::Client(lost())),
        };
        for closed in [PaykitError::Client(kept(lost())), no_notice] {
            feeds.read(&seller.creator).await.unwrap();
            let first = opening(&world).await;
            fail(feeds, &seller, closed.clone()).await;
            feeds.read(&seller.creator).await.unwrap();
            assert_ne!(opening(&world).await, first, "{closed}");
        }

        // This version can't read the app's state.
        for unreadable in [StoreError::Corrupt.into(), kept(StoreError::Corrupt.into())] {
            let failed = fail(feeds, &seller, unreadable).await;
            assert!(matches!(failed, SellerFeedError::ReconnectRequired));
            assert_eq!(feeds.unusable(), 1);
            let told = status(&world, &seller).await;
            assert_eq!(told, SetupStatus::ReconnectRequired);
            assert_eq!(world.apps().await, [(id, "ready".to_owned())]);
            // The server doesn't look again every minute, because that makes no state readable.
            feeds.read_quiet_sellers().await.unwrap();
            assert_eq!(feeds.unusable(), 1);
            feeds.read(&seller.creator).await.unwrap();
            assert_eq!(feeds.unusable(), 0);
        }

        let alarm = kept(AppError::Alarm(Alarm::Equivocation { version: 1 }));
        let failed = fail(feeds, &seller, alarm).await;
        assert!(matches!(failed, SellerFeedError::ReconnectRequired));
        assert_eq!(world.apps().await, [(id, "ended".to_owned())]);
        world.database.cleanup().await;
    });
}

/// The seller has renewed the app themselves, with rights that are of no use to it.
#[test]
fn a_seller_whose_app_has_a_certificate_that_paykit_refuses_has_to_connect_again() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        let (id, _) = world.apps().await[0].clone();
        let label = world.stored(&seller.creator).await.unwrap().label.unwrap();
        let rights = vec![format!("paykit_request:{label}")];
        seller.set_rights(world.app_id(id).await, rights).await;

        for _ in 0..2 {
            let (finished, _) = feeds.read(&seller.creator).await.unwrap();
            assert!(!finished);
            let told = status(&world, &seller).await;
            assert_eq!(told, SetupStatus::ReconnectRequired);
            // A use that goes well with this certificate changes nothing.
            feeds.close_idle(Duration::ZERO);
            let used = feeds.with(&seller.creator, |_| Box::pin(async { Ok(()) }));
            used.await.unwrap();
            let told = status(&world, &seller).await;
            assert_eq!(told, SetupStatus::ReconnectRequired);
        }

        world.connect_again(&mut seller).await;
        assert_eq!(status(&world, &seller).await, SetupStatus::Ready);
        assert_eq!(world.assert_one_working_app().await, id);
        world.database.cleanup().await;
    });
}

/// The seller has renewed the app themselves. Selling takes the three rights that the server asks
/// for, and more of them are no trouble.
#[test]
fn a_seller_whose_app_has_no_right_to_sell_has_to_connect_again() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        let (id, _) = world.apps().await[0].clone();
        let app = world.app_id(id).await;
        let label = world.stored(&seller.creator).await.unwrap().label.unwrap();
        let to_sell = format!("paykit_request:{label}");
        let (settlements, contacts) = ("paykit_settlements", "paykit_contacts");
        let gone = SetupStatus::ReconnectRequired;
        for (rights, expected) in [
            (&[settlements, contacts][..], gone),
            (&[&to_sell, settlements, contacts], SetupStatus::Ready),
            (&["paykit_request:other", settlements, contacts], gone),
            (
                &["paykit_request", settlements, contacts],
                SetupStatus::Ready,
            ),
            (&[&to_sell, contacts], gone),
            (
                &[&to_sell, settlements, contacts, "paykit_manage_contacts"],
                SetupStatus::Ready,
            ),
            (&[&to_sell, settlements], gone),
        ] {
            let certified = rights.iter().map(ToString::to_string).collect();
            seller.set_rights(app, certified).await;
            // The app takes its new certificate with this read and asks for keys that it lacks, and has
            // read to the end with the next.
            feeds.read(&seller.creator).await.unwrap();
            seller.answer_apps().await;
            let (finished, _) = feeds.read(&seller.creator).await.unwrap();
            let told = status(&world, &seller).await;
            let sells = expected == SetupStatus::Ready;
            assert_eq!((finished, told), (sells, expected), "{rights:?}");
        }
        assert_eq!(world.apps().await, [(id, "ready".to_owned())]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_removed_app_is_no_longer_one_with_a_refused_certificate() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        let (id, _) = world.apps().await[0].clone();
        let app = world.app_id(id).await;
        let label = world.stored(&seller.creator).await.unwrap().label.unwrap();
        let rights = vec![format!("paykit_request:{label}")];
        seller.set_rights(app, rights).await;
        feeds.read(&seller.creator).await.unwrap();
        assert_eq!(feeds.unusable(), 1);

        // The first look finds out, and the second one knows.
        seller.remove(app).await;
        for _ in 0..2 {
            feeds.read_quiet_sellers().await.unwrap();
            assert_eq!(world.apps().await, [(id, "ended".to_owned())]);
            assert_eq!(feeds.unusable(), 0);
        }
        let told = status(&world, &seller).await;
        assert_eq!(told, SetupStatus::ReconnectRequired);
        world.database.cleanup().await;
    });
}

/// The seller takes the right to sell from the app right after they have renewed it. No order is open
/// that would find that out.
#[test]
fn a_renewal_that_finds_the_app_unable_to_sell_says_so_at_once() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let mut setup = world.begin(Some(&seller.creator)).await;
        world.answer(&mut seller, &setup).await;
        seller.take_right_to_sell().await;
        assert_eq!(status(&world, &seller).await, SetupStatus::Ready);

        let failed = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(failed, Err(SellerSetupError::Unavailable));
        let told = status(&world, &seller).await;
        assert_eq!(told, SetupStatus::ReconnectRequired);
        world.database.cleanup().await;
    });
}

/// The seller removes the app right after they have renewed it. No order is open that would find
/// that out.
#[test]
fn a_renewal_that_finds_the_app_removed_ends_it() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let (id, _) = world.apps().await[0].clone();
        let mut setup = world.begin(Some(&seller.creator)).await;
        world.answer(&mut seller, &setup).await;
        seller.remove(world.app_id(id).await).await;
        assert_eq!(status(&world, &seller).await, SetupStatus::Ready);

        // As long as the database can't record that, the setup is worth another try.
        let run = async |sql| world.database.pool().execute(sql).await.unwrap();
        run(
            "CREATE FUNCTION fail() RETURNS TRIGGER LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'the app does not end'; END $$;
             CREATE TRIGGER fail BEFORE UPDATE ON seller_apps
             FOR EACH ROW WHEN (NEW.stage = 'ended') EXECUTE FUNCTION fail()",
        )
        .await;
        let failed = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(failed, Err(SellerSetupError::Unavailable));
        assert_eq!(world.apps().await, [(id, "ready".to_owned())]);

        run("DROP TRIGGER fail ON seller_apps").await;
        let failed = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(failed, Err(SellerSetupError::AlreadyUsed));
        assert_eq!(world.apps().await, [(id, "ended".to_owned())]);
        let told = status(&world, &seller).await;
        assert_eq!(told, SetupStatus::ReconnectRequired);

        world.connect_again(&mut seller).await;
        assert_ne!(world.assert_one_working_app().await, id);
        world.database.cleanup().await;
    });
}

/// Nobody knows whether a commit went through whose connection broke, so the store takes nothing
/// more. The use can end well all the same.
#[test]
fn an_app_whose_store_has_closed_is_opened_again() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        feeds.read(&seller.creator).await.unwrap();
        let first = opening(&world).await;

        // The app stores the certificate that it reads.
        let app = seller.app();
        let expiry = world.dispatch.now_ms() + 24 * 60 * 60 * 1_000;
        seller.set_expiry(app, expiry).await;
        let mut hold = world.database.pool().begin().await.unwrap();
        sqlx::query("SELECT 1 FROM seller_apps FOR UPDATE")
            .execute(&mut *hold)
            .await
            .unwrap();
        let used = feeds.with(&seller.creator, |paykit| {
            Box::pin(async move {
                Box::pin(paykit.receive(None)).await.unwrap_err();
                Ok(())
            })
        });
        let (used, ()) = tokio::join!(used, async {
            break_waiting_connection(&world).await;
            hold.commit().await.unwrap();
        });
        used.unwrap();

        feeds.read(&seller.creator).await.unwrap();
        assert_ne!(opening(&world).await, first);
        world.database.cleanup().await;
    });
}

/// Ends the only connection that waits for a lock.
async fn break_waiting_connection(world: &World) {
    let broken = async {
        loop {
            let broken: Option<bool> = sqlx::query_scalar(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                 WHERE datname = current_database() AND wait_event_type = 'Lock'",
            )
            .fetch_optional(world.database.pool())
            .await
            .unwrap();
            if broken.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let broken = tokio::time::timeout(Duration::from_secs(30), broken).await;
    broken.expect("a connection waits for a lock");
}

#[test]
fn an_app_with_an_expired_certificate_goes_on_after_a_reconnect() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        let (id, _) = world.apps().await[0].clone();
        let expiry = world.dispatch.now_ms() + 60_000;
        seller.set_expiry(world.app_id(id).await, expiry).await;
        feeds.read(&seller.creator).await.unwrap();

        world.dispatch.advance_ms(60_001);
        let expired = feeds.read(&seller.creator).await;
        assert!(matches!(expired, Err(SellerFeedError::ReconnectRequired)));
        assert_eq!(world.apps().await, [(id, "ended".to_owned())]);
        assert_eq!(
            status(&world, &seller).await,
            SetupStatus::ReconnectRequired
        );

        // The seller still has the app, so it gets a new certificate.
        world.connect_again(&mut seller).await;
        assert_eq!(world.apps().await, [(id, "ready".to_owned())]);
        assert_eq!(status(&world, &seller).await, SetupStatus::Ready);
        feeds.read(&seller.creator).await.unwrap();
        world.database.cleanup().await;
    });
}

#[test]
fn a_quiet_seller_is_read_once_a_day() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let mut other = world.seller("other", 1).await;
        world.connect(&mut other).await;
        let feeds = &world.setups.feeds;
        let due = async || feeds.host().apps().unread_for_a_day().await.unwrap().len();
        assert_eq!(due().await, 0);
        let_a_day_pass(&world).await;
        assert_eq!(due().await, 2);

        // One seller's Dispatch fails, which doesn't hold up the other seller.
        world.dispatch.unreachable("GET", "/feed");
        feeds.read_quiet_sellers().await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_eq!(due().await, 1);
        feeds.read_quiet_sellers().await.unwrap();
        assert_eq!(due().await, 0);

        // A feed that can't be read to its end yet stays due.
        let_a_day_pass(&world).await;
        world.lose_account(&seller, true).await;
        feeds.read_quiet_sellers().await.unwrap();
        assert_eq!(due().await, 1);
        world.lose_account(&seller, false).await;
        feeds.read_quiet_sellers().await.unwrap();
        assert_eq!(due().await, 0);
        world.database.cleanup().await;
    });
}

#[test]
fn a_quiet_seller_whose_dispatch_hangs_holds_up_no_other() {
    run(async |world| {
        for (index, name) in ["first", "second"].into_iter().enumerate() {
            let mut seller = world.seller(name, index as u32).await;
            world.connect(&mut seller).await;
        }
        let_a_day_pass(&world).await;
        world.dispatch.hold_back_next("GET", "/feed");
        let feeds = &world.setups.feeds;
        let read = tokio::time::timeout(Duration::from_secs(60), feeds.read_quiet_sellers());
        read.await.expect("it takes too long").unwrap();
        let due = feeds.host().apps().unread_for_a_day().await.unwrap();
        assert_eq!(due.len(), 1);
        world.dispatch.let_go();
        world.database.cleanup().await;
    });
}

/// Whether an error says that the seller's Dispatch gave no answer.
fn is_unanswered<T>(read: &Result<T, SellerFeedError>) -> bool {
    matches!(
        read,
        Err(SellerFeedError::App(SellerAppError::Paykit(
            PaykitError::Client(AppError::Transport(_))
        )))
    )
}

/// Everything that reads the seller's feed. The last one goes on for ever.
fn reads<'a>(
    feeds: &'a Arc<SellerFeeds>,
    creator: &'a CreatorPubky,
) -> [(&'static str, BoxFuture<'a, ()>); 3] {
    let read = async { drop(feeds.read(creator).await) };
    let daily_read = async { feeds.read_quiet_sellers().await.unwrap() };
    [
        ("a read", Box::pin(read)),
        ("the daily read", Box::pin(daily_read)),
        ("a reader", Box::pin(feeds.follow(creator))),
    ]
}

/// Once a seller's Dispatch has given no answer, a read first asks it for one without the app.
#[test]
fn nobody_waits_for_a_read_of_a_dispatch_that_does_not_answer() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let (feeds, creator) = (&world.setups.feeds, &seller.creator);
        for (name, read) in reads(feeds, creator) {
            let_a_day_pass(&world).await;
            world.dispatch.unreachable("GET", "/feed");
            assert!(is_unanswered(&feeds.read(creator).await), "{name}");
            world.dispatch.hold_back("GET", "/feed");
            let used = async {
                until_held_back(&world).await;
                feeds.with(creator, |_| Box::pin(async { Ok(()) })).await
            };
            tokio::select! {
                () = read => panic!("{name} can't end yet"),
                used = soon(name, used) => used.unwrap(),
            }
            world.dispatch.let_go();
            let read = as_time_passes(&world, feeds.read(creator));
            soon(name, read).await.unwrap();
        }
        world.database.cleanup().await;
    });
}

/// It gives none to somebody whose use of the app these reads wait for.
#[test]
fn nobody_waits_for_a_read_that_waited_while_the_dispatch_fell_silent() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let (feeds, creator) = (&world.setups.feeds, &seller.creator);
        for (name, read) in reads(feeds, creator) {
            let_a_day_pass(&world).await;
            let (began, failed, go_on) = <(Arc<Notify>, Arc<Notify>, Arc<Notify>)>::default();
            let earlier_use = feeds.with(creator, {
                let (began, failed, go_on) = (began.clone(), failed.clone(), go_on.clone());
                move |paykit| {
                    Box::pin(async move {
                        began.notify_one();
                        go_on.notified().await;
                        let read = Box::pin(paykit.receive(None)).await;
                        failed.notify_one();
                        go_on.notified().await;
                        read?;
                        Ok(())
                    })
                }
            });
            let used = async {
                feeds.wait_until_needed(creator).await;
                world.dispatch.unreachable("GET", "/feed");
                go_on.notify_one();
                failed.notified().await;
                world.dispatch.hold_back("GET", "/feed");
                go_on.notify_one();
                feeds.with(creator, |_| Box::pin(async { Ok(()) })).await
            };
            let used = soon(name, async { tokio::join!(earlier_use, used) });
            let read = async {
                began.notified().await;
                read.await;
                std::future::pending::<()>().await;
            };
            let (failed, used) = tokio::select! {
                () = read => unreachable!("it never ends"),
                used = used => used,
            };
            assert!(is_unanswered(&failed), "{name}");
            used.unwrap();
            world.dispatch.let_go();
            let read = as_time_passes(&world, feeds.read(creator));
            soon(name, read).await.unwrap();
        }
        world.database.cleanup().await;
    });
}

/// That one question decides, unless the seller's account has left this Dispatch.
#[test]
fn a_read_of_a_dispatch_that_does_not_answer_ends_with_the_question() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let (feeds, creator) = (&world.setups.feeds, &seller.creator);
        let unreachable = || world.dispatch.unreachable("GET", "/feed");
        unreachable();
        assert!(is_unanswered(&feeds.read(creator).await));
        unreachable();
        unreachable();
        assert!(is_unanswered(&feeds.read(creator).await));
        assert_eq!(world.dispatch.faults_left(), 1);

        let identity = feeds.with(creator, |paykit| {
            Box::pin(async move { Ok(paykit.app().own_identity().clone()) })
        });
        let mut identity = identity.await.unwrap().next_base().unwrap();
        identity.version += 1;
        identity.generation += 1;
        let identity = IdentityDoc::sign(seller.identity.key(), identity).unwrap();
        let file = serde_json::to_vec(identity.signed()).unwrap();
        let files = world.dispatch.files();
        files.put(seller.identity.public(), IDENTITY_PATH, file);
        unreachable();
        assert!(feeds.read(creator).await.is_err());
        assert_eq!(world.dispatch.faults_left(), 0);
        world.database.cleanup().await;
    });
}

#[test]
fn an_app_is_open_for_its_daily_read_only_as_long_as_that_takes() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        for was_open in [false, true] {
            if was_open {
                feeds.read(&seller.creator).await.unwrap();
            }
            let_a_day_pass(&world).await;
            feeds.read_quiet_sellers().await.unwrap();
            let daily = opening(&world).await;
            feeds.read(&seller.creator).await.unwrap();
            assert_eq!(opening(&world).await == daily, was_open);
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_app_open_in_two_servers_answers_only_in_the_later_one() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let first = &world.setups.feeds;
        let second = &Arc::new(SellerFeeds::new(first.host().clone()));
        let sales = async |feeds: &Arc<SellerFeeds>| {
            let sales = feeds.with(&seller.creator, |paykit| {
                Box::pin(async move { Ok(paykit.payee_activity().await?) })
            });
            sales.await.map(|sales| sales.len())
        };
        assert_eq!(sales(first).await.unwrap(), 0);
        assert_eq!(sales(second).await.unwrap(), 0);
        // Reads alone tell the first server nothing of the second one.
        assert!(matches!(sales(first).await, Err(SellerFeedError::App(_))));
        // It opens the app again, which shuts out the second one.
        assert_eq!(sales(first).await.unwrap(), 0);
        assert!(matches!(sales(second).await, Err(SellerFeedError::App(_))));
        world.database.cleanup().await;
    });
}

#[test]
fn a_server_that_is_out_of_date_doesnt_end_the_app() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let (id, _) = world.apps().await[0].clone();
        let first = &world.setups.feeds;
        first.read(&seller.creator).await.unwrap();
        let second = &Arc::new(SellerFeeds::new(first.host().clone()));
        let new_key = second.with(&seller.creator, |paykit| {
            Box::pin(async move { Ok(paykit.app_mut().rotate().await?) })
        });
        assert!(new_key.await.unwrap());
        let opened = opening(&world).await;

        // The app in the first server didn't make this key, so it raises the alarm.
        let refused = first.read(&seller.creator).await.map(|_| ());
        assert_eq!(world.apps().await, [(id, "ready".to_owned())]);
        assert!(
            matches!(
                refused,
                Err(SellerFeedError::App(SellerAppError::Paykit(
                    PaykitError::Client(AppError::Store(StoreError::InUse))
                )))
            ),
            "{refused:?}"
        );
        second.read(&seller.creator).await.unwrap();
        assert_eq!(opening(&world).await, opened);
        world.database.cleanup().await;
    });
}

#[test]
fn a_setup_can_go_on_after_another_server_used_the_app() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let (id, _) = world.apps().await[0].clone();
        let second = Arc::new(SellerFeeds::new(world.host()));
        let mut setup = world.begin(Some(&seller.creator)).await;
        world.answer(&mut seller, &setup).await;
        // The renewal has already reached the app when the setup goes on.
        second.read(&seller.creator).await.unwrap();
        second.close_idle(Duration::ZERO);

        // The app in the first server didn't make this key, so it raises the alarm.
        world.dispatch.hold_back_next("GET", "/feed");
        let (connected, ()) = tokio::join!(world.setups.complete(&mut setup, WAIT), async {
            while world.dispatch.held_back_now() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let new_key = second.with(&seller.creator, |paykit| {
                Box::pin(async move { Ok(paykit.app_mut().rotate().await?) })
            });
            assert!(new_key.await.unwrap());
            world.dispatch.let_go();
        });
        assert_eq!(connected, Err(SellerSetupError::Unavailable));

        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));
        assert_eq!(world.apps().await, [(id, "ready".to_owned())]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_server_that_is_out_of_date_doesnt_bring_an_app_back() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let (id, _) = world.apps().await[0].clone();
        let (first, second) = (world.host(), world.host());
        let app = first.apps().load(id).await.unwrap();
        let (_, connecting) = Box::pin(first.open(&app)).await.unwrap();
        let (_, ending) = Box::pin(second.open(&app)).await.unwrap();
        assert!(ending.end().await.unwrap());

        let connected = first.apps().connected(&app, &connecting, &[], true, 0);
        assert!(!connected.await.unwrap());
        assert_eq!(world.apps().await, [(id, "ended".to_owned())]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_state_of_another_version_only_asks_the_seller_to_connect_again() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        let (id, _) = world.apps().await[0].clone();
        world.write_other_version(id).await;

        let refused = feeds.read(&seller.creator).await;
        assert!(matches!(refused, Err(SellerFeedError::ReconnectRequired)));
        assert_eq!(feeds.unusable(), 1);
        assert_eq!(feeds.resume().await.unwrap(), 0);
        assert_eq!(
            status(&world, &seller).await,
            SetupStatus::ReconnectRequired
        );
        // Not recorded, so that the version before this one still finds a working app.
        assert_eq!(world.apps().await, [(id, "ready".to_owned())]);

        // A renewal doesn't help this app, so the link asks for a new one. It has the same label, so
        // the seller removes the old one before they approve it.
        let mut setup = world.begin(Some(&seller.creator)).await;
        seller.remove(world.app_id(id).await).await;
        let connected = world.approve(&mut seller, &mut setup).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));
        feeds.read(&seller.creator).await.unwrap();
        assert_eq!(feeds.unusable(), 0);
        assert_eq!(status(&world, &seller).await, SetupStatus::Ready);
        world.database.cleanup().await;
    });
}

#[test]
fn an_unreadable_app_is_forgotten_once_the_seller_has_approved_another_one() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let feeds = &world.setups.feeds;
        let (id, _) = world.apps().await[0].clone();
        world.write_other_version(id).await;
        let refused = feeds.read(&seller.creator).await;
        assert!(matches!(refused, Err(SellerFeedError::ReconnectRequired)));
        assert_eq!(feeds.unusable(), 1);

        // The seller never shares the account with the new app, so it doesn't join.
        let mut setup = world.begin(Some(&seller.creator)).await;
        seller.remove(world.app_id(id).await).await;
        world.approve_only(&mut seller, &setup).await;
        world.dispatch.advance_ms(1_000);
        let connected = world
            .setups
            .complete(&mut setup, Duration::from_millis(300));
        assert_eq!(connected.await, Ok(None));
        assert_ne!(world.apps().await[0].0, id);
        feeds.read_quiet_sellers().await.unwrap();
        assert_eq!(feeds.unusable(), 0);
        world.database.cleanup().await;
    });
}

/// That doesn't make it readable.
#[test]
fn an_unreadable_app_that_was_unread_for_a_day_is_not_opened_again_and_again() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        world.write_other_version(world.apps().await[0].0).await;
        let_a_day_pass(&world).await;
        let feeds = Arc::new(SellerFeeds::new(world.host()));
        feeds.read_quiet_sellers().await.unwrap();
        assert_eq!(feeds.unusable(), 1);
        let first = opening(&world).await;
        feeds.read_quiet_sellers().await.unwrap();
        assert_eq!(opening(&world).await, first);
        world.database.cleanup().await;
    });
}

#[test]
fn an_unreadable_app_is_found_also_after_trouble_with_the_database_at_the_start() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        world.write_other_version(world.apps().await[0].0).await;
        let feeds = Arc::new(SellerFeeds::new(world.host()));
        let pool = world.database.pool();
        pool.execute("ALTER TABLE seller_apps RENAME TO away")
            .await
            .unwrap();
        let found = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(feeds.unusable(), 0);
            pool.execute("ALTER TABLE away RENAME TO seller_apps")
                .await
                .unwrap();
            while feeds.unusable() == 0 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        // Before the apps that haven't been read for a day are looked for again.
        let found = tokio::time::timeout(Duration::from_secs(40), found);
        tokio::select! {
            () = feeds.keep_up() => {}
            found = found => found.expect("the app was tried again"),
        }
        world.database.cleanup().await;
    });
}

/// The seller takes the right to sell from it before the server has gone on with it.
#[test]
fn a_new_app_that_cannot_sell_asks_the_seller_for_as_long_as_it_waits() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        seller.remove(seller.app()).await;
        let mut setup = world.begin(Some(&seller.creator)).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.lose_answer("POST", "/ops");
        let approved = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(approved, Err(SellerSetupError::Unavailable));
        assert_eq!(world.dispatch.faults_left(), 0);
        seller.take_right_to_sell().await;

        let feeds = &world.setups.feeds;
        assert_eq!(feeds.resume().await.unwrap(), 1);
        for _ in 0..2 {
            let told = status(&world, &seller).await;
            assert_eq!(told, SetupStatus::ReconnectRequired);
            feeds.read_quiet_sellers().await.unwrap();
        }
        assert_eq!(feeds.unusable(), 1);
        assert_eq!(world.apps().await[0].1, "approved");
        world.database.cleanup().await;
    });
}

/// That the app before it can't be read says nothing about the one that takes its place.
#[test]
fn a_new_app_that_cannot_join_yet_is_not_taken_for_the_one_before() {
    run(async |mut world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let (id, _) = world.apps().await[0].clone();
        world.write_other_version(id).await;
        let electrum = Arc::<Electrum>::default();
        let feeds = SellerFeeds::new(world.host());
        let feeds = feeds.with_chain(Arc::clone(&electrum) as _, BitcoinNetwork::Regtest);
        world.setups.feeds = Arc::new(feeds);
        let refused = world.setups.feeds.read(&seller.creator).await;
        assert!(matches!(refused, Err(SellerFeedError::ReconnectRequired)));

        electrum.away.store(true, Ordering::SeqCst);
        let mut first = world.begin(Some(&seller.creator)).await;
        seller.remove(world.app_id(id).await).await;
        let approved = world.approve(&mut seller, &mut first).await;
        assert_eq!(approved, Err(SellerSetupError::Unavailable));
        let told = status(&world, &seller).await;
        let mut second = world.begin(Some(&seller.creator)).await;
        electrum.away.store(false, Ordering::SeqCst);
        let connected = world.approve(&mut seller, &mut second).await;
        // The new app joins without the seller, and the second link renews it.
        assert_eq!(
            (told, connected),
            (SetupStatus::Unavailable, Ok(Some(seller.creator.clone())))
        );
        assert_eq!(status(&world, &seller).await, SetupStatus::Ready);
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}
