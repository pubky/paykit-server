//! Keeping the sellers' finished payments on their own Homeservers, without anybody waiting for one.
#![recursion_limit = "256"]

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use axum::http::StatusCode;
use histories::{
    Door, History, OwnHomeservers, Trouble, begin_history, grant, move_payment, until,
};
use orders::{
    HOUR, Orders, ask, assert_one_receipt, end_payment_at, hold_up_receipt, invoices, lock,
    locks_usdt_order, market, now, owed, pass_pause, pay_with, receipted, references, shop_order,
    usdt_order, waiting, write_record,
};
use paykit_lib_v02::records::{ActivityRecord, ActivitySide, StoredMessage};
use paykit_sdk_v02::{Paykit, PaymentEndpointIdentifier};
use paykit_server::{
    bitkit_claim::AuthRequest,
    domain::{
        locks::CreatorPubky, payment_request_lifecycle::PaymentRequestLifecycleState,
        receiving::USDT_ENDPOINT,
    },
    seller_feeds::{SellerFeedError, SellerFeeds},
    setup_orchestration::{CompanionRelay, CompanionRelayError},
    usdt::ProvenTransfer,
    usdt_proof::signed_by,
};
use pubky_dispatch_core::message::new_msg_id;
use running::Running;
use sellers::{Buyer, SellerWallet, WAIT, World, occupy, read_all, run, soon, wait_for_grant};
use serde_json::{Map, Value};
use tokio::{sync::Notify, time::timeout};
use usdt::{
    Account, Arbitrum, BitkitRail, PRICE, Transfer, account_of, credit_in, look, record_of, report,
    report_transfer, request_of, seen,
};
use uuid::Uuid;

mod common;
#[path = "fixtures/histories.rs"]
mod histories;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/running.rs"]
mod running;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/usdt.rs"]
mod usdt;

const MINUTE_MS: u64 = 60_000;
/// The pause after a run that has done everything. It doubles with each one that fails.
const PAUSE_MS: u64 = 10 * MINUTE_MS;
const LONGEST_PAUSE_MS: u64 = 24 * 60 * MINUTE_MS;
/// How old a payment is before Paykit moves it, and more.
const MOVED_AFTER_MS: u64 = 31 * 24 * 60 * MINUTE_MS;
/// How long the server waits for the grant of a seller who has connected.
const GRANT_MS: u64 = 5 * MINUTE_MS;
/// More sellers than a test has.
const ALL: usize = 100;
/// Longer than any test waits for a Homeserver.
const LONG: Duration = Duration::from_secs(600);
const SHORT: Duration = Duration::from_millis(300);
/// What nobody has to wait for is there much sooner.
const SOON: Duration = Duration::from_secs(20);

/// The server, with the sellers' own Homeservers.
struct Keeper {
    feeds: Arc<SellerFeeds>,
    homeservers: Arc<OwnHomeservers>,
}

impl Keeper {
    /// The world's server is this one from now on. It is at the Homeservers of so many sellers at
    /// once, and each has this long for an answer.
    fn begin(world: &mut World, at_once: usize, answer: Duration) -> Self {
        let homeservers = OwnHomeservers::new(world);
        let keeper = Self::with(world, &homeservers, at_once, answer);
        world.setups.feeds = Arc::clone(&keeper.feeds);
        keeper
    }

    fn with(
        world: &World,
        homeservers: &Arc<OwnHomeservers>,
        at_once: usize,
        answer: Duration,
    ) -> Self {
        let host = world.host_keeping(Arc::new(Door(Arc::clone(homeservers))));
        let feeds = SellerFeeds::new(host).with_histories_for_test(at_once, answer);
        Self {
            feeds: Arc::new(feeds),
            homeservers: Arc::clone(homeservers),
        }
    }

    /// A connected seller, some of whose payments have moved. The server hasn't looked yet.
    async fn seller(&self, world: &World, name: &str, account: u32) -> (SellerWallet, History) {
        let mut seller = world.seller(name, account).await;
        world.connect(&mut seller).await;
        let history = begin_history(world, &self.feeds, &seller).await;
        grant(self.feeds.host(), &seller).await;
        (seller, history)
    }

    /// Reads every seller's feed, as the server does once a day.
    async fn read_all(&self, world: &World) {
        let_a_day_pass(world).await;
        self.feeds.read_quiet_sellers().await.unwrap();
    }

    /// The same, until everything is done at the Homeservers that began with it.
    async fn read_all_and_keep(&self, world: &World) {
        self.read_all(world).await;
        let kept = timeout(SOON, self.feeds.wait_until_kept()).await;
        assert!(kept.is_ok(), "the server is done at the Homeservers");
    }
}

/// Makes the last read of every feed a day old.
async fn let_a_day_pass(world: &World) {
    sqlx::query("UPDATE seller_apps SET read_at = read_at - INTERVAL '1 day'")
        .execute(world.database.pool())
        .await
        .unwrap();
}

/// Whether the server has read a feed since [`let_a_day_pass`].
async fn is_read(world: &World) -> bool {
    sqlx::query_scalar(
        "SELECT COALESCE(BOOL_OR(read_at > NOW() - INTERVAL '1 hour'), FALSE) FROM seller_apps",
    )
    .fetch_one(world.database.pool())
    .await
    .unwrap()
}

#[test]
fn a_history_is_read_once_the_seller_allows_it_and_then_left_alone() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, ALL, LONG);
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        // Nothing has moved yet.
        grant(keeper.feeds.host(), &seller).await;
        keeper.read_all_and_keep(&world).await;
        assert_eq!(keeper.homeservers.visits(&seller), 0);

        // An approval from before the server kept grants.
        sqlx::query("UPDATE seller_apps SET homeserver_grant_envelope = NULL")
            .execute(world.database.pool())
            .await
            .unwrap();
        let history = begin_history(&world, &keeper.feeds, &seller).await;
        world.dispatch.advance_ms(PAUSE_MS);
        keeper.read_all_and_keep(&world).await;
        assert_eq!(keeper.homeservers.visits(&seller), 0);

        grant(keeper.feeds.host(), &seller).await;
        world.dispatch.advance_ms(PAUSE_MS);
        for _ in 0..3 {
            keeper.read_all_and_keep(&world).await;
            assert_eq!(keeper.homeservers.visits(&seller), 1);
            assert_eq!(keeper.homeservers.reads(&seller, &history), [1, 1]);
            world.dispatch.advance_ms(PAUSE_MS);
        }
        world.database.cleanup().await;
    });
}

#[test]
fn the_server_comes_only_after_it_has_read_the_whole_feed() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, ALL, LONG);
        let (seller, history) = keeper.seller(&world, "seller", 0).await;
        world.dispatch.unreachable("GET", "/feed");
        keeper.read_all_and_keep(&world).await;
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_eq!(keeper.homeservers.visits(&seller), 0);
        world.lose_account(&seller, true).await;
        keeper.read_all_and_keep(&world).await;
        assert_eq!(keeper.homeservers.visits(&seller), 0);

        world.lose_account(&seller, false).await;
        keeper.read_all_and_keep(&world).await;
        assert_eq!(keeper.homeservers.visits(&seller), 1);
        assert_eq!(keeper.homeservers.reads(&seller, &history), [1, 1]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_homeserver_that_fails_is_tried_less_and_less_often() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, ALL, SHORT);
        let troubles = [
            Trouble::Away,
            Trouble::Silent,
            Trouble::NoSession,
            Trouble::NoGrant,
        ];
        for (account, trouble) in (0..).zip(troubles) {
            let name = format!("seller-{account}");
            let (seller, history) = keeper.seller(&world, &name, account).await;
            let visits = || keeper.homeservers.visits(&seller);
            keeper.homeservers.set(&seller, Some(trouble));
            keeper.read_all_and_keep(&world).await;
            assert_eq!(visits(), 1, "{trouble:?}");
            for tries in 1..4 {
                world.dispatch.advance_ms((PAUSE_MS << tries) - 1);
                keeper.read_all_and_keep(&world).await;
                assert_eq!(visits(), tries, "{trouble:?}");
                world.dispatch.advance_ms(1);
                keeper.read_all_and_keep(&world).await;
                assert_eq!(visits(), tries + 1, "{trouble:?}");
            }

            let before = keeper.homeservers.reads(&seller, &history);
            keeper.homeservers.set(&seller, None);
            world.dispatch.advance_ms(PAUSE_MS << 4);
            keeper.read_all_and_keep(&world).await;
            let after = keeper.homeservers.reads(&seller, &history);
            assert_eq!(after, [before[0] + 1, 1], "{trouble:?}");
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_who_has_moved_is_looked_for_again_after_the_usual_pause() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, ALL, LONG);
        let (seller, history) = keeper.seller(&world, "seller", 0).await;
        keeper.homeservers.set(&seller, Some(Trouble::Left));
        keeper.read_all_and_keep(&world).await;
        // What the one before has says nothing.
        assert_eq!(keeper.homeservers.reads(&seller, &history), [1, 0]);

        keeper.homeservers.set(&seller, None);
        world.dispatch.advance_ms(PAUSE_MS);
        keeper.read_all_and_keep(&world).await;
        assert_eq!(keeper.homeservers.visits(&seller), 2);
        assert_eq!(keeper.homeservers.reads(&seller, &history), [2, 1]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_who_lets_nobody_in_is_asked_again_once_they_have_connected_again() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, ALL, LONG);
        for (account, trouble) in (0..).zip([Trouble::NoGrant, Trouble::NoFolder]) {
            let name = format!("seller-{account}");
            let (mut seller, history) = keeper.seller(&world, &name, account).await;
            keeper.homeservers.set(&seller, Some(trouble));
            keeper.read_all_and_keep(&world).await;
            assert_eq!(keeper.homeservers.visits(&seller), 1, "{trouble:?}");
            let refused = keeper.homeservers.reads(&seller, &history);

            keeper.homeservers.set(&seller, None);
            world.dispatch.advance_ms(MINUTE_MS);
            keeper.read_all_and_keep(&world).await;
            assert_eq!(keeper.homeservers.visits(&seller), 1, "{trouble:?}");
            world.connect_again(&mut seller).await;
            grant(keeper.feeds.host(), &seller).await;
            keeper.read_all_and_keep(&world).await;
            assert_eq!(keeper.homeservers.visits(&seller), 2, "{trouble:?}");
            let read = keeper.homeservers.reads(&seller, &history);
            assert_eq!(read, [refused[0] + 1, 1], "{trouble:?}");
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_goes_out_while_the_sellers_homeserver_is_silent() {
    run(async |mut world| {
        let (seller, mut buyer, _) = market(&world).await;
        let keeper = Keeper::begin(&mut world, ALL, LONG);
        let history = begin_history(&world, &keeper.feeds, &seller).await;
        grant(keeper.feeds.host(), &seller).await;
        keeper.homeservers.set(&seller, Some(Trouble::Silent));
        keeper.read_all(&world).await;
        keeper.homeservers.until(1).await;

        let orders = Orders::new(Arc::clone(&keeper.feeds));
        let sold = async {
            shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
            orders.send(&seller.creator).await.unwrap();
        };
        assert!(timeout(SOON, sold).await.is_ok(), "the order goes out");
        assert_eq!(references(&buyer.requests().await), ["order"]);
        assert_eq!(keeper.homeservers.now(), 1);

        // Then the server goes on from where it was.
        keeper.homeservers.set(&seller, None);
        keeper.homeservers.until(0).await;
        assert_eq!(keeper.homeservers.visits(&seller), 1);
        assert_eq!(keeper.homeservers.reads(&seller, &history), [1, 1]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_run_begins_also_while_somebody_waits_for_the_app() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, ALL, LONG);
        let (seller, history) = keeper.seller(&world, "seller", 0).await;
        let go_on = occupy(&keeper.feeds, &seller).await;
        let next = async {
            // By then the read waits for the app, and this comes after it.
            tokio::time::sleep(SHORT).await;
            let next = keeper
                .feeds
                .with(&seller.creator, |_| Box::pin(async { Ok(()) }));
            let go_on = async {
                tokio::time::sleep(SHORT).await;
                go_on.notify_one();
            };
            tokio::join!(next, go_on).0.unwrap();
        };
        tokio::join!(keeper.read_all_and_keep(&world), next);
        assert_eq!(keeper.homeservers.visits(&seller), 1);
        assert_eq!(keeper.homeservers.reads(&seller, &history), [1, 1]);
        world.database.cleanup().await;
    });
}

#[test]
fn the_next_step_waits_until_nobody_needs_the_app() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, ALL, LONG);
        let (seller, history) = keeper.seller(&world, "seller", 0).await;
        let homeservers = &keeper.homeservers;
        homeservers.set(&seller, Some(Trouble::Silent));
        keeper.read_all(&world).await;
        homeservers.until(1).await;

        let go_on = occupy(&keeper.feeds, &seller).await;
        let pages = Arc::new(AtomicU64::new(u64::MAX));
        let next = keeper.feeds.with(&seller.creator, {
            let (pages, read) = (Arc::clone(&pages), homeservers.reader(&seller, &history));
            move |_| {
                Box::pin(async move {
                    pages.store(read()[1], Ordering::SeqCst);
                    Ok(())
                })
            }
        });
        let answers = async {
            homeservers.set(&seller, None);
            until("the first step is answered", || {
                homeservers.reads(&seller, &history)[0] == 1
            })
            .await;
            tokio::time::sleep(SHORT).await;
            assert_eq!(homeservers.reads(&seller, &history), [1, 0]);
            go_on.notify_one();
        };
        tokio::join!(next, answers).0.unwrap();
        assert_eq!(pages.load(Ordering::SeqCst), 0, "the step comes last");
        homeservers.until(0).await;
        assert_eq!(homeservers.reads(&seller, &history), [1, 1]);
        world.database.cleanup().await;
    });
}

#[test]
fn a_step_ends_with_its_server_and_the_next_one_begins_again() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, ALL, LONG);
        let (seller, history) = keeper.seller(&world, "seller", 0).await;
        let homeservers = &keeper.homeservers;
        homeservers.set(&seller, Some(Trouble::Silent));
        let start = async || {
            let_a_day_pass(&world).await;
            let host = world.host_keeping(Arc::new(Door(Arc::clone(homeservers))));
            let config = world.config();
            Running::start_for(&world, Arc::<running::Chain>::default(), config, host).await
        };
        let server = start().await;
        homeservers.until(1).await;
        let stopped = timeout(SOON, server.stop()).await;
        assert!(stopped.is_ok(), "the server stops");
        homeservers.until(0).await;
        assert_eq!(homeservers.reads(&seller, &history), [0, 0]);

        homeservers.set(&seller, None);
        let server = start().await;
        until("the index is read", || {
            homeservers.reads(&seller, &history) == [1, 1]
        })
        .await;
        server.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_server_goes_on_with_no_step_once_another_one_has_the_app() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, ALL, LONG);
        let (seller, history) = keeper.seller(&world, "seller", 0).await;
        let homeservers = &keeper.homeservers;
        homeservers.set(&seller, Some(Trouble::Silent));
        keeper.read_all(&world).await;
        homeservers.until(1).await;
        let later = Keeper::with(&world, homeservers, ALL, LONG);
        later.read_all(&world).await;
        homeservers.until(2).await;

        homeservers.set(&seller, None);
        for keeper in [&keeper, &later] {
            let kept = timeout(SOON, keeper.feeds.wait_until_kept()).await;
            assert!(kept.is_ok(), "both servers are done");
        }
        // Only the later one has asked for the page.
        assert_eq!(homeservers.reads(&seller, &history), [2, 1]);
        world.database.cleanup().await;
    });
}

#[test]
fn silent_homeservers_hold_up_nobody_else() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, 64, LONG);
        let mut sellers = Vec::new();
        for account in 0..50 {
            let name = format!("seller-{account}");
            let (seller, history) = keeper.seller(&world, &name, account).await;
            let is_silent = account % 10 != 9;
            keeper
                .homeservers
                .set(&seller, is_silent.then_some(Trouble::Silent));
            sellers.push((is_silent, seller, history));
        }
        keeper.read_all(&world).await;
        for (_, seller, history) in sellers.iter().filter(|(is_silent, ..)| !is_silent) {
            until("the history of a seller who isn't silent is read", || {
                keeper.homeservers.reads(seller, history) == [1, 1]
            })
            .await;
        }
        keeper.homeservers.until(45).await;
        for (is_silent, seller, history) in &sellers {
            assert_eq!(keeper.homeservers.visits(seller), 1);
            let read = u64::from(!is_silent);
            assert_eq!(keeper.homeservers.reads(seller, history), [read; 2]);
        }
        world.database.cleanup().await;
    });
}

#[test]
fn the_server_is_at_a_few_homeservers_at_once_and_every_seller_gets_a_turn() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, 2, LONG);
        let mut sellers = Vec::new();
        for account in 0..5 {
            let name = format!("seller-{account}");
            let (seller, history) = keeper.seller(&world, &name, account).await;
            keeper.homeservers.set(&seller, Some(Trouble::Silent));
            sellers.push((seller, history));
        }
        keeper.read_all(&world).await;
        keeper.homeservers.until(2).await;
        tokio::time::sleep(SHORT).await;
        assert_eq!(keeper.homeservers.now(), 2);

        for (seller, _) in &sellers {
            keeper.homeservers.set(seller, None);
        }
        let kept = timeout(SOON, keeper.feeds.wait_until_kept()).await;
        assert!(kept.is_ok(), "every seller gets a turn");
        assert_eq!(keeper.homeservers.most(), 2);
        for (seller, history) in &sellers {
            assert_eq!(keeper.homeservers.visits(seller), 1);
            assert_eq!(keeper.homeservers.reads(seller, history), [1, 1]);
        }
        world.database.cleanup().await;
    });
}

/// An order in USDT whose buyer has paid. The server hasn't read of it yet.
struct Paid {
    keeper: Keeper,
    orders: Orders,
    id: Uuid,
    seller: SellerWallet,
    buyer: Buyer,
    bitkit: Paykit,
    arbitrum: Arbitrum,
    transfer: Transfer,
}

impl Paid {
    async fn new(world: &mut World, answer: Duration) -> Self {
        let order = async |world: &World, creator: &CreatorPubky, buyer: &Buyer| {
            usdt_order(world, creator, buyer, "order").await
        };
        Self::with(world, answer, order).await
    }

    /// The same with an invoice of Locks.
    async fn invoice(world: &mut World, answer: Duration) -> Self {
        let order = async |world: &World, creator: &CreatorPubky, buyer: &Buyer| {
            locks_usdt_order(world, creator, buyer, &lock(creator, 'G'), "order").await
        };
        Self::with(world, answer, order).await
    }

    async fn with(
        world: &mut World,
        answer: Duration,
        order: impl AsyncFnOnce(&World, &CreatorPubky, &Buyer) -> Uuid,
    ) -> Self {
        let keeper = Keeper::begin(world, ALL, answer);
        // The deadline of a request is by the clock of the database, and Paykit waits for it too.
        let clock = u64::try_from(now().unix_timestamp()).unwrap() * 1_000;
        let behind = clock.saturating_sub(world.dispatch.now_ms());
        world.dispatch.advance_ms(behind);
        let (mut seller, mut buyer, orders) = market(world).await;
        pay_with(world, USDT_ENDPOINT);
        grant(keeper.feeds.host(), &seller).await;
        let arbitrum = Arbitrum::start().await;
        let rail = BitkitRail::new(world, &arbitrum);
        let bitkit = world.sellers_bitkit_on(&mut seller, rail).await;

        let id = order(world, &seller.creator, &buyer).await;
        orders.send(&seller.creator).await.unwrap();
        let account = Account::new(1);
        let address = account_of(&request_of(&mut buyer, "order").await);
        let transfer = arbitrum.transfer(&account, address, PRICE, now());
        report_transfer(world, &mut buyer, &seller, "order", &account, transfer).await;
        Self {
            keeper,
            orders,
            id,
            seller,
            buyer,
            bitkit,
            arbitrum,
            transfer,
        }
    }

    /// The buyer's proof of another payment of the order, of twice its price.
    async fn second_proof(&mut self) -> Map<String, Value> {
        let request = request_of(&mut self.buyer, "order").await;
        let account = Account::new(2);
        let to = account_of(&request);
        let transfer = self.arbitrum.transfer(&account, to, 2 * PRICE, now());
        let (payer, payee) = (self.buyer.app.identity(), self.seller.identity.public());
        account.proof(&payer, &payee, transfer)
    }

    /// The server has recorded another payment of the order, of twice its price.
    async fn pay_twice(&mut self) {
        let proof = self.second_proof().await;
        let request = request_of(&mut self.buyer, "order").await;
        let (payer, payee) = (self.buyer.app.identity(), self.seller.identity.public());
        let endpoint = PaymentEndpointIdentifier::new(USDT_ENDPOINT).unwrap();
        let signed = signed_by(&endpoint, &proof, &payer, &payee).unwrap();
        let requested_at = now() - HOUR;
        let answer = PaymentRequestLifecycleState::ProofSubmitted;
        let transfer = ProvenTransfer {
            signed,
            requested_at,
            credited: false,
        };
        let request = request.request.request_hash;
        let creator = &self.seller.creator;
        let feeds = &self.keeper.feeds;
        let requests = feeds.host().requests();
        requests
            .answered(creator, &[(request, answer)], &[(request, transfer)])
            .await
            .unwrap();
    }

    /// Another order of the buyer, who names the first transfer for that too.
    async fn other_order(&mut self, world: &World) -> Uuid {
        let creator = &self.seller.creator;
        let id = usdt_order(world, creator, &self.buyer, "other").await;
        self.orders.send(creator).await.unwrap();
        let (payer, payee) = (self.buyer.app.identity(), self.seller.identity.public());
        let proof = Account::new(1).proof(&payer, &payee, self.transfer);
        report(world, &mut self.buyer, "other", proof).await;
        id
    }

    /// The order is paid by the first transfer, and that pays no `other` one, however often the server
    /// tries.
    async fn assert_paid_by_the_first(&mut self, world: &World, other: Uuid) {
        assert_eq!(self.units(world).await, Some(PRICE.to_string()));
        let (creator, account) = (&self.seller.creator, Account::new(1));
        let status = ask(world, creator, self.id, "status").await.1;
        let sender = &status["usdt_arbitrum"]["payment_address"];
        assert_eq!(*sender, format!("{:#x}", account.address()));

        for _ in 0..3 {
            pass_pause(world).await;
            self.keeper.feeds.read(creator).await.unwrap();
            look(world, &self.arbitrum).await;
            self.orders.give(creator).await.unwrap();
        }
        let other = seen(world, creator, other).await;
        assert_eq!((other.paid, other.usdt), (false, None));
        assert_eq!(receipted(&mut self.buyer).await, ["order"]);
    }

    /// The seller's Bitkit has credited the payment and moved it, and then their Dispatch is lost.
    /// The record at the next one names another payment, of twice the price, and the server knows only
    /// of that one.
    async fn be_paid_again_after_a_loss(&mut self, world: &World, trouble: Trouble) {
        read_all(&mut self.bitkit).await;
        let record = record_of(&mut self.bitkit, "order").await;
        let held = self.bitkit.app().shared_record(&record).await.unwrap();
        let held = held.unwrap().content;
        let seller = self.seller.identity.public();
        let read = ActivityRecord::read(held.value().unwrap(), &seller, ActivitySide::Payee);
        let mut again = read.unwrap();
        let first = again.proof.take().unwrap();
        let mut message = first.message().clone();
        message.msg_id = new_msg_id().unwrap();
        let proof = self.second_proof().await;
        message.body.insert("proof".into(), proof.into());
        let buyer = world.dispatch.identity("buyer").unwrap();
        let keys = world.dispatch.app_keys(&buyer, "bitkit").unwrap();
        let (cert, at) = (first.cert().signed(), first.accepted_at());
        let signed = message.sign(&keys).unwrap();
        let proof = StoredMessage::new(buyer.public(), cert, signed, at, &seller);
        again.proof = Some(proof.unwrap());
        let again = again.to_json().unwrap();

        self.move_it(world).await;
        self.lose_the_dispatch(world, trouble).await;
        let (feeds, creator) = (&self.keeper.feeds, &self.seller.creator);
        let written = feeds.with(creator, move |paykit| {
            Box::pin(async move { write_record(paykit, &record, &again).await })
        });
        written.await.unwrap();
        feeds.read(creator).await.unwrap();
        look(world, &self.arbitrum).await;
        let seen = seen(world, creator, self.id).await;
        assert!(!seen.paid);
        assert_eq!(seen.usdt.unwrap().units, (2 * PRICE).to_string());
        assert_eq!(owed(world, self.id).await.as_deref(), Some("receipt"));
    }

    /// The server is about to have the payment credited, but the seller's Bitkit has done it already
    /// and moved it.
    async fn come_too_late(&mut self, world: &World) {
        let feeds = &self.keeper.feeds;
        feeds.read(&self.seller.creator).await.unwrap();
        look(world, &self.arbitrum).await;
        self.move_it(world).await;
    }

    /// The seller's Dispatch is lost. What the server's app knows is older, and its last run at the
    /// Homeserver ended with this `trouble`.
    async fn lose_the_dispatch(&mut self, world: &World, trouble: Trouble) {
        world.go_on_elsewhere(&mut self.seller).await;
        let homeservers = &self.keeper.homeservers;
        homeservers.set(&self.seller, Some(trouble));
        self.keeper.read_all_and_keep(world).await;
        assert_eq!(homeservers.visits(&self.seller), 1);
    }

    /// The seller has removed the app that sent the request. The next one hasn't seen it. Returns its
    /// link.
    async fn replace_the_app(&mut self, world: &World) -> String {
        self.remove_the_app(world).await;
        world.connect_again(&mut self.seller).await
    }

    async fn remove_the_app(&mut self, world: &World) {
        let app = world.app_id(world.apps().await[0].0).await;
        self.seller.remove(app).await;
    }

    /// The server tries to give the buyer what they are owed, and then does what it can at the
    /// Homeserver.
    async fn give_and_keep(&self) {
        self.orders.give(&self.seller.creator).await.unwrap();
        self.wait_until_kept().await;
    }

    async fn wait_until_kept(&self) {
        let kept = timeout(SOON, self.keeper.feeds.wait_until_kept()).await;
        assert!(kept.is_ok(), "the server is done at the Homeserver");
    }

    /// The server has no grant yet, and the order waits for it.
    async fn assert_waits_for_the_grant(&self, world: &World) {
        self.keeper.read_all_and_keep(world).await;
        assert_eq!(self.keeper.homeservers.visits(&self.seller), 0);
        for _ in 0..2 {
            self.orders.give(&self.seller.creator).await.unwrap();
            assert_eq!(owed(world, self.id).await.as_deref(), Some("receipt"));
            pass_pause(world).await;
        }
        assert_eq!(refusals(world).await, 0);
    }

    /// The order is paid once the seller's Bitkit has posted the grant for this link, which it does
    /// last.
    async fn assert_paid_with_the_grant(&self, world: &World, link: &str) {
        self.seller.grant(link).await;
        until("the server comes to the Homeserver", || {
            self.keeper.homeservers.visits(&self.seller) == 1
        })
        .await;
        let kept = timeout(SOON, self.keeper.feeds.wait_until_kept()).await;
        assert!(kept.is_ok(), "the server is done at the Homeserver");
        self.orders.give(&self.seller.creator).await.unwrap();
        assert!(seen(world, &self.seller.creator, self.id).await.paid);
        assert_eq!(owed(world, self.id).await, None);
    }

    /// The seller's Bitkit posts the grant for this link. Returns once the server has read the feed
    /// after that, and has begun at the Homeserver if it can.
    async fn grant_and_read(&self, world: &World, link: &str) {
        let_a_day_pass(world).await;
        self.seller.grant(link).await;
        let read = async {
            while !is_read(world).await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let read = timeout(SOON, read).await;
        assert!(read.is_ok(), "the server reads the feed");
        // Whoever has read the feed uses the app until then.
        let feeds = &self.keeper.feeds;
        let used = feeds.with(&self.seller.creator, |_| Box::pin(async { Ok(()) }));
        used.await.unwrap();
    }

    /// The server is at the Homeserver, and the seller has connected again or given a new grant since.
    /// Once it is done there, the order is paid without waiting for the end of its pause.
    async fn assert_paid_after_the_run(&self, world: &World) {
        let (homeservers, creator) = (&self.keeper.homeservers, &self.seller.creator);
        assert_eq!(owed(world, self.id).await.as_deref(), Some("receipt"));
        assert_eq!(homeservers.visits(&self.seller), 1);
        homeservers.set(&self.seller, None);
        self.wait_until_kept().await;
        self.orders.give(creator).await.unwrap();
        assert!(seen(world, creator, self.id).await.paid);
        assert_eq!(owed(world, self.id).await, None);
    }

    /// The Shop asks to cancel the order. Nothing of the order changes until the server is about to
    /// `record` something of it, and then the Shop comes first.
    async fn cancel_before(&self, world: &World, record: impl Future<Output = ()>) -> StatusCode {
        let hold = "SELECT 1 FROM marketplace_settlements WHERE preparation_id = $1 FOR UPDATE";
        let canceled = ask(world, &self.seller.creator, self.id, "cancel");
        self.hold_up(world, hold, canceled, record).await.0
    }

    /// Does the `first` thing and then the `next` one, both of which wait for the row that `hold`
    /// locks until the other one waits too.
    async fn hold_up<T>(
        &self,
        world: &World,
        hold: &str,
        first: impl Future<Output = T>,
        next: impl Future<Output = ()>,
    ) -> T {
        let mut held = world.database.pool().begin().await.unwrap();
        let hold = sqlx::query(hold).bind(self.id).execute(&mut *held);
        assert_eq!(hold.await.unwrap().rows_affected(), 1);
        let next = async {
            waiting(world, 1).await;
            next.await;
        };
        let let_go = async {
            waiting(world, 2).await;
            held.rollback().await.unwrap();
        };
        tokio::join!(first, next, let_go).0
    }

    /// The units that the Shop sees the order paid with.
    async fn units(&self, world: &World) -> Option<String> {
        look(world, &self.arbitrum).await;
        let seen = seen(world, &self.seller.creator, self.id).await;
        seen.usdt.filter(|_| seen.paid).map(|usdt| usdt.units)
    }

    /// The seller's Bitkit credits the payment, and moves it once it is old enough.
    async fn move_it(&mut self, world: &World) {
        let bitkit = &mut self.bitkit;
        credit_in(bitkit, "order").await;
        world.dispatch.advance_ms(MOVED_AFTER_MS);
        let record = record_of(bitkit, "order").await;
        move_payment(world, &self.keeper.feeds, &self.seller, bitkit, &record).await;
    }
}

/// The relay, which hangs while the server confirms an approval, until it `goes_on`.
struct HangingRelay {
    relay: Arc<dyn CompanionRelay>,
    hangs: AtomicBool,
    goes_on: Notify,
}

#[async_trait]
impl CompanionRelay for HangingRelay {
    async fn receive(
        &self,
        request: &AuthRequest,
        deadline: Duration,
    ) -> Result<Option<Vec<u8>>, CompanionRelayError> {
        self.relay.receive(request, deadline).await
    }

    async fn acknowledge(&self, request: &AuthRequest) -> Result<(), CompanionRelayError> {
        self.hangs.store(true, Ordering::SeqCst);
        self.goes_on.notified().await;
        self.relay.acknowledge(request).await
    }

    async fn receive_grant(&self, request: &AuthRequest) -> Result<Vec<u8>, CompanionRelayError> {
        self.relay.receive_grant(request).await
    }

    async fn acknowledge_grant(&self, request: &AuthRequest) -> Result<(), CompanionRelayError> {
        self.relay.acknowledge_grant(request).await
    }
}

/// An order whose payment was credited and moved, before the seller's Dispatch was lost.
async fn moved_credit(world: &mut World, answer: Duration) -> (Keeper, SellerWallet, Orders, Uuid) {
    let mut paid = Paid::new(world, answer).await;
    paid.come_too_late(world).await;
    paid.lose_the_dispatch(world, Trouble::NoFiles).await;
    (paid.keeper, paid.seller, paid.orders, paid.id)
}

/// The order has failed so often that the pause after another failure is an hour.
async fn fail_often(world: &World) {
    sqlx::query("UPDATE outbox SET failure_count = 20")
        .execute(world.database.pool())
        .await
        .unwrap();
}

/// How often Paykit has refused to credit the payment of the order.
async fn refusals(world: &World) -> i32 {
    sqlx::query_scalar("SELECT refusals FROM usdt_proofs")
        .fetch_one(world.database.pool())
        .await
        .unwrap()
}

#[test]
fn a_credit_that_was_moved_counts_after_the_dispatch_was_lost() {
    run(async |mut world| {
        let (keeper, seller, orders, id) = moved_credit(&mut world, LONG).await;
        let creator = &seller.creator;
        keeper.homeservers.set(&seller, Some(Trouble::Silent));
        let used = async {
            keeper.homeservers.until(1).await;
            let used = keeper.feeds.with(creator, |_| Box::pin(async { Ok(()) }));
            soon("a use of the app", used).await.unwrap();
        };
        tokio::select! {
            given = orders.give(creator) => panic!("the order can't be given yet: {given:?}"),
            () = used => {}
        }
        keeper.homeservers.set(&seller, None);
        orders.give(creator).await.unwrap();
        assert!(seen(&world, creator, id).await.paid);
        assert_eq!(owed(&world, id).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_does_not_wait_for_a_homeserver_that_is_silent() {
    run(async |mut world| {
        let (keeper, seller, orders, id) = moved_credit(&mut world, SHORT).await;
        let creator = &seller.creator;
        keeper.homeservers.set(&seller, Some(Trouble::Silent));
        soon("the order", orders.give(creator)).await.unwrap();
        assert!(!seen(&world, creator, id).await.paid);
        assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));

        keeper.homeservers.set(&seller, None);
        pass_pause(&world).await;
        orders.give(creator).await.unwrap();
        assert!(seen(&world, creator, id).await.paid);
        world.database.cleanup().await;
    });
}

#[test]
fn a_credit_waits_for_a_homeserver_however_long_that_gives_no_answer() {
    run(async |mut world| {
        let (keeper, seller, orders, id) = moved_credit(&mut world, SHORT).await;
        let creator = &seller.creator;
        let troubles = [
            Trouble::Silent,
            Trouble::Away,
            Trouble::NoSession,
            Trouble::NoFiles,
            Trouble::Gone,
            Trouble::Shut,
        ];
        // After nine refusals, the seller would have to decide.
        for trouble in troubles.into_iter().cycle().take(18) {
            keeper.homeservers.set(&seller, Some(trouble));
            soon("the order", orders.give(creator)).await.unwrap();
            let owed = owed(&world, id).await;
            assert_eq!(owed.as_deref(), Some("receipt"), "{trouble:?}");
            assert_eq!(refusals(&world).await, 0, "{trouble:?}");
            pass_pause(&world).await;
        }

        keeper.homeservers.set(&seller, None);
        orders.give(creator).await.unwrap();
        assert!(seen(&world, creator, id).await.paid);
        world.database.cleanup().await;
    });
}

#[test]
fn the_seller_decides_about_a_credit_if_they_let_nobody_into_the_folder() {
    run(async |mut world| {
        let (keeper, seller, orders, id) = moved_credit(&mut world, SHORT).await;
        let creator = &seller.creator;
        for tries in 1..=9 {
            assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
            let troubles = [Trouble::NoGrant, Trouble::NoFolder];
            let trouble = troubles[tries % troubles.len()];
            keeper.homeservers.set(&seller, Some(trouble));
            orders.give(creator).await.unwrap();
            pass_pause(&world).await;
        }
        assert_eq!(owed(&world, id).await, None);
        let not_credited = seen(&world, creator, id).await.usdt.unwrap().not_credited;
        assert_eq!(not_credited.as_deref(), Some("seller_disconnected"));
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_counts_that_was_moved_before_the_server_read_of_it() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        // Meanwhile the server is off.
        paid.move_it(&world).await;
        let (keeper, seller) = (&paid.keeper, &paid.seller);
        keeper.read_all_and_keep(&world).await;
        assert_eq!(keeper.homeservers.visits(seller), 1);
        keeper.feeds.read(&seller.creator).await.unwrap();
        look(&world, &paid.arbitrum).await;
        paid.orders.give(&seller.creator).await.unwrap();
        assert!(seen(&world, &seller.creator, paid.id).await.paid);
        assert_eq!(owed(&world, paid.id).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_that_only_a_file_shows_waits_for_the_homeserver() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, SHORT).await;
        paid.come_too_late(&world).await;
        paid.replace_the_app(&world).await;
        let (keeper, seller, orders) = (&paid.keeper, &paid.seller, &paid.orders);
        grant(keeper.feeds.host(), seller).await;
        for trouble in [
            Trouble::Silent,
            Trouble::Away,
            Trouble::NoSession,
            Trouble::NoFiles,
            Trouble::Left,
            Trouble::Gone,
            Trouble::Shut,
        ] {
            keeper.homeservers.set(seller, Some(trouble));
            for _ in 0..2 {
                orders.give(&seller.creator).await.unwrap();
                let owed = owed(&world, paid.id).await;
                assert_eq!(owed.as_deref(), Some("receipt"), "{trouble:?}");
                assert_eq!(refusals(&world).await, 0, "{trouble:?}");
                pass_pause(&world).await;
                world.dispatch.advance_ms(LONGEST_PAUSE_MS);
                keeper.read_all_and_keep(&world).await;
            }
        }

        keeper.homeservers.set(seller, None);
        world.dispatch.advance_ms(LONGEST_PAUSE_MS);
        keeper.read_all_and_keep(&world).await;
        orders.give(&seller.creator).await.unwrap();
        assert!(seen(&world, &seller.creator, paid.id).await.paid);
        assert_eq!(owed(&world, paid.id).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_that_waits_for_a_file_brings_the_server_back_to_the_homeserver() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, SHORT).await;
        paid.come_too_late(&world).await;
        paid.replace_the_app(&world).await;
        let (keeper, seller) = (&paid.keeper, &paid.seller);
        grant(keeper.feeds.host(), seller).await;
        keeper.homeservers.set(seller, Some(Trouble::Away));
        for tries in 1..=6 {
            paid.give_and_keep().await;
            assert_eq!(keeper.homeservers.visits(seller), tries);
            assert_eq!(owed(&world, paid.id).await.as_deref(), Some("receipt"));
            pass_pause(&world).await;
        }

        keeper.homeservers.set(seller, None);
        paid.give_and_keep().await;
        assert_eq!(keeper.homeservers.visits(seller), 7);
        pass_pause(&world).await;
        paid.give_and_keep().await;
        assert!(seen(&world, &seller.creator, paid.id).await.paid);
        assert_eq!(owed(&world, paid.id).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_is_tried_as_soon_as_the_files_are_read() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, SHORT).await;
        paid.come_too_late(&world).await;
        paid.replace_the_app(&world).await;
        let (keeper, seller) = (&paid.keeper, &paid.seller);
        grant(keeper.feeds.host(), seller).await;
        keeper.homeservers.set(seller, Some(Trouble::Away));
        for _ in 0..5 {
            pass_pause(&world).await;
            paid.give_and_keep().await;
        }
        paid.give_and_keep().await;
        assert_eq!(owed(&world, paid.id).await.as_deref(), Some("receipt"));

        // The pause before the next try is minutes long by now.
        keeper.homeservers.set(seller, None);
        world.dispatch.advance_ms(LONGEST_PAUSE_MS);
        keeper.read_all_and_keep(&world).await;
        paid.give_and_keep().await;
        assert!(seen(&world, &seller.creator, paid.id).await.paid);
        assert_eq!(owed(&world, paid.id).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_is_tried_at_once_after_the_seller_has_connected_again() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, SHORT).await;
        paid.come_too_late(&world).await;
        let homeservers = Arc::clone(&paid.keeper.homeservers);
        homeservers.set(&paid.seller, Some(Trouble::Away));
        for _ in 0..5 {
            pass_pause(&world).await;
            paid.give_and_keep().await;
        }
        assert_eq!(owed(&world, paid.id).await.as_deref(), Some("receipt"));

        paid.replace_the_app(&world).await;
        grant(paid.keeper.feeds.host(), &paid.seller).await;
        let before = homeservers.visits(&paid.seller);
        paid.give_and_keep().await;
        assert_eq!(homeservers.visits(&paid.seller), before + 1);
        world.database.cleanup().await;
    });
}

/// Paykit is asked nine times whether it credits a payment, and has some time to find out.
#[test]
fn an_order_that_paykit_has_refused_keeps_its_pause() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, SHORT).await;
        let creator = &paid.seller.creator.clone();
        paid.keeper.feeds.read(creator).await.unwrap();
        look(&world, &paid.arbitrum).await;
        // The seller's app can't open the record of another order, so it can't tell whether that has
        // the same transfer.
        usdt_order(&world, creator, &paid.buyer, "other").await;
        paid.orders.send(creator).await.unwrap();
        let damaged = paid.keeper.feeds.with(creator, |paykit| {
            Box::pin(async move {
                let record = record_of(paykit, "other").await;
                write_record(paykit, &record, br#"{"v":99}"#).await
            })
        });
        damaged.await.unwrap();
        for tries in 1..=3 {
            pass_pause(&world).await;
            fail_often(&world).await;
            paid.orders.give(creator).await.unwrap();
            assert_eq!(refusals(&world).await, tries);
        }

        let link = world.connect_again(&mut paid.seller).await;
        paid.orders.give(creator).await.unwrap();
        assert_eq!(refusals(&world).await, 3);
        paid.seller.grant(&link).await;
        wait_for_grant(&world, &link).await;
        world.dispatch.advance_ms(LONGEST_PAUSE_MS);
        paid.keeper.read_all_and_keep(&world).await;
        paid.orders.give(creator).await.unwrap();
        assert_eq!(refusals(&world).await, 3);

        pass_pause(&world).await;
        paid.orders.give(creator).await.unwrap();
        assert_eq!(refusals(&world).await, 4);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_is_paid_soon_after_a_run_that_began_with_an_earlier_app() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        paid.come_too_late(&world).await;
        let homeservers = Arc::clone(&paid.keeper.homeservers);
        homeservers.set(&paid.seller, Some(Trouble::Silent));
        paid.keeper.read_all(&world).await;
        homeservers.until(1).await;

        let link = paid.replace_the_app(&world).await;
        paid.grant_and_read(&world, &link).await;
        fail_often(&world).await;
        paid.orders.give(&paid.seller.creator).await.unwrap();
        paid.assert_paid_after_the_run(&world).await;
        assert_eq!(homeservers.visits(&paid.seller), 2);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_is_paid_soon_after_a_run_that_began_with_an_earlier_grant() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        paid.come_too_late(&world).await;
        let link = paid.replace_the_app(&world).await;
        grant(paid.keeper.feeds.host(), &paid.seller).await;
        let homeservers = Arc::clone(&paid.keeper.homeservers);
        homeservers.set(&paid.seller, Some(Trouble::Silent));
        // The order needs what is in the files, so the server goes there.
        fail_often(&world).await;
        paid.orders.give(&paid.seller.creator).await.unwrap();
        homeservers.until(1).await;

        paid.grant_and_read(&world, &link).await;
        paid.assert_paid_after_the_run(&world).await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_gets_one_receipt_when_the_files_are_read_while_it_is_on_its_way() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, SHORT).await;
        let (keeper, creator) = (&paid.keeper, &paid.seller.creator);
        keeper.feeds.read(creator).await.unwrap();
        look(&world, &paid.arbitrum).await;
        hold_up_receipt(&world, &paid.orders, creator, paid.id).await;

        // The server reads the index there. The file that it names is missing.
        let history = begin_history(&world, &keeper.feeds, &paid.seller).await;
        for (trouble, reads) in [(Some(Trouble::Away), [0, 0]), (None, [1, 1])] {
            keeper.homeservers.set(&paid.seller, trouble);
            world.dispatch.advance_ms(2 * PAUSE_MS);
            soon("a read", keeper.read_all_and_keep(&world)).await;
            assert_eq!(keeper.homeservers.reads(&paid.seller, &history), reads);
        }
        assert_one_receipt(&world, &paid.orders, creator, &mut paid.buyer, paid.id).await;
        assert_eq!(paid.units(&world).await, Some(PRICE.to_string()));
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_waits_for_the_grant_of_a_seller_who_has_just_connected_again() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        paid.come_too_late(&world).await;
        let link = paid.replace_the_app(&world).await;
        paid.assert_waits_for_the_grant(&world).await;
        paid.assert_paid_with_the_grant(&world, &link).await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_waits_for_the_grant_of_the_sellers_last_approval() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        paid.come_too_late(&world).await;
        let first = paid.replace_the_app(&world).await;
        let last = world.connect_again(&mut paid.seller).await;
        paid.seller.grant(&first).await;
        wait_for_grant(&world, &first).await;
        paid.assert_waits_for_the_grant(&world).await;
        paid.assert_paid_with_the_grant(&world, &last).await;
        world.database.cleanup().await;
    });
}

/// The server connects an app by itself if the setup hasn't come to that.
#[test]
fn an_order_waits_for_the_grant_as_soon_as_the_approval_is_recorded() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        paid.come_too_late(&world).await;
        paid.remove_the_app(&world).await;
        let relay = Arc::new(HangingRelay {
            relay: Arc::clone(&world.setups.companion),
            hangs: AtomicBool::new(false),
            goes_on: Notify::new(),
        });
        world.setups.companion = Arc::clone(&relay) as _;
        let mut setup = world.begin(Some(&paid.seller.creator)).await;
        world.answer(&mut paid.seller, &setup).await;
        let link = setup.url().to_owned();
        let connected = world.setups.complete(&mut setup, WAIT);
        let meanwhile = async {
            until("the approval is recorded", || {
                relay.hangs.load(Ordering::SeqCst)
            })
            .await;
            assert_eq!(paid.keeper.feeds.resume().await.unwrap(), 0);
            paid.assert_waits_for_the_grant(&world).await;
            relay.goes_on.notify_one();
        };
        let (connected, ()) = tokio::join!(connected, meanwhile);
        assert_eq!(connected, Ok(Some(paid.seller.creator.clone())));
        paid.assert_paid_with_the_grant(&world, &link).await;
        world.database.cleanup().await;
    });
}

#[test]
fn the_seller_decides_about_a_payment_in_a_file_that_nobody_may_read() {
    // They have given no grant, or one that lets nobody into the folder, or they have moved without
    // their files.
    for refused in [None, Some(Trouble::NoFolder), Some(Trouble::Empty)] {
        run(async move |mut world| {
            let mut paid = Paid::new(&mut world, SHORT).await;
            paid.come_too_late(&world).await;
            paid.replace_the_app(&world).await;
            let (keeper, seller) = (&paid.keeper, &paid.seller);
            if refused.is_some() {
                grant(keeper.feeds.host(), seller).await;
                keeper.homeservers.set(seller, refused);
            }
            keeper.read_all_and_keep(&world).await;
            world.dispatch.advance_ms(GRANT_MS);
            paid.orders.give(&seller.creator).await.unwrap();
            assert_eq!(owed(&world, paid.id).await, None, "{refused:?}");
            let seen = seen(&world, &seller.creator, paid.id).await;
            let not_credited = seen.usdt.unwrap().not_credited;
            assert_eq!(not_credited.as_deref(), Some("seller_disconnected"));
            world.database.cleanup().await;
        });
    }
}

#[test]
fn an_order_is_paid_by_the_transfer_that_has_the_receipt() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        let other = paid.other_order(&world).await;
        paid.pay_twice().await;
        paid.move_it(&world).await;
        paid.keeper.read_all_and_keep(&world).await;
        let creator = &paid.seller.creator;
        paid.keeper.feeds.read(creator).await.unwrap();
        assert_eq!(paid.units(&world).await, Some(PRICE.to_string()));
        paid.orders.give(creator).await.unwrap();
        assert_eq!(owed(&world, paid.id).await, None);
        paid.assert_paid_by_the_first(&world, other).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_credit_in_a_file_counts_for_the_transfer_that_it_names() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        let other = paid.other_order(&world).await;
        paid.pay_twice().await;
        paid.come_too_late(&world).await;
        paid.lose_the_dispatch(&world, Trouble::NoFiles).await;
        // The server is about to have the same transfer credited to both.
        for id in [paid.id, other] {
            assert_eq!(owed(&world, id).await.as_deref(), Some("receipt"));
        }
        paid.keeper.homeservers.set(&paid.seller, None);
        paid.orders.give(&paid.seller.creator).await.unwrap();
        assert_eq!(owed(&world, paid.id).await, None);
        paid.assert_paid_by_the_first(&world, other).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_credit_in_a_file_counts_although_the_record_names_another_payment() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        paid.be_paid_again_after_a_loss(&world, Trouble::NoFiles)
            .await;
        let (keeper, creator) = (&paid.keeper, &paid.seller.creator);
        keeper.homeservers.set(&paid.seller, None);
        world.dispatch.advance_ms(LONGEST_PAUSE_MS);
        keeper.read_all_and_keep(&world).await;
        keeper.feeds.read(creator).await.unwrap();
        assert_eq!(paid.units(&world).await, Some(PRICE.to_string()));
        paid.orders.give(creator).await.unwrap();
        assert_eq!(paid.units(&world).await, Some(PRICE.to_string()));
        assert_eq!(owed(&world, paid.id).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_waits_for_the_file_that_shows_another_payment_credited() {
    // The server has read which files there are, but none of them, or not even that.
    for trouble in [Trouble::NoFiles, Trouble::Away] {
        run(async move |mut world| {
            let mut paid = Paid::new(&mut world, LONG).await;
            paid.be_paid_again_after_a_loss(&world, trouble).await;
            let (keeper, creator) = (&paid.keeper, &paid.seller.creator);
            // After nine refusals, the seller would have to decide.
            for tries in 1..=10 {
                paid.give_and_keep().await;
                let owed = owed(&world, paid.id).await;
                assert_eq!(owed.as_deref(), Some("receipt"), "{trouble:?}, try {tries}");
                pass_pause(&world).await;
            }
            assert_eq!(refusals(&world).await, 0);
            assert_eq!(paid.units(&world).await, None);
            let canceled = ask(&world, creator, paid.id, "cancel").await.0;
            assert_eq!(canceled, StatusCode::CONFLICT);

            keeper.homeservers.set(&paid.seller, None);
            paid.give_and_keep().await;
            paid.orders.give(creator).await.unwrap();
            assert_eq!(paid.units(&world).await, Some(PRICE.to_string()));
            assert_eq!(owed(&world, paid.id).await, None);
            world.database.cleanup().await;
        });
    }
}

#[test]
fn the_shop_cancels_no_order_while_the_feed_shows_that_another_payment_has_paid_it() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        paid.pay_twice().await;
        look(&world, &paid.arbitrum).await;
        paid.move_it(&world).await;
        paid.keeper.read_all_and_keep(&world).await;
        assert_eq!(paid.units(&world).await, None);
        let read = async {
            let creator = &paid.seller.creator;
            paid.keeper.feeds.read(creator).await.unwrap();
        };
        let canceled = paid.cancel_before(&world, read).await;
        assert_eq!(canceled, StatusCode::CONFLICT);
        assert_eq!(paid.units(&world).await, Some(PRICE.to_string()));
        world.database.cleanup().await;
    });
}

#[test]
fn the_shop_cancels_no_order_while_a_file_shows_that_another_payment_has_paid_it() {
    run(async |mut world| {
        let mut paid = Paid::new(&mut world, LONG).await;
        paid.pay_twice().await;
        paid.come_too_late(&world).await;
        paid.lose_the_dispatch(&world, Trouble::NoFiles).await;
        paid.keeper.homeservers.set(&paid.seller, None);
        // Paykit gives the receipt before the server records the payment.
        world.dispatch.hold_back_next("POST", "/ops");
        let let_go = async { world.dispatch.let_go() };
        let canceled = async {
            until("the receipt is on its way", || {
                world.dispatch.held_back_now() > 0
            })
            .await;
            paid.cancel_before(&world, let_go).await
        };
        let (given, canceled) = tokio::join!(paid.orders.give(&paid.seller.creator), canceled);
        given.unwrap();
        assert_eq!(canceled, StatusCode::CONFLICT);
        assert_eq!(paid.units(&world).await, Some(PRICE.to_string()));
        assert_eq!(owed(&world, paid.id).await, None);
        world.database.cleanup().await;
    });
}

/// Locks ends a purchase for good as soon as it hears that its payment has expired.
#[test]
fn an_invoice_does_not_expire_while_another_payment_is_credited() {
    run(async |mut world| {
        let mut paid = Paid::invoice(&mut world, LONG).await;
        paid.pay_twice().await;
        look(&world, &paid.arbitrum).await;
        paid.move_it(&world).await;
        paid.keeper.read_all_and_keep(&world).await;
        // The window has closed, and the server waits for no new proof any more.
        end_payment_at(&world, now() - 3 * time::Duration::MINUTE).await;
        sqlx::raw_sql(
            "UPDATE outbox SET usdt_proof_until = NOW();
             CREATE TABLE expiries (invoice UUID);
             CREATE FUNCTION note_expiry() RETURNS TRIGGER LANGUAGE plpgsql AS $$
             BEGIN
                 INSERT INTO expiries VALUES (NEW.id);
                 RETURN NEW;
             END $$;
             CREATE TRIGGER note_expiry AFTER UPDATE ON invoices FOR EACH ROW
                 WHEN (NEW.payment_expired_at IS NOT NULL) EXECUTE FUNCTION note_expiry()",
        )
        .execute(world.database.pool())
        .await
        .unwrap();
        let invoices = invoices(&world);
        let is_credited = async || -> bool {
            sqlx::query_scalar("SELECT credited FROM usdt_proofs")
                .fetch_one(world.database.pool())
                .await
                .unwrap()
        };
        assert!(!is_credited().await);

        let read = async {
            let creator = &paid.seller.creator;
            paid.keeper.feeds.read(creator).await.unwrap();
        };
        let hold = "SELECT 1 FROM invoices WHERE id = $1 FOR UPDATE";
        let expired = invoices.observation_targets();
        paid.hold_up(&world, hold, expired, read).await.unwrap();
        invoices.observation_targets().await.unwrap();
        assert!(is_credited().await);
        let expiries: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM expiries")
            .fetch_one(world.database.pool())
            .await
            .unwrap();
        assert_eq!(expiries, 0);
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_who_removes_the_app_before_their_turn_is_left_alone() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, 1, LONG);
        let homeservers = &keeper.homeservers;
        let (first, _) = keeper.seller(&world, "first", 0).await;
        homeservers.set(&first, Some(Trouble::Silent));
        keeper.read_all(&world).await;
        homeservers.until(1).await;

        // The next one waits until the server is done there.
        let (mut next, _) = keeper.seller(&world, "next", 1).await;
        keeper.read_all(&world).await;
        next.remove(next.app()).await;
        let read = keeper.feeds.read(&next.creator).await;
        assert!(matches!(read, Err(SellerFeedError::ReconnectRequired)));

        homeservers.set(&first, None);
        let kept = timeout(SOON, keeper.feeds.wait_until_kept()).await;
        assert!(kept.is_ok(), "the server is done at the Homeservers");
        assert_eq!(homeservers.visits(&first), 1);
        assert_eq!(homeservers.visits(&next), 0);
        world.database.cleanup().await;
    });
}

#[test]
fn the_server_goes_on_with_no_step_for_an_app_that_the_seller_has_replaced() {
    run(async |mut world| {
        let keeper = Keeper::begin(&mut world, ALL, LONG);
        let (mut seller, history) = keeper.seller(&world, "seller", 0).await;
        let homeservers = &keeper.homeservers;
        homeservers.set(&seller, Some(Trouble::Silent));
        keeper.read_all(&world).await;
        homeservers.until(1).await;
        seller.remove(seller.app()).await;
        world.connect_again(&mut seller).await;
        grant(keeper.feeds.host(), &seller).await;

        // The run for the earlier app ends with the file that it was waiting for, and the next one
        // reads all with the new app.
        homeservers.set(&seller, None);
        let kept = timeout(SOON, keeper.feeds.wait_until_kept()).await;
        assert!(kept.is_ok(), "the server is done at the Homeserver");
        assert_eq!(homeservers.visits(&seller), 2);
        assert_eq!(homeservers.reads(&seller, &history), [2, 1]);
        world.database.cleanup().await;
    });
}
