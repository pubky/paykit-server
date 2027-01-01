//! Credited USDT proofs keep their verified transfer facts when credited during lookup, when
//! credited before or after an earlier lookup of an older transfer, or when the chain stops
//! showing an already-finalized transfer, while keeping pre-finality reorg clearing (distinct from
//! provider outages) and uncredited transfer checks intact for both Marketplace and Locks.
#![recursion_limit = "256"]

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use axum::{Json, Router, extract::State, http::StatusCode, routing::post};
use orders::{
    HOUR, Orders, ask, end_payment_at, invoices, lock, locks_usdt_order_v2, make_it, market, now,
    pay_with, receipted, shop, usdt_order,
};
use paykit_server::{
    application::payment_request_status::UsdtPaymentStatus,
    domain::{
        locks::{CreatorPubky, PubkyLockResource, parse_addressed_lock_resource, parse_bundle_id},
        receiving::USDT_ENDPOINT,
    },
    persistence::PaymentDrainStore,
    usdt::ArbitrumVerifier,
};
use sellers::{Buyer, SellerWallet, World, run};
use serde_json::{Value, json};
use time::Duration;
use tokio::sync::Notify;
use url::Url;
use usdt::{
    Account, Arbitrum, BitkitRail, PRICE, Seen, SeenTransfer, account_of, credit_in, look,
    report_transfer, request_of, seen,
};

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/usdt.rs"]
mod usdt;

const FIRST: &str = "000G40R40M30E209185GR38E1W";
const SECOND: &str = "000G40R40M30E209185GR38E20";
const THIRD: &str = "000G40R40M30E209185GR38E24";

fn extra_lock(creator: &CreatorPubky) -> PubkyLockResource {
    parse_addressed_lock_resource(&format!(
        "{creator}/pub/app.locks/000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RG0.json"
    ))
    .unwrap()
}

type Told = (&'static str, &'static str, Option<(bool, bool, bool, bool)>);

fn told_paid(finalized: bool) -> Told {
    ("accepted", "confirmed", Some((true, true, true, finalized)))
}

const TOLD_NOTHING: Told = ("accepted", "undetected", None);

fn paid(units: u64, finalized: bool) -> Seen {
    Seen {
        payment_state: "confirmed".to_owned(),
        paid: true,
        usdt: Some(SeenTransfer {
            units: units.to_string(),
            confirmed: true,
            amount_matched: true,
            paid_on_time: true,
            finalized,
            not_credited: None,
        }),
    }
}

fn nothing() -> Seen {
    Seen {
        payment_state: "undetected".to_owned(),
        paid: false,
        usdt: None,
    }
}

fn empty_chain() -> Value {
    json!({
        "chain_id": "0xa4b1",
        "finalized_block": "0x0",
        "blocks": {},
        "receipts": {},
    })
}

async fn told(world: &World, creator: &CreatorPubky, bundle: &str) -> Told {
    let bundle = parse_bundle_id(bundle).unwrap();
    let status = invoices(world)
        .provider_v2_status(creator, &bundle)
        .await
        .unwrap()
        .unwrap();
    let usdt = status.usdt_arbitrum.map(|u: UsdtPaymentStatus| {
        (
            u.confirmations > 0,
            u.amount_matched,
            u.paid_on_time,
            u.finalized,
        )
    });
    (status.request_state.as_str(), status.payment_state, usdt)
}

async fn drain_counts(world: &World, lock_res: &PubkyLockResource) -> (u64, u64) {
    let drains = PaymentDrainStore::new(world.database.pool(), Arc::clone(&world.crypto));
    let drain = drains.create(lock_res).await.unwrap();
    assert_eq!(drain.completed(), drain.accepted_count() == 0);
    (drain.accepted_count(), drain.terminal_count())
}

#[derive(Clone)]
struct HoldingProxyState {
    upstream: Url,
    client: reqwest::Client,
    held_once: Arc<AtomicBool>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

async fn proxy_rpc(
    State(state): State<HoldingProxyState>,
    Json(request): Json<Value>,
) -> Json<Value> {
    if request["method"] == "eth_getTransactionReceipt"
        && !state.held_once.swap(true, Ordering::SeqCst)
    {
        state.entered.notify_one();
        state.release.notified().await;
    }
    let response: Value = state
        .client
        .post(state.upstream.clone())
        .json(&request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    Json(response)
}

async fn start_holding_proxy(
    upstream: Url,
) -> (Url, Arc<Notify>, Arc<Notify>, tokio::task::JoinHandle<()>) {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let state = HoldingProxyState {
        upstream,
        client: reqwest::Client::new(),
        held_once: Arc::new(AtomicBool::new(false)),
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url: Url = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let router = Router::new().route("/", post(proxy_rpc)).with_state(state);
    let handle = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (url, entered, release, handle)
}

async fn start_unavailable_rpc() -> (Url, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url: Url = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let router = Router::new().route(
        "/",
        post(|| async { (StatusCode::SERVICE_UNAVAILABLE, "outage") }),
    );
    let handle = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (url, handle)
}

async fn setup_market(world: &World) -> (SellerWallet, Buyer, Orders, Arbitrum) {
    make_it(world, now()).await;
    let (seller, buyer, orders) = market(world).await;
    pay_with(world, USDT_ENDPOINT);
    (seller, buyer, orders, Arbitrum::start().await)
}

/// If a Marketplace order is credited while `check_usdt_proofs` is in flight for an older
/// finalized transfer, `check_usdt_proof` observes the concurrent credit under lock, keeps the
/// verified transfer facts, and preserves finalized facts across subsequent chain misses, while
/// unfinalized Marketplace transfers still clear on a reorg (keeping the receipt and cancel
/// conflict) and uncredited transfers still clear.
#[test]
fn credited_shop_order_keeps_transfer_facts_when_chain_loses_transfer() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = setup_market(&world).await;
        let mut bitkit = world
            .sellers_bitkit_on(&mut seller, BitkitRail::unchecked(&world))
            .await;
        let creator = seller.creator.clone();
        let account = Account::new(1);

        let race_order = usdt_order(&world, &creator, &buyer, "shop-credit-race").await;
        orders.send(&creator).await.unwrap();

        let old_time = now() - Duration::hours(3);
        let race_addr = account_of(&request_of(&mut buyer, "shop-credit-race").await);
        let race_tx = arbitrum.transfer(&account, race_addr, PRICE, old_time);
        arbitrum.finalize();

        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "shop-credit-race",
            &account,
            race_tx,
        )
        .await;
        world.setups.feeds.read(&creator).await.unwrap();

        // Hold `check_usdt_proofs` after `DueProof` has been fetched with `credited = FALSE`.
        let (proxy_url, entered, release, proxy_handle) =
            start_holding_proxy(arbitrum.url.clone()).await;
        let verifier = ArbitrumVerifier::new(proxy_url).unwrap();
        let store = shop(&world);

        let check_fut = store.check_usdt_proofs(&verifier, 100);
        let credit_mid_check = async {
            tokio::time::timeout(std::time::Duration::from_secs(10), entered.notified())
                .await
                .expect("check_usdt_proofs entered eth_getTransactionReceipt");
            credit_in(&mut bitkit, "shop-credit-race").await;
            world.setups.feeds.read(&creator).await.unwrap();
            let credited: bool = sqlx::query_scalar(
                "SELECT proof.credited
                 FROM usdt_proofs proof
                 JOIN outbox ON outbox.id = proof.outbox_id
                 WHERE outbox.marketplace_preparation_id = $1",
            )
            .bind(race_order)
            .fetch_one(world.database.pool())
            .await
            .unwrap();
            assert!(credited, "shop order credited while lookup is in flight");
            release.notify_waiters();
        };
        let (checked, ()) = tokio::join!(check_fut, credit_mid_check);
        checked.unwrap();
        proxy_handle.abort();

        assert_eq!(
            seen(&world, &creator, race_order).await,
            paid(PRICE, true),
            "shop order keeps verified facts when credited during lookup"
        );
        let next_check: Option<time::OffsetDateTime> = sqlx::query_scalar(
            "SELECT proof.next_check_at
             FROM usdt_proofs proof
             JOIN outbox ON outbox.id = proof.outbox_id
             WHERE outbox.marketplace_preparation_id = $1",
        )
        .bind(race_order)
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert!(
            next_check.is_none(),
            "finalized credited shop transfer stops polling"
        );

        // Even if a subsequent check runs against a chain that no longer shows the finalized
        // transfer, finalized transfer facts remain intact.
        sqlx::query(
            "UPDATE usdt_proofs proof
             SET next_check_at = NOW()
             FROM outbox
             WHERE outbox.id = proof.outbox_id AND outbox.marketplace_preparation_id = $1",
        )
        .bind(race_order)
        .execute(world.database.pool())
        .await
        .unwrap();
        let chain_with_race = arbitrum.show(empty_chain());
        look(&world, &arbitrum).await;
        assert_eq!(
            seen(&world, &creator, race_order).await,
            paid(PRICE, true),
            "finalized credited shop order keeps facts across later chain miss"
        );
        arbitrum.show(chain_with_race);
        look(&world, &arbitrum).await;

        // Unfinalized Marketplace reorg contract stays unchanged: a chain miss clears unfinalized
        // transfer facts (so Shop can surface payment_finality = 'reverted') while preserving the
        // receipt, cancel conflict, and repopulation when the transfer reappears; uncredited
        // orders clear both transfer facts and pays. Reuse `arbitrum` (finalized through block 1)
        // so blocks 2 and 3 have distinct tx hashes and remain unfinalized.
        let reorg_order = usdt_order(&world, &creator, &buyer, "shop-unfinalized-reorg").await;
        let uncredited_order = usdt_order(&world, &creator, &buyer, "shop-uncredited-miss").await;
        orders.send(&creator).await.unwrap();

        let reorg_addr = account_of(&request_of(&mut buyer, "shop-unfinalized-reorg").await);
        let uncredited_addr = account_of(&request_of(&mut buyer, "shop-uncredited-miss").await);
        let reorg_tx = arbitrum.transfer(&account, reorg_addr, PRICE, now());
        let uncredited_tx = arbitrum.transfer(&account, uncredited_addr, PRICE, now());

        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "shop-unfinalized-reorg",
            &account,
            reorg_tx,
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "shop-uncredited-miss",
            &account,
            uncredited_tx,
        )
        .await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;

        sqlx::query(
            "UPDATE outbox SET next_attempt_at = NOW() + INTERVAL '1 hour'
             WHERE marketplace_preparation_id = $1",
        )
        .bind(uncredited_order)
        .execute(world.database.pool())
        .await
        .unwrap();
        orders.give(&creator).await.unwrap();
        assert_eq!(
            seen(&world, &creator, reorg_order).await,
            paid(PRICE, false)
        );

        // A provider outage (`Unavailable`) keeps the last known pre-finality facts unchanged,
        // distinct from a real pre-finality reorg.
        let (outage_url, outage_handle) = start_unavailable_rpc().await;
        let outage_verifier = ArbitrumVerifier::new(outage_url).unwrap();
        sqlx::query("UPDATE usdt_proofs SET next_check_at = NOW() WHERE next_check_at IS NOT NULL")
            .execute(world.database.pool())
            .await
            .unwrap();
        shop(&world)
            .check_usdt_proofs(&outage_verifier, 100)
            .await
            .unwrap();
        outage_handle.abort();
        assert_eq!(
            seen(&world, &creator, reorg_order).await,
            paid(PRICE, false),
            "provider outage keeps last known pre-finality shop facts unchanged"
        );

        let before_reorg = arbitrum.show(empty_chain());
        look(&world, &arbitrum).await;
        assert_eq!(
            seen(&world, &creator, reorg_order).await,
            nothing(),
            "unfinalized credited shop transfer still clears on reorg"
        );
        assert_eq!(
            ask(&world, &creator, reorg_order, "cancel").await.0,
            StatusCode::CONFLICT,
            "reorged credited shop order still refuses cancellation"
        );
        assert_eq!(
            seen(&world, &creator, uncredited_order).await,
            nothing(),
            "uncredited shop order clears transfer facts after chain miss"
        );
        let uncredited_pays: bool = sqlx::query_scalar(
            "SELECT proof.pays
             FROM usdt_proofs proof
             JOIN outbox ON outbox.id = proof.outbox_id
             WHERE outbox.marketplace_preparation_id = $1",
        )
        .bind(uncredited_order)
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert!(
            !uncredited_pays,
            "uncredited shop order cannot pay after chain miss"
        );

        // If the reorged transfer returns and finalizes, polling repopulates the transfer facts.
        arbitrum.show(before_reorg);
        arbitrum.finalize();
        look(&world, &arbitrum).await;
        assert_eq!(
            seen(&world, &creator, reorg_order).await,
            paid(PRICE, true),
            "reappeared credited shop transfer repopulates verified facts"
        );

        let mut got_receipts = receipted(&mut buyer).await;
        got_receipts.sort();
        let mut expected_receipts = vec![
            "shop-credit-race".to_owned(),
            "shop-unfinalized-reorg".to_owned(),
        ];
        expected_receipts.sort();
        assert_eq!(
            got_receipts, expected_receipts,
            "original shop receipts remain intact"
        );

        world.database.cleanup().await;
    });
}

/// If a Locks invoice is credited while `check_usdt_proofs` is in flight for an older finalized
/// transfer, `check_usdt_proof` observes the concurrent credit under lock, keeps the verified
/// transfer facts, completes the drain, and preserves finalized facts across later chain misses;
/// pre-finality Locks transfers keep last known facts on provider outage, clear seller-visible
/// facts on a real reorg while preserving historical credit (drain completion and receipt), and
/// repopulate when the transfer reappears, while uncredited Locks invoices still clear.
#[test]
fn credited_lock_invoice_keeps_transfer_facts_when_chain_loses_transfer() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = setup_market(&world).await;
        let mut bitkit = world
            .sellers_bitkit_on(&mut seller, BitkitRail::unchecked(&world))
            .await;
        let creator = seller.creator.clone();
        let account = Account::new(1);
        let lock_race = lock(&creator, 'G');

        locks_usdt_order_v2(&world, &creator, &buyer, &lock_race, FIRST).await;
        orders.send(&creator).await.unwrap();
        end_payment_at(&world, now() + HOUR / 2).await;

        let old_time = now() - Duration::hours(3);
        let race_addr = account_of(&request_of(&mut buyer, FIRST).await);
        let race_tx = arbitrum.transfer(&account, race_addr, PRICE, old_time);
        arbitrum.finalize();

        report_transfer(&world, &mut buyer, &seller, FIRST, &account, race_tx).await;
        world.setups.feeds.read(&creator).await.unwrap();

        // Freeze the active drain while `FIRST` is accepted and uncredited.
        assert_eq!(drain_counts(&world, &lock_race).await, (1, 0));

        // Hold `check_usdt_proofs` after `DueProof` for `FIRST` has been fetched with `credited = FALSE`.
        let (proxy_url, entered, release, proxy_handle) =
            start_holding_proxy(arbitrum.url.clone()).await;
        let verifier = ArbitrumVerifier::new(proxy_url).unwrap();
        let store = shop(&world);

        let check_fut = store.check_usdt_proofs(&verifier, 100);
        let credit_mid_check = async {
            tokio::time::timeout(std::time::Duration::from_secs(10), entered.notified())
                .await
                .expect("check_usdt_proofs entered eth_getTransactionReceipt");
            credit_in(&mut bitkit, FIRST).await;
            world.setups.feeds.read(&creator).await.unwrap();
            let credited_count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM usdt_proofs WHERE credited")
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
            assert_eq!(
                credited_count, 1,
                "locks invoice credited while lookup is in flight"
            );
            release.notify_waiters();
        };
        let (checked, ()) = tokio::join!(check_fut, credit_mid_check);
        checked.unwrap();
        proxy_handle.abort();

        assert_eq!(
            told(&world, &creator, FIRST).await,
            told_paid(true),
            "locks invoice keeps verified facts when credited during lookup"
        );
        let race_pending: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM usdt_proofs WHERE credited AND next_check_at IS NOT NULL",
        )
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert_eq!(
            race_pending, 0,
            "finalized credited locks transfer stops polling"
        );
        assert_eq!(
            drain_counts(&world, &lock_race).await,
            (0, 1),
            "credited locks invoice completes drain cleanly"
        );

        // Even if a subsequent check runs against a chain that no longer shows the finalized
        // transfer, finalized transfer facts remain intact.
        sqlx::query("UPDATE usdt_proofs SET next_check_at = NOW() WHERE credited")
            .execute(world.database.pool())
            .await
            .unwrap();
        let chain_with_race = arbitrum.show(empty_chain());
        look(&world, &arbitrum).await;
        assert_eq!(
            told(&world, &creator, FIRST).await,
            told_paid(true),
            "finalized credited locks invoice keeps facts across later chain miss"
        );
        let race_pending_after: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM usdt_proofs WHERE credited AND next_check_at IS NOT NULL",
        )
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert_eq!(
            race_pending_after, 0,
            "finalized credited locks transfer stops polling even after chain miss"
        );
        arbitrum.show(chain_with_race);

        // Pre-finality Locks reorg contract stays unchanged (matching docs/architecture.md):
        // provider outage keeps last known facts, real reorg clears seller-visible facts while
        // preserving historical credit (drain completion and receipt), reappearance repopulates,
        // and uncredited invoices clear both facts and pays.
        let lock_reorg = lock(&creator, '0');
        let lock_uncredited = extra_lock(&creator);
        locks_usdt_order_v2(&world, &creator, &buyer, &lock_reorg, SECOND).await;
        locks_usdt_order_v2(&world, &creator, &buyer, &lock_uncredited, THIRD).await;
        orders.send(&creator).await.unwrap();
        end_payment_at(&world, now() + HOUR / 2).await;

        let reorg_addr = account_of(&request_of(&mut buyer, SECOND).await);
        let uncredited_addr = account_of(&request_of(&mut buyer, THIRD).await);
        let reorg_tx = arbitrum.transfer(&account, reorg_addr, PRICE, now());
        let uncredited_tx = arbitrum.transfer(&account, uncredited_addr, PRICE, now());

        report_transfer(&world, &mut buyer, &seller, SECOND, &account, reorg_tx).await;
        report_transfer(&world, &mut buyer, &seller, THIRD, &account, uncredited_tx).await;
        world.setups.feeds.read(&creator).await.unwrap();
        look(&world, &arbitrum).await;

        assert_eq!(drain_counts(&world, &lock_reorg).await, (1, 0));

        let uncredited_lock_hash = world
            .crypto
            .lookup_hash(lock_uncredited.to_string().as_bytes());
        let uncredited_outbox: uuid::Uuid = sqlx::query_scalar(
            "SELECT outbox.id
             FROM outbox
             JOIN invoices ON invoices.id = outbox.invoice_id
             WHERE invoices.lock_resource_lookup_hash = $1",
        )
        .bind(uncredited_lock_hash.as_bytes().as_slice())
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        sqlx::query("UPDATE outbox SET next_attempt_at = NOW() + INTERVAL '1 hour' WHERE id = $1")
            .bind(uncredited_outbox)
            .execute(world.database.pool())
            .await
            .unwrap();
        orders.give(&creator).await.unwrap();
        assert_eq!(told(&world, &creator, SECOND).await, told_paid(false));

        // Provider outage (`Unavailable`) preserves pre-finality Locks facts.
        let (outage_url, outage_handle) = start_unavailable_rpc().await;
        let outage_verifier = ArbitrumVerifier::new(outage_url).unwrap();
        sqlx::query("UPDATE usdt_proofs SET next_check_at = NOW() WHERE next_check_at IS NOT NULL")
            .execute(world.database.pool())
            .await
            .unwrap();
        shop(&world)
            .check_usdt_proofs(&outage_verifier, 100)
            .await
            .unwrap();
        outage_handle.abort();
        assert_eq!(
            told(&world, &creator, SECOND).await,
            told_paid(false),
            "provider outage keeps last known pre-finality locks facts unchanged"
        );

        // Real pre-finality reorg clears seller-visible facts while keeping historical credit.
        let before_reorg = arbitrum.show(empty_chain());
        look(&world, &arbitrum).await;
        assert_eq!(
            told(&world, &creator, SECOND).await,
            TOLD_NOTHING,
            "pre-finality credited locks transfer clears seller-visible facts on reorg"
        );
        assert_eq!(
            told(&world, &creator, THIRD).await,
            TOLD_NOTHING,
            "uncredited locks invoice clears transfer facts after chain miss"
        );
        let uncredited_pays: bool =
            sqlx::query_scalar("SELECT pays FROM usdt_proofs WHERE outbox_id = $1")
                .bind(uncredited_outbox)
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert!(
            !uncredited_pays,
            "uncredited locks invoice cannot pay after chain miss"
        );
        assert_eq!(
            drain_counts(&world, &lock_reorg).await,
            (0, 1),
            "historical credit still completes locks drain after pre-finality reorg"
        );

        // When the transfer reappears and finalizes, polling repopulates verified Locks facts.
        arbitrum.show(before_reorg);
        arbitrum.finalize();
        look(&world, &arbitrum).await;
        assert_eq!(
            told(&world, &creator, SECOND).await,
            told_paid(true),
            "reappeared credited locks transfer repopulates verified facts"
        );

        end_payment_at(&world, now() - Duration::minutes(3)).await;
        invoices(&world).observation_targets().await.unwrap();
        assert_eq!(told(&world, &creator, FIRST).await, told_paid(true));
        assert_eq!(told(&world, &creator, SECOND).await, told_paid(true));
        assert_eq!(drain_counts(&world, &lock_race).await, (0, 1));
        assert_eq!(drain_counts(&world, &lock_reorg).await, (0, 1));

        let mut got_receipts = receipted(&mut buyer).await;
        got_receipts.sort();
        let mut expected_receipts = vec![FIRST.to_owned(), SECOND.to_owned()];
        expected_receipts.sort();
        assert_eq!(
            got_receipts, expected_receipts,
            "original locks receipts remain intact"
        );

        world.database.cleanup().await;
    });
}

/// When another seller app credits a transfer older than `EARLY_BLOCK` (`Fit::Older`) for a
/// Marketplace order before `check_usdt_proofs` verifies it, `check_usdt_proofs` records the
/// verified chain facts for the credited order and preserves them across later chain misses, while
/// keeping `Fit::Older` transfers hidden on uncredited orders.
#[test]
fn pre_credited_older_shop_transfer_keeps_verified_transfer_facts() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = setup_market(&world).await;
        let mut bitkit = world
            .sellers_bitkit_on(&mut seller, BitkitRail::unchecked(&world))
            .await;
        let creator = seller.creator.clone();
        let account = Account::new(1);

        let older_order = usdt_order(&world, &creator, &buyer, "older-credited-shop").await;
        let control_order = usdt_order(&world, &creator, &buyer, "older-uncredited-shop").await;
        orders.send(&creator).await.unwrap();

        let old_time = now() - Duration::hours(3);
        let order_addr = account_of(&request_of(&mut buyer, "older-credited-shop").await);
        let control_addr = account_of(&request_of(&mut buyer, "older-uncredited-shop").await);

        let order_tx = arbitrum.transfer(&account, order_addr, PRICE, old_time);
        let control_tx = arbitrum.transfer(&account, control_addr, PRICE, old_time);
        arbitrum.finalize();

        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "older-credited-shop",
            &account,
            order_tx,
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "older-uncredited-shop",
            &account,
            control_tx,
        )
        .await;

        credit_in(&mut bitkit, "older-credited-shop").await;
        world.setups.feeds.read(&creator).await.unwrap();

        let credited_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM usdt_proofs WHERE credited")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert_eq!(credited_count, 1);

        look(&world, &arbitrum).await;

        assert_eq!(
            seen(&world, &creator, older_order).await,
            paid(PRICE, true),
            "pre-credited Fit::Older shop transfer keeps verified facts"
        );
        let remaining_checks: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM usdt_proofs WHERE credited AND next_check_at IS NOT NULL",
        )
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert_eq!(
            remaining_checks, 0,
            "finalized credited shop transfer stops polling"
        );

        assert_eq!(
            seen(&world, &creator, control_order).await,
            nothing(),
            "uncredited Fit::Older shop transfer stays hidden"
        );
        let control_pays: bool = sqlx::query_scalar(
            "SELECT proof.pays
             FROM usdt_proofs proof
             JOIN outbox ON outbox.id = proof.outbox_id
             WHERE outbox.marketplace_preparation_id = $1",
        )
        .bind(control_order)
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert!(!control_pays, "uncredited Fit::Older shop order cannot pay");

        // Forced recheck after chain miss still preserves finalized credited Shop facts.
        sqlx::query("UPDATE usdt_proofs SET next_check_at = NOW() WHERE credited")
            .execute(world.database.pool())
            .await
            .unwrap();
        arbitrum.show(empty_chain());
        look(&world, &arbitrum).await;
        assert_eq!(
            seen(&world, &creator, older_order).await,
            paid(PRICE, true),
            "pre-credited finalized shop transfer stays paid across later chain miss"
        );
        assert_eq!(
            receipted(&mut buyer).await,
            vec!["older-credited-shop".to_owned()],
            "original shop receipt remains intact"
        );

        world.database.cleanup().await;
    });
}

/// When another seller app credits a transfer older than `EARLY_BLOCK` (`Fit::Older`) for a Locks
/// invoice before `check_usdt_proofs` verifies it, `check_usdt_proofs` records the verified chain
/// facts, completes the lock drain, and preserves them across later chain misses, while keeping
/// `Fit::Older` transfers hidden on uncredited Locks invoices.
#[test]
fn pre_credited_older_lock_transfer_keeps_verified_transfer_facts() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = setup_market(&world).await;
        let mut bitkit = world
            .sellers_bitkit_on(&mut seller, BitkitRail::unchecked(&world))
            .await;
        let creator = seller.creator.clone();
        let account = Account::new(1);
        let lock_credited = lock(&creator, 'G');
        let lock_uncredited = lock(&creator, '0');

        locks_usdt_order_v2(&world, &creator, &buyer, &lock_credited, FIRST).await;
        locks_usdt_order_v2(&world, &creator, &buyer, &lock_uncredited, SECOND).await;
        orders.send(&creator).await.unwrap();
        end_payment_at(&world, now() + HOUR / 2).await;

        let old_time = now() - Duration::hours(3);
        let credited_addr = account_of(&request_of(&mut buyer, FIRST).await);
        let control_addr = account_of(&request_of(&mut buyer, SECOND).await);

        let credited_tx = arbitrum.transfer(&account, credited_addr, PRICE, old_time);
        let control_tx = arbitrum.transfer(&account, control_addr, PRICE, old_time);
        arbitrum.finalize();

        report_transfer(&world, &mut buyer, &seller, FIRST, &account, credited_tx).await;
        report_transfer(&world, &mut buyer, &seller, SECOND, &account, control_tx).await;
        world.setups.feeds.read(&creator).await.unwrap();

        // Freeze the active drain while the invoice is accepted and uncredited.
        assert_eq!(drain_counts(&world, &lock_credited).await, (1, 0));

        credit_in(&mut bitkit, FIRST).await;
        world.setups.feeds.read(&creator).await.unwrap();

        let credited_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM usdt_proofs WHERE credited")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert_eq!(credited_count, 1);

        look(&world, &arbitrum).await;

        assert_eq!(
            told(&world, &creator, FIRST).await,
            told_paid(true),
            "pre-credited Fit::Older locks transfer keeps verified facts"
        );
        let remaining_checks: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM usdt_proofs WHERE credited AND next_check_at IS NOT NULL",
        )
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert_eq!(
            remaining_checks, 0,
            "finalized credited locks transfer stops polling"
        );

        assert_eq!(
            told(&world, &creator, SECOND).await,
            TOLD_NOTHING,
            "uncredited Fit::Older locks transfer stays hidden"
        );
        let control_pays: bool =
            sqlx::query_scalar("SELECT pays FROM usdt_proofs WHERE NOT credited")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert!(
            !control_pays,
            "uncredited Fit::Older locks invoice cannot pay"
        );

        end_payment_at(&world, now() - Duration::minutes(3)).await;
        invoices(&world).observation_targets().await.unwrap();
        assert_eq!(
            drain_counts(&world, &lock_credited).await,
            (0, 1),
            "pre-credited Fit::Older locks invoice completes drain"
        );

        // Forced recheck after chain miss still preserves credited Locks transfer facts.
        sqlx::query("UPDATE usdt_proofs SET next_check_at = NOW() WHERE credited")
            .execute(world.database.pool())
            .await
            .unwrap();
        arbitrum.show(empty_chain());
        look(&world, &arbitrum).await;
        assert_eq!(
            told(&world, &creator, FIRST).await,
            told_paid(true),
            "pre-credited locks transfer stays paid across later chain miss"
        );
        assert_eq!(
            receipted(&mut buyer).await,
            vec![FIRST.to_owned()],
            "original locks receipt remains intact"
        );

        world.database.cleanup().await;
    });
}

/// If `check_usdt_proofs` already polled a finalized `Fit::Older` transfer while uncredited
/// (discarding it and clearing `next_check_at`), crediting that transfer later via another seller
/// app re-arms verification so both Shop and Locks record its verified transfer facts.
#[test]
fn post_poll_credit_of_older_transfer_rechecks_and_keeps_facts() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = setup_market(&world).await;
        let mut bitkit = world
            .sellers_bitkit_on(&mut seller, BitkitRail::unchecked(&world))
            .await;
        let creator = seller.creator.clone();
        let account = Account::new(1);
        let lock_res = lock(&creator, 'G');

        let shop_order = usdt_order(&world, &creator, &buyer, "post-poll-older-shop").await;
        locks_usdt_order_v2(&world, &creator, &buyer, &lock_res, FIRST).await;
        orders.send(&creator).await.unwrap();
        end_payment_at(&world, now() + HOUR / 2).await;

        let old_time = now() - Duration::hours(3);
        let shop_addr = account_of(&request_of(&mut buyer, "post-poll-older-shop").await);
        let lock_addr = account_of(&request_of(&mut buyer, FIRST).await);
        let shop_tx = arbitrum.transfer(&account, shop_addr, PRICE, old_time);
        let lock_tx = arbitrum.transfer(&account, lock_addr, PRICE, old_time);
        arbitrum.finalize();

        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "post-poll-older-shop",
            &account,
            shop_tx,
        )
        .await;
        report_transfer(&world, &mut buyer, &seller, FIRST, &account, lock_tx).await;
        world.setups.feeds.read(&creator).await.unwrap();

        assert_eq!(drain_counts(&world, &lock_res).await, (1, 0));

        // First poll while uncredited sees `Fit::Older` + finalized -> clears `next_check_at`.
        look(&world, &arbitrum).await;
        assert_eq!(seen(&world, &creator, shop_order).await, nothing());
        assert_eq!(told(&world, &creator, FIRST).await, TOLD_NOTHING);
        let pending_before_credit: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM usdt_proofs WHERE next_check_at IS NOT NULL")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert_eq!(
            pending_before_credit, 0,
            "finalized uncredited Fit::Older proofs stopped polling before credit"
        );

        // Seller's other app later credits both transfers -> `set_credit` re-arms `next_check_at`.
        credit_in(&mut bitkit, "post-poll-older-shop").await;
        credit_in(&mut bitkit, FIRST).await;
        world.setups.feeds.read(&creator).await.unwrap();

        let rearmed: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM usdt_proofs WHERE credited AND next_check_at IS NOT NULL",
        )
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert_eq!(rearmed, 2, "post-poll credit re-arms chain verification");

        // Regular `check_usdt_proofs` (without manual SQL re-arming) now populates both proofs.
        shop(&world)
            .check_usdt_proofs(&arbitrum.verifier(), 100)
            .await
            .unwrap();
        assert_eq!(
            seen(&world, &creator, shop_order).await,
            paid(PRICE, true),
            "post-poll credited Fit::Older shop order populates verified facts"
        );
        assert_eq!(
            told(&world, &creator, FIRST).await,
            told_paid(true),
            "post-poll credited Fit::Older locks invoice populates verified facts"
        );
        let remaining_checks: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM usdt_proofs WHERE next_check_at IS NOT NULL")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert_eq!(
            remaining_checks, 0,
            "finalized credited transfers stop polling once verified"
        );

        end_payment_at(&world, now() - Duration::minutes(3)).await;
        invoices(&world).observation_targets().await.unwrap();
        assert_eq!(
            drain_counts(&world, &lock_res).await,
            (0, 1),
            "post-poll credited Fit::Older locks invoice completes drain"
        );
        let mut got_receipts = receipted(&mut buyer).await;
        got_receipts.sort();
        let mut expected_receipts = vec![FIRST.to_owned(), "post-poll-older-shop".to_owned()];
        expected_receipts.sort();
        assert_eq!(got_receipts, expected_receipts);

        world.database.cleanup().await;
    });
}

/// Once a proof has finalized transfer facts and is credited, finality is monotonic for both
/// Marketplace and Locks: crediting an already-finalized payable proof does not re-arm polling,
/// and even if a follow-up check runs against a valid receipt with a lagging finalized block tip
/// followed by a chain miss (including for a finalized late transfer whose credit re-armed
/// `next_check_at`), the finalized facts are never downgraded or cleared and polling stays stopped.
#[test]
fn finalized_credited_transfer_never_downgrades_on_lagging_finality_or_miss() {
    run(async |world| {
        let (mut seller, mut buyer, orders, arbitrum) = setup_market(&world).await;
        let mut bitkit = world
            .sellers_bitkit_on(&mut seller, BitkitRail::unchecked(&world))
            .await;
        let creator = seller.creator.clone();
        let account = Account::new(1);
        let lock_timely = lock(&creator, 'G');
        let lock_late = lock(&creator, '0');

        let timely_shop = usdt_order(&world, &creator, &buyer, "final-timely-shop").await;
        let late_shop = usdt_order(&world, &creator, &buyer, "final-late-shop").await;
        locks_usdt_order_v2(&world, &creator, &buyer, &lock_timely, FIRST).await;
        locks_usdt_order_v2(&world, &creator, &buyer, &lock_late, SECOND).await;
        orders.send(&creator).await.unwrap();
        end_payment_at(&world, now() + HOUR / 2).await;

        let timely_shop_addr = account_of(&request_of(&mut buyer, "final-timely-shop").await);
        let late_shop_addr = account_of(&request_of(&mut buyer, "final-late-shop").await);
        let timely_lock_addr = account_of(&request_of(&mut buyer, FIRST).await);
        let late_lock_addr = account_of(&request_of(&mut buyer, SECOND).await);

        let timely_shop_tx = arbitrum.transfer(&account, timely_shop_addr, PRICE, now());
        let timely_lock_tx = arbitrum.transfer(&account, timely_lock_addr, PRICE, now());
        let late_time = now() + Duration::hours(3);
        let late_shop_tx = arbitrum.transfer(&account, late_shop_addr, PRICE, late_time);
        let late_lock_tx = arbitrum.transfer(&account, late_lock_addr, PRICE, late_time);
        arbitrum.finalize();

        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "final-timely-shop",
            &account,
            timely_shop_tx,
        )
        .await;
        report_transfer(
            &world,
            &mut buyer,
            &seller,
            "final-late-shop",
            &account,
            late_shop_tx,
        )
        .await;
        report_transfer(&world, &mut buyer, &seller, FIRST, &account, timely_lock_tx).await;
        report_transfer(&world, &mut buyer, &seller, SECOND, &account, late_lock_tx).await;
        world.setups.feeds.read(&creator).await.unwrap();

        assert_eq!(drain_counts(&world, &lock_timely).await, (1, 0));
        assert_eq!(drain_counts(&world, &lock_late).await, (1, 0));

        // 1. Poll finalized facts while uncredited -> all 4 stop polling (`next_check_at = NULL`).
        look(&world, &arbitrum).await;
        let pending_after_final: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM usdt_proofs WHERE next_check_at IS NOT NULL")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert_eq!(pending_after_final, 0);

        // 2a. Credit the timely finalized proofs via `orders.give` (`pays = TRUE`): polling stays
        // stopped without re-arming `next_check_at`.
        orders.give(&creator).await.unwrap();
        assert_eq!(seen(&world, &creator, timely_shop).await, paid(PRICE, true));
        assert_eq!(told(&world, &creator, FIRST).await, told_paid(true));
        let pending_after_timely_credit: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM usdt_proofs WHERE next_check_at IS NOT NULL")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert_eq!(
            pending_after_timely_credit, 0,
            "crediting already-finalized payable proofs does not re-arm polling"
        );

        // 2b. Credit the late finalized proofs via another seller app (`pays = FALSE`): `set_credit`
        // re-arms `next_check_at` because `NOT pays`, exercising an automatic follow-up check.
        credit_in(&mut bitkit, "final-late-shop").await;
        credit_in(&mut bitkit, SECOND).await;
        world.setups.feeds.read(&creator).await.unwrap();
        assert_eq!(seen(&world, &creator, late_shop).await, paid(PRICE, true));
        assert_eq!(told(&world, &creator, SECOND).await, told_paid(true));
        let rearmed_late: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM usdt_proofs WHERE next_check_at IS NOT NULL")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert_eq!(rearmed_late, 2);

        // 3. Re-arm timely proofs too and show a valid receipt with a lagging finalized tip
        // (`finalized_block = 0x0`, so `verify_signed` returns `Ok(Some(finalized: false))`).
        sqlx::query("UPDATE usdt_proofs SET next_check_at = NOW()")
            .execute(world.database.pool())
            .await
            .unwrap();
        let mut lagging = arbitrum.show(empty_chain());
        lagging["finalized_block"] = json!("0x0");
        arbitrum.show(lagging);

        shop(&world)
            .check_usdt_proofs(&arbitrum.verifier(), 100)
            .await
            .unwrap();

        assert_eq!(
            seen(&world, &creator, timely_shop).await,
            paid(PRICE, true),
            "timely finalized shop transfer does not downgrade on lagging finality tip"
        );
        assert_eq!(
            seen(&world, &creator, late_shop).await,
            paid(PRICE, true),
            "late finalized shop transfer does not downgrade on lagging finality tip"
        );
        assert_eq!(
            told(&world, &creator, FIRST).await,
            told_paid(true),
            "timely finalized locks transfer does not downgrade on lagging finality tip"
        );
        assert_eq!(
            told(&world, &creator, SECOND).await,
            told_paid(true),
            "late finalized locks transfer does not downgrade on lagging finality tip"
        );
        let pending_after_lag: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM usdt_proofs WHERE next_check_at IS NOT NULL")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert_eq!(
            pending_after_lag, 0,
            "finalized credited proofs stop polling even when tip lags"
        );

        // 4. Follow with a chain miss (`empty_chain`): finalized facts stay monotonically intact.
        sqlx::query("UPDATE usdt_proofs SET next_check_at = NOW()")
            .execute(world.database.pool())
            .await
            .unwrap();
        arbitrum.show(empty_chain());
        shop(&world)
            .check_usdt_proofs(&arbitrum.verifier(), 100)
            .await
            .unwrap();

        assert_eq!(seen(&world, &creator, timely_shop).await, paid(PRICE, true));
        assert_eq!(seen(&world, &creator, late_shop).await, paid(PRICE, true));
        assert_eq!(told(&world, &creator, FIRST).await, told_paid(true));
        assert_eq!(told(&world, &creator, SECOND).await, told_paid(true));
        let pending_after_miss: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM usdt_proofs WHERE next_check_at IS NOT NULL")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert_eq!(
            pending_after_miss, 0,
            "finalized credited proofs stay stopped after chain miss"
        );

        end_payment_at(&world, now() - Duration::minutes(3)).await;
        invoices(&world).observation_targets().await.unwrap();
        assert_eq!(drain_counts(&world, &lock_timely).await, (0, 1));
        assert_eq!(drain_counts(&world, &lock_late).await, (0, 1));

        world.database.cleanup().await;
    });
}
