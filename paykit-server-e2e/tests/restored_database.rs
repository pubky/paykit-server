//! A server whose database was put back to an earlier copy.
#![recursion_limit = "256"]

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use alloy_primitives::Address;
use async_trait::async_trait;
use axum::http::StatusCode;
use bitcoin::{OutPoint, Txid, hashes::Hash};
use common::marketplace_rig::USDT_ADDRESS;
use homeservers::Homeservers;
use orders::{
    AMOUNT, BITCOIN, HOUR, Orders, Payment, ask, assert_order, damage_record, invoices, lock,
    locks_order, locks_order_v2, market, now, pass_pause, pay_with, prepared_order,
    prove_payment_of, receipted, references, shop, shop_order, shop_status, usdt_only_order,
    usdt_order,
};
use paykit_sdk_v02::{
    Asset, Decimal, Paykit, PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload,
    PaymentReference, RequestDestination, RequestDraft, RequestStatus,
};
use paykit_server::{
    application::{
        create_invoice::derive_bip84_p2wpkh_address,
        marketplace_preparation::{PrepareMarketplaceRequest, PrepareMarketplaceService},
        payment_request_status::PaymentRequestStatusOperations,
    },
    bitcoin::{ObservationTarget, ObservedOutput},
    config::BitcoinNetwork,
    domain::{
        invoice::CriterionAsset,
        locks::{CreatorPubky, parse_bundle_id},
        receiving::USDT_ENDPOINT,
    },
    persistence::{MarketplaceActivationInput, identity_key},
    seller_app::SellerAppError,
    seller_connections::seller_preparation,
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_setup::{SellerSetup, SellerSetupError},
    startup::initialize_database,
    workers::observer::{ElectrumPort, ObserverError, observe_marketplace_once_at},
};
use pubky_dispatch_client::{
    app::HomeserverReader,
    transport::{BoxFuture, TransportError},
};
use sellers::{Buyer, SellerWallet, WAIT, World, account, at_once, run, stored_account};
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use tokio::sync::Notify;
use usdt::{
    Account, Arbitrum, BitkitRail, PRICE, Transfer, account_of, credit_in, look, record_of,
    report_transfer, request_of, seen,
};
use uuid::Uuid;

mod common;
#[path = "fixtures/homeservers.rs"]
mod homeservers;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/usdt.rs"]
mod usdt;

const BUNDLE: &str = "000G40R40M30E209185GR38E1W";
const DAY_MS: u64 = 24 * 60 * 60 * 1_000;

/// A chain with a payment to each of these addresses. It can be away.
#[derive(Default)]
struct Chain {
    paid: Mutex<Vec<String>>,
    away: AtomicBool,
    asked: Notify,
    /// It answers nobody while somebody else has this.
    answers: tokio::sync::Mutex<()>,
}

#[async_trait]
impl ElectrumPort for Chain {
    async fn observations(
        &self,
        targets: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError> {
        self.asked.notify_one();
        drop(self.answers.lock().await);
        if self.away.load(Ordering::SeqCst) {
            return Err(ObserverError::Unavailable);
        }
        let paid = self.paid.lock().unwrap();
        let asked = |address: &&String| targets.iter().any(|target| target.address() == *address);
        let paid = (1..).zip(paid.iter()).filter(|(_, paid)| asked(paid));
        let outputs = paid.map(|(transaction, address)| ObservedOutput {
            network: BitcoinNetwork::Regtest,
            address: address.clone(),
            outpoint: OutPoint::new(Txid::from_byte_array([transaction; 32]), 0),
            sats: AMOUNT,
            confirmations: 1,
            block_time: Some(now()),
            present: true,
        });
        Ok(outputs.collect())
    }
}

impl Chain {
    fn pay(&self, address: String) {
        self.paid.lock().unwrap().push(address);
    }

    fn set_away(&self, away: bool) {
        self.away.store(away, Ordering::SeqCst);
    }
}

/// An address of the seller's account.
fn address_of(seller: &SellerWallet, index: i64) -> String {
    let account = stored_account(&seller.account);
    let network = &BitcoinNetwork::Regtest;
    derive_bip84_p2wpkh_address(&account.xpub, account.account_index, network, index).unwrap()
}

/// The buyer orders something at the shop, with the next address of the seller's account.
async fn order_something(world: &World, seller: &SellerWallet, buyer: &Buyer) -> Uuid {
    let creator = &seller.creator;
    let preparation = preparation(world, Arc::clone(&world.setups.feeds));
    let order = preparation.prepare(purchase(creator, buyer, Uuid::new_v4()));
    let order = MarketplaceActivationInput {
        creator,
        invoice_id: order.await.unwrap().invoice_id(),
        amount: AMOUNT,
        asset: CriterionAsset::Btc,
    };
    let activated = shop(world).activate(order).await.unwrap();
    activated.unwrap().invoice_id()
}

fn preparation(world: &World, feeds: Arc<SellerFeeds>) -> PrepareMarketplaceService {
    let network = BitcoinNetwork::Regtest;
    seller_preparation(
        feeds,
        Arc::new(shop(world)),
        &world.config().paykit,
        network,
    )
    .with_request_deadline(HOUR)
}

fn purchase(creator: &CreatorPubky, buyer: &Buyer, id: Uuid) -> PrepareMarketplaceRequest {
    PrepareMarketplaceRequest {
        creator: creator.clone(),
        reader: buyer.reader.clone(),
        reference: id.to_string(),
        amount: AMOUNT,
        asset: CriterionAsset::Btc,
        accepted_assets: None,
        operation_id: id.to_string(),
        payment_window_seconds: HOUR.as_secs(),
        description: None,
    }
}

/// The server starts again.
fn start_on(world: &mut World, chain: &Arc<Chain>) -> Orders {
    let feeds = SellerFeeds::new(world.host());
    let feeds = feeds.with_chain(Arc::clone(chain) as _, BitcoinNetwork::Regtest);
    world.setups.feeds = Arc::new(feeds);
    orders::orders(world)
}

/// The same, and the operator says that the database was put back by this time.
async fn start(world: &mut World, chain: &Arc<Chain>, restored_at: &str) -> Orders {
    let mut config = world.config();
    config.set_database_restored_at(restored_at).unwrap();
    initialize_database(&config).await.unwrap();
    start_on(world, chain)
}

/// The database is put back to the last copy, and the server starts with it.
async fn start_restored(world: &mut World) -> (Orders, String) {
    world.put_back().await;
    let restored_at = now().format(&Rfc3339).unwrap();
    let orders = start(world, &Arc::default(), &restored_at).await;
    (orders, restored_at)
}

async fn restores_due(world: &World) -> i64 {
    world.host().apps().restores_due().await.unwrap()
}

/// The server can't send the request of this order before tomorrow.
async fn hold_back(world: &World, id: Uuid) {
    sqlx::query(
        "UPDATE outbox SET next_attempt_at = NOW() + INTERVAL '1 day'
         WHERE marketplace_preparation_id = $1",
    )
    .bind(id)
    .execute(world.database.pool())
    .await
    .unwrap();
}

/// The server can record nothing about an order until [`allow_changes_of_orders`].
async fn refuse_changes_of_orders(world: &World) {
    sqlx::raw_sql(
        "CREATE FUNCTION refuse() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'refused';
         END $$;
         CREATE TRIGGER refuse BEFORE UPDATE ON outbox
             FOR EACH ROW EXECUTE FUNCTION refuse()",
    )
    .execute(world.database.pool())
    .await
    .unwrap();
}

async fn allow_changes_of_orders(world: &World) {
    let allow = sqlx::query("DROP TRIGGER refuse ON outbox");
    allow.execute(world.database.pool()).await.unwrap();
}

/// An order that no copy has: its request names this address.
async fn lost_order(orders: &Orders, creator: &CreatorPubky, buyer: &Buyer, address: &str) {
    let amount = PaymentAmount {
        asset: Asset::new("btc").unwrap(),
        value: Decimal::new("0.00000100").unwrap(),
    };
    let endpoint = PaymentEndpointIdentifier::new(BITCOIN).unwrap();
    let endpoints = [(endpoint, PaymentEndpointPayload::new(address).unwrap())];
    let draft = RequestDraft::new(
        amount,
        PaymentReference::new("lost").unwrap(),
        RequestDestination::Endpoints(endpoints.into()),
    );
    let buyer = identity_key(&buyer.reader).unwrap();
    let sent = orders.feeds().with(creator, move |paykit| {
        Box::pin(async move { Ok(Box::pin(paykit.send_request(buyer, draft)).await?) })
    });
    sent.await.unwrap();
    orders.feeds().wait_until_sent().await;
}

async fn pay(world: &World, buyer: &mut Buyer, reference: &str) {
    let mut requests = buyer.requests().await.into_iter();
    let request = requests.find(|request| request.payment_reference == reference);
    let request = request.unwrap();
    prove_payment_of(world, &request);
    buyer.try_pay(&request).await.unwrap();
}

#[test]
fn a_request_that_went_out_later_is_found_and_none_goes_out_twice() {
    // With a new receive key, which a copy that is a few hours old can lack or not.
    for newer_key in [false, true] {
        run(async move |mut world| {
            let (seller, mut buyer, orders) = market(&world).await;
            let creator = &seller.creator;
            let open = shop_order(&world, creator, &buyer, "open", HOUR).await;
            orders.send(creator).await.unwrap();
            let sent = shop_order(&world, creator, &buyer, "sent", HOUR).await;
            let locked = lock(creator, '0');
            let locked = locks_order_v2(&world, creator, &buyer, &locked, "locked", 1).await;
            let unsent = shop_order(&world, creator, &buyer, "unsent", HOUR).await;
            hold_back(&world, unsent).await;
            let prepared = prepared_order(&world, creator, &buyer, "prepared").await;
            world.back_up().await;

            for _ in 0..if newer_key { 3 } else { 0 } {
                world.dispatch.advance_ms(2 * DAY_MS);
                orders.feeds().read(creator).await.unwrap();
            }
            orders.send(creator).await.unwrap();
            shop_order(&world, creator, &buyer, "later", HOUR).await;
            orders.send(creator).await.unwrap();
            let arrived = ["later", "locked", "open", "sent"];
            assert_eq!(references(&buyer.requests().await), arrived);
            pay(&world, &mut buyer, "open").await;

            let (orders, restored_at) = start_restored(&mut world).await;
            assert_eq!(restores_due(&world).await, 1);
            assert!(orders.read(creator).await);
            assert_eq!(restores_due(&world).await, 0);
            assert_order(&world, open, "delivered", Some("proof_submitted")).await;
            // The restored app doesn't know whether they have arrived.
            for id in [sent, locked] {
                assert_order(&world, id, "sent", Some("proposed")).await;
            }
            assert_order(&world, unsent, "permanently_failed", None).await;
            let (_, status) = ask(&world, creator, prepared, "status").await;
            assert_eq!(status["state"], "voided");

            // The orders of the copy go on, and nobody is asked again.
            let payment = Payment(1, &[("open", AMOUNT)]);
            payment.seen(&world, Some(1), now()).await;
            orders.give(creator).await.unwrap();
            orders.send(creator).await.unwrap();
            assert_eq!(receipted(&mut buyer).await, ["open"]);
            assert_eq!(references(&buyer.requests().await), arrived);
            assert_eq!(world.next_address().await, 5 + 20);

            // Another start with the same time changes nothing.
            let new = shop_order(&world, creator, &buyer, "new", HOUR).await;
            let orders = start(&mut world, &Arc::default(), &restored_at).await;
            assert_eq!(restores_due(&world).await, 0);
            orders.send(creator).await.unwrap();
            assert_order(&world, new, "delivered", Some("proposed")).await;
            assert_eq!(buyer.requests().await.len(), arrived.len() + 1);
            assert_eq!(world.next_address().await, 5 + 20 + 1);
            world.database.cleanup().await;
        });
    }
}

#[test]
fn a_seller_sends_nothing_until_they_are_restored() {
    run(async |mut world| {
        let (seller, buyer, _) = market(&world).await;
        let creator = &seller.creator;
        world.back_up().await;
        world.put_back().await;
        let restored_at = now().format(&Rfc3339).unwrap();
        let chain = Arc::<Chain>::default();
        chain.set_away(true);
        // Whether an address is used isn't known, also after another start.
        for _ in 0..2 {
            let orders = start(&mut world, &chain, &restored_at).await;
            let read = orders.feeds().read(creator).await;
            assert!(matches!(
                read,
                Err(SellerFeedError::App(SellerAppError::Unfinished))
            ));
            assert_eq!(restores_due(&world).await, 1);
            assert_eq!(world.next_address().await, 0);
        }
        let new = shop_order(&world, creator, &buyer, "new", HOUR).await;
        let orders = orders::orders(&world);
        let sent = orders.send(creator).await;
        assert!(matches!(
            sent,
            Err(SellerFeedError::App(SellerAppError::Unfinished))
        ));
        assert_order(&world, new, "queued", None).await;

        chain.set_away(false);
        orders.feeds().read_quiet_sellers().await.unwrap();
        assert_eq!(restores_due(&world).await, 0);
        assert_eq!(world.next_address().await, 1 + 20);
        orders.send(creator).await.unwrap();
        assert_order(&world, new, "delivered", Some("proposed")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_who_cannot_be_restored_holds_up_nobody() {
    run(async |mut world| {
        let (seller, buyer, _) = market(&world).await;
        let mut other = world.seller("other", 1).await;
        world.connect(&mut other).await;
        let apps = world.apps().await;
        world.write_other_version(apps[1].0).await;
        world.back_up().await;

        let (orders, _) = start_restored(&mut world).await;
        orders.feeds().read_quiet_sellers().await.unwrap();
        assert_eq!(restores_due(&world).await, 1);
        assert!(orders.feeds().is_unusable(apps[1].0));
        let new = shop_order(&world, &seller.creator, &buyer, "new", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        assert_order(&world, new, "delivered", Some("proposed")).await;

        other.remove(world.app_id(apps[1].0).await).await;
        world.connect_again(&mut other).await;
        orders.feeds().read(&other.creator).await.unwrap();
        assert_eq!(restores_due(&world).await, 0);
        world.database.cleanup().await;
    });
}

#[test]
fn a_new_app_of_the_seller_uses_no_address_again_either() {
    run(async |mut world| {
        let (mut seller, buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        shop_order(&world, &creator, &buyer, "open", HOUR).await;
        orders.send(&creator).await.unwrap();
        world.back_up().await;
        seller.remove(seller.app()).await;

        let (orders, _) = start_restored(&mut world).await;
        let read = orders.feeds().read(&creator).await;
        assert!(matches!(read, Err(SellerFeedError::ReconnectRequired)));
        world.connect_again(&mut seller).await;
        assert_eq!(world.next_address().await, 1);
        assert_eq!(restores_due(&world).await, 1);
        assert!(orders.feeds().read(&creator).await.unwrap().0);
        assert_eq!(world.next_address().await, 1 + 20);
        assert_eq!(restores_due(&world).await, 0);
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

/// A seller who connected another account after the copy was made. A lost order names its address of
/// index 2.
async fn market_with_a_lost_account(world: &mut World) -> (SellerWallet, Buyer) {
    let (mut seller, buyer, _) = market(world).await;
    world.back_up().await;
    seller.account = account(1);
    world.connect_again(&mut seller).await;
    let orders = orders::orders(world);
    lost_order(&orders, &seller.creator, &buyer, &address_of(&seller, 2)).await;
    (seller, buyer)
}

#[test]
fn an_account_that_the_copy_lacks_uses_no_address_again_either() {
    run(async |mut world| {
        let (mut seller, _) = market_with_a_lost_account(&mut world).await;
        let creator = seller.creator.clone();
        let (orders, _) = start_restored(&mut world).await;
        assert!(orders.feeds().read(&creator).await.unwrap().0);
        assert_eq!(world.next_address().await, 20);
        // Keeps the index of each commit from here on.
        sqlx::raw_sql(
            "CREATE TABLE next_addresses (index BIGINT);
             CREATE FUNCTION keep_next_address() RETURNS TRIGGER LANGUAGE plpgsql AS $$
             BEGIN
                 INSERT INTO next_addresses SELECT next_child_index FROM creators;
                 RETURN NULL;
             END $$;
             CREATE CONSTRAINT TRIGGER keep_next_address AFTER UPDATE ON creators
                 DEFERRABLE INITIALLY DEFERRED
                 FOR EACH ROW EXECUTE FUNCTION keep_next_address()",
        )
        .execute(world.database.pool())
        .await
        .unwrap();

        world.connect_again(&mut seller).await;
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(
            stored.bitcoin_account,
            Some(stored_account(&seller.account))
        );
        assert_eq!(world.next_address().await, 2 + 1);
        let indexes = sqlx::query_scalar("SELECT DISTINCT index FROM next_addresses");
        let indexes: Vec<i64> = indexes.fetch_all(world.database.pool()).await.unwrap();
        assert_eq!(indexes, [2 + 1]);
        world.database.cleanup().await;
    });
}

/// The app doesn't know every payment to such an account either.
#[test]
fn a_paid_address_of_an_account_that_the_copy_lacks_is_left_out() {
    run(async |mut world| {
        let (mut seller, _) = market_with_a_lost_account(&mut world).await;
        world.put_back().await;
        let restored_at = now().format(&Rfc3339).unwrap();
        let chain = Arc::<Chain>::default();
        chain.pay(address_of(&seller, 4));
        let orders = start(&mut world, &chain, &restored_at).await;
        assert!(orders.feeds().read(&seller.creator).await.unwrap().0);
        assert_eq!(world.next_address().await, 20);
        world.connect_again(&mut seller).await;
        assert_eq!(world.next_address().await, 4 + 1 + 20);
        world.database.cleanup().await;
    });
}

/// They get a new label, so their app knows none of the lost orders. That can also be long after
/// everybody else was restored.
#[test]
fn a_seller_whom_the_copy_lacks_uses_no_paid_address_again() {
    run(async |mut world| {
        world.back_up().await;
        let (mut seller, buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        for _ in 0..3 {
            order_something(&world, &seller, &buyer).await;
        }
        orders.send(&creator).await.unwrap();
        let chain = Arc::<Chain>::default();
        chain.pay(address_of(&seller, 1));

        world.put_back().await;
        start_on(&mut world, &chain);
        seller.remove(seller.app()).await;
        world.connect(&mut seller).await;
        let mut new = Vec::new();
        for _ in 0..2 {
            new.push(order_something(&world, &seller, &buyer).await);
        }
        let shop = shop(&world);
        let targets = shop.observation_targets_at(now()).await.unwrap();
        let network = &BitcoinNetwork::Regtest;
        observe_marketplace_once_at(chain.as_ref(), &shop, network, &targets, now())
            .await
            .unwrap();
        for id in new {
            let [_, payment] = shop_status(&world, &creator, id).await;
            assert_eq!(payment, "undetected");
        }
        assert_eq!(world.next_address().await, 1 + 1 + 20 + 2);
        world.database.cleanup().await;
    });
}

/// Which addresses somebody has paid to. A shop makes many orders that nobody pays, and each has an
/// address.
const PAID: [&[i64]; 2] = [&[25], &[0, 1_000]];

#[test]
fn a_connected_account_leaves_out_an_address_paid_after_many_unpaid_ones() {
    for paid in PAID {
        run(async move |mut world| {
            world.back_up().await;
            let (mut seller, _, _) = market(&world).await;
            let chain = Arc::<Chain>::default();
            for index in paid {
                chain.pay(address_of(&seller, *index));
            }
            world.put_back().await;
            start_on(&mut world, &chain);
            seller.remove(seller.app()).await;
            world.connect(&mut seller).await;
            assert_eq!(world.next_address().await, paid[paid.len() - 1] + 1 + 20);
            world.database.cleanup().await;
        });
    }
}

#[test]
fn a_restored_seller_leaves_out_an_address_paid_after_many_unpaid_ones() {
    for paid in PAID {
        run(async move |mut world| {
            let (seller, _, _) = market(&world).await;
            world.back_up().await;
            let chain = Arc::<Chain>::default();
            for index in paid {
                chain.pay(address_of(&seller, *index));
            }
            world.put_back().await;
            let restored_at = now().format(&Rfc3339).unwrap();
            let orders = start(&mut world, &chain, &restored_at).await;
            assert!(orders.feeds().read(&seller.creator).await.unwrap().0);
            assert_eq!(world.next_address().await, paid[paid.len() - 1] + 1 + 20);
            world.database.cleanup().await;
        });
    }
}

/// The server looks for used addresses up to 1,000 past the ones it knows. An order in USDT alone
/// doesn't move the next one out of its sight.
#[test]
fn an_order_in_usdt_alone_hides_no_used_address_from_a_restored_seller() {
    run(async |mut world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        world.back_up().await;
        world.set_next_address(999).await;
        usdt_only_order(&world, creator, &buyer, "usdt").await;
        order_something(&world, &seller, &buyer).await;
        orders.send(creator).await.unwrap();

        let (orders, _) = start_restored(&mut world).await;
        assert!(orders.feeds().read(creator).await.unwrap().0);
        assert_eq!(world.next_address().await, 999 + 1 + 20);
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_connects_only_once_the_chain_can_be_read() {
    run(async |mut world| {
        let chain = Arc::<Chain>::default();
        chain.set_away(true);
        let feeds = Arc::clone(start_on(&mut world, &chain).feeds());
        let mut seller = world.seller("seller", 0).await;
        let creator = seller.creator.clone();
        let mut setup = world.begin(None).await;
        let connected = world.approve(&mut seller, &mut setup).await;
        assert_eq!(connected, Err(SellerSetupError::Unavailable));
        assert_eq!(feeds.resume().await.unwrap(), 1);
        chain.set_away(false);
        // Also without the seller.
        assert_eq!(feeds.resume().await.unwrap(), 0);
        world.assert_one_working_app().await;

        // A renewal alone changes no address.
        chain.set_away(true);
        world.connect_again(&mut seller).await;
        let accounts = [0, 1].map(|index| Some(stored_account(&account(index))));
        seller.account = account(1);
        let mut setup = world.begin(Some(&creator)).await;
        let connected = world.approve(&mut seller, &mut setup).await;
        assert_eq!(connected, Err(SellerSetupError::Unavailable));
        let stored = async || world.stored(&creator).await.unwrap().bitcoin_account;
        assert_eq!(stored().await, accounts[0]);
        chain.set_away(false);
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(creator.clone())));
        assert_eq!(stored().await, accounts[1]);
        world.database.cleanup().await;
    });
}

/// Everybody's public files. The next one who asks for a file of `buyer` waits until it answers.
struct SlowHomeserver {
    files: Arc<dyn HomeserverReader>,
    buyer: Mutex<Option<[u8; 32]>>,
    asked: Notify,
    answers: Notify,
}

impl HomeserverReader for SlowHomeserver {
    fn get(
        &self,
        identity: [u8; 32],
        path: String,
        limit_ms: Option<u64>,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        Box::pin(async move {
            let waits = |buyer: &mut _| *buyer == identity;
            let waits = self.buyer.lock().unwrap().take_if(waits).is_some();
            if waits {
                self.asked.notify_one();
                self.answers.notified().await;
            }
            self.files.get(identity, path, limit_ms).await
        })
    }
}

/// The app then asks the buyers for what they may have sent since the copy was made.
#[test]
fn what_a_restored_app_has_to_send_goes_out_once_it_has_caught_up() {
    run(async |mut world| {
        let (seller, _) = market_with_a_lost_account(&mut world).await;
        let (orders, _) = start_restored(&mut world).await;
        let (feeds, creator) = (orders.feeds(), &seller.creator);
        world.dispatch.lose_answer("POST", "/inbox");
        assert!(feeds.read(creator).await.unwrap().0);
        feeds.wait_until_sent().await;
        assert_eq!(world.dispatch.faults_left(), 0);
        world.database.cleanup().await;
    });
}

/// Requests of a copy can go out again to buyers who have allowed the seller since. These buyers are more
/// than an app may ask at the same time.
#[test]
fn a_restored_app_looks_up_who_has_paid_however_many_requests_wait() {
    run(async |mut world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let paid = shop_order(&world, creator, &buyer, "paid", HOUR).await;
        let create = async |index| world.buyer(&format!("stranger{index}")).await;
        let mut strangers = at_once(0..70, create);
        let mut waiting = Vec::new();
        for (index, stranger) in strangers.iter().enumerate() {
            let reference = format!("waiting-{index}");
            waiting.push(shop_order(&world, creator, stranger, &reference, HOUR).await);
        }
        orders.send(creator).await.unwrap();
        for &id in &waiting {
            assert_order(&world, id, "waiting_for_buyer", Some("proposed")).await;
        }
        world.back_up().await;
        let key = seller.identity.public();
        let allow = async |stranger: &mut Buyer| stranger.app.keep_peer(&key).await.unwrap();
        at_once(strangers.iter_mut(), allow);

        // The app stays behind while nobody can tell which addresses somebody has paid to.
        world.put_back().await;
        let restored_at = now().format(&Rfc3339).unwrap();
        let chain = Arc::<Chain>::default();
        chain.set_away(true);
        let orders = start(&mut world, &chain, &restored_at).await;
        orders.feeds().read(creator).await.unwrap();
        orders.feeds().wait_until_sent().await;
        assert!(orders.feeds().read(creator).await.is_err());
        let sent = || {
            let lines = world.dispatch.trace().lines.into_iter();
            let labels = lines.map(|line| line.label);
            let sent = labels.filter(|it| it.starts_with("{seller/?} POST /v1/{stranger"));
            sent.collect::<Vec<_>>()
        };
        assert!(sent().is_empty());

        pay(&world, &mut buyer, "paid").await;
        // The app knows this buyer for ten minutes without another look-up.
        world.dispatch.advance_ms(11 * 60 * 1_000);
        chain.set_away(false);
        assert!(orders.read(creator).await);
        assert_eq!(restores_due(&world).await, 0);
        assert_order(&world, paid, "delivered", Some("proof_submitted")).await;

        // Each request goes out, once.
        orders.feeds().wait_until_sent().await;
        assert_eq!(sent().len(), waiting.len());
        for id in waiting {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn the_daily_read_sends_nothing_for_a_restored_app_until_it_has_caught_up() {
    run(async |mut world| {
        market_with_a_lost_account(&mut world).await;
        world.put_back().await;
        let restored_at = now().format(&Rfc3339).unwrap();
        let chain = Arc::<Chain>::default();
        chain.set_away(true);
        let orders = start(&mut world, &chain, &restored_at).await;
        world.dispatch.lose_answer("POST", "/inbox");
        orders.feeds().read_quiet_sellers().await.unwrap();
        assert_eq!(restores_due(&world).await, 1);
        assert_eq!(world.dispatch.faults_left(), 1);

        chain.set_away(false);
        orders.feeds().read_quiet_sellers().await.unwrap();
        orders.feeds().wait_until_sent().await;
        assert_eq!(restores_due(&world).await, 0);
        assert_eq!(world.dispatch.faults_left(), 0);
        world.database.cleanup().await;
    });
}

#[test]
fn what_a_restored_app_sends_after_the_daily_read_waits_for_its_buyer() {
    run(async |mut world| {
        let (_, buyer) = market_with_a_lost_account(&mut world).await;
        start_restored(&mut world).await;
        let homeservers = Homeservers::new(&world);
        let feeds = SellerFeeds::new(world.host_reading(Arc::clone(&homeservers) as _));
        let chain = Arc::<Chain>::default();
        let feeds = Arc::new(feeds.with_chain(chain, BitcoinNetwork::Regtest));
        // The app knows them for ten minutes without another look-up.
        world.dispatch.advance_ms(11 * 60 * 1_000);
        homeservers.silence(&buyer);
        world.dispatch.lose_answer("POST", "/inbox");
        feeds.read_quiet_sellers().await.unwrap();
        assert_eq!(restores_due(&world).await, 0);
        homeservers.until(true).await;
        assert_eq!(world.dispatch.faults_left(), 1);

        homeservers.restore(&buyer);
        homeservers.give_up();
        feeds.wait_until_sent().await;
        assert_eq!(world.dispatch.faults_left(), 0);
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_whose_buyer_is_looked_up_while_the_seller_connects_uses_no_address_again() {
    run(async |mut world| {
        let (mut seller, buyer) = market_with_a_lost_account(&mut world).await;
        let creator = seller.creator.clone();
        start_restored(&mut world).await;
        let homeserver = Arc::new(SlowHomeserver {
            files: Arc::clone(world.dispatch.files()) as _,
            buyer: Mutex::default(),
            asked: Notify::new(),
            answers: Notify::new(),
        });
        let feeds = SellerFeeds::new(world.host_reading(Arc::clone(&homeserver) as _));
        let chain = Arc::<Chain>::default();
        let feeds = Arc::new(feeds.with_chain(chain, BitcoinNetwork::Regtest));
        world.setups.feeds = Arc::clone(&feeds);
        assert!(feeds.read(&creator).await.unwrap().0);
        feeds.wait_until_sent().await;
        *homeserver.buyer.lock().unwrap() = identity_key(&buyer.reader).ok();
        // Leaves an order the time to come in before the server sets the seller's next address.
        sqlx::raw_sql(
            "CREATE FUNCTION wait_a_second() RETURNS TRIGGER LANGUAGE plpgsql AS $$
             BEGIN
                 PERFORM PG_SLEEP(1);
                 RETURN NULL;
             END $$;
             CREATE TRIGGER wait_a_second BEFORE UPDATE OF next_child_index ON creators
                 FOR EACH STATEMENT EXECUTE FUNCTION wait_a_second()",
        )
        .execute(world.database.pool())
        .await
        .unwrap();
        let shop = preparation(&world, feeds);
        let order = shop.prepare(purchase(&creator, &buyer, Uuid::new_v4()));
        let connected = async {
            homeserver.asked.notified().await;
            let connecting = world.connect_again(&mut seller);
            // The buyer is found as soon as the seller's new account counts.
            let found = async {
                let theirs = Some(stored_account(&account(1)));
                while world.stored(&creator).await.unwrap().bitcoin_account != theirs {
                    tokio::task::yield_now().await;
                }
                homeserver.answers.notify_one();
            };
            tokio::join!(connecting, found);
        };
        let (order, ()) = tokio::join!(order, connected);
        order.unwrap();
        assert_eq!(world.next_address().await, 2 + 1 + 1);
        world.database.cleanup().await;
    });
}

/// Also while nobody can say yet whether its request went out after the copy was made.
#[test]
fn an_order_that_waits_for_the_restored_app_ends_with_its_payment_deadline() {
    run(async |mut world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let shop = shop_order(&world, creator, &buyer, "shop", HOUR).await;
        let bundle = parse_bundle_id(BUNDLE).unwrap();
        let locks = locks_order(&world, creator, &buyer, &lock(creator, 'G'), BUNDLE).await;
        world.back_up().await;
        let (orders, _) = start_restored(&mut world).await;
        let states = async || {
            let [_, shop] = shop_status(&world, creator, shop).await;
            let locks = invoices(&world).lookup(creator, &bundle).await.unwrap();
            (shop, locks.unwrap().request_state().as_str())
        };
        assert_eq!(states().await, ("undetected".into(), "proposed"));
        for deadline in [
            "UPDATE marketplace_payment_preparations SET payment_deadline = CLOCK_TIMESTAMP()",
            "UPDATE invoices
             SET invoice_created_at = invoice_created_at - INTERVAL '2 hours',
                 proposal_expires_at = proposal_expires_at - INTERVAL '2 hours',
                 payment_deadline = payment_deadline - INTERVAL '2 hours'",
        ] {
            let moved = sqlx::query(deadline).execute(world.database.pool());
            assert_eq!(moved.await.unwrap().rows_affected(), 1);
        }
        let requests = orders.feeds().host().requests();
        requests.expire().await.unwrap();
        assert_eq!(states().await, ("expired".into(), "proposal_expired"));
        // Its buyer may have paid it in time, so somebody still has to look.
        for id in [shop, locks] {
            assert_order(&world, id, "sending", None).await;
        }
        assert_eq!(requests.apps_with_work().await.unwrap().len(), 1);

        assert!(orders.feeds().read(creator).await.unwrap().0);
        orders.send(creator).await.unwrap();
        for id in [shop, locks] {
            assert_order(&world, id, "permanently_failed", None).await;
        }
        assert_eq!(states().await, ("expired".into(), "proposal_expired"));
        assert!(requests.apps_with_work().await.unwrap().is_empty());
        assert!(buyer.requests().await.is_empty());
        world.database.cleanup().await;
    });
}

/// Nobody can tell whether the request of this order went out, and the copy knows that already.
#[test]
fn an_unclear_order_in_usdt_stays_so_after_a_restore() {
    run(async |mut world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let id = usdt_order(&world, &creator, &buyer, "order").await;
        orders.send(&creator).await.unwrap();
        assert_eq!(references(&buyer.requests().await), ["order"]);
        for forget in [
            "DELETE FROM payment_request_lifecycles",
            "UPDATE outbox SET status = 'sending', message_id = NULL, request_hash = NULL",
        ] {
            let forget = sqlx::query(forget).execute(world.database.pool());
            assert_eq!(forget.await.unwrap().rows_affected(), 1);
        }
        let record = orders.feeds().with(&creator, |paykit| {
            Box::pin(async move { Ok(record_of(paykit, "order").await) })
        });
        let record = record.await.unwrap();
        seller.remove(seller.app()).await;
        let dropped = world
            .dispatch
            .drop_record(&seller.origin, &seller.identity, &record);
        dropped.await.unwrap();
        world.connect_again(&mut seller).await;
        assert_order(&world, id, "sending", None).await;
        world.back_up().await;

        let (orders, _) = start_restored(&mut world).await;
        assert!(orders.feeds().read(&creator).await.unwrap().0);
        orders.send(&creator).await.unwrap();
        assert_order(&world, id, "sending", None).await;
        let (canceled, _) = ask(&world, &creator, id, "cancel").await;
        assert_eq!(canceled, StatusCode::CONFLICT);
        assert_eq!(references(&buyer.requests().await), ["order"]);
        world.database.cleanup().await;
    });
}

/// The server stopped before it saved that the request had gone out, and the order was canceled.
#[test]
fn a_buyer_learns_after_a_restore_that_their_order_was_canceled() {
    run(async |mut world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        for forget in [
            "DELETE FROM payment_request_lifecycles",
            "UPDATE outbox SET status = 'sending', message_id = NULL, request_hash = NULL",
        ] {
            let forget = sqlx::query(forget).execute(world.database.pool());
            assert_eq!(forget.await.unwrap().rows_affected(), 1);
        }
        let (canceled, _) = ask(&world, creator, id, "cancel").await;
        assert_eq!(canceled, StatusCode::OK);
        world.back_up().await;

        let (orders, _) = start_restored(&mut world).await;
        assert!(orders.feeds().read(creator).await.unwrap().0);
        orders.give(creator).await.unwrap();
        let [request] = &buyer.requests().await[..] else {
            panic!("one request");
        };
        assert_eq!(request.status, RequestStatus::Cancelled);
        world.database.cleanup().await;
    });
}

#[test]
fn a_payment_counts_although_the_restored_app_cannot_tell_of_its_request() {
    run(async |mut world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        shop_order(&world, creator, &buyer, "damaged", HOUR).await;
        orders.send(creator).await.unwrap();
        damage_record(&world, creator).await;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        world.back_up().await;

        let (orders, _) = start_restored(&mut world).await;
        let paid = Payment(1, &[("order", AMOUNT)]);
        paid.seen(&world, Some(1), now()).await;
        // The buyer can have declined, as long as that can still be found out.
        let [request, _] = shop_status(&world, creator, id).await;
        assert_eq!(request, Value::Null);
        assert!(orders.feeds().read(creator).await.unwrap().0);
        let [request, _] = shop_status(&world, creator, id).await;
        assert_eq!(request, "accepted");
        // Nor does it go out once the payment is undone.
        paid.seen(&world, None, now()).await;
        orders.feeds().read(creator).await.unwrap();
        orders.send(creator).await.unwrap();
        assert_order(&world, id, "sending", None).await;
        // Nor once the app can tell, as after an update.
        let requests = orders.feeds().host().requests();
        let unclear = requests.unclear(creator).await.unwrap();
        assert_eq!(unclear.len(), 1);
        requests.not_sent(unclear[0].attempt, true).await.unwrap();
        assert_order(&world, id, "permanently_failed", None).await;
        assert_eq!(references(&buyer.requests().await), ["damaged"]);
        world.database.cleanup().await;
    });
}

/// What the app knew when the copy was made can be behind, and some of it can be missing.
#[test]
fn a_restored_app_decides_nothing_until_it_has_listed_its_requests() {
    run(async |mut world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        pay(&world, &mut buyer, "order").await;
        // The app of the copy has the payment, but the server hasn't recorded it.
        let read = orders.feeds().with(creator, |paykit| {
            Box::pin(async move { Ok(Box::pin(paykit.receive(None)).await?) })
        });
        read.await.unwrap();
        world.back_up().await;

        let (orders, _) = start_restored(&mut world).await;
        assert_order(&world, id, "delivered", Some("proposed")).await;
        world.dispatch.unreachable("GET", "/records?collection");
        assert!(orders.feeds().read(creator).await.is_err());
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_order(&world, id, "delivered", Some("proposed")).await;
        assert_eq!(restores_due(&world).await, 1);
        assert_eq!(world.next_address().await, 1);

        assert!(orders.feeds().read(creator).await.unwrap().0);
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        assert_eq!(restores_due(&world).await, 0);
        assert_eq!(world.next_address().await, 1 + 20);
        world.database.cleanup().await;
    });
}

/// Until then the server doesn't know what became of some orders of the copy.
#[test]
fn an_app_is_restored_only_once_all_it_tells_is_recorded() {
    run(async |mut world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        world.back_up().await;
        orders.send(creator).await.unwrap();

        let (orders, _) = start_restored(&mut world).await;
        refuse_changes_of_orders(&world).await;
        for _ in 0..2 {
            assert!(!orders.feeds().read(creator).await.unwrap().0);
            assert_eq!(restores_due(&world).await, 1);
            assert_eq!(world.next_address().await, 1);
        }
        allow_changes_of_orders(&world).await;
        assert!(orders.feeds().read(creator).await.unwrap().0);
        assert_eq!(restores_due(&world).await, 0);
        assert_eq!(world.next_address().await, 1 + 20);
        assert_order(&world, id, "sent", Some("proposed")).await;
        world.database.cleanup().await;
    });
}

/// The seller approves it while the one before is being restored.
#[test]
fn an_app_that_replaces_a_restored_one_has_to_be_restored_too() {
    run(async |mut world| {
        let (mut seller, _, _) = market(&world).await;
        let creator = seller.creator.clone();
        world.back_up().await;
        world.put_back().await;
        let restored_at = now().format(&Rfc3339).unwrap();
        let chain = Arc::<Chain>::default();
        let orders = start(&mut world, &chain, &restored_at).await;
        let first = world.apps().await[0].0;

        let answers = chain.answers.lock().await;
        let replace = async {
            chain.asked.notified().await;
            seller.remove(seller.app()).await;
            let mut setup = world.begin(Some(&creator)).await;
            world.answer(&mut seller, &setup).await;
            let approved = async {
                while world.apps().await[0].0 == first {
                    tokio::task::yield_now().await;
                }
                drop(answers);
            };
            tokio::join!(world.setups.complete(&mut setup, WAIT), approved).0
        };
        let (read, replaced) = tokio::join!(orders.feeds().read(&creator), replace);
        assert_eq!(replaced, Ok(Some(creator.clone())));
        assert_eq!(restores_due(&world).await, 1);
        assert!(read.is_err());
        assert!(orders.feeds().read(&creator).await.unwrap().0);
        assert_eq!(restores_due(&world).await, 0);
        world.database.cleanup().await;
    });
}

/// Paykit has the credit in the seller's app, and the copy knows nothing of it.
#[test]
fn a_transfer_that_was_used_after_the_copy_pays_no_other_order() {
    run(async |mut world| {
        let (seller, mut buyer, orders) = market(&world).await;
        pay_with(&world, USDT_ENDPOINT);
        let arbitrum = Arbitrum::start().await;
        let creator = &seller.creator;
        let mut kept = Vec::new();
        for reference in ["paid", "again", "again after a loss"] {
            kept.push(usdt_order(&world, creator, &buyer, reference).await);
        }
        orders.send(creator).await.unwrap();
        world.back_up().await;
        usdt_order(&world, creator, &buyer, "lost").await;
        orders.send(creator).await.unwrap();
        let account = Account::new(1);
        let mut used = Vec::new();
        for reference in ["paid", "lost"] {
            let address = account_of(&request_of(&mut buyer, reference).await);
            let transfer = arbitrum.transfer(&account, address, PRICE, now());
            report_transfer(&world, &mut buyer, &seller, reference, &account, transfer).await;
            used.push(transfer);
        }
        let settle = async |world: &World, orders: &Orders| {
            orders.read(creator).await;
            look(world, &arbitrum).await;
            orders.give(creator).await.unwrap();
        };
        settle(&world, &orders).await;
        assert_eq!(receipted(&mut buyer).await, ["lost", "paid"]);

        let (orders, _) = start_restored(&mut world).await;
        for (reference, transfer) in ["again", "again after a loss"].into_iter().zip(used) {
            report_transfer(&world, &mut buyer, &seller, reference, &account, transfer).await;
        }
        for _ in 0..2 {
            settle(&world, &orders).await;
            assert!(seen(&world, creator, kept[0]).await.paid);
            for id in &kept[1..] {
                let seen = seen(&world, creator, *id).await;
                assert_eq!(
                    (seen.payment_state.as_str(), seen.paid),
                    ("undetected", false)
                );
                assert_eq!(seen.usdt, None);
            }
        }
        assert_eq!(receipted(&mut buyer).await, ["lost", "paid"]);
        world.database.cleanup().await;
    });
}

/// The seller connects in this Bitkit of theirs, and takes USDT at `address`.
async fn connect_with_usdt(
    world: &mut World,
    bitkit: &Paykit,
    seller: &mut SellerWallet,
    address: &str,
) {
    world.setups.usdt = true;
    let known = world.stored(&seller.creator).await.is_some();
    let mut setup = world.begin(known.then_some(&seller.creator)).await;
    let address = address.parse::<Address>().unwrap().into_array();
    world
        .answer_in(bitkit, seller, setup.url(), Some(&address))
        .await;
    let connected = world.setups.complete(&mut setup, WAIT).await;
    assert_eq!(connected, Ok(Some(seller.creator.clone())));
}

/// Two sellers with one USDT address. There is a third with another. The first one's Bitkit can
/// credit payments.
struct SharedAddress {
    first: SellerWallet,
    bitkit: Paykit,
    second: SellerWallet,
    buyer: Buyer,
    arbitrum: Arbitrum,
}

impl SharedAddress {
    async fn new(world: &mut World) -> (Self, Orders) {
        let (mut first, mut buyer, orders) = market(world).await;
        pay_with(world, USDT_ENDPOINT);
        let arbitrum = Arbitrum::start().await;
        let rail = BitkitRail::new(world, &arbitrum);
        let bitkit = world.sellers_bitkit_on(&mut first, rail).await;
        connect_with_usdt(world, &bitkit, &mut first, USDT_ADDRESS).await;
        let mut second = world.seller("second", 1).await;
        let mut third = world.seller("third", 2).await;
        let another = "0x3333333333333333333333333333333333333333";
        for (seller, address) in [(&mut second, USDT_ADDRESS), (&mut third, another)] {
            let bitkit = world.sellers_bitkit(seller).await;
            connect_with_usdt(world, &bitkit, seller, address).await;
        }
        buyer.allow(&second).await;
        let market = Self {
            first,
            bitkit,
            second,
            buyer,
            arbitrum,
        };
        (market, orders)
    }

    /// The buyer pays the order with this reference in USDT, and doesn't say so yet.
    async fn pay(&mut self, reference: &str) -> Transfer {
        let address = account_of(&request_of(&mut self.buyer, reference).await);
        self.arbitrum
            .transfer(&Account::new(1), address, PRICE, now())
    }

    /// The buyer reports this transfer for the order with this reference.
    async fn report(&mut self, world: &World, first: bool, reference: &str, transfer: Transfer) {
        let seller = if first { &self.first } else { &self.second };
        let account = Account::new(1);
        report_transfer(
            world,
            &mut self.buyer,
            seller,
            reference,
            &account,
            transfer,
        )
        .await;
    }

    /// The server reads the seller's news, asks the chain, and gives the buyer what they are owed.
    async fn settle(&self, world: &World, orders: &Orders, first: bool) {
        let seller = if first { &self.first } else { &self.second };
        orders.read(&seller.creator).await;
        look(world, &self.arbitrum).await;
        pass_pause(world).await;
        orders.give(&seller.creator).await.unwrap();
    }

    /// What the Shop sees of an order of the second seller: whether it is paid, and of its transfer
    /// whether it counts, is confirmed, and why it isn't credited.
    async fn seen(&self, world: &World, id: Uuid) -> (bool, Option<(bool, bool, Option<String>)>) {
        let seen = seen(world, &self.second.creator, id).await;
        let usdt = seen.usdt;
        let usdt = usdt.map(|usdt| (usdt.amount_matched, usdt.confirmed, usdt.not_credited));
        (seen.paid, usdt)
    }
}

/// The transfer pays the order, and Paykit hasn't credited it yet.
fn waits() -> (bool, Option<(bool, bool, Option<String>)>) {
    (false, Some((true, false, None)))
}

/// A server that hasn't read what the first seller's app did after the copy doesn't know which
/// transfers it has credited.
#[test]
fn a_transfer_waits_for_the_other_seller_with_its_address_to_be_restored() {
    run(async |mut world| {
        let (mut market, orders) = SharedAddress::new(&mut world).await;
        usdt_order(&world, &market.first.creator, &market.buyer, "credited").await;
        let mut ids = Vec::new();
        for reference in ["again", "new"] {
            ids.push(usdt_order(&world, &market.second.creator, &market.buyer, reference).await);
        }
        for seller in [&market.first, &market.second] {
            orders.send(&seller.creator).await.unwrap();
        }
        world.back_up().await;
        let used = market.pay("credited").await;
        market.report(&world, true, "credited", used).await;
        market.settle(&world, &orders, true).await;
        assert_eq!(receipted(&mut market.buyer).await, ["credited"]);

        let (orders, _) = start_restored(&mut world).await;
        assert_eq!(restores_due(&world).await, 3);
        market.report(&world, false, "again", used).await;
        let paid = market.pay("new").await;
        market.report(&world, false, "new", paid).await;
        for _ in 0..2 {
            market.settle(&world, &orders, false).await;
            for id in &ids {
                assert_eq!(market.seen(&world, *id).await, waits());
            }
        }
        assert_eq!(receipted(&mut market.buyer).await, ["credited"]);

        // Nobody waits for the third seller, who has another address.
        market.settle(&world, &orders, true).await;
        assert_eq!(restores_due(&world).await, 1);
        market.settle(&world, &orders, false).await;
        assert_eq!(market.seen(&world, ids[0]).await, (false, None));
        assert!(market.seen(&world, ids[1]).await.0);
        assert_eq!(receipted(&mut market.buyer).await, ["credited", "new"]);
        world.database.cleanup().await;
    });
}

/// The first seller's app may never tell. Then the second one decides.
#[test]
fn a_transfer_waits_for_another_seller_only_as_long_as_its_order_counts() {
    run(async |mut world| {
        let (mut market, orders) = SharedAddress::new(&mut world).await;
        let creator = market.second.creator.clone();
        let id = usdt_order(&world, &creator, &market.buyer, "order").await;
        orders.send(&creator).await.unwrap();
        world.back_up().await;

        let (orders, _) = start_restored(&mut world).await;
        let paid = market.pay("order").await;
        market.report(&world, false, "order", paid).await;
        market.settle(&world, &orders, false).await;
        assert_eq!(market.seen(&world, id).await, waits());
        let (refused, _) = ask(&world, &creator, id, "cancel").await;
        assert_eq!(refused, StatusCode::CONFLICT);

        sqlx::query("UPDATE outbox SET usdt_proof_until = NOW()")
            .execute(world.database.pool())
            .await
            .unwrap();
        market.settle(&world, &orders, false).await;
        let for_the_seller = Some((false, true, Some("seller_disconnected".to_owned())));
        assert_eq!(market.seen(&world, id).await, (false, for_the_seller));
        assert!(receipted(&mut market.buyer).await.is_empty());
        let (canceled, _) = ask(&world, &creator, id, "cancel").await;
        assert_eq!(canceled, StatusCode::OK);
        world.database.cleanup().await;
    });
}

/// Only the first seller's app still knows the order that it paid.
#[test]
fn a_transfer_that_was_credited_to_a_lost_order_pays_no_other_seller() {
    run(async |mut world| {
        let (mut market, orders) = SharedAddress::new(&mut world).await;
        let mut ids = Vec::new();
        for reference in ["again", "found first"] {
            ids.push(usdt_order(&world, &market.second.creator, &market.buyer, reference).await);
        }
        orders.send(&market.second.creator).await.unwrap();
        world.back_up().await;
        let mut used = Vec::new();
        for lost in ["credited", "credited later"] {
            usdt_order(&world, &market.first.creator, &market.buyer, lost).await;
            orders.send(&market.first.creator).await.unwrap();
            let transfer = market.pay(lost).await;
            market.report(&world, true, lost, transfer).await;
            used.push(transfer);
            if lost == "credited" {
                market.settle(&world, &orders, true).await;
            }
        }
        assert_eq!(receipted(&mut market.buyer).await, ["credited"]);

        let (orders, _) = start_restored(&mut world).await;
        market.settle(&world, &orders, true).await;
        market.report(&world, false, "again", used[0]).await;
        market.settle(&world, &orders, false).await;
        assert_eq!(market.seen(&world, ids[0]).await, (false, None));

        market.report(&world, false, "found first", used[1]).await;
        orders.feeds().read(&market.second.creator).await.unwrap();
        look(&world, &market.arbitrum).await;
        assert_eq!(market.seen(&world, ids[1]).await, waits());
        credit_in(&mut market.bitkit, "credited later").await;
        market.settle(&world, &orders, true).await;
        market.settle(&world, &orders, false).await;
        assert_eq!(market.seen(&world, ids[1]).await, (false, None));
        let mut receipts = receipted(&mut market.buyer).await;
        receipts.sort();
        assert_eq!(receipts, ["credited", "credited later"]);
        world.database.cleanup().await;
    });
}

/// The server hears that the transfer is taken before it can record for which order. The seller's own
/// order still gets it.
#[test]
fn an_order_is_paid_once_its_restored_app_has_found_the_request() {
    run(async |mut world| {
        let (mut market, orders) = SharedAddress::new(&mut world).await;
        let creator = market.first.creator.clone();
        let id = usdt_order(&world, &creator, &market.buyer, "order").await;
        world.back_up().await;
        orders.send(&creator).await.unwrap();
        let sent = market.pay("order").await;
        market.report(&world, true, "order", sent).await;
        market.settle(&world, &orders, true).await;
        assert_eq!(receipted(&mut market.buyer).await, ["order"]);

        let (orders, _) = start_restored(&mut world).await;
        refuse_changes_of_orders(&world).await;
        assert!(!orders.read(&creator).await);
        assert_order(&world, id, "sending", None).await;
        let taken = "SELECT outbox_id FROM usdt_transfers_taken";
        let taken: Vec<Option<Uuid>> = sqlx::query_scalar(taken)
            .fetch_all(world.database.pool())
            .await
            .unwrap();
        assert_eq!(taken, [None]);

        allow_changes_of_orders(&world).await;
        assert!(orders.read(&creator).await);
        look(&world, &market.arbitrum).await;
        assert!(seen(&world, &creator, id).await.paid);
        assert_eq!(receipted(&mut market.buyer).await, ["order"]);
        world.database.cleanup().await;
    });
}

/// It would begin again with each reading of its feed.
#[test]
fn an_app_stays_open_until_it_is_restored() {
    run(async |mut world| {
        let (seller, _, _) = market(&world).await;
        let creator = &seller.creator;
        world.back_up().await;
        world.put_back().await;
        let restored_at = now().format(&Rfc3339).unwrap();
        let chain = Arc::<Chain>::default();
        chain.set_away(true);
        let orders = start(&mut world, &chain, &restored_at).await;
        let opening = async || {
            sqlx::query_scalar::<_, Uuid>("SELECT writer FROM seller_apps")
                .fetch_one(world.database.pool())
                .await
                .unwrap()
        };
        orders.feeds().read_quiet_sellers().await.unwrap();
        let first = opening().await;
        orders.feeds().close_idle(Duration::ZERO);
        orders.feeds().read_quiet_sellers().await.unwrap();
        assert_eq!(restores_due(&world).await, 1);
        chain.set_away(false);
        orders.feeds().read_quiet_sellers().await.unwrap();
        assert_eq!(restores_due(&world).await, 0);
        assert_eq!(opening().await, first);
        orders.feeds().read(creator).await.unwrap();
        world.database.cleanup().await;
    });
}

#[test]
fn a_new_app_joins_after_a_failure_although_the_one_before_was_not_restored() {
    run(async |mut world| {
        let (mut seller, _, _) = market(&world).await;
        let creator = seller.creator.clone();
        world.back_up().await;
        seller.remove(seller.app()).await;
        let (orders, _) = start_restored(&mut world).await;
        let mut setup = world.begin(Some(&creator)).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("POST", "/ops");
        let failed = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(failed, Err(SellerSetupError::Unavailable));
        assert_eq!(world.dispatch.faults_left(), 0);

        assert_eq!(orders.feeds().resume().await.unwrap(), 0);
        assert_eq!(restores_due(&world).await, 1);
        assert!(orders.feeds().read(&creator).await.unwrap().0);
        assert_eq!(restores_due(&world).await, 0);
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

/// The copy is from when a seller was connecting: their Dispatch didn't get this request.
async fn copy_while_connecting(
    world: &World,
    method: &str,
    path: &str,
) -> (SellerWallet, SellerSetup) {
    pay_with(world, BITCOIN);
    let mut seller = world.seller("seller", 0).await;
    let mut setup = world.begin(None).await;
    world.answer(&mut seller, &setup).await;
    world.dispatch.unreachable(method, path);
    let failed = world.setups.complete(&mut setup, WAIT).await;
    assert_eq!(failed, Err(SellerSetupError::Unavailable));
    assert_eq!(world.dispatch.faults_left(), 0);
    world.back_up().await;
    (seller, setup)
}

/// The seller is connected after all, and sells something.
async fn connect_and_sell(world: &World, seller: &SellerWallet, setup: &mut SellerSetup) {
    let connected = world.setups.complete(setup, WAIT).await;
    assert_eq!(connected, Ok(Some(seller.creator.clone())));
    let mut buyer = world.buyer("buyer").await;
    buyer.allow(seller).await;
    let orders = orders::orders(world);
    lost_order(&orders, &seller.creator, &buyer, &address_of(seller, 0)).await;
}

/// The Dispatch may have the app already, and the app may have sold since.
#[test]
fn a_seller_who_was_connecting_when_the_copy_was_made_is_connected_after_it() {
    for (method, path) in [("POST", "/ops"), ("GET", "/feed")] {
        for (has_sold, next_address) in [(false, 20), (true, 1 + 20)] {
            run(async move |mut world| {
                let (seller, mut setup) = copy_while_connecting(&world, method, path).await;
                if has_sold {
                    connect_and_sell(&world, &seller, &mut setup).await;
                }
                let (orders, _) = start_restored(&mut world).await;
                assert_eq!(orders.feeds().resume().await.unwrap(), 0);
                assert!(orders.feeds().read(&seller.creator).await.unwrap().0);
                assert_eq!(restores_due(&world).await, 0);
                assert_eq!(world.next_address().await, next_address);
                world.assert_one_working_app().await;
                world.database.cleanup().await;
            });
        }
    }
}

/// The app has joined since, and the copy can't go on from there: it has nothing of the app yet, or
/// the Dispatch has forgotten its answer.
#[test]
fn a_seller_whose_app_cannot_finish_joining_after_the_copy_connects_again() {
    for days in [0, 40] {
        run(async move |mut world| {
            let (mut seller, mut setup) = copy_while_connecting(&world, "POST", "/ops").await;
            let creator = seller.creator.clone();
            connect_and_sell(&world, &seller, &mut setup).await;
            if days == 0 {
                let nothing = sqlx::query("DELETE FROM backup.seller_app_state");
                nothing.execute(world.database.pool()).await.unwrap();
            }
            world.dispatch.advance_ms(days * DAY_MS);
            let (orders, _) = start_restored(&mut world).await;
            assert_eq!(orders.feeds().resume().await.unwrap(), 1);
            assert_eq!(restores_due(&world).await, 1);
            let link = world.setups.begin(Some(&creator)).await;
            assert_eq!(link.err(), Some(SellerSetupError::Unavailable));

            seller.remove(seller.app()).await;
            world.connect_again(&mut seller).await;
            assert!(orders.feeds().read(&creator).await.unwrap().0);
            assert_eq!(restores_due(&world).await, 0);
            assert_eq!(world.next_address().await, 1 + 20);
            world.assert_one_working_app().await;
            world.database.cleanup().await;
        });
    }
}
