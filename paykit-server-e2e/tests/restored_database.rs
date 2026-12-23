//! A server whose database was put back to an earlier copy.
#![recursion_limit = "256"]

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use async_trait::async_trait;
use orders::{
    AMOUNT, BITCOIN, HOUR, Payment, ask, assert_order, lock, locks_order_v2, market, now,
    prepared_order, prove_payment_of, receipted, references, shop_order,
};
use paykit_sdk_v02::{
    Asset, Decimal, PaymentAmount, PaymentEndpointIdentifier, PaymentEndpointPayload,
    PaymentReference, RequestDestination, RequestDraft,
};
use paykit_server::{
    application::create_invoice::derive_bip84_p2wpkh_address,
    bitcoin::{ObservationTarget, ObservedOutput},
    config::BitcoinNetwork,
    domain::locks::CreatorPubky,
    persistence::identity_key,
    seller_app::SellerAppError,
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_orders::SellerOrders,
    startup::initialize_database,
    workers::observer::{ElectrumPort, ObserverError},
};
use sellers::{Buyer, World, account, run, stored_account};
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/sellers.rs"]
mod sellers;

const DAY_MS: u64 = 24 * 60 * 60 * 1_000;

/// A chain on which nobody has paid. It can be away.
#[derive(Default)]
struct Chain(AtomicBool);

#[async_trait]
impl ElectrumPort for Chain {
    async fn observations(
        &self,
        _: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError> {
        if self.0.load(Ordering::SeqCst) {
            return Err(ObserverError::Unavailable);
        }
        Ok(Vec::new())
    }
}

/// The server starts again, and the operator says that the database was put back by this time.
async fn start(world: &mut World, chain: &Arc<Chain>, restored_at: &str) -> Arc<SellerOrders> {
    let mut config = world.config();
    config.set_database_restored_at(restored_at).unwrap();
    initialize_database(&config).await.unwrap();
    let feeds = SellerFeeds::new(world.host());
    let feeds = feeds.with_chain(Arc::clone(chain) as _, BitcoinNetwork::Regtest);
    world.setups.feeds = Arc::new(feeds);
    orders::orders(world)
}

/// The database is put back to the last copy, and the server starts with it.
async fn start_restored(world: &mut World) -> (Arc<SellerOrders>, String) {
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

/// An order that no copy has: its request names this address.
async fn lost_order(orders: &SellerOrders, creator: &CreatorPubky, buyer: &Buyer, address: &str) {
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
            assert!(orders.feeds().read(creator).await.unwrap().0);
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
        chain.0.store(true, Ordering::SeqCst);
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

        chain.0.store(false, Ordering::SeqCst);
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
        assert!(orders.feeds().is_unreadable(&other.creator));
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

#[test]
fn an_account_that_the_copy_lacks_uses_no_address_again_either() {
    run(async |mut world| {
        let (mut seller, buyer, _) = market(&world).await;
        let creator = seller.creator.clone();
        world.back_up().await;
        seller.account = account(1);
        world.connect_again(&mut seller).await;
        let now_theirs = stored_account(&seller.account);
        let address = derive_bip84_p2wpkh_address(
            &now_theirs.xpub,
            now_theirs.account_index,
            &BitcoinNetwork::Regtest,
            2,
        );
        let orders = orders::orders(&world);
        lost_order(&orders, &creator, &buyer, &address.unwrap()).await;

        let (orders, _) = start_restored(&mut world).await;
        assert!(orders.feeds().read(&creator).await.unwrap().0);
        assert_eq!(world.next_address().await, 20);
        world.connect_again(&mut seller).await;
        let stored = world.stored(&creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(now_theirs));
        assert_eq!(world.next_address().await, 2 + 1);
        world.database.cleanup().await;
    });
}
