//! One Paykit v0.2 request for each order, and what the buyer answers to it.

use std::{sync::Arc, time::Duration};

use paykit_sdk_v02::{PaymentEndpointIdentifier, RequestView};
use paykit_server::{
    Server,
    config::{Config, ConfigEnvironment},
    domain::{
        invoice::CriterionAsset,
        locks::{CreatorPubky, PubkyLockResource, ReaderPubky, parse_addressed_lock_resource},
    },
    persistence::{
        AtomicInvoiceInput, ClaimedOutbox, InvoicePayloadFactory, InvoicePayloads, InvoiceStore,
        MarketplaceActivationInput, MarketplacePreparationInput,
        MarketplacePreparationPayloadFactory, MarketplacePreparationPayloads,
        MarketplacePreparationStore, OutboxRetryClass, OutboxStore, PersistenceError,
    },
    seller_app::SellerAppError,
    seller_feeds::SellerFeedError,
    seller_orders::SellerOrders,
};
use sellers::{Buyer, SellerWallet, World, run};
use tokio::{sync::oneshot, task::JoinSet};
use uuid::Uuid;

mod common;
#[path = "fixtures/sellers.rs"]
mod sellers;

const BITCOIN: &str = "btc-bitcoin-p2wpkh";
const PAYKIT: &str = "paykit";
const HOUR: Duration = Duration::from_secs(60 * 60);

/// An order over 100 sats. Its reference names the test's order, not a real one.
struct Order<'a>(&'a ReaderPubky, &'a str);

impl MarketplacePreparationPayloadFactory for Order<'_> {
    fn for_child_index(
        &self,
        index: i64,
    ) -> Result<MarketplacePreparationPayloads, PersistenceError> {
        InvoicePayloadFactory::for_child_index(self, index).map(|order| {
            MarketplacePreparationPayloads {
                payment_request_intent: order.payment_request_intent,
            }
        })
    }
}

impl InvoicePayloadFactory for Order<'_> {
    fn for_child_index(&self, index: i64) -> Result<InvoicePayloads, PersistenceError> {
        Ok(InvoicePayloads {
            payment_request_intent: common::payment_intent_with_reference(
                self.0,
                format!("address-of-{}-{index}", self.1),
                self.1.to_owned(),
            ),
        })
    }
}

/// Activates a Shop order that can be accepted for `window`.
async fn shop_order(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    reference: &str,
    window: Duration,
) -> Uuid {
    let store = MarketplacePreparationStore::new(world.database.pool(), Arc::clone(&world.crypto));
    let prepared = store
        .prepare(MarketplacePreparationInput {
            creator,
            reader: &buyer.reader,
            reference,
            operation_id: reference,
            request_binding: reference.as_bytes(),
            amount: 100,
            asset: CriterionAsset::Btc,
            payment_window_seconds: 60 * 60,
            prepare_ttl_seconds: 60,
            prepare_deadline: common::deadline_after(60),
            payloads: &Order(&buyer.reader, reference),
        })
        .await
        .unwrap();
    let activated = store
        .activate(MarketplaceActivationInput {
            creator,
            invoice_id: prepared.invoice_id(),
            amount: 100,
            asset: CriterionAsset::Btc,
            proposal_acceptance_window: window,
        })
        .await
        .unwrap();
    activated.unwrap().invoice_id()
}

fn lock(creator: &CreatorPubky, last: char) -> PubkyLockResource {
    parse_addressed_lock_resource(&format!(
        "{creator}/pub/app.locks/000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RF{last}.json"
    ))
    .unwrap()
}

async fn locks_order(
    world: &World,
    creator: &CreatorPubky,
    buyer: &Buyer,
    lock: &PubkyLockResource,
    reference: &str,
) -> Uuid {
    InvoiceStore::new(world.database.pool(), Arc::clone(&world.crypto))
        .create_atomic(AtomicInvoiceInput {
            creator,
            reader: &buyer.reader,
            bundle_binding: reference.as_bytes(),
            lock_resource_binding: lock.to_string().as_bytes(),
            payment_request_binding: reference.as_bytes(),
            invoice_payloads: &Order(&buyer.reader, reference),
            proposal_acceptance_seconds: 30 * 60,
            payment_window_seconds: 60 * 60,
        })
        .await
        .unwrap()
        .invoice_id()
}

/// The state of an order's request, and what the buyer has answered.
async fn order(world: &World, id: Uuid) -> (String, Option<String>) {
    sqlx::query_as(
        "SELECT outbox.status, lifecycle.request_state
         FROM outbox LEFT JOIN payment_request_lifecycles lifecycle
           ON lifecycle.sdk_payment_request_id = ENCODE(outbox.request_hash, 'hex')
         WHERE COALESCE(outbox.marketplace_preparation_id, outbox.invoice_id) = $1",
    )
    .bind(id)
    .fetch_one(world.database.pool())
    .await
    .unwrap()
}

async fn assert_order(world: &World, id: Uuid, status: &str, answer: Option<&str>) {
    let expected = (status.to_owned(), answer.map(str::to_owned));
    assert_eq!(order(world, id).await, expected);
}

/// Waits until a served order gets there.
async fn wait_for(world: &World, id: Uuid, status: &str, answer: Option<&str>) {
    let expected = (status.to_owned(), answer.map(str::to_owned));
    let wait = async {
        while order(world, id).await != expected {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(30), wait).await;
    if waited.is_err() {
        panic!("{:?}, not {expected:?}", order(world, id).await);
    }
}

fn references(requests: &[RequestView]) -> Vec<&str> {
    let mut references: Vec<_> = requests
        .iter()
        .map(|request| request.payment_reference.as_str())
        .collect();
    references.sort_unstable();
    references
}

/// A connected seller, a buyer who has allowed them, and the server's sender.
async fn market(world: &World) -> (SellerWallet, Buyer, Arc<SellerOrders>) {
    let bitcoin = PaymentEndpointIdentifier::new(BITCOIN).unwrap();
    world.rail.set_endpoint_identifiers(vec![bitcoin]);
    let mut seller = world.seller("seller", 0).await;
    world.connect(&mut seller).await;
    let mut buyer = world.buyer("buyer").await;
    buyer.allow(&seller).await;
    (seller, buyer, orders(world))
}

fn orders(world: &World) -> Arc<SellerOrders> {
    Arc::new(SellerOrders::new(Arc::clone(&world.setups.feeds)))
}

/// Lets two hours pass for every Shop order, more than any of them has to be paid.
async fn pass_payment_deadlines(world: &World) {
    sqlx::query(
        "UPDATE marketplace_payment_preparations
         SET prepared_at = prepared_at - INTERVAL '2 hours',
             prepare_expires_at = prepare_expires_at - INTERVAL '2 hours',
             activated_at = activated_at - INTERVAL '2 hours',
             payment_deadline = payment_deadline - INTERVAL '2 hours'",
    )
    .execute(world.database.pool())
    .await
    .unwrap();
}

/// Lets the time pass in which a buyer can accept a request.
async fn pass_proposal_expiry(world: &World) {
    sqlx::query(
        "UPDATE payment_request_lifecycles
         SET proposal_expires_at = NOW() - INTERVAL '1 second'",
    )
    .execute(world.database.pool())
    .await
    .unwrap();
}

#[test]
fn an_order_reaches_its_buyer_once_and_is_paid_at_its_own_address() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let shop = shop_order(&world, creator, &buyer, "shop", HOUR).await;
        let locks = locks_order(&world, creator, &buyer, &lock(creator, 'G'), "locks-1").await;
        orders.send(creator).await.unwrap();
        for id in [shop, locks] {
            assert_order(&world, id, "delivered", Some("proposed")).await;
        }
        // Neither sending again nor a restart sends another one.
        orders.send(creator).await.unwrap();
        world.setups.feeds.close_idle(Duration::ZERO);
        orders.send(creator).await.unwrap();
        let requests = buyer.requests().await;
        assert_eq!(references(&requests), ["locks-1", "shop"]);
        let label = world.stored(creator).await.unwrap().label;
        for request in &requests {
            assert_eq!(request.amount.asset.as_str(), "btc");
            assert_eq!(request.amount.value.to_string(), "0.00000100");
            assert_eq!(request.label, label);
            assert!(request.proposal_expires_at_ms.is_some());
        }

        let first = requests
            .iter()
            .find(|request| request.payment_reference == "shop");
        let first = first.unwrap().request;
        let paid = Box::pin(buyer.app.pay_request(&first, Default::default())).await;
        paid.outcome.unwrap();
        let offered = world.rail.selections();
        let [(endpoints, _)] = offered.as_slice() else {
            panic!("one payment");
        };
        let [endpoint] = endpoints.as_slice() else {
            panic!("one address");
        };
        assert_eq!(
            endpoint.payload.as_str(),
            r#"{"value":"address-of-shop-0"}"#
        );

        world.setups.feeds.read(creator).await.unwrap();
        assert_order(&world, shop, "delivered", Some("proof_submitted")).await;
        assert_order(&world, locks, "delivered", Some("proposed")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_renewal_keeps_the_delivered_and_the_waiting_request() {
    run(async |world| {
        let (mut seller, mut first, orders) = market(&world).await;
        let mut second = world.buyer("second").await;
        let delivered = shop_order(&world, &seller.creator, &first, "first", HOUR).await;
        let waiting = shop_order(&world, &seller.creator, &second, "second", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        assert_order(&world, delivered, "delivered", Some("proposed")).await;
        assert_order(&world, waiting, "waiting_for_buyer", Some("proposed")).await;
        assert_eq!(second.requests().await, []);

        world.connect_again(&mut seller).await;
        second.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let requests = world.setups.feeds.host().requests();
        let undelivered = requests.undelivered(&seller.creator).await.unwrap();
        assert_eq!(undelivered.len(), 1);
        orders
            .send_again(&seller.creator, undelivered)
            .await
            .unwrap();
        assert_order(&world, waiting, "delivered", Some("proposed")).await;
        assert!(
            requests
                .undelivered(&seller.creator)
                .await
                .unwrap()
                .is_empty()
        );

        for (buyer, reference) in [(&mut first, "first"), (&mut second, "second")] {
            assert_eq!(references(&buyer.requests().await), [reference]);
            buyer.pay().await;
        }
        world.setups.feeds.read(&seller.creator).await.unwrap();
        for id in [delivered, waiting] {
            assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_answer_read_before_a_crash_is_recorded_after_it() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();

        // The app has read the answer, and the server stops before it is on the order.
        let read = world.setups.feeds.with(&seller.creator, |paykit| {
            Box::pin(async move {
                sellers::read_all(paykit).await;
                Ok(())
            })
        });
        read.await.unwrap();
        assert_order(&world, id, "delivered", Some("proposed")).await;
        world.setups.feeds.close_idle(Duration::ZERO);

        world.setups.feeds.read(&seller.creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        world.database.cleanup().await;
    });
}

/// Lets the seller's app take what is in its feed, without recording anything.
async fn use_app(world: &World, creator: &CreatorPubky) {
    let used = world.setups.feeds.with(creator, |paykit| {
        Box::pin(async move {
            sellers::read_all(paykit).await;
            Ok(())
        })
    });
    used.await.unwrap();
}

#[test]
fn an_answer_that_no_read_reported_is_recorded() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let id = shop_order(&world, creator, &buyer, "order", HOUR).await;
        orders.send(creator).await.unwrap();
        let feeds = &world.setups.feeds;
        feeds.read(creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();

        // The app takes the answer during another use, as when it sends something again.
        use_app(&world, creator).await;
        assert_order(&world, id, "delivered", Some("proposed")).await;
        feeds.read(creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_answer_from_before_the_removal_of_the_app_is_recorded() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        world.setups.feeds.read(&seller.creator).await.unwrap();
        buyer.pay().await;
        use_app(&world, &seller.creator).await;
        seller.remove(seller.app()).await;

        let removed = world.setups.feeds.read(&seller.creator).await;
        assert!(matches!(removed, Err(SellerFeedError::ReconnectRequired)));
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_app_ends_only_once_its_answers_are_recorded() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let creator = seller.creator.clone();
        let id = shop_order(&world, &creator, &buyer, "order", HOUR).await;
        orders.send(&creator).await.unwrap();
        world.setups.feeds.read(&creator).await.unwrap();
        buyer.pay().await;
        use_app(&world, &creator).await;
        seller.remove(seller.app()).await;

        let change_table = async |change| {
            let change = format!("ALTER TABLE payment_request_lifecycles {change}");
            let changed = sqlx::query(&change).execute(world.database.pool()).await;
            changed.unwrap();
        };
        change_table("ADD CONSTRAINT no_proofs CHECK (request_state <> 'proof_submitted')").await;
        let failed = world.setups.feeds.read(&creator).await;
        assert!(matches!(
            failed,
            Err(SellerFeedError::App(SellerAppError::Persistence(_)))
        ));
        assert_order(&world, id, "delivered", Some("proposed")).await;

        change_table("DROP CONSTRAINT no_proofs").await;
        let removed = world.setups.feeds.read(&creator).await;
        assert!(matches!(removed, Err(SellerFeedError::ReconnectRequired)));
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_with_an_answer_has_arrived() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        for (known, reference) in [("sent", "first"), ("permanently_failed", "second")] {
            let id = shop_order(&world, creator, &buyer, reference, HOUR).await;
            world.dispatch.lose_answer("POST", "/inbox");
            orders.send(creator).await.unwrap();
            assert_order(&world, id, "sent", Some("proposed")).await;
            sqlx::query("UPDATE outbox SET status = $2 WHERE marketplace_preparation_id = $1")
                .bind(id)
                .bind(known)
                .execute(world.database.pool())
                .await
                .unwrap();
            let requests = buyer.requests().await;
            let request = requests
                .iter()
                .find(|request| request.payment_reference == reference);
            let request = request.unwrap().request;
            buyer.app.reject_request(&request, None).await.unwrap();
            world.setups.feeds.read(creator).await.unwrap();
            assert_order(&world, id, "delivered", Some("rejected")).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn only_its_own_seller_sends_an_order() {
    run(async |world| {
        let (seller, buyer, _) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        let other = world.seller("other", 1).await;
        let requests = world.setups.feeds.host().requests();
        let request = requests.unsent(&seller.creator).await.unwrap()[0];
        let started = requests.start(&other.creator, request).await.unwrap();
        assert!(started.is_none());
        assert_order(&world, id, "queued", None).await;
        let started = requests.start(&seller.creator, request).await.unwrap();
        assert!(started.is_some());
        world.database.cleanup().await;
    });
}

#[test]
fn an_app_that_can_not_list_its_requests_yet_reads_on_later() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        let request = buyer.requests().await[0].request;
        buyer.app.reject_request(&request, None).await.unwrap();

        // An app lists its requests again under each new certificate.
        let expires_at = world.dispatch.now_ms() + 24 * 60 * 60 * 1000;
        seller.set_expiry(seller.app(), expires_at).await;
        world.dispatch.unreachable("GET", "/records?collection");
        let feeds = &world.setups.feeds;
        feeds.read(&seller.creator).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_order(&world, id, "delivered", Some("proposed")).await;
        feeds.read(&seller.creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("rejected")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_send_with_an_unclear_end_is_never_repeated() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let feeds = &world.setups.feeds;
        let unclear = shop_order(&world, creator, &buyer, "unclear", HOUR).await;
        // While the app is open here, another opening takes over its store.
        feeds.read(creator).await.unwrap();
        let (app, _) = world.apps().await[0].clone();
        let other = world.host();
        let app = other.apps().load(app).await.unwrap();
        let _other = Box::pin(other.open(&app)).await.unwrap();
        let sent = orders.send(creator).await;
        assert!(matches!(sent, Err(SellerFeedError::App(_))));
        assert_order(&world, unclear, "sending", None).await;

        // It holds up no other order.
        let next = shop_order(&world, creator, &buyer, "next", HOUR).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, unclear, "sending", None).await;
        assert_order(&world, next, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["next"]);
        world.database.cleanup().await;
    });
}

/// Whether Locks learns that an order without a request has expired.
async fn has_expired(world: &World, id: Uuid) -> bool {
    let error: Option<String> =
        sqlx::query_scalar("SELECT error_class FROM outbox WHERE invoice_id = $1")
            .bind(id)
            .fetch_one(world.database.pool())
            .await
            .unwrap();
    error.as_deref() == Some("proposal_expired")
}

#[test]
fn an_order_that_ended_before_it_went_out_never_goes_out() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let short = Duration::from_secs(1);
        let expired = shop_order(&world, creator, &buyer, "expired", short).await;
        let drained = locks_order(&world, creator, &buyer, &lock(creator, 'G'), "locks-1").await;
        // As after a drain.
        sqlx::query(
            "UPDATE lock_payment_generations SET current_generation = current_generation + 1",
        )
        .execute(world.database.pool())
        .await
        .unwrap();
        let open = locks_order(&world, creator, &buyer, &lock(creator, '0'), "locks-2").await;
        tokio::time::sleep(short).await;
        orders.send(creator).await.unwrap();
        assert_order(&world, expired, "permanently_failed", None).await;
        assert_order(&world, drained, "permanently_failed", None).await;
        assert!(has_expired(&world, drained).await);
        assert_order(&world, open, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["locks-2"]);
        world.database.cleanup().await;
    });
}

#[test]
fn others_use_the_app_while_many_requests_go_out_again() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut stranger = world.buyer("stranger").await;
        for number in 0..6 {
            shop_order(&world, creator, &stranger, &format!("order-{number}"), HOUR).await;
        }
        orders.send(creator).await.unwrap();
        stranger.allow(&seller).await;
        world.dispatch.advance_ms(60_000);
        let requests = world.setups.feeds.host().requests();
        let waiting = requests.undelivered(creator).await.unwrap();
        assert_eq!(waiting.len(), 6);

        world.dispatch.hold_back_next("POST", "/inbox");
        let feeds = &world.setups.feeds;
        let (sent, (new, left)) = tokio::join!(orders.send_again(creator, waiting), async {
            while world.dispatch.held_back_now() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let new = shop_order(&world, creator, &buyer, "new", HOUR).await;
            // Somebody else waits for the app before the first message is out.
            let left = feeds.with(creator, |paykit| {
                Box::pin(async { Ok(paykit.app().queued_messages(PAYKIT).await?.len()) })
            });
            let (left, ()) = tokio::join!(left, async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                world.dispatch.let_go();
            });
            (new, left.unwrap())
        });
        sent.unwrap();
        assert_ne!(left, 0, "they went out in one go");
        assert_order(&world, new, "delivered", Some("proposed")).await;
        assert!(requests.undelivered(creator).await.unwrap().is_empty());
        assert_eq!(stranger.requests().await.len(), 6);
        world.database.cleanup().await;
    });
}

#[test]
fn a_buyer_who_cannot_be_reached_holds_up_nobody_else() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let nobody = Buyer {
            reader: paykit_server::domain::locks::parse_reader(
                "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy",
            )
            .unwrap(),
            app: world.buyer("other").await.app,
        };
        let unreachable = shop_order(&world, &seller.creator, &nobody, "nobody", HOUR).await;
        let reachable = shop_order(&world, &seller.creator, &buyer, "buyer", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        assert_order(&world, reachable, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["buyer"]);
        assert_order(&world, unreachable, "sent", Some("proposed")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_request_nobody_accepted_in_time_expires() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
        orders.send(&seller.creator).await.unwrap();
        let requests = world.setups.feeds.host().requests();
        requests.expire().await.unwrap();
        assert_order(&world, id, "delivered", Some("proposed")).await;
        pass_proposal_expiry(&world).await;
        requests.expire().await.unwrap();
        assert_order(&world, id, "delivered", Some("proposal_expired")).await;

        // Reading that nobody has answered changes nothing, an answer still does.
        world.setups.feeds.close_idle(Duration::ZERO);
        world.setups.feeds.read(&seller.creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proposal_expired")).await;
        buyer.pay().await;
        world.setups.feeds.read(&seller.creator).await.unwrap();
        assert_order(&world, id, "delivered", Some("proof_submitted")).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_is_served_until_no_order_is_open() {
    run(async |world| {
        let (seller, mut buyer, orders) = market(&world).await;
        let creator = &seller.creator;
        let mut served = JoinSet::new();
        let first = shop_order(&world, creator, &buyer, "first", HOUR).await;
        // As after a restart.
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = wait_for(&world, first, "delivered", Some("proposed")) => {}
        }
        assert_eq!(served.len(), 1);
        buyer.pay().await;
        wait_for(&world, first, "delivered", Some("proof_submitted")).await;

        let second = shop_order(&world, creator, &buyer, "second", HOUR).await;
        orders.new_order(creator);
        wait_for(&world, second, "delivered", Some("proposed")).await;
        pass_payment_deadlines(&world).await;
        orders.new_order(creator);
        let ended = tokio::time::timeout(Duration::from_secs(30), served.join_next()).await;
        ended
            .expect("nobody waits for this seller")
            .unwrap()
            .unwrap();
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_with_a_new_app_is_not_served_twice() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let mut served = JoinSet::new();
        let first = shop_order(&world, &seller.creator, &buyer, "first", HOUR).await;
        // The app's wait for news outlasts the app.
        world.dispatch.hold_back_next("GET", "wait=");
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = async {
                wait_for(&world, first, "delivered", Some("proposed")).await;
                while world.dispatch.held_back_now() == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            } => {}
        }
        seller.remove(seller.app()).await;
        world.connect_again(&mut seller).await;
        buyer.allow(&seller).await;

        let second = shop_order(&world, &seller.creator, &buyer, "second", HOUR).await;
        orders.new_order(&seller.creator);
        tokio::select! {
            () = orders.serve(&mut served) => {}
            () = wait_for(&world, second, "delivered", Some("proposed")) => {}
        }
        assert_eq!(served.len(), 1);
        world.dispatch.let_go();
        world.database.cleanup().await;
    });
}

#[test]
fn a_new_order_of_a_quiet_seller_goes_out_at_once() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let mut served = JoinSet::new();
        let ordered = async {
            // The server has looked for open orders and found none.
            tokio::time::sleep(Duration::from_secs(1)).await;
            let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;
            orders.new_order(&seller.creator);
            let sent = wait_for(&world, id, "delivered", Some("proposed"));
            tokio::time::timeout(Duration::from_secs(5), sent).await
        };
        tokio::select! {
            () = orders.serve(&mut served) => {}
            sent = ordered => sent.expect("sent before the next look"),
        }
        world.database.cleanup().await;
    });
}

/// The older sender has to leave these sellers' orders alone, and nothing here may end the
/// orders of the others.
#[test]
fn each_sender_takes_only_the_orders_of_its_own_sellers() {
    run(async |world| {
        let (seller, buyer, orders) = market(&world).await;
        let older = world.seller("older", 1).await;
        world.add_v01_seller(&older).await;
        let ours = shop_order(&world, &seller.creator, &buyer, "ours", HOUR).await;
        let theirs = shop_order(&world, &older.creator, &buyer, "theirs", HOUR).await;
        let outbox = OutboxStore::new(world.database.pool(), Arc::clone(&world.crypto));
        assert_eq!(outbox.due_creator_ids(&[], 10).await.unwrap().len(), 1);

        orders.send(&seller.creator).await.unwrap();
        pass_payment_deadlines(&world).await;
        let requests = world.setups.feeds.host().requests();
        requests.expire().await.unwrap();
        assert_order(&world, ours, "delivered", Some("proposed")).await;
        assert_order(&world, theirs, "queued", None).await;
        let claimed = outbox.claim(Uuid::new_v4(), 10, HOUR).await.unwrap();
        assert_eq!(claimed.len(), 1);
        assert_order(&world, theirs, "leased", None).await;
        world.database.cleanup().await;
    });
}

/// Ends the time that the older sender has for an order.
async fn end_lease(world: &World, id: Uuid) {
    sqlx::query("UPDATE outbox SET lease_expires_at = NOW() WHERE marketplace_preparation_id = $1")
        .bind(id)
        .execute(world.database.pool())
        .await
        .unwrap();
}

/// Lets the older sender take the one order that is due.
async fn claim(outbox: &OutboxStore) -> ClaimedOutbox {
    let mut claimed = outbox.claim(Uuid::new_v4(), 10, HOUR).await.unwrap();
    assert_eq!(claimed.len(), 1);
    claimed.remove(0)
}

/// Lets the older sender fail with an order, which it may try again after `pause`.
async fn fail(
    outbox: &OutboxStore,
    order: &ClaimedOutbox,
    class: OutboxRetryClass,
    pause: Duration,
) {
    assert!(outbox.mark_retryable(order, pause, class).await.unwrap());
}

/// The orders that the older sender had begun when their seller moved over.
struct Left {
    /// It couldn't reach the buyer yet.
    unsent: Uuid,
    /// It failed while it sent this one.
    failed: Uuid,
    /// It stopped at some point.
    stopped: Uuid,
    /// It stopped as well, and later took the order again only to give it back.
    released: Uuid,
    /// It failed while it sent this one, and couldn't reach the buyer the next time.
    failed_twice: Uuid,
    /// It stopped at some point, and couldn't reach the buyer the next time.
    resumed: Uuid,
    /// It is still at this one.
    begun: Uuid,
}

async fn moved_seller(world: &World, buyer: &mut Buyer) -> (SellerWallet, OutboxStore, Left) {
    let mut seller = world.seller("moved", 1).await;
    world.add_v01_seller(&seller).await;
    buyer.allow(&seller).await;
    let outbox = OutboxStore::new(world.database.pool(), Arc::clone(&world.crypto));
    let mut claims = Vec::new();
    for reference in [
        "unsent", "failed", "stopped", "begun", "released", "twice", "resumed",
    ] {
        let id = shop_order(world, &seller.creator, buyer, reference, HOUR).await;
        claims.push((id, claim(&outbox).await));
    }
    let left = Left {
        unsent: claims[0].0,
        failed: claims[1].0,
        stopped: claims[2].0,
        begun: claims[3].0,
        released: claims[4].0,
        failed_twice: claims[5].0,
        resumed: claims[6].0,
    };
    for ((_, claim), class) in claims.iter().zip([
        OutboxRetryClass::RegistryFetch,
        OutboxRetryClass::PaymentRequestProposal,
    ]) {
        fail(&outbox, claim, class, HOUR).await;
    }
    let sending = OutboxRetryClass::PaymentRequestProposal;
    fail(&outbox, &claims[5].1, sending, Duration::ZERO).await;
    let again = claim(&outbox).await;
    fail(&outbox, &again, OutboxRetryClass::RegistryFetch, HOUR).await;
    end_lease(world, left.resumed).await;
    let again = claim(&outbox).await;
    fail(&outbox, &again, OutboxRetryClass::RegistryFetch, HOUR).await;
    end_lease(world, left.released).await;
    let again = claim(&outbox).await;
    assert!(outbox.release_unstarted_claim(&again).await.unwrap());
    end_lease(world, left.stopped).await;
    assert!(!outbox.delivery_available().await.unwrap());
    world.connect(&mut seller).await;
    (seller, outbox, left)
}

#[test]
fn an_order_that_the_older_sender_may_have_sent_does_not_go_out_again() {
    run(async |world| {
        let (_, mut buyer, orders) = market(&world).await;
        let (seller, outbox, left) = moved_seller(&world, &mut buyer).await;
        end_lease(&world, left.begun).await;
        orders.send(&seller.creator).await.unwrap();
        assert_eq!(references(&buyer.requests().await), ["unsent"]);
        assert_order(&world, left.unsent, "delivered", Some("proposed")).await;
        for id in [left.failed, left.released, left.failed_twice, left.resumed] {
            assert_order(&world, id, "retryable", None).await;
        }
        for id in [left.stopped, left.begun] {
            assert_order(&world, id, "leased", None).await;
        }
        // They are no sign that the older sender has trouble with its own sellers.
        assert!(outbox.delivery_available().await.unwrap());
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_that_the_older_sender_may_have_sent_ends_at_its_payment_deadline() {
    run(async |world| {
        let (_, mut buyer, _) = market(&world).await;
        let (mut seller, _, left) = moved_seller(&world, &mut buyer).await;
        seller.remove(seller.app()).await;
        world.setups.feeds.follow(&seller.creator).await;
        let requests = world.setups.feeds.host().requests();
        requests.expire().await.unwrap();
        assert_order(&world, left.unsent, "permanently_failed", None).await;
        for id in [left.failed, left.released, left.failed_twice, left.resumed] {
            assert_order(&world, id, "retryable", None).await;
        }
        assert_order(&world, left.stopped, "leased", None).await;

        pass_payment_deadlines(&world).await;
        requests.expire().await.unwrap();
        for id in [
            left.failed,
            left.stopped,
            left.released,
            left.failed_twice,
            left.resumed,
        ] {
            assert_order(&world, id, "permanently_failed", None).await;
        }
        // The older sender may still record how this one went.
        assert_order(&world, left.begun, "leased", None).await;
        end_lease(&world, left.begun).await;
        requests.expire().await.unwrap();
        assert_order(&world, left.begun, "permanently_failed", None).await;
        world.database.cleanup().await;
    });
}

fn config(world: &World) -> Config {
    let source = r#"
[http]
listen_addr = "127.0.0.1:0"

[signed_services]
trusted_public_keys = ["pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo"]

[setup]
allowed_origins = ["https://app.example"]

[paykit]
client_id = "app.paykit.server"
app_id = "paykit-server"
network = "testnet"

[bitcoin]
network = "regtest"

[electrum]
endpoint = "tcp://127.0.0.1:1"

[outbox]
poll_interval = "1s"
"#;
    let environment = ConfigEnvironment {
        database_url: Some(world.database.database_url().to_owned()),
        master_key: Some("AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE".to_owned()),
    };
    Config::from_toml_and_environment(source, environment).unwrap()
}

#[test]
fn a_running_server_sends_the_orders_and_looks_after_the_apps() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let mut quiet = world.seller("quiet", 1).await;
        world.connect(&mut quiet).await;
        sqlx::query("UPDATE seller_apps SET read_at = read_at - INTERVAL '1 day'")
            .execute(world.database.pool())
            .await
            .unwrap();
        let id = shop_order(&world, &seller.creator, &buyer, "order", HOUR).await;

        let server = Server::build(config(&world), world.database.pool().clone())
            .await
            .unwrap()
            .with_test_sellers(world.host());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let running = tokio::spawn(server.run_until(listener, async {
            let _ = stopped.await;
        }));
        wait_for(&world, id, "delivered", Some("proposed")).await;
        buyer.pay().await;
        wait_for(&world, id, "delivered", Some("proof_submitted")).await;
        let apps = world.setups.feeds.host().apps();
        let all_read = async {
            while !apps.unread_for_a_day().await.unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let all_read = tokio::time::timeout(Duration::from_secs(30), all_read).await;
        all_read.expect("the quiet seller is read too");

        let started = tokio::time::Instant::now();
        stop.send(()).unwrap();
        running.await.unwrap().unwrap();
        assert!(started.elapsed() < Duration::from_secs(10));
        world.database.cleanup().await;
    });
}

#[test]
fn an_order_fails_unsent_when_it_can_no_longer_go_out() {
    run(async |world| {
        let (mut seller, mut buyer, orders) = market(&world).await;
        let requests = world.setups.feeds.host().requests();
        let late = shop_order(&world, &seller.creator, &buyer, "late", HOUR).await;
        requests.expire().await.unwrap();
        assert_order(&world, late, "queued", None).await;
        pass_payment_deadlines(&world).await;
        requests.expire().await.unwrap();
        assert_order(&world, late, "permanently_failed", None).await;

        let app = seller.app();
        seller.remove(app).await;
        // Following the feed ends when it finds that out.
        world.setups.feeds.follow(&seller.creator).await;
        let lock = lock(&seller.creator, 'G');
        let removed = locks_order(&world, &seller.creator, &buyer, &lock, "removed").await;
        let sent = orders.send(&seller.creator).await;
        assert!(matches!(sent, Err(SellerFeedError::ReconnectRequired)));
        assert_order(&world, removed, "queued", None).await;
        requests.expire().await.unwrap();
        assert_order(&world, removed, "permanently_failed", None).await;
        assert!(has_expired(&world, removed).await);

        world.connect_again(&mut seller).await;
        let next = shop_order(&world, &seller.creator, &buyer, "next", HOUR).await;
        requests.expire().await.unwrap();
        orders.send(&seller.creator).await.unwrap();
        assert_order(&world, next, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["next"]);
        world.database.cleanup().await;
    });
}
