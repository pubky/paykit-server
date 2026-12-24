//! The day on which a live server moves from Paykit v0.1 to v0.2: this server starts on the
//! database that the last one on v0.1 left.
#![recursion_limit = "256"]

use std::{collections::BTreeSet, future::Future, sync::Arc, time::Duration};

use axum::http::StatusCode;
use bitcoin::{Txid, hashes::Hash};
use common::marketplace_rig::{ACTIVATE, CANCEL, PREPARE, STATUS};
use orders::{
    BITCOIN, HOUR, market, now, pay_request, pay_with, prepared_order, references, shop_order,
    wait_for,
};
use paykit_server::{
    config::{Config, OPEN_USDT_ORDERS, UsdtConfig},
    crypto::{EncryptedEnvelope, EnvelopeContext},
    domain::{locks::parse_creator, receiving::USDT_ENDPOINT},
    persistence::Seller,
    startup::{StartupError, initialize_database},
};
use running::{Chain, Running};
use sellers::{Buyer, SellerWallet, WAIT, World, account, run, run_in, stored_account};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use usdt::{Account, Arbitrum, PRICE, account_of, report_transfer};
use uuid::Uuid;
use v01::{LAST_MIGRATION, Left, Order, everything, old_migrator};

mod common;
#[path = "fixtures/locks.rs"]
mod locks;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/running.rs"]
mod running;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/usdt.rs"]
mod usdt;
#[path = "fixtures/v01.rs"]
mod v01;

const SETUP_STATUS: &str = "/setup/status";
const LOCKS_STATUS: &str = "/transactions/status";
const LOCKS_STATUS_V2: &str = "/v2/invoices/status";
const LOCKS_REQUEST: &str = "/payment-requests/status";
const DRAINED: &str = "/payment-request-drain-lookups";
/// The orders that a buyer can still have paid in USDT without the server's knowledge. Locks
/// invoices offer USDT whenever the seller takes it.
const OPEN_IN_USDT: [&str; 10] = [
    "drained-accepted",
    "drained-proposed",
    "locks-proposed",
    "locks-sent",
    "locks-tried",
    "locks-usdt-open",
    "usdt-expired",
    "usdt-open",
    "usdt-sent",
    "usdt-unproven",
];

/// Runs `test` on the old database. The order there that ended without a payment has ended just now.
fn before<F: Future<Output = ()>>(test: impl FnOnce(World, Left) -> F + Send + 'static) {
    run_in(v01::left, async |(world, left)| {
        end_time_to_pay(&world, &left, &["usdt-expired"], "0 days").await;
        test(world, left).await;
    });
}

/// The new server's configuration. The operator has confirmed this many open USDT orders.
fn config(world: &World, arbitrum: &Arbitrum, confirmed: Option<&str>) -> Config {
    let mut config = world.config();
    config.open_usdt_orders = confirmed.map(str::to_owned);
    config.usdt = Some(UsdtConfig {
        rpc_url: arbitrum.url.clone(),
        new_invoices: true,
    });
    config
}

/// What a server does before it listens.
async fn initialize(config: &Config) -> Result<(), StartupError> {
    initialize_database(config).await?.close().await;
    Ok(())
}

/// The first start of the new server, which shows it what the old one has seen of both chains.
async fn switch(world: &World, left: &Left) -> (Running, Arbitrum) {
    let arbitrum = Arbitrum::start().await;
    arbitrum.show(left.usdt_transfers());
    let chain = Chain::default();
    for (name, order) in &left.orders {
        if let Some(paid) = &order.paid {
            chain.show(address(order), paid.transaction, paid.sats);
            if name != "seen" {
                chain.mine(address(order));
            }
        }
    }
    let config = config(world, &arbitrum, Some(&OPEN_IN_USDT.len().to_string()));
    initialize(&config).await.unwrap();
    let server = Running::start_with(world, Arc::new(chain), config).await;
    (server, arbitrum)
}

/// The server after a restart.
async fn restarted(world: &World, server: Running, arbitrum: &Arbitrum) -> Running {
    let config = config(world, arbitrum, None);
    let chain = server.stop().await;
    initialize(&config).await.unwrap();
    Running::start_with(world, chain, config).await
}

async fn schema(world: &World) -> i64 {
    sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations")
        .fetch_one(world.database.pool())
        .await
        .unwrap()
}

fn address(order: &Order) -> &str {
    order.address.as_deref().unwrap()
}

/// The pubky of the person with this name.
fn pubky(world: &World, name: &str) -> String {
    format!("pubky{}", world.dispatch.identity(name).unwrap().key().id())
}

impl Running {
    /// Waits until the server says this about an order.
    async fn says(&self, world: &World, order: &Order, expected: Value) -> Value {
        let creator = pubky(world, &order.seller);
        let (path, body) = match order.kind.as_str() {
            "shop" => (STATUS, json!({"creator": creator, "invoice_id": order.id})),
            kind => {
                let path = match (kind, expected.get("request_state")) {
                    (_, Some(_)) => LOCKS_REQUEST,
                    ("locks", None) => LOCKS_STATUS,
                    _ => LOCKS_STATUS_V2,
                };
                (path, json!({"creator": creator, "bundle_id": order.bundle}))
            }
        };
        self.wait_for_answer(path, body, expected).await
    }

    /// Sells an order over 50,000 sats, see [`Self::sell_for`].
    async fn sell(&self, seller: &SellerWallet, buyer: &Buyer, name: &str) -> Uuid {
        self.sell_for(seller, buyer, name, ("50000", "BTC")).await
    }

    /// Prepares and activates an order at this price, and waits until its request has gone out.
    async fn sell_for(
        &self,
        seller: &SellerWallet,
        buyer: &Buyer,
        name: &str,
        (amount, asset): (&str, &str),
    ) -> Uuid {
        let mut reference = [0; 16];
        reference[..name.len()].copy_from_slice(name.as_bytes());
        let reference = uuid::Builder::from_random_bytes(reference).into_uuid();
        let creator = seller.creator.to_string();
        let prepare = json!({
            "creator": creator, "reader": buyer.reader.to_string(), "reference": reference,
            "operation_id": name, "amount": amount, "asset": asset, "accepted_assets": [asset],
            "payment_window_seconds": 1_800,
        });
        let (status, prepared) = self.ask(PREPARE, prepare).await;
        assert_eq!(status, StatusCode::OK, "{prepared}");
        let id = &prepared["invoice_id"];
        let activate =
            json!({"creator": creator, "invoice_id": id, "amount": amount, "asset": asset});
        let (status, activated) = self.ask(ACTIVATE, activate).await;
        assert_eq!(status, StatusCode::OK, "{activated}");
        let order = json!({"creator": creator, "invoice_id": id});
        let sent = json!({"proposal_delivery_state": "delivered"});
        self.wait_for_answer(STATUS, order, sent).await;
        id.as_str().unwrap().parse().unwrap()
    }
}

#[test]
fn the_orders_of_the_old_server_keep_their_state() {
    before(async |world, left| {
        // The payment came in time, and waits for its block longer than the buyer had.
        sqlx::query(
            "UPDATE marketplace_payment_preparations SET payment_deadline = NOW() WHERE id = $1",
        )
        .bind(left.orders["seen"].id)
        .execute(world.database.pool())
        .await
        .unwrap();
        let (server, arbitrum) = switch(&world, &left).await;
        let states = [
            ("proposed", json!("proposed"), "undetected", "delivered"),
            ("accepted", json!("accepted"), "undetected", "delivered"),
            ("seen", json!("proposed"), "detected", "delivered"),
            ("paid", json!("accepted"), "confirmed", "delivered"),
            ("finished", json!("accepted"), "confirmed", "delivered"),
            ("rejected", json!("rejected"), "undetected", "delivered"),
            ("expired", json!("proposal_expired"), "expired", "delivered"),
            ("overdue", json!("proposal_expired"), "expired", "delivered"),
            (
                "moved-proposed",
                json!("proposed"),
                "undetected",
                "delivered",
            ),
            (
                "moved-accepted",
                json!("accepted"),
                "undetected",
                "delivered",
            ),
            ("moved-again", json!("accepted"), "undetected", "delivered"),
            ("usdt-open", json!("accepted"), "undetected", "delivered"),
            (
                "usdt-unproven",
                json!("proof_submitted"),
                "undetected",
                "delivered",
            ),
            (
                "usdt-paid",
                json!("proof_submitted"),
                "confirmed",
                "delivered",
            ),
            (
                "usdt-final",
                json!("proof_submitted"),
                "confirmed",
                "delivered",
            ),
            (
                "usdt-paid-in-bitcoin",
                json!("accepted"),
                "confirmed",
                "delivered",
            ),
            ("usdt-expired", json!("accepted"), "expired", "delivered"),
            // The server doesn't know what the buyer has answered.
            ("sent", Value::Null, "undetected", "pending"),
            ("usdt-sent", Value::Null, "undetected", "pending"),
            ("tried", Value::Null, "undetected", "pending"),
            ("interrupted", Value::Null, "undetected", "pending"),
            // These never went out.
            ("failed", Value::Null, "expired", "failed"),
            ("linking", json!("canceled"), "undetected", "failed"),
            ("unsent", json!("canceled"), "undetected", "failed"),
            ("usdt-unsent", json!("canceled"), "undetected", "failed"),
            ("queued-first", json!("canceled"), "undetected", "failed"),
            ("queued-second", json!("canceled"), "undetected", "failed"),
        ];
        for (name, request, payment, delivery) in states {
            let expected = json!({
                "state": "active", "request_state": request, "payment_state": payment,
                "proposal_delivery_state": delivery,
            });
            server.says(&world, &left.orders[name], expected).await;
        }
        let voided = json!({"state": "voided"});
        server.says(&world, &left.orders["prepared"], voided).await;
        let finished = json!({"outcome": "refunded"});
        server
            .says(&world, &left.orders["finished"], finished)
            .await;

        for (name, state) in [
            ("locks-proposed", "proposed"),
            ("locks-paid", "accepted"),
            ("locks-v2", "accepted"),
            ("locks-sent", "proposed"),
            ("locks-tried", "proposed"),
            ("locks-unsent", "canceled"),
            ("locks-usdt-open", "accepted"),
            ("locks-usdt-paid", "accepted"),
        ] {
            let expected = json!({"request_state": state});
            server.says(&world, &left.orders[name], expected).await;
        }

        // The seller can end an order that never went out, and no other.
        for (name, code) in [("unsent", None), ("sent", Some("invoice_active"))] {
            let order = &left.orders[name];
            let creator = pubky(&world, &order.seller);
            let order = json!({"creator": creator, "invoice_id": order.id});
            let (status, answer) = server.ask(CANCEL, order).await;
            assert_eq!(status.is_success(), code.is_none(), "{answer}");
            assert_eq!(answer["error"]["code"].as_str(), code);
        }
        drop(arbitrum);
        server.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn every_address_handed_out_still_settles_its_order_once() {
    before(async |world, left| {
        let (server, arbitrum) = switch(&world, &left).await;
        let handed_out = left
            .orders
            .iter()
            .filter(|(_, order)| order.address.is_some());
        for (_, order) in handed_out.clone().filter(|(_, order)| order.paid.is_none()) {
            server.chain.pay(address(order), order.sats());
        }
        server.chain.mine(address(&left.orders["seen"]));
        let mut server = server;
        for _ in ["before a restart", "after it"] {
            for (name, order) in handed_out.clone() {
                let expected = match name.as_str() {
                    // Their buyers never got a request, or have declined it.
                    "linking" | "unsent" | "usdt-unsent" | "queued-first" | "queued-second" => {
                        json!({"request_state": "canceled", "payment_state": "confirmed"})
                    }
                    "rejected" => {
                        json!({"request_state": "rejected", "payment_state": "confirmed"})
                    }
                    // The payment came too late.
                    "expired" | "overdue" => json!({
                        "request_state": "proposal_expired", "payment_state": "expired",
                        "paid_asset": null,
                    }),
                    "failed" => json!({"request_state": null, "payment_state": "expired"}),
                    "usdt-expired" => json!({
                        "request_state": "accepted", "payment_state": "expired",
                        "paid_asset": null,
                    }),
                    // Paid in USDT already.
                    "usdt-paid" | "usdt-final" => json!({"paid_asset": "USDT"}),
                    "usdt-unproven" => json!({
                        "request_state": "proof_submitted", "payment_state": "confirmed",
                        "paid_asset": "BTC",
                    }),
                    _ if order.kind == "shop" => json!({
                        "request_state": "accepted", "payment_state": "confirmed",
                        "paid_asset": "BTC",
                    }),
                    "locks-unsent" => json!({"request_state": "canceled"}),
                    _ if order.kind == "locks_v2" => json!({"payment_state": "confirmed"}),
                    _ => json!({"status": "confirmed", "amount_matched": true}),
                };
                let status = server.says(&world, order, expected).await;
                if order.kind == "shop" {
                    assert_eq!(
                        status["bitcoin"]["amount_matched"], true,
                        "{name}: {status}"
                    );
                }
            }
            let payments: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bitcoin_observations")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
            assert_eq!(payments as usize, handed_out.clone().count());
            server = restarted(&world, server, &arbitrum).await;
        }
        server.stop().await;
        world.database.cleanup().await;
    });
}

/// The next address of each seller, by their name.
async fn next_address(world: &World, name: &str) -> i64 {
    let creator = world.crypto.lookup_hash(pubky(world, name).as_bytes());
    sqlx::query_scalar("SELECT next_child_index FROM creators WHERE creator_lookup_hash = $1")
        .bind(creator.as_bytes().as_slice())
        .fetch_one(world.database.pool())
        .await
        .unwrap()
}

#[test]
fn the_sellers_keep_their_accounts_and_have_to_connect_again() {
    before(async |world, left| {
        let sellers = ["seller", "idle", "unfinished", "moved", "queued"];
        let mut next = Vec::new();
        for name in sellers {
            next.push(next_address(&world, name).await);
        }
        let (server, _arbitrum) = switch(&world, &left).await;
        for ((name, index), next) in sellers.into_iter().zip([0, 1, 2, 5, 6]).zip(next) {
            assert_eq!(next_address(&world, name).await, next, "{name}");
            let creator = pubky(&world, name);
            let (_, answer) = server.ask(SETUP_STATUS, json!({"creator": creator})).await;
            assert_eq!(answer["status"], "reconnect_required", "{name}: {answer}");

            let usdt = (name == "seller").then_some("0x2222222222222222222222222222222222222222");
            let kept = Seller {
                label: None,
                bitcoin_account: Some(stored_account(&account(index))),
                usdt_address: usdt.map(|address| address.to_owned().try_into().unwrap()),
            };
            assert_eq!(
                world.stored(&parse_creator(&creator).unwrap()).await,
                Some(kept)
            );
            let hash = world.crypto.lookup_hash(creator.as_bytes());
            let (id, envelope): (Uuid, Vec<u8>) = sqlx::query_as(
                "SELECT id, credential_envelope FROM creators WHERE creator_lookup_hash = $1",
            )
            .bind(hash.as_bytes().as_slice())
            .fetch_one(world.database.pool())
            .await
            .unwrap();
            let context = EnvelopeContext::creator_credentials(hash, id);
            let envelope = EncryptedEnvelope::from_bytes(envelope);
            let stored = world.crypto.decrypt(&context, &envelope).unwrap();
            for secret in [format!("session of {name}").as_bytes(), &[7; 32]] {
                assert!(!stored.windows(secret.len()).any(|bytes| bytes == secret));
            }
        }
        server.stop().await;
        world.database.cleanup().await;
    });
}

/// A seller who left account 4 on the old server comes back to it. Its addresses go on where that
/// server's one counter stood.
#[test]
fn no_address_is_handed_out_twice() {
    before(async |world, left| {
        pay_with(&world, BITCOIN);
        let mut used: BTreeSet<String> = left
            .orders
            .values()
            .filter_map(|order| order.address.clone())
            .collect();
        let count = used.len();
        let (mut server, arbitrum) = switch(&world, &left).await;
        let mut buyer = world.buyer("buyer").await;
        let mut sold = 0;
        for (name, accounts) in [("seller", &[0][..]), ("moved", &[5, 4]), ("idle", &[1])] {
            let mut seller = world.seller(name, accounts[0]).await;
            buyer.allow(&seller).await;
            for &index in accounts {
                seller.account = account(index);
                let chain = server.stop().await;
                world.connect_again(&mut seller).await;
                let config = config(&world, &arbitrum, None);
                server = Running::start_with(&world, chain, config).await;
                for _ in 0..2 {
                    sold += 1;
                    server.sell(&seller, &buyer, &format!("new-{sold}")).await;
                    let address = pay_request(&world, &mut buyer).await;
                    server.chain.pay(&address, 50_000);
                    assert!(used.insert(address), "{name}, order {sold}");
                }
            }
        }
        assert_eq!(used.len(), count + sold);
        // The orders from before are paid to the accounts that they name.
        for name in ["accepted", "moved-accepted", "moved-again"] {
            let order = &left.orders[name];
            server.chain.pay(address(order), order.sats());
            let paid = json!({"request_state": "accepted", "payment_state": "confirmed"});
            server.says(&world, order, paid).await;
        }
        server.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn nothing_that_never_went_out_goes_out_after_the_seller_connects_again() {
    before(async |world, left| {
        pay_with(&world, BITCOIN);
        let (server, arbitrum) = switch(&world, &left).await;
        let mut buyer = world.buyer("buyer").await;
        let chain = server.stop().await;
        let mut sellers = Vec::new();
        for (name, index) in [("queued", 6), ("seller", 0)] {
            let mut seller = world.seller(name, index).await;
            buyer.allow(&seller).await;
            world.connect(&mut seller).await;
            sellers.push(seller);
        }
        let config = config(&world, &arbitrum, None);
        let server = Running::start_with(&world, chain, config).await;
        for seller in &sellers {
            server.sell(seller, &buyer, "new").await;
        }
        // The old orders would have gone first.
        let requests = buyer.requests().await;
        assert_eq!(requests.len(), sellers.len(), "{:?}", references(&requests));
        for name in [
            "queued-first",
            "queued-second",
            "linking",
            "unsent",
            "usdt-unsent",
        ] {
            let ended = json!({"request_state": "canceled", "proposal_delivery_state": "failed"});
            server.says(&world, &left.orders[name], ended).await;
        }
        for name in ["tried", "interrupted", "sent"] {
            let unclear = json!({"request_state": null, "proposal_delivery_state": "pending"});
            server.says(&world, &left.orders[name], unclear).await;
        }
        server.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn open_usdt_orders_stop_the_move_until_their_number_is_confirmed() {
    before(async |world, _| {
        let arbitrum = Arbitrum::start().await;
        let database = world.database.pool();
        let old = everything(database).await;
        for (confirmed, number) in [
            (None, None),
            (Some(""), None),
            (Some("all"), None),
            (Some("0"), Some(0)),
            (Some("9"), Some(9)),
        ] {
            let config = config(&world, &arbitrum, confirmed);
            let error = initialize(&config).await.unwrap_err();
            let expected = StartupError::OpenUsdtOrders {
                open: OPEN_IN_USDT.len() as u64,
                confirmed: number,
            };
            assert_eq!(error, expected);
            let message = error.to_string();
            let wanted = format!("{OPEN_USDT_ORDERS} to at least {}", OPEN_IN_USDT.len());
            assert!(message.contains(&wanted), "{message}");
            assert_eq!(
                message.contains("only 9 are"),
                number == Some(9),
                "{message}"
            );
            assert_eq!(everything(database).await, old);
        }
        let confirmed = config(&world, &arbitrum, Some(&OPEN_IN_USDT.len().to_string()));
        initialize(&confirmed).await.unwrap();
        // From now on nobody asks for it any more.
        for left_over in [None, Some("3"), Some("all")] {
            let config = config(&world, &arbitrum, left_over);
            initialize(&config).await.unwrap();
        }
        world.database.cleanup().await;
    });
}

/// Makes it so that the time to pay these orders ended `ago`. The server reads a Shop order that is
/// made older for this only until it has moved.
async fn end_time_to_pay(world: &World, left: &Left, names: &[&str], ago: &str) {
    for name in names {
        let order = &left.orders[*name];
        let over = sqlx::query(match order.kind.as_str() {
            "shop" => {
                "UPDATE marketplace_payment_preparations
                 SET prepared_at = prepared_at - $2::INTERVAL,
                     prepare_expires_at = prepare_expires_at - $2::INTERVAL,
                     activated_at = activated_at - $2::INTERVAL,
                     payment_deadline = NOW() - $2::INTERVAL
                 WHERE id = $1"
            }
            _ => {
                "UPDATE invoices
                 SET invoice_created_at = invoice_created_at - $2::INTERVAL,
                     proposal_expires_at = proposal_expires_at - $2::INTERVAL,
                     payment_window_seconds = age,
                     payment_deadline = invoice_created_at + age * INTERVAL '1 second'
                                        - $2::INTERVAL
                 FROM (SELECT EXTRACT(EPOCH FROM NOW() - invoice_created_at)::BIGINT AS age
                       FROM invoices WHERE id = $1) AS invoice
                 WHERE id = $1"
            }
        })
        .bind(order.id)
        .bind(ago)
        .execute(world.database.pool())
        .await
        .unwrap();
        assert_eq!(over.rows_affected(), 1, "{name}");
    }
}

/// Changes one row that belongs to this order.
async fn change(world: &World, left: &Left, name: &str, change: &str) {
    let changed = sqlx::query(change)
        .bind(left.orders[name].id)
        .execute(world.database.pool())
        .await
        .unwrap();
    assert_eq!(changed.rows_affected(), 1, "{name}: {change}");
}

/// What the old server stored for every request of a buyer that it couldn't reach for a while,
/// unless they had declined it.
const OUT_OF_REACH: &str = "UPDATE payment_request_lifecycles
    SET request_state = 'recovery_required' WHERE $1 IN (invoice_id, marketplace_preparation_id)";

/// How many orders have to be confirmed. Finding that out changes nothing.
async fn open_usdt_orders(world: &World, arbitrum: &Arbitrum) -> u64 {
    match initialize(&config(world, arbitrum, None)).await {
        Err(StartupError::OpenUsdtOrders { open, .. }) => open,
        other => panic!("{other:?}"),
    }
}

/// The number can only fall once the old server has stopped, so by now the operator's may be higher.
#[test]
fn a_number_above_that_of_the_open_usdt_orders_confirms_them() {
    before(async |world, left| {
        end_time_to_pay(&world, &left, &OPEN_IN_USDT[..1], "2 days").await;
        let arbitrum = Arbitrum::start().await;
        let config = config(&world, &arbitrum, Some(&OPEN_IN_USDT.len().to_string()));
        assert_eq!(initialize(&config).await, Ok(()));
        world.database.cleanup().await;
    });
}

#[test]
fn a_number_without_an_open_usdt_order_stops_nothing() {
    before(async |world, left| {
        for name in OPEN_IN_USDT {
            if left.orders[name].kind == "shop" {
                // Nobody waits for the payment of an order that the Shop has settled.
                let settled = "UPDATE marketplace_payment_preparations
                     SET business_outcome = 'refunded', resolved_at = NOW() WHERE id = $1";
                change(&world, &left, name, settled).await;
            } else {
                end_time_to_pay(&world, &left, &[name], "2 days").await;
            }
        }
        let arbitrum = Arbitrum::start().await;
        let config = config(&world, &arbitrum, Some("9"));
        assert_eq!(initialize(&config).await, Ok(()));
        world.database.cleanup().await;
    });
}

/// The proof of a payment in time can come later than the deadline.
#[test]
fn an_order_is_open_until_a_day_after_its_deadline() {
    before(async |world, left| {
        let arbitrum = Arbitrum::start().await;
        let mut open = OPEN_IN_USDT.len() as u64;
        for name in ["usdt-open", "usdt-sent", "locks-usdt-open", "locks-sent"] {
            end_time_to_pay(&world, &left, &[name], "23 hours").await;
            assert_eq!(open_usdt_orders(&world, &arbitrum).await, open, "{name}");
            end_time_to_pay(&world, &left, &[name], "25 hours").await;
            open -= 1;
            assert_eq!(open_usdt_orders(&world, &arbitrum).await, open, "{name}");
        }
        // Their buyers had not answered when the time to do so was over. The answer may still come.
        for name in ["usdt-expired", "locks-proposed"] {
            let expired = "UPDATE payment_request_lifecycles SET request_state = 'proposal_expired'
                 WHERE $1 IN (invoice_id, marketplace_preparation_id)";
            change(&world, &left, name, expired).await;
            assert_eq!(open_usdt_orders(&world, &arbitrum).await, open, "{name}");
        }
        world.database.cleanup().await;
    });
}

/// The server knows of a payment in USDT only from the buyer's proof. One that it had, for a
/// transfer that the node didn't show, may be of an order whose time is over. So may one that the
/// old server had before it lost touch with the buyer.
#[test]
fn an_order_that_may_have_a_proof_counts_long_after_its_deadline() {
    before(async |world, left| {
        end_time_to_pay(&world, &left, &OPEN_IN_USDT, "2 days").await;
        let arbitrum = Arbitrum::start().await;
        // `usdt-unproven`.
        assert_eq!(open_usdt_orders(&world, &arbitrum).await, 1);
        for (name, open) in [
            ("usdt-unproven", 1),
            ("usdt-open", 2),
            ("locks-usdt-open", 3),
            // Paid, or not for USDT.
            ("usdt-paid", 3),
            ("locks-usdt-paid", 3),
            ("usdt-paid-in-bitcoin", 3),
            ("accepted", 3),
        ] {
            change(&world, &left, name, OUT_OF_REACH).await;
            assert_eq!(open_usdt_orders(&world, &arbitrum).await, open, "{name}");
        }
        world.database.cleanup().await;
    });
}

/// What the old server stored about a USDT transfer. The sender follows.
#[derive(Serialize, Deserialize)]
struct Found {
    identity: String,
    amount: u64,
    timestamp: OffsetDateTime,
}

/// Makes the USDT transfer that the old server has found for this order another one.
async fn change_transfer(world: &World, order: &Order, change: impl FnOnce(&mut Found)) {
    let (transfer, stored): (Uuid, Vec<u8>) = sqlx::query_as(
        "SELECT id, observation_envelope FROM usdt_observations
         WHERE $1 IN (invoice_id, marketplace_preparation_id)",
    )
    .bind(order.id)
    .fetch_one(world.database.pool())
    .await
    .unwrap();
    let creator = pubky(world, &order.seller);
    let creator = world.crypto.lookup_hash(creator.as_bytes());
    let context = match order.kind.as_str() {
        "shop" => EnvelopeContext::usdt_observation_for_marketplace(creator, transfer, order.id),
        _ => EnvelopeContext::usdt_observation(creator, transfer, order.id),
    };
    let stored = EncryptedEnvelope::from_bytes(stored);
    let stored = world.crypto.decrypt(&context, &stored).unwrap();
    let (mut found, sender): (Found, _) = postcard::take_from_bytes(&stored).unwrap();
    change(&mut found);
    let changed = [&postcard::to_allocvec(&found).unwrap(), sender].concat();
    let changed = world.crypto.encrypt(&context, &changed).unwrap();
    sqlx::query("UPDATE usdt_observations SET observation_envelope = $2 WHERE id = $1")
        .bind(transfer)
        .bind(changed.as_bytes())
        .execute(world.database.pool())
        .await
        .unwrap();
}

#[test]
fn only_a_payment_that_counts_makes_an_order_not_open() {
    before(async |world, left| {
        let arbitrum = Arbitrum::start().await;
        let mut counted = vec![("as it was", open_usdt_orders(&world, &arbitrum).await)];

        change_transfer(&world, &left.orders["usdt-paid"], |found| found.amount -= 1).await;
        counted.push(("too little", open_usdt_orders(&world, &arbitrum).await));
        let locks = &left.orders["locks-usdt-paid"];
        change_transfer(&world, locks, |found| found.timestamp = now() + HOUR).await;
        end_time_to_pay(&world, &left, &["locks-usdt-paid"], "0 days").await;
        counted.push(("too late", open_usdt_orders(&world, &arbitrum).await));
        for (name, step, sql) in [
            (
                "usdt-final",
                "for a request of which it isn't known when it went out",
                "UPDATE payment_request_lifecycles SET proposal_recorded_at = NULL
                 WHERE marketplace_preparation_id = $1",
            ),
            (
                "usdt-paid-in-bitcoin",
                "Bitcoin that came too late",
                "DELETE FROM marketplace_timely_amount_matched_outpoints WHERE preparation_id = $1",
            ),
            (
                "locks-paid",
                "the same for Locks",
                "DELETE FROM invoice_timely_amount_matched_outpoints WHERE invoice_id = $1",
            ),
            (
                "usdt-open",
                "given up by the old server after it had arrived",
                "UPDATE outbox SET status = 'permanently_failed', error_class = 'proposal_expired'
                 WHERE marketplace_preparation_id = $1",
            ),
            (
                "usdt-sent",
                "given up by the Shop",
                "UPDATE marketplace_payment_preparations
                 SET business_outcome = 'abandoned', resolved_at = NOW() WHERE id = $1",
            ),
            (
                "usdt-open",
                "declined by the buyer",
                "UPDATE payment_request_lifecycles SET request_state = 'rejected'
                 WHERE marketplace_preparation_id = $1",
            ),
        ] {
            change(&world, &left, name, sql).await;
            counted.push((step, open_usdt_orders(&world, &arbitrum).await));
        }
        let open = OPEN_IN_USDT.len() as u64;
        let expected = [0, 1, 2, 3, 4, 5, 5, 5, 4].map(|more| open + more);
        let numbers: Vec<_> = counted.iter().map(|(_, number)| *number).collect();
        assert_eq!(numbers, expected, "{counted:#?}");
        world.database.cleanup().await;
    });
}

/// Nobody asks the old server again once it has stopped.
#[test]
fn an_order_goes_on_if_the_old_server_had_lost_touch_with_its_buyer() {
    before(async |world, left| {
        for name in [
            "accepted",
            "paid",
            "overdue",
            "usdt-open",
            "usdt-paid",
            "locks-proposed",
            "locks-paid",
            "locks-usdt-paid",
        ] {
            change(&world, &left, name, OUT_OF_REACH).await;
        }
        let (server, _arbitrum) = switch(&world, &left).await;
        for (name, request, payment, asset) in [
            ("accepted", "proposed", "undetected", None),
            ("paid", "accepted", "confirmed", Some("BTC")),
            ("overdue", "proposal_expired", "expired", None),
            ("usdt-open", "proposed", "undetected", None),
            ("usdt-paid", "proof_submitted", "confirmed", Some("USDT")),
        ] {
            let expected =
                json!({"request_state": request, "payment_state": payment, "paid_asset": asset});
            server.says(&world, &left.orders[name], expected).await;
        }
        for (name, request, payment) in [
            ("locks-proposed", "proposed", "undetected"),
            ("locks-paid", "accepted", "confirmed"),
            ("locks-usdt-paid", "accepted", "confirmed"),
        ] {
            let expected = json!({"request_state": request, "payment_state": payment});
            server.says(&world, &left.orders[name], expected).await;
        }
        for name in ["accepted", "usdt-open", "locks-proposed"] {
            let order = &left.orders[name];
            server.chain.pay(address(order), order.sats());
            let paid = json!({"request_state": "accepted", "payment_state": "confirmed"});
            server.says(&world, order, paid).await;
        }
        server.stop().await;
        world.database.cleanup().await;
    });
}

/// The buyer paid twice, and the block of the Bitcoin payment comes after the deadline of Locks.
#[test]
fn a_late_bitcoin_payment_takes_nothing_from_an_invoice_that_was_paid_in_usdt() {
    before(async |world, mut left| {
        let set_by_locks = "INSERT INTO invoice_provider_v2
                 (invoice_id, request_hash, deadline, minimum_confirmations, asset,
                  proposal_expires_at)
             SELECT id, payment_request_lookup_hash, payment_deadline, 1, 'USDT',
                    proposal_expires_at
             FROM invoices WHERE id = $1";
        change(&world, &left, "locks-usdt-paid", set_by_locks).await;
        let (server, _arbitrum) = switch(&world, &left).await;
        let mut order = left.orders.remove("locks-usdt-paid").unwrap();
        order.kind = "locks_v2".to_owned();
        let paid = |confirmations: u32| {
            json!({
                "payment_state": "confirmed",
                "bitcoin": {
                    "confirmations": confirmations, "amount_matched": true, "paid_on_time": true,
                },
            })
        };
        let transaction = Txid::from_byte_array([99; 32]);
        server
            .chain
            .show(address(&order), transaction, order.sats());
        server.says(&world, &order, paid(0)).await;
        let mut over = world.database.pool().begin().await.unwrap();
        for deadline in [
            "UPDATE invoices SET payment_deadline = NOW() WHERE id = $1",
            "UPDATE invoice_provider_v2 SET deadline = NOW() WHERE invoice_id = $1",
        ] {
            let ended = sqlx::query(deadline).bind(order.id);
            ended.execute(&mut *over).await.unwrap();
        }
        over.commit().await.unwrap();
        server.chain.mine(address(&order));
        server.says(&world, &order, paid(1)).await;
        server.stop().await;
        world.database.cleanup().await;
    });
}

/// What sellers and their orders look like on a server that had Paykit v0.2 beside v0.1.
const BESIDE_V01: &str = "
    ALTER TABLE outbox ADD COLUMN lease_owner UUID, ADD COLUMN lease_expires_at TIMESTAMPTZ,
        ADD COLUMN maybe_sent BOOLEAN NOT NULL DEFAULT FALSE;
    ALTER TABLE creators ADD COLUMN setup_complete BOOLEAN NOT NULL DEFAULT TRUE;
    CREATE TABLE buyer_contacts ();
    DELETE FROM _sqlx_migrations WHERE version = 43;";

#[test]
fn a_seller_who_has_moved_before_keeps_the_orders_that_have_not_gone_out() {
    run(async |world| {
        let (seller, mut buyer, _) = market(&world).await;
        let creator = &seller.creator;
        let queued = shop_order(&world, creator, &buyer, "queued", HOUR).await;
        let prepared = prepared_order(&world, creator, &buyer, "prepared").await;
        sqlx::raw_sql(BESIDE_V01)
            .execute(world.database.pool())
            .await
            .unwrap();
        let seller = world.stored(creator).await;
        initialize(&world.config()).await.unwrap();

        assert_eq!(world.stored(creator).await, seller);
        let server = Running::start(&world).await;
        wait_for(&world, queued, "delivered", Some("proposed")).await;
        assert_eq!(references(&buyer.requests().await), ["queued"]);
        let status = json!({"creator": creator.to_string(), "invoice_id": prepared});
        let expected = json!({"state": "prepared"});
        server.wait_for_answer(STATUS, status, expected).await;
        server.stop().await;
        world.database.cleanup().await;
    });
}

/// Paykit v0.2 doesn't know what the old server has taken.
#[test]
fn a_transfer_of_an_old_order_pays_no_new_one() {
    before(async |mut world, left| {
        pay_with(&world, USDT_ENDPOINT);
        world.setups.usdt = true;
        let (server, arbitrum) = switch(&world, &left).await;
        let chain = server.stop().await;
        // A transfer from long before an order wouldn't pay it anyway.
        let mut transfers = left.usdt_transfers();
        for block in transfers["blocks"].as_object_mut().unwrap().values_mut() {
            block["timestamp"] = format!("0x{:x}", now().unix_timestamp()).into();
        }
        arbitrum.show(transfers);
        let mut seller = world.seller("seller", 0).await;
        let mut buyer = world.buyer("buyer").await;
        buyer.allow(&seller).await;
        let bitkit = world.sellers_bitkit(&mut seller).await;
        let mut setup = world.begin(Some(&seller.creator)).await;
        world
            .answer_in(&bitkit, &mut seller, setup.url(), Some(&[0x22; 20]))
            .await;
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));
        let config = config(&world, &arbitrum, None);
        let server = Running::start_with(&world, chain, config).await;

        // The account that made the old ones.
        let account = Account::new(7);
        let mut orders = Vec::new();
        let old = ["usdt-paid", "usdt-final", "locks-usdt-paid"];
        for paid in old.into_iter().map(Some).chain([None]) {
            let price = (&*PRICE.to_string(), "USDT");
            let name = format!("new-{}", orders.len());
            let id = server.sell_for(&seller, &buyer, &name, price).await;
            let request = buyer.open_request().await;
            let transfer = match paid {
                Some(paid) => left.usdt_transfer(paid),
                None => arbitrum.transfer(&account, account_of(&request), PRICE, now()),
            };
            let reference = request.payment_reference;
            report_transfer(&world, &mut buyer, &seller, &reference, &account, transfer).await;
            orders.push(json!({"creator": seller.creator.to_string(), "invoice_id": id}));
        }
        // The server looks up the proofs in the order in which they came.
        let paid = json!({"payment_state": "confirmed", "paid_asset": "USDT"});
        let new = orders.pop().unwrap();
        server.wait_for_answer(STATUS, new, paid).await;
        for order in orders {
            let unpaid = json!({
                "request_state": "proof_submitted", "payment_state": "undetected",
                "paid_asset": null, "usdt_arbitrum": null,
            });
            server.wait_for_answer(STATUS, order, unpaid).await;
        }
        for name in ["usdt-paid", "usdt-final"] {
            let paid = json!({"payment_state": "confirmed", "paid_asset": "USDT"});
            server.says(&world, &left.orders[name], paid).await;
        }
        server.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_crash_in_the_middle_leaves_the_old_database() {
    before(async |world, _| {
        let arbitrum = Arbitrum::start().await;
        let pool = world.database.pool();
        let old = everything(pool).await;
        // The migration waits for the sellers, at its end.
        let mut blocked = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM creators FOR UPDATE")
            .execute(&mut *blocked)
            .await
            .unwrap();
        let confirmed = config(&world, &arbitrum, Some(&OPEN_IN_USDT.len().to_string()));
        let mut killed = Vec::new();
        let kill = async {
            loop {
                let waiting: Vec<(i32, String)> = sqlx::query_as(
                    "SELECT pid, query FROM pg_stat_activity
                     WHERE datname = CURRENT_DATABASE() AND wait_event_type = 'Lock'",
                )
                .fetch_all(pool)
                .await
                .unwrap();
                // The start can fail before the answer to this is here.
                for (pid, query) in waiting {
                    killed.push(query);
                    let end = sqlx::query("SELECT PG_TERMINATE_BACKEND($1)").bind(pid);
                    end.execute(pool).await.unwrap();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let stopped = tokio::select! {
            stopped = initialize(&confirmed) => stopped,
            () = kill => unreachable!(),
        };
        assert_eq!(stopped, Err(StartupError::Migration));
        let last = "-- The server leaves Paykit v0.1.";
        assert!(killed[0].starts_with(last), "{killed:?}");
        blocked.rollback().await.unwrap();
        assert_eq!(everything(pool).await, old);
        assert_eq!(schema(&world).await, LAST_MIGRATION);
        initialize(&confirmed).await.unwrap();
        world.database.cleanup().await;
    });
}

#[test]
fn a_second_start_changes_nothing_and_the_old_server_refuses() {
    before(async |world, _| {
        let arbitrum = Arbitrum::start().await;
        let pool = world.database.pool();
        let confirmed = config(&world, &arbitrum, Some(&OPEN_IN_USDT.len().to_string()));
        initialize(&confirmed).await.unwrap();
        let moved = everything(pool).await;
        initialize(&confirmed).await.unwrap();
        assert_eq!(everything(pool).await, moved);

        // The old server runs its migrations before anything else.
        let refused = old_migrator().await.run(pool).await.unwrap_err();
        let newer = LAST_MIGRATION + 1;
        assert!(
            matches!(refused, sqlx::migrate::MigrateError::VersionMissing(version) if version == newer),
            "{refused}"
        );
        assert_eq!(everything(pool).await, moved);
        world.database.cleanup().await;
    });
}

/// The Shop ships only once a transfer is final.
#[test]
fn a_transfer_that_the_old_server_saw_becomes_final() {
    before(async |world, left| {
        let (server, arbitrum) = switch(&world, &left).await;
        let order = &left.orders["usdt-paid"];
        let status = server
            .says(&world, order, json!({"paid_asset": "USDT"}))
            .await;
        assert_eq!(status["usdt_arbitrum"]["finalized"], false);
        arbitrum.finalize();
        // The server asks right at its start, and then once a minute.
        let server = restarted(&world, server, &arbitrum).await;
        let all_final = async {
            loop {
                let transfers: (i64, i64) = sqlx::query_as(
                    "SELECT COUNT(*), COUNT(*) FILTER (WHERE finalized) FROM usdt_observations",
                )
                .fetch_one(world.database.pool())
                .await
                .unwrap();
                assert_eq!(transfers.0, 3);
                if transfers.1 == 3 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(45), all_final)
            .await
            .expect("not final");
        let status = server
            .says(&world, order, json!({"paid_asset": "USDT"}))
            .await;
        assert_eq!(status["usdt_arbitrum"]["finalized"], true);
        let paid = json!({"request_state": "accepted", "payment_state": "confirmed"});
        let status = server
            .says(&world, &left.orders["locks-usdt-paid"], paid)
            .await;
        assert_eq!(status["usdt_arbitrum"]["finalized"], true, "{status}");

        // With nothing left to look at, the server goes on.
        let server = restarted(&world, server, &arbitrum).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let paid = json!({"paid_asset": "USDT"});
        server.says(&world, order, paid).await;
        server.stop().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_lock_that_was_being_drained_still_comes_to_its_end() {
    before(async |world, left| {
        let (server, _arbitrum) = switch(&world, &left).await;
        let accepted = &left.orders["drained-accepted"];
        let asked = json!({"lock_resource": accepted.lock});
        let active = json!({"status": "active", "accepted_count": 1});
        server.wait_for_answer(DRAINED, asked.clone(), active).await;
        server.chain.pay(address(accepted), accepted.sats());
        let completed = json!({"status": "completed", "accepted_count": 0});
        server.wait_for_answer(DRAINED, asked, completed).await;
        server.stop().await;
        world.database.cleanup().await;
    });
}

/// A copy from after the move is put back. Sellers who haven't connected again have no app that
/// could have done more than it says.
#[test]
fn a_database_put_back_after_the_move_waits_for_no_seller_without_an_app() {
    before(async |world, left| {
        pay_with(&world, BITCOIN);
        let (server, arbitrum) = switch(&world, &left).await;
        let chain = server.stop().await;
        world.back_up().await;
        world.put_back().await;
        let mut config = config(&world, &arbitrum, None);
        let restored_at = now().format(&Rfc3339).unwrap();
        config.set_database_restored_at(&restored_at).unwrap();
        initialize(&config).await.unwrap();
        assert_eq!(world.host().apps().restores_due().await.unwrap(), 0);
        let mut server = Running::start_with(&world, chain, config).await;

        for (name, request, payment) in [
            ("sent", Value::Null, "undetected"),
            ("accepted", json!("accepted"), "undetected"),
            ("paid", json!("accepted"), "confirmed"),
            ("unsent", json!("canceled"), "undetected"),
        ] {
            let expected = json!({"request_state": request, "payment_state": payment});
            server.says(&world, &left.orders[name], expected).await;
        }
        let order = &left.orders["accepted"];
        server.chain.pay(address(order), order.sats());
        let paid = json!({"request_state": "accepted", "payment_state": "confirmed"});
        server.says(&world, order, paid).await;

        // One of them connects again, and sells at once.
        let mut seller = world.seller("seller", 0).await;
        let creator = seller.creator.to_string();
        let answer = server
            .ask(SETUP_STATUS, json!({"creator": creator}))
            .await
            .1;
        assert_eq!(answer["status"], "reconnect_required");
        let mut buyer = world.buyer("buyer").await;
        buyer.allow(&seller).await;
        let next = next_address(&world, "seller").await;
        let chain = server.stop().await;
        world.connect(&mut seller).await;
        server = Running::start_on(&world, chain).await;
        assert_eq!(world.host().apps().restores_due().await.unwrap(), 0);
        server.sell(&seller, &buyer, "new").await;
        assert_eq!(next_address(&world, "seller").await, next + 1);
        server.stop().await;
        world.database.cleanup().await;
    });
}
