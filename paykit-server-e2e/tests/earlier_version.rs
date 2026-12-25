//! A server that takes over the database of an earlier version whose sellers' apps it can't read.
//! Those sellers have to connect again, and everything else goes on.
#![recursion_limit = "256"]

use std::{collections::BTreeMap, sync::Arc};

use axum::http::StatusCode;
use bitcoin::{Txid, hashes::Hash};
use common::marketplace_rig::{PREPARE, STATUS};
use orders::{AMOUNT, BITCOIN, address, pay_with, references};
use paykit_server::{
    config::{Config, UsdtConfig},
    startup::initialize_database,
};
use paykit_server_e2e::postgres::{TestDatabase, migrations_until};
use running::{Chain, Running};
use sellers::{SellerWallet, World, run_in};
use serde::Deserialize;
use serde_json::{Value, json};
use usdt::Arbitrum;
use uuid::Uuid;

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/running.rs"]
mod running;
#[path = "fixtures/sellers.rs"]
mod sellers;
#[path = "fixtures/usdt.rs"]
mod usdt;

const SETUP_STATUS: &str = "/setup/status";
const LOCKS_REQUEST: &str = "/payment-requests/status";
/// The invoice of Locks in that database.
const BUNDLE: &str = "000G40R40M30E209185GR38E1W";

/// What the server on `paykit-sdk` 0.2.0-rc8 left, see `database-sdk-0.2.0-rc8.md`.
#[derive(Deserialize)]
struct Left {
    arbitrum: Value,
    /// The orders by name.
    orders: BTreeMap<String, Uuid>,
    tables: BTreeMap<String, Value>,
}

/// The last migration of that server.
const LAST_MIGRATION: i64 = 45;

async fn left() -> (World, Left) {
    let left: Left =
        serde_json::from_str(include_str!("fixtures/database-sdk-0.2.0-rc8.json")).unwrap();
    let database = TestDatabase::create().await;
    let migrations = migrations_until(LAST_MIGRATION).await;
    migrations.run(database.pool()).await.unwrap();
    let mut filling = database.pool().begin().await.unwrap();
    // The rows are consistent as a whole, but not after each table.
    sqlx::query("SET LOCAL session_replication_role = 'replica'")
        .execute(&mut *filling)
        .await
        .unwrap();
    for (table, rows) in &left.tables {
        sqlx::query(&format!(
            "INSERT INTO {table} SELECT * FROM JSONB_POPULATE_RECORDSET(NULL::{table}, $1)"
        ))
        .bind(rows)
        .execute(&mut *filling)
        .await
        .unwrap();
    }
    // That server ran until a moment ago.
    sqlx::query("UPDATE seller_apps SET read_at = CLOCK_TIMESTAMP()")
        .execute(&mut *filling)
        .await
        .unwrap();
    filling.commit().await.unwrap();
    (World::on(database).await, left)
}

fn config(world: &World, arbitrum: &Arbitrum) -> Config {
    let mut config = world.config();
    config.usdt = Some(UsdtConfig {
        rpc_url: arbitrum.url.clone(),
        new_invoices: true,
    });
    config
}

/// The first start of this version.
async fn start(world: &World, left: &Left) -> (Running, Arbitrum) {
    let arbitrum = Arbitrum::start().await;
    arbitrum.show(left.arbitrum.clone());
    let config = config(world, &arbitrum);
    initialize_database(&config).await.unwrap().close().await;
    // What that server has seen there.
    let chain = Chain::default();
    for (number, name) in [(1, "finished"), (2, "paid"), (3, "seen")] {
        let transaction = Txid::from_byte_array([number; 32]);
        chain.show(&address(name), transaction, AMOUNT);
        if name != "seen" {
            chain.mine(&address(name));
        }
    }
    let server = Running::start_with(world, Arc::new(chain), config).await;
    (server, arbitrum)
}

impl Running {
    /// Waits until the server says this about the seller.
    async fn seller_is(&self, seller: &SellerWallet, status: &str) {
        let creator = seller.creator.to_string();
        let status = json!({"status": status});
        self.wait_for_answer(SETUP_STATUS, json!({"creator": creator}), status)
            .await;
    }

    /// Waits until the server says this about an order of the seller, and returns all it says.
    async fn order_is(&self, seller: &SellerWallet, id: Uuid, expected: Value) -> Value {
        let order = json!({"creator": seller.creator.to_string(), "invoice_id": id});
        self.wait_for_answer(STATUS, order, expected).await
    }
}

#[test]
fn a_server_goes_on_with_sellers_whose_apps_it_cannot_read() {
    run_in(left, async |(world, left)| {
        pay_with(&world, BITCOIN);
        // Nobody has bought from `quiet` for some time.
        sqlx::query(
            "UPDATE seller_apps SET read_at = read_at - INTERVAL '2 days'
             WHERE stage = 'ready' AND creator_id NOT IN (SELECT creator_id FROM outbox)",
        )
        .execute(world.database.pool())
        .await
        .unwrap();
        let (server, _arbitrum) = start(&world, &left).await;
        let mut seller = world.seller("seller", 0).await;
        let quiet = world.seller("quiet", 2).await;
        let mut joining = world.seller("joining", 1).await;
        // Also those without an open order, and long before their next daily read.
        for seller in [&seller, &quiet, &joining] {
            server.seller_is(seller, "reconnect_required").await;
        }
        // Not recorded, so that the version before this one still finds working apps.
        let stages: Vec<_> = (world.apps().await.into_iter().map(|app| app.1)).collect();
        assert_eq!(stages, ["ready", "ready", "approved"]);
        let mut buyer = world.buyer("buyer").await;
        buyer.allow(&seller).await;
        let new = json!({
            "creator": seller.creator.to_string(), "reader": buyer.reader.to_string(),
            "reference": Uuid::new_v4(), "operation_id": "new", "amount": "50000",
            "asset": "BTC", "accepted_assets": ["BTC"], "payment_window_seconds": 1_800,
        });
        let (status, answer) = server.ask(PREPARE, new).await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(answer["error"]["code"], "creator_session_invalid");

        // Another seller sells as always.
        let mut other = world.seller("other", 3).await;
        buyer.allow(&other).await;
        server.set_up(&world, &mut other).await;
        server.sell(&other, &buyer, "of-another").await;

        // The orders are as before.
        let or_null = |value: &str| (!value.is_empty()).then(|| value.to_owned());
        for (name, request, payment, paid) in [
            ("finished", "proof_submitted", "confirmed", "BTC"),
            ("paid", "proof_submitted", "confirmed", "BTC"),
            ("proven", "proof_submitted", "undetected", ""),
            ("usdt-paid", "proof_submitted", "confirmed", "USDT"),
            ("usdt-proven", "proof_submitted", "detected", ""),
            ("seen", "proposed", "detected", "BTC"),
            ("open", "proposed", "undetected", ""),
            ("waiting", "proposed", "undetected", ""),
            ("unclear", "", "undetected", ""),
            ("unsent", "", "undetected", ""),
        ] {
            let expected = json!({
                "state": "active", "request_state": or_null(request), "payment_state": payment,
                "paid_asset": or_null(paid),
            });
            server.order_is(&seller, left.orders[name], expected).await;
        }

        // A payment in Bitcoin needs no app.
        for name in ["proven", "open", BUNDLE] {
            server.chain.pay(&address(name), AMOUNT);
        }
        server.chain.mine(&address("seen"));
        let paid = [
            ("finished", "proof_submitted"),
            ("paid", "proof_submitted"),
            ("proven", "proof_submitted"),
            ("seen", "accepted"),
            ("open", "accepted"),
        ];
        let paid = paid.map(|(name, request)| {
            let paid = json!({
                "request_state": request, "payment_state": "confirmed", "paid_asset": "BTC",
            });
            (left.orders[name], paid)
        });
        for (order, paid) in &paid {
            server.order_is(&seller, *order, paid.clone()).await;
        }
        let lock = json!({"creator": seller.creator.to_string(), "bundle_id": BUNDLE});
        let accepted = json!({"request_state": "accepted"});
        server.wait_for_answer(LOCKS_REQUEST, lock, accepted).await;

        // They approve again, and sell at once.
        for (seller, order) in [(&mut seller, "new"), (&mut joining, "first")] {
            buyer.allow(seller).await;
            server.set_up(&world, seller).await;
            server.seller_is(seller, "ready").await;
            server.sell(seller, &buyer, order).await;
        }
        server.seller_is(&quiet, "reconnect_required").await;
        for (order, paid) in paid {
            server.order_is(&seller, order, paid).await;
        }
        let sent = json!({"proposal_delivery_state": "delivered", "request_state": "proposed"});
        server.order_is(&seller, left.orders["unsent"], sent).await;
        // Its request was still in the app before.
        let canceled = json!({"request_state": "canceled"});
        server
            .order_is(&seller, left.orders["waiting"], canceled)
            .await;
        // Nobody is asked for the others again. Whether `unclear` went out, the new app would find in
        // the records at the old Dispatch, which is another one here.
        let mut requests = buyer.requests().await;
        requests.retain(|request| left.orders.contains_key(&request.payment_reference));
        requests.retain(|request| request.payment_reference != "unclear");
        assert_eq!(references(&requests), ["unsent"]);
        server.stop().await;
        world.database.cleanup().await;
    });
}
