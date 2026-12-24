//! The database that the last server on Paykit v0.1 left, see `v01-database.md`.

use std::collections::BTreeMap;

use alloy_primitives::keccak256;
use paykit_server_e2e::postgres::TestDatabase;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{PgPool, migrate::Migrator};
use uuid::Uuid;

use crate::{sellers::World, usdt::Transfer};

/// The last migration of that server.
pub const LAST_MIGRATION: i64 = 30;

#[derive(Deserialize)]
pub struct Left {
    /// The orders by name.
    pub orders: BTreeMap<String, Order>,
    /// The USDT transfers by the name of their order.
    transfers: BTreeMap<String, Value>,
    tables: Vec<(String, Value)>,
}

#[derive(Deserialize)]
pub struct Order {
    pub id: Uuid,
    pub seller: String,
    /// `shop`, `locks` or `locks_v2`.
    pub kind: String,
    /// `None` for one that was only prepared.
    pub address: Option<String>,
    #[serde(default)]
    pub usdt: bool,
    pub bundle: Option<String>,
    pub lock: Option<String>,
    pub paid: Option<Payment>,
}

/// A Bitcoin payment that the old server has seen.
#[derive(Deserialize)]
pub struct Payment {
    pub transaction: bitcoin::Txid,
    pub sats: u64,
}

impl Order {
    /// Enough sats to pay it.
    pub fn sats(&self) -> u64 {
        if self.usdt { 10_000 } else { 5_000 }
    }
}

impl Left {
    /// The USDT transfer that the old server has seen for this order.
    pub fn usdt_transfer(&self, order: &str) -> Transfer {
        Transfer::in_receipt(&self.transfers[order]["receipt"])
    }

    /// The chain with the USDT transfers that the old server has seen, none of them final.
    pub fn usdt_transfers(&self) -> Value {
        let mut chain = json!({
            "chain_id": "0xa4b1", "finalized_block": "0x0", "blocks": {}, "receipts": {},
        });
        for (place, transfer) in self.transfers.values().enumerate() {
            let number = format!("0x{:x}", 100 + place);
            let block = json!(keccak256(&number));
            let mut receipt = transfer["receipt"].clone();
            receipt["blockNumber"] = number.clone().into();
            receipt["blockHash"] = block.clone();
            receipt["logs"][1]["blockHash"] = block.clone();
            let time = format!("0x{:x}", transfer["block_time"].as_i64().unwrap());
            chain["blocks"][&number] = json!({ "hash": block, "timestamp": time });
            let hash = receipt["transactionHash"].as_str().unwrap().to_owned();
            chain["receipts"][hash] = receipt;
        }
        chain
    }
}

/// That database, as this server finds it.
pub async fn left() -> (World, Left) {
    let left: Left = serde_json::from_str(include_str!("v01-database.json")).unwrap();
    let database = TestDatabase::create().await;
    old_migrator().await.run(database.pool()).await.unwrap();
    // An invoice and its deadlines are checked together at the end.
    let mut filling = database.pool().begin().await.unwrap();
    for (table, rows) in &left.tables {
        // A trigger has filled in the owners of the addresses.
        sqlx::query(&format!(
            "INSERT INTO {table} SELECT * FROM JSONB_POPULATE_RECORDSET(NULL::{table}, $1)
             ON CONFLICT DO NOTHING"
        ))
        .bind(rows)
        .execute(&mut *filling)
        .await
        .unwrap();
    }
    filling.commit().await.unwrap();
    (World::on(database).await, left)
}

/// The migrations as the old server has them.
pub async fn old_migrator() -> Migrator {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../paykit-server/migrations");
    let mut migrator = Migrator::new(std::path::Path::new(path)).await.unwrap();
    let migrations = migrator.migrations.to_mut();
    migrations.retain(|migration| migration.version <= LAST_MIGRATION);
    migrator
}

/// Everything in the database.
pub async fn everything(pool: &PgPool) -> BTreeMap<String, Value> {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT table_name::TEXT FROM information_schema.tables WHERE table_schema = 'public'",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let mut everything = BTreeMap::new();
    for table in tables {
        let rows = sqlx::query_scalar(&format!(
            "SELECT COALESCE(JSONB_AGG(TO_JSONB(content) ORDER BY TO_JSONB(content)), '[]')
             FROM {table} content"
        ))
        .fetch_one(pool)
        .await
        .unwrap();
        everything.insert(table, rows);
    }
    everything
}
