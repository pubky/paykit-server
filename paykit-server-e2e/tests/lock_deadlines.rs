//! Which Bitcoin payments for a lock count: those made by the deadline of their invoice, however
//! long it takes until the server knows that, or until they have their confirmations.
#![recursion_limit = "256"]

use std::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bitcoin::{
    OutPoint, Txid,
    hashes::{Hash, sha256},
};
use common::marketplace_rig::Batch;
use orders::{
    AMOUNT, HOUR, Orders, address, end_payment_at, invoices, lock, locks_order, locks_order_v2,
    locks_usdt_order, locks_usdt_order_v2, market, now,
};
use paykit_server::{
    application::payment_request_status::PaymentRequestStatusOperations,
    bitcoin::{ObservationTarget, ObservedOutput},
    config::BitcoinNetwork,
    domain::locks::{CreatorPubky, PubkyLockResource, parse_bundle_id},
    persistence::PaymentDrainStore,
    workers::observer::{ElectrumPort, ObserverError, SpentCoins, observe_once, observe_once_at},
};
use running::Running;
use sellers::{Buyer, SellerWallet, World, run};
use time::OffsetDateTime;
use uuid::Uuid;

mod common;
#[path = "fixtures/orders.rs"]
mod orders;
#[path = "fixtures/running.rs"]
mod running;
#[path = "fixtures/sellers.rs"]
mod sellers;

const SECONDS: time::Duration = time::Duration::SECOND;
const MINUTES: time::Duration = time::Duration::MINUTE;

/// The invoices that can be paid in Bitcoin: of both kinds, and with and without USDT next to it.
#[derive(Clone, Copy, Debug)]
enum Kind {
    V1,
    V1Usdt,
    /// With the confirmations that Locks asks for.
    V2(u8),
    V2Usdt,
}

const KINDS: [Kind; 6] = [
    Kind::V1,
    Kind::V1Usdt,
    Kind::V2(0),
    Kind::V2(1),
    Kind::V2(3),
    Kind::V2Usdt,
];

impl Kind {
    /// The blocks after which a payment gives access.
    fn blocks(self) -> u32 {
        match self {
            Self::V2(minimum) => u32::from(minimum.max(1)),
            _ => 1,
        }
    }

    /// What the server tells of a payment in time that is in no block yet.
    fn seen(self) -> Told {
        match self {
            Self::V1 | Self::V1Usdt => ("proposed", "detected", false),
            // Without a proof, Locks sees the payment only once it is in a block.
            Self::V2(_) | Self::V2Usdt => OPEN,
        }
    }

    /// What it tells once that payment is gone. Without any confirmations it was enough.
    fn gone(self) -> Told {
        (OVER.0, OVER.1, matches!(self, Self::V2(0)))
    }
}

#[derive(Clone, Debug)]
struct Invoice {
    kind: Kind,
    bundle: String,
}

/// A creator with a lock, and a reader who asks for it.
struct Shop {
    seller: SellerWallet,
    reader: Buyer,
    orders: Orders,
    lock: PubkyLockResource,
    asked: Cell<usize>,
}

impl Shop {
    async fn open(world: &World) -> Self {
        let (seller, reader, orders) = market(world).await;
        Self {
            lock: lock(&seller.creator, 'G'),
            seller,
            reader,
            orders,
            asked: Cell::new(0),
        }
    }

    /// Sends the reader the request of a new invoice of each of these kinds.
    async fn ask(&self, world: &World, kinds: &[Kind]) -> Vec<Invoice> {
        let (creator, reader, lock) = (&self.seller.creator, &self.reader, &self.lock);
        let mut invoices = Vec::new();
        for &kind in kinds {
            let number = self.asked.replace(self.asked.get() + 1);
            let digit = |digits: &str, index| digits.chars().nth(index).unwrap();
            let last = digit("048CGMRW", number % 8);
            let bundle = format!(
                "000G40R40M30E209185GR38E{}{last}",
                digit("0123456789", number / 8)
            );
            match kind {
                Kind::V1 => locks_order(world, creator, reader, lock, &bundle).await,
                Kind::V1Usdt => locks_usdt_order(world, creator, reader, lock, &bundle).await,
                Kind::V2(minimum) => {
                    locks_order_v2(world, creator, reader, lock, &bundle, minimum).await
                }
                Kind::V2Usdt => locks_usdt_order_v2(world, creator, reader, lock, &bundle).await,
            };
            invoices.push(Invoice { kind, bundle });
        }
        self.orders.send(creator).await.unwrap();
        invoices
    }

    async fn told(&self, world: &World, invoice: &Invoice) -> Told {
        told(world, &self.seller.creator, &invoice.bundle).await
    }

    /// How many invoices a drain of the lock still waits for, and how many have ended.
    async fn drain(&self, world: &World) -> (u64, u64) {
        let drains = PaymentDrainStore::new(world.database.pool(), Arc::clone(&world.crypto));
        let drain = drains.create(&self.lock).await.unwrap();
        assert_eq!(drain.completed(), drain.accepted_count() == 0);
        (drain.accepted_count(), drain.terminal_count())
    }
}

/// What Locks hears about an invoice: the states of its request and of its payment, and whether the
/// payment gives access.
type Told = (&'static str, &'static str, bool);

const OPEN: Told = ("proposed", "undetected", false);
const PAID: Told = ("accepted", "confirmed", true);
const OVER: Told = ("proposal_expired", "expired", false);

async fn told(world: &World, creator: &CreatorPubky, bundle: &str) -> Told {
    let bundle = parse_bundle_id(bundle).unwrap();
    let invoices = invoices(world);
    let Some(status) = invoices.provider_v2_status(creator, &bundle).await.unwrap() else {
        let told = invoices.lookup(creator, &bundle).await.unwrap().unwrap();
        let pays = told.bitcoin().is_some_and(|bitcoin| {
            bitcoin.confirmations > 0 && bitcoin.amount_matched && bitcoin.paid_on_time
        });
        let states = (told.request_state().as_str(), told.payment_state().as_str());
        return (states.0, states.1, pays);
    };
    let first = status.first_threshold_satisfied;
    if let Some(first) = &first {
        // Locks refuses any other answer.
        assert!(status.invoice_created_at <= first.observed_at());
        assert!(first.observed_at() <= status.deadline);
        assert!(first.confirmations() >= status.minimum_confirmations);
        assert!(first.amount_matched() && first.outpoint().is_some());
    }
    if let Some(bitcoin) = status.bitcoin.filter(|_| first.is_some()) {
        assert!(bitcoin.confirmations > 0 && bitcoin.amount_matched && bitcoin.paid_on_time);
    }
    (
        status.request_state.as_str(),
        status.payment_state,
        first.is_some(),
    )
}

/// Transactions with these confirmations, the first one in a block of this time, that pay each of
/// these invoices in full. `wallet` tells the payments of one invoice apart.
fn paid(
    wallet: u8,
    invoices: &[Invoice],
    confirmations: u32,
    block_time: OffsetDateTime,
) -> Vec<ObservedOutput> {
    let output = |Invoice { bundle, .. }: &Invoice| {
        let transaction = sha256::Hash::hash(format!("{wallet} {bundle}").as_bytes());
        ObservedOutput {
            network: BitcoinNetwork::Regtest,
            address: address(bundle),
            outpoint: OutPoint::new(Txid::from_byte_array(transaction.to_byte_array()), 0),
            sats: AMOUNT,
            confirmations,
            block_time: (confirmations > 0).then_some(block_time),
            present: true,
        }
    };
    invoices.iter().map(output).collect()
}

/// The server looks at the chain at this time, and finds these payments.
async fn look(world: &World, at: OffsetDateTime, mut paid: Vec<ObservedOutput>) {
    let invoices = invoices(world);
    let targets = invoices.observation_targets_at(at).await.unwrap();
    paid.retain(|output| {
        let mut targets = targets.iter();
        targets.any(|target| target.address() == output.address)
    });
    let (port, network) = (Batch(paid), BitcoinNetwork::Regtest);
    observe_once_at(&port, &invoices, &network, &targets, at)
        .await
        .unwrap();
}

/// A deadline in whole seconds, as the time of a block.
fn an_hour_ago() -> OffsetDateTime {
    (now() - HOUR).replace_nanosecond(0).unwrap()
}

/// How many invoices have expired.
async fn expired(world: &World) -> i64 {
    sqlx::query_scalar("SELECT COUNT(payment_expired_at) FROM invoices")
        .fetch_one(world.database.pool())
        .await
        .unwrap()
}

/// The blocks come after the deadline, one every ten minutes.
#[test]
fn a_payment_counts_if_the_server_saw_it_by_the_deadline() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let before = shop.ask(&world, &KINDS).await;
        let at = shop.ask(&world, &KINDS).await;
        let after = shop.ask(&world, &KINDS).await;
        let deadline = an_hour_ago();
        end_payment_at(&world, deadline).await;
        let sent = |invoices: &[&[Invoice]]| paid(1, &invoices.concat(), 0, deadline);
        look(&world, deadline - SECONDS, sent(&[&before])).await;
        look(&world, deadline, sent(&[&before, &at])).await;
        look(&world, deadline + SECONDS, sent(&[&before, &at, &after])).await;
        // The server can still learn of a payment in time.
        let still = deadline + 2 * MINUTES;
        look(&world, still, sent(&[&before, &at, &after])).await;
        assert_eq!(expired(&world).await, 0);
        look(&world, still + SECONDS, sent(&[&before, &at, &after])).await;
        assert_eq!(expired(&world).await, 6);
        for invoice in before.iter().chain(&at) {
            let told = shop.told(&world, invoice).await;
            assert_eq!(told, invoice.kind.seen(), "{invoice:?}");
        }

        for block in 1..=3 {
            let time = deadline + 10 * MINUTES * block;
            let mined = || paid(1, &[&before[..], &at, &after].concat(), block, time);
            // Two servers see the same during a restart, and one sees it again.
            tokio::join!(look(&world, time, mined()), look(&world, time, mined()));
            look(&world, time, mined()).await;
            for invoice in before.iter().chain(&at) {
                // Locks sees that the payment waits for its confirmations.
                let expected = ("accepted", "confirmed", block >= invoice.kind.blocks());
                let told = shop.told(&world, invoice).await;
                assert_eq!(told, expected, "{invoice:?} {block}");
            }
            for invoice in &after {
                let told = shop.told(&world, invoice).await;
                assert_eq!(told, OVER, "{invoice:?} {block}");
            }
        }
        world.database.cleanup().await;
    });
}

/// The server or its Electrum server was down, and sees the payments only in their blocks. A drain
/// that has counted an invoice as ended doesn't take that back.
#[test]
fn a_payment_in_a_block_by_the_deadline_counts_after_an_outage() {
    for drained in [false, true] {
        run(async move |world| {
            let shop = Shop::open(&world).await;
            let before = shop.ask(&world, &KINDS).await;
            let at = shop.ask(&world, &KINDS).await;
            let after = shop.ask(&world, &KINDS).await;
            let deadline = an_hour_ago();
            end_payment_at(&world, deadline).await;
            look(&world, deadline + 3 * MINUTES, Vec::new()).await;
            assert!(!drained || shop.drain(&world).await == (0, 18));
            for invoice in [&before, &at, &after].into_iter().flatten() {
                assert_eq!(shop.told(&world, invoice).await, OVER, "{invoice:?}");
            }

            for block in 1..=3 {
                let mined = [
                    paid(1, &before, block, deadline - SECONDS),
                    paid(1, &at, block, deadline),
                    paid(1, &after, block, deadline + SECONDS),
                ];
                let time = deadline + 10 * MINUTES * (block + 1);
                look(&world, time, mined.concat()).await;
                for invoice in before.iter().chain(&at) {
                    let expected = if block >= invoice.kind.blocks() {
                        PAID
                    } else {
                        ("accepted", "expired", false)
                    };
                    let told = shop.told(&world, invoice).await;
                    assert_eq!(told, expected, "{invoice:?} {block}");
                }
                for invoice in &after {
                    let told = shop.told(&world, invoice).await;
                    assert_eq!(told, OVER, "{invoice:?} {block}");
                }
                assert!(!drained || shop.drain(&world).await == (0, 18));
            }
            world.database.cleanup().await;
        });
    }
}

/// Of a reader who has paid twice.
#[test]
fn a_late_payment_never_takes_the_place_of_one_in_time() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let late_first = shop.ask(&world, &KINDS).await;
        let late_last = shop.ask(&world, &KINDS).await;
        let late_known_first = shop.ask(&world, &KINDS).await;
        let late_confirmed_first = shop.ask(&world, &KINDS).await;
        let deadline = an_hour_ago();
        end_payment_at(&world, deadline).await;
        let [in_time, late] = [deadline - MINUTES, deadline + MINUTES];
        look(&world, in_time, paid(1, &late_confirmed_first, 0, in_time)).await;
        let shown = [
            paid(1, &late_first, 6, late),
            paid(2, &late_first, 7, in_time),
            paid(2, &late_last, 7, in_time),
            paid(1, &late_last, 6, late),
            paid(1, &late_known_first, 1, late),
            paid(1, &late_confirmed_first, 0, late),
            paid(2, &late_confirmed_first, 6, late),
        ];
        let at = deadline + 10 * MINUTES;
        look(&world, at, shown.concat()).await;
        for invoice in &late_confirmed_first {
            let told = shop.told(&world, invoice).await;
            assert_eq!(told, invoice.kind.seen(), "{invoice:?}");
        }
        let shown = [
            paid(2, &late_known_first, 6, in_time),
            paid(1, &late_known_first, 1, late),
            paid(1, &late_confirmed_first, 6, at),
            paid(2, &late_confirmed_first, 7, late),
        ];
        look(&world, at + MINUTES, shown.concat()).await;
        let asked = [
            late_first,
            late_last,
            late_known_first,
            late_confirmed_first,
        ];
        for invoice in asked.iter().flatten() {
            assert_eq!(shop.told(&world, invoice).await, PAID, "{invoice:?}");
        }
        world.database.cleanup().await;
    });
}

/// A payment, and the coins that it spends.
type Payment = (ObservedOutput, Vec<OutPoint>);

/// Shows these payments as Electrum does: also which ones are gone.
struct Chain(Vec<Payment>);

#[async_trait]
impl ElectrumPort for Chain {
    async fn observations(
        &self,
        targets: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError> {
        Ok(self.payments(targets).await?.0)
    }

    async fn payments(
        &self,
        targets: &[ObservationTarget],
    ) -> Result<(Vec<ObservedOutput>, SpentCoins), ObserverError> {
        let (mut shown, mut spent) = (Vec::new(), SpentCoins::new());
        for target in targets {
            let to_it = |(output, _): &&Payment| output.address == target.address();
            let known = shown.len();
            for (output, coins) in self.0.iter().filter(to_it) {
                shown.push(output.clone());
                spent.insert(output.outpoint.txid, coins.clone());
            }
            let Some(current) = target.current() else {
                continue;
            };
            let mut found = shown[known..].iter();
            if !found.any(|output| output.outpoint == current.outpoint()) {
                shown.push(ObservedOutput {
                    network: BitcoinNetwork::Regtest,
                    address: target.address().to_owned(),
                    outpoint: current.outpoint(),
                    sats: current.sats(),
                    confirmations: 0,
                    block_time: None,
                    present: false,
                });
            }
        }
        Ok((shown, spent))
    }
}

/// Two servers look at the chain at this time.
async fn look_twice(world: &World, at: OffsetDateTime, payments: &[&[Payment]]) {
    let look = async || {
        let (chain, network) = (Chain(payments.concat()), BitcoinNetwork::Regtest);
        let invoices = invoices(world);
        let targets = invoices.observation_targets_at(at).await.unwrap();
        observe_once_at(&chain, &invoices, &network, &targets, at)
            .await
            .unwrap();
    };
    tokio::join!(look(), look());
}

/// Each of these payments spends these coins of its reader.
fn spending(coins: &[u8], paid: Vec<ObservedOutput>) -> Vec<Payment> {
    let coin = |&number: &u8| OutPoint::new(Txid::from_byte_array([number; 32]), 0);
    let coins: Vec<_> = coins.iter().map(coin).collect();
    let spends = |output| (output, coins.clone());
    paid.into_iter().map(spends).collect()
}

/// The payment with the higher fee spends the coins of the one that it replaces. The server sees that
/// one is gone and the other there in the same look, or in two.
#[test]
fn a_payment_whose_fee_was_raised_counts_like_the_one_it_replaces() {
    for apart in [false, true] {
        run(async move |world| {
            let shop = Shop::open(&world).await;
            let once = shop.ask(&world, &KINDS).await;
            let twice = shop.ask(&world, &KINDS).await;
            let another = shop.ask(&world, &KINDS).await;
            let less = shop.ask(&world, &KINDS).await;
            let deadline = an_hour_ago();
            end_payment_at(&world, deadline).await;
            let sent = |wallet, invoices: &[Invoice]| paid(wallet, invoices, 0, deadline);
            let raise = [&once[..], &twice].concat();
            let asked = [&raise[..], &another, &less].concat();
            let first = spending(&[1], sent(1, &asked));
            look_twice(&world, deadline - MINUTES, &[&first]).await;
            look_twice(&world, deadline + 3 * MINUTES, &[&first]).await;
            assert_eq!(expired(&world).await, 0);

            let raised = spending(&[1, 2], sent(2, &raise));
            let mut never = spending(&[3], sent(2, &another));
            let mut too_little = sent(2, &less);
            for output in &mut too_little {
                output.sats -= 1;
            }
            never.extend(spending(&[1, 2], too_little));
            let at = deadline + 10 * MINUTES;
            if apart {
                look_twice(&world, at, &[]).await;
                assert_eq!(expired(&world).await, 24);
            }
            // What it has counted as ended stays so.
            let ended = if apart { (0, 24) } else { (24, 0) };
            assert_eq!(shop.drain(&world).await, ended);
            look_twice(&world, at + SECONDS, &[&raised, &never]).await;
            // The second time it leaves out the coin that the first one added.
            let raised_again = |confirmations, block_time| {
                let once = paid(2, &once, confirmations, block_time);
                let twice = paid(3, &twice, confirmations, block_time);
                [spending(&[1, 2], once), spending(&[1, 4], twice)].concat()
            };
            let at = deadline + 20 * MINUTES;
            look_twice(&world, at, &[&raised_again(0, at), &never]).await;
            for invoice in &raise {
                let expected = match invoice.kind {
                    // What has expired needs its confirmations first.
                    Kind::V2(1..) | Kind::V2Usdt if apart => ("proposed", "expired", false),
                    kind => kind.seen(),
                };
                let told = shop.told(&world, invoice).await;
                assert_eq!(told, expected, "{invoice:?} {apart}");
            }

            for block in 1..=3 {
                let time = at + 10 * MINUTES * block;
                for (output, _) in &mut never {
                    (output.confirmations, output.block_time) = (block, Some(time));
                }
                look_twice(&world, time, &[&raised_again(block, time), &never]).await;
                for invoice in &raise {
                    let expected = if block >= invoice.kind.blocks() {
                        PAID
                    } else if apart {
                        ("accepted", "expired", false)
                    } else {
                        ("accepted", "confirmed", false)
                    };
                    let told = shop.told(&world, invoice).await;
                    assert_eq!(told, expected, "{invoice:?} {apart} {block}");
                }
                for invoice in another.iter().chain(&less) {
                    let told = shop.told(&world, invoice).await;
                    assert_eq!(told, invoice.kind.gone(), "{invoice:?} {apart} {block}");
                }
            }
            assert_eq!(shop.drain(&world).await, (0, 24));
            world.database.cleanup().await;
        });
    }
}

/// The server has seen the first payment, and sees the other one only after the deadline.
#[test]
fn a_fee_raised_right_before_the_deadline_changes_nothing() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let asked = shop.ask(&world, &KINDS).await;
        let deadline = an_hour_ago();
        end_payment_at(&world, deadline).await;
        let first = spending(&[1], paid(1, &asked, 0, deadline));
        look_twice(&world, deadline - 5 * SECONDS, &[&first]).await;
        for (minutes, confirmations) in [(1, 0), (3, 0), (10, 1), (20, 2), (30, 3)] {
            let at = deadline + minutes * MINUTES;
            let raised = spending(&[1, 2], paid(2, &asked, confirmations, at));
            look_twice(&world, at, &[&raised]).await;
            assert_eq!(expired(&world).await, 0);
        }
        for invoice in &asked {
            assert_eq!(shop.told(&world, invoice).await, PAID, "{invoice:?}");
        }
        world.database.cleanup().await;
    });
}

/// A payment takes the place of one in time only if it spends all of its coins.
#[test]
fn a_payment_without_all_coins_of_one_in_time_stays_late() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let not_raised = shop.ask(&world, &KINDS).await;
        let raised = shop.ask(&world, &KINDS).await;
        let asked = [&not_raised[..], &raised].concat();
        let deadline = an_hour_ago();
        end_payment_at(&world, deadline).await;
        let first = spending(&[1, 2], paid(1, &asked, 0, deadline));
        look_twice(&world, deadline - MINUTES, &[&first]).await;
        let at = deadline + 10 * MINUTES;
        let raise = spending(&[1, 2, 3], paid(2, &raised, 0, at));
        look_twice(&world, at, &[&raise]).await;
        for invoice in &raised {
            let told = shop.told(&world, invoice).await;
            assert_eq!(told, invoice.kind.seen(), "{invoice:?}");
        }

        for block in 0..=3 {
            let time = at + 10 * MINUTES * (block + 1);
            let some_of_it = spending(&[2, 4], paid(3, &not_raised, block, time));
            let only_added = spending(&[3, 4], paid(3, &raised, block, time));
            look_twice(&world, time, &[&some_of_it, &only_added]).await;
            for invoice in &asked {
                let told = shop.told(&world, invoice).await;
                assert_eq!(told, invoice.kind.gone(), "{invoice:?} {block}");
            }
        }
        world.database.cleanup().await;
    });
}

/// Each reader has paid twice, with other coins.
fn paid_twice(
    asked: &[Invoice],
    confirmations: [u32; 2],
    block_time: OffsetDateTime,
) -> [Vec<Payment>; 2] {
    let [first, second] = confirmations;
    [
        spending(&[1], paid(1, asked, first, block_time)),
        spending(&[2], paid(2, asked, second, block_time)),
    ]
}

#[test]
fn a_second_payment_in_time_takes_no_confirmations_back() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let asked = shop.ask(&world, &[KINDS, KINDS].concat()).await;
        let deadline = an_hour_ago();
        end_payment_at(&world, deadline).await;
        let mined = deadline - 40 * MINUTES;
        for blocks in [1, 3, 6, 7] {
            let at = deadline - 20 * MINUTES + blocks * MINUTES;
            let [first, second] = paid_twice(&asked, [blocks, 0], mined);
            look_twice(&world, at, &[&first, &second]).await;
            for invoice in &asked {
                let expected = if blocks >= invoice.kind.blocks() {
                    PAID
                } else {
                    ("accepted", "confirmed", false)
                };
                let told = shop.told(&world, invoice).await;
                assert_eq!(told, expected, "{invoice:?} {blocks}");
            }
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_second_payment_in_time_counts_once_the_first_is_gone() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let asked = shop.ask(&world, &[KINDS, KINDS].concat()).await;
        let deadline = an_hour_ago();
        end_payment_at(&world, deadline).await;
        let [first, second] = paid_twice(&asked, [0, 0], deadline);
        look_twice(&world, deadline - MINUTES, &[&first, &second]).await;
        for block in 0..=3 {
            let at = deadline + 10 * MINUTES * (block + 1);
            let [_, second] = paid_twice(&asked, [0, block], deadline + MINUTES);
            look_twice(&world, at, &[&second]).await;
            assert_eq!(expired(&world).await, 0);
        }
        for invoice in &asked {
            assert_eq!(shop.told(&world, invoice).await, PAID, "{invoice:?}");
        }
        world.database.cleanup().await;
    });
}

/// The reader has paid twice, and the server sees the late payment alone at first. It has seen the one
/// in time before, but the chain has lost it for a while, or it learns of it only later.
#[test]
fn a_payment_in_time_takes_the_place_of_a_late_one_that_is_final() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let lost = shop.ask(&world, &KINDS).await;
        let unknown = shop.ask(&world, &KINDS).await;
        let asked = [&lost[..], &unknown].concat();
        let deadline = an_hour_ago();
        end_payment_at(&world, deadline).await;
        let at = |minutes: u32| deadline + MINUTES * minutes;
        let late = |blocks| spending(&[2], paid(2, &asked, blocks, at(5)));
        let back = |blocks| spending(&[1], paid(1, &lost, blocks, at(85)));
        let found = |blocks| spending(&[1], paid(1, &unknown, blocks, deadline));
        look_twice(&world, deadline - MINUTES, &[&back(0)]).await;
        for blocks in [0, 1, 6] {
            look_twice(&world, at(10 + 10 * blocks), &[&late(blocks)]).await;
            for invoice in &lost {
                let told = shop.told(&world, invoice).await;
                assert_eq!(told, invoice.kind.gone(), "{invoice:?} {blocks}");
            }
            for invoice in &unknown {
                let told = shop.told(&world, invoice).await;
                assert_eq!(told, OVER, "{invoice:?} {blocks}");
            }
        }
        look_twice(&world, at(80), &[&late(7), &back(0)]).await;
        for (minutes, blocks) in [(110, 3), (170, 9)] {
            let shown = [&late(7 + blocks)[..], &back(blocks), &found(8 + blocks)];
            look_twice(&world, at(minutes), &shown).await;
            for invoice in &asked {
                let told = shop.told(&world, invoice).await;
                assert_eq!(told, PAID, "{invoice:?} {blocks}");
            }
        }
        // Only the one in time counts.
        let counted: (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), COUNT(*) FILTER (WHERE active)
             FROM invoice_timely_amount_matched_outpoints
             JOIN bitcoin_observations USING (invoice_id, outpoint_lookup_hash)",
        )
        .fetch_one(world.database.pool())
        .await
        .unwrap();
        assert_eq!(counted, (12, 12));
        world.database.cleanup().await;
    });
}

/// How long the server goes on watching the address of an invoice that nobody has paid in time.
#[test]
fn a_late_payment_that_is_final_is_watched_for_a_week() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let late = shop.ask(&world, &[Kind::V1, Kind::V1Usdt]).await;
        let unpaid = shop.ask(&world, &[Kind::V1, Kind::V1Usdt]).await;
        let deadline = an_hour_ago();
        end_payment_at(&world, deadline).await;
        let week = 7 * 24 * 60 * MINUTES;
        let shown = |blocks| paid(1, &late, blocks, deadline + MINUTES);
        look(&world, deadline + 10 * MINUTES, shown(5)).await;
        let invoices = invoices(&world);
        for (blocks, at, watched) in [
            (5, week + MINUTES, [&late[..], &unpaid].concat()),
            (6, week - MINUTES, [&late[..], &unpaid].concat()),
            (6, week + MINUTES, unpaid),
        ] {
            look(&world, deadline + 20 * MINUTES, shown(blocks)).await;
            let targets = invoices.observation_targets_at(deadline + at).await;
            let mut told: Vec<_> = (targets.unwrap().iter())
                .map(|target| target.address().to_owned())
                .collect();
            let mut expected: Vec<_> = watched.iter().map(|one| address(&one.bundle)).collect();
            told.sort_unstable();
            expected.sort_unstable();
            assert_eq!(told, expected, "{blocks} {at}");
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_old_purchase_that_turns_out_paid_leaves_the_new_one_alone() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let old = shop.ask(&world, &KINDS).await;
        let deadline = an_hour_ago();
        end_payment_at(&world, deadline).await;
        look(&world, deadline + 3 * MINUTES, Vec::new()).await;
        for invoice in &old {
            assert_eq!(shop.told(&world, invoice).await, OVER, "{invoice:?}");
        }
        let new = shop.ask(&world, &KINDS).await;
        look(&world, now(), paid(1, &old, 3, deadline)).await;
        for (invoices, expected) in [(&old, PAID), (&new, OPEN)] {
            for invoice in invoices {
                assert_eq!(shop.told(&world, invoice).await, expected, "{invoice:?}");
            }
        }
        world.database.cleanup().await;
    });
}

/// An Electrum server that takes this long to answer.
struct Slow(Duration, Vec<ObservedOutput>);

#[async_trait]
impl ElectrumPort for Slow {
    async fn observations(
        &self,
        _: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError> {
        tokio::time::sleep(self.0).await;
        Ok(self.1.clone())
    }
}

/// Electrum shows what was there when it answers, so an answer that takes long can show a payment
/// that came after the deadline.
#[test]
fn a_look_that_began_by_the_deadline_counts_if_its_answer_comes_soon_after_it() {
    // How long after its start the deadline comes, and the answer.
    for (left, takes, counts) in [(1_000, 1_500, true), (1_000, 3_500, false), (0, 100, false)] {
        run(async move |world| {
            let shop = Shop::open(&world).await;
            let asked = shop.ask(&world, &KINDS).await;
            let invoices = invoices(&world);
            let targets = invoices.observation_targets().await.unwrap();
            let port = Slow(Duration::from_millis(takes), paid(1, &asked, 0, now()));
            let mut deadline = now() + Duration::from_millis(left);
            end_payment_at(&world, deadline).await;
            observe_once(&port, &invoices, &BitcoinNetwork::Regtest, &targets)
                .await
                .unwrap();
            if !counts {
                // The server says only two minutes later that it is over.
                deadline = an_hour_ago();
                end_payment_at(&world, deadline).await;
            }
            // The blocks come only later.
            let mined = deadline + 10 * MINUTES;
            look(&world, mined, paid(1, &asked, 3, mined)).await;
            let expected = if counts { PAID } else { OVER };
            for invoice in &asked {
                let told = shop.told(&world, invoice).await;
                assert_eq!(told, expected, "{invoice:?} {left} {takes}");
            }
            world.database.cleanup().await;
        });
    }
}

#[test]
fn a_look_is_due_right_before_each_deadline() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let first = shop.ask(&world, &KINDS).await;
        shop.ask(&world, &[Kind::V1]).await;
        let last: Uuid =
            sqlx::query_scalar("SELECT id FROM invoices ORDER BY invoice_created_at DESC LIMIT 1")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        let before = now();
        end_payment_at(&world, before + Duration::from_millis(400)).await;
        sqlx::query(
            "UPDATE invoices
             SET invoice_created_at = invoice_created_at + INTERVAL '1 hour',
                 proposal_expires_at = proposal_expires_at + INTERVAL '1 hour',
                 payment_deadline = payment_deadline + INTERVAL '1 hour'
             WHERE id = $1",
        )
        .bind(last)
        .execute(world.database.pool())
        .await
        .unwrap();
        let invoices = invoices(&world);
        let look = invoices.look_at_deadlines(Some(before)).await.unwrap();
        let mut addresses: Vec<_> = look
            .targets
            .iter()
            .map(ObservationTarget::address)
            .collect();
        let mut expected: Vec<_> = first.iter().map(|first| address(&first.bundle)).collect();
        addresses.sort_unstable();
        expected.sort_unstable();
        assert_eq!(addresses, expected);
        // The last one has an hour.
        let next = look.next.unwrap();
        assert!(
            next < HOUR && next > HOUR - Duration::from_secs(30),
            "{next:?}"
        );
        let look = invoices.look_at_deadlines(Some(look.until)).await.unwrap();
        assert!(look.targets.is_empty());
        // Such a look comes too late for a deadline that has passed since the one before.
        tokio::time::sleep(Duration::from_millis(400)).await;
        let look = invoices.look_at_deadlines(Some(before)).await.unwrap();
        assert!(look.targets.is_empty());
        world.database.cleanup().await;
    });
}

/// Shows these payments once they are there, and takes a while to answer.
struct LastMoment {
    paid: Vec<ObservedOutput>,
    takes: Duration,
    /// Whether the server has looked.
    asked: AtomicBool,
    there: AtomicBool,
}

#[async_trait]
impl ElectrumPort for LastMoment {
    async fn observations(
        &self,
        targets: &[ObservationTarget],
    ) -> Result<Vec<ObservedOutput>, ObserverError> {
        let there = self.there.load(Ordering::SeqCst);
        self.asked.store(true, Ordering::SeqCst);
        tokio::time::sleep(self.takes).await;
        let mut paid = self.paid.clone();
        paid.retain(|output| {
            let mut targets = targets.iter();
            there && targets.any(|target| target.address() == output.address)
        });
        Ok(paid)
    }
}

/// The server's other looks can be too far apart for a payment in the last seconds. And the next
/// deadline can come while Electrum still answers for this one. Here the server stops before both
/// answers are there.
#[test]
fn a_running_server_looks_once_more_right_before_each_deadline() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        let asked = shop.ask(&world, &KINDS).await;
        let chain = Arc::new(LastMoment {
            paid: paid(1, &asked, 0, now()),
            takes: Duration::from_millis(1_500),
            asked: AtomicBool::new(false),
            there: AtomicBool::new(false),
        });
        let mut config = world.config();
        config.electrum.poll_interval = HOUR;
        let server = Running::start_with(&world, Arc::clone(&chain), config).await;
        let first_look = async {
            while !chain.asked.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::time::timeout(running::SOON, first_look)
            .await
            .unwrap();
        chain.there.store(true, Ordering::SeqCst);
        end_payment_at(&world, now() + Duration::from_secs(12)).await;
        sqlx::query(
            "UPDATE invoices
             SET invoice_created_at = invoice_created_at + INTERVAL '0.5 seconds',
                 proposal_expires_at = proposal_expires_at + INTERVAL '0.5 seconds',
                 payment_deadline = payment_deadline + INTERVAL '0.5 seconds'
             WHERE id NOT IN (SELECT invoice_id FROM invoice_provider_v2)",
        )
        .execute(world.database.pool())
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(12_500)).await;
        server.stop().await;
        let in_time: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM invoice_timely_amount_matched_outpoints")
                .fetch_one(world.database.pool())
                .await
                .unwrap();
        assert_eq!(in_time, 6);
        world.database.cleanup().await;
    });
}
