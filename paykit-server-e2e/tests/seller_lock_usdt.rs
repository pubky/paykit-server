//! Invoices of Locks in USDT: Locks gives access, and a drain ends, once Paykit has credited the
//! transfer that the reader's proof names.
#![recursion_limit = "256"]

use std::sync::Arc;

use axum::http::StatusCode;
use orders::{
    AMOUNT, HOUR, Orders, Payment, ask, damage_record, end_payment_at, invoices, lock,
    locks_usdt_order, locks_usdt_order_v2, market, now, pass_pause, pay_with, receipted,
    repair_record, resolve_with, usdt_order,
};
use paykit_sdk_v02::RequestStatus;
use paykit_server::{
    application::payment_request_status::{PaymentRequestStatusOperations, UsdtPaymentStatus},
    domain::{
        locks::{CreatorPubky, PubkyLockResource, parse_bundle_id},
        receiving::USDT_ENDPOINT,
    },
    persistence::PaymentDrainStore,
};
use sellers::{Buyer, SellerWallet, World, as_time_passes, run, until_held_back};
use serde_json::Value;
use time::OffsetDateTime;
use usdt::{
    Account, Arbitrum, BitkitRail, PRICE, Transfer, account_of, credit_in, look, report_transfer,
    request_of, seen,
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
const FOURTH: &str = "000G40R40M30E209185GR38E28";
const FIFTH: &str = "000G40R40M30E209185GR38E2C";
const SIXTH: &str = "000G40R40M30E209185GR38E2G";

/// What Locks hears about an invoice: the states of its request and of its payment, and whether a
/// transfer has a confirmation, is large enough, and came in time.
type Told = (&'static str, &'static str, Option<(bool, bool, bool)>);

const ASKED: Told = ("proposed", "undetected", None);
const ANSWERED: Told = ("accepted", "undetected", None);
const DETECTED: Told = ("accepted", "detected", Some((false, true, true)));
/// Only this opens the lock.
const PAID: Told = ("accepted", "confirmed", Some((true, true, true)));
const NOT_PAID: Told = ("accepted", "confirmed", Some((true, true, false)));

fn expired(transfer: Option<(bool, bool, bool)>) -> Told {
    ("accepted", "expired", transfer)
}

/// A creator with a lock that costs 5 USDT, and a reader who pays in USDT.
struct Shop {
    creator: SellerWallet,
    reader: Buyer,
    lock: PubkyLockResource,
    orders: Orders,
    arbitrum: Arbitrum,
}

impl Shop {
    async fn open(world: &World) -> Self {
        let (creator, reader, orders) = market(world).await;
        pay_with(world, USDT_ENDPOINT);
        Self {
            lock: lock(&creator.creator, 'G'),
            creator,
            reader,
            orders,
            arbitrum: Arbitrum::start().await,
        }
    }

    /// Sends the reader the request of a new invoice. It is as if they had it for half an hour
    /// already.
    async fn ask(&self, world: &World, bundle: &str) {
        let creator = &self.creator.creator;
        locks_usdt_order(world, creator, &self.reader, &self.lock, bundle).await;
        self.send(world).await;
    }

    /// As [`Self::ask`], with a deadline that Locks sets.
    async fn ask_v2(&self, world: &World, bundle: &str) {
        let creator = &self.creator.creator;
        locks_usdt_order_v2(world, creator, &self.reader, &self.lock, bundle).await;
        self.send(world).await;
    }

    async fn send(&self, world: &World) {
        self.orders.send(&self.creator.creator).await.unwrap();
        end_payment_at(world, now() + HOUR / 2).await;
    }

    async fn transfer(&mut self, reference: &str, units: u64, time: OffsetDateTime) -> Transfer {
        let address = account_of(&request_of(&mut self.reader, reference).await);
        self.arbitrum
            .transfer(&Account::new(1), address, units, time)
    }

    /// The reader's app reports that this transfer paid the request, and the server reads that.
    async fn report(&mut self, world: &World, reference: &str, transfer: Transfer) {
        let (reader, account) = (&mut self.reader, Account::new(1));
        report_transfer(world, reader, &self.creator, reference, &account, transfer).await;
        let feeds = &world.setups.feeds;
        feeds.read(&self.creator.creator).await.unwrap();
    }

    /// The reader has paid.
    async fn pay(&mut self, world: &World, reference: &str) {
        let transfer = self.transfer(reference, PRICE, earlier()).await;
        self.report(world, reference, transfer).await;
    }

    /// The reader has paid, and their app reports it only once it is online again. The creator's
    /// app hasn't read yet that they accepted.
    async fn pay_offline(&mut self, world: &World, reference: &str) {
        let request = request_of(&mut self.reader, reference).await;
        let (payer, address) = (Account::new(1), account_of(&request));
        let transfer = self.arbitrum.transfer(&payer, address, PRICE, earlier());
        let creator = self.creator.identity.public();
        let proof = payer.proof(&self.reader.app.identity(), &creator, transfer);
        world.rail.set_next_proof(proof);
        world.dispatch.unreachable_after("POST", "/inbox", 1);
        self.reader.try_pay_converted(&request).await.unwrap();
        assert_eq!(world.dispatch.faults_left(), 0);
    }

    async fn look(&self, world: &World) {
        look(world, &self.arbitrum).await;
    }

    async fn credit(&self) {
        self.orders.give(&self.creator.creator).await.unwrap();
    }

    async fn told(&self, world: &World, bundle: &str) -> Told {
        told(world, &self.creator.creator, bundle).await
    }

    /// How many invoices a drain of the lock still waits for, and how many have ended.
    async fn drain(&self, world: &World) -> (u64, u64) {
        let drains = PaymentDrainStore::new(world.database.pool(), Arc::clone(&world.crypto));
        let drain = drains.create(&self.lock).await.unwrap();
        assert_eq!(drain.completed(), drain.accepted_count() == 0);
        (drain.accepted_count(), drain.terminal_count())
    }
}

async fn told(world: &World, creator: &CreatorPubky, bundle: &str) -> Told {
    let bundle = parse_bundle_id(bundle).unwrap();
    let see = |usdt: UsdtPaymentStatus| {
        (
            usdt.confirmations > 0,
            usdt.amount_matched,
            usdt.paid_on_time,
        )
    };
    let invoices = invoices(world);
    if let Some(told) = invoices.provider_v2_status(creator, &bundle).await.unwrap() {
        let transfer = told.usdt_arbitrum.map(see);
        return (told.request_state.as_str(), told.payment_state, transfer);
    }
    let told = invoices.lookup(creator, &bundle).await.unwrap().unwrap();
    (
        told.request_state().as_str(),
        told.payment_state().as_str(),
        told.usdt_arbitrum().map(see),
    )
}

/// A time at which readers paid, before [`end_payment`] ends the payment window.
fn earlier() -> OffsetDateTime {
    now() - 10 * time::Duration::MINUTE
}

/// The payment window of every invoice so far ended three minutes ago, after which the server
/// says that it is over.
async fn end_payment(world: &World) {
    end_payment_at(world, now() - 3 * time::Duration::MINUTE).await;
    invoices(world).observation_targets().await.unwrap();
}

/// A day later no invoice waits for a transfer any more.
async fn end_waiting(world: &World) {
    sqlx::query("UPDATE outbox SET usdt_proof_until = NOW()")
        .execute(world.database.pool())
        .await
        .unwrap();
    invoices(world).observation_targets().await.unwrap();
}

#[test]
fn a_lock_opens_once_paykit_has_credited_the_transfer() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        shop.ask(&world, FIRST).await;
        shop.ask_v2(&world, SECOND).await;
        for bundle in [FIRST, SECOND] {
            assert_eq!(shop.told(&world, bundle).await, ASKED);
            shop.pay(&world, bundle).await;
            shop.credit().await;
            assert_eq!(shop.told(&world, bundle).await, ANSWERED);
            shop.look(&world).await;
            assert_eq!(shop.told(&world, bundle).await, DETECTED);
            let receipts = receipted(&mut shop.reader).await;
            assert!(!receipts.contains(&bundle.to_owned()));
            shop.credit().await;
            assert_eq!(shop.told(&world, bundle).await, PAID);
        }
        assert_eq!(receipted(&mut shop.reader).await, [FIRST, SECOND]);
        world.database.cleanup().await;
    });
}

#[test]
fn one_transfer_pays_one_order_or_one_invoice() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        let creator = shop.creator.creator.clone();
        let order = usdt_order(&world, &creator, &shop.reader, "order").await;
        shop.ask(&world, FIRST).await;
        shop.ask_v2(&world, SECOND).await;
        let transfer = shop.transfer("order", PRICE, now()).await;
        for reference in ["order", FIRST, SECOND] {
            shop.report(&world, reference, transfer).await;
        }
        for _ in 0..2 {
            shop.look(&world).await;
            shop.credit().await;
            let mut paid = usize::from(seen(&world, &creator, order).await.paid);
            for bundle in [FIRST, SECOND] {
                let told = shop.told(&world, bundle).await;
                assert!([PAID, NOT_PAID].contains(&told), "{told:?}");
                paid += usize::from(told == PAID);
            }
            assert_eq!(paid, 1);
        }
        assert_eq!(receipted(&mut shop.reader).await.len(), 1);
        world.database.cleanup().await;
    });
}

/// The Shop refunds an order that names the account. An invoice names none, also if its proof came
/// first.
#[test]
fn an_order_names_the_account_of_a_transfer_that_was_too_small_for_an_invoice_too() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        let creator = shop.creator.creator.clone();
        let order = usdt_order(&world, &creator, &shop.reader, "order").await;
        shop.ask(&world, FIRST).await;
        let too_small = shop.transfer(FIRST, PRICE - 1, now()).await;
        for reference in [FIRST, "order"] {
            shop.report(&world, reference, too_small).await;
            shop.look(&world).await;
        }
        shop.arbitrum.finalize();
        shop.look(&world).await;
        let (_, status) = ask(&world, &creator, order, "status").await;
        let account = format!("{:#x}", Account::new(1).address());
        assert_eq!(
            status["usdt_arbitrum"]["payment_address"], account,
            "{status}"
        );
        world.database.cleanup().await;
    });
}

/// The time of the block counts, not the time at which the server learns of it, or Paykit credits
/// it. Locks ends a purchase for good as soon as it hears that its payment has expired.
#[test]
fn an_invoice_does_not_expire_while_its_transfer_can_still_count() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        shop.ask(&world, FIRST).await;
        shop.ask_v2(&world, SECOND).await;
        shop.ask(&world, THIRD).await;
        shop.ask_v2(&world, FOURTH).await;
        let (credit_is_late, answer_is_late) = ([FIRST, SECOND], [THIRD, FOURTH]);
        for bundle in credit_is_late {
            shop.pay(&world, bundle).await;
        }
        shop.look(&world).await;
        for bundle in answer_is_late {
            shop.pay(&world, bundle).await;
        }
        let chain = shop.arbitrum.show(Value::Null);
        end_payment(&world).await;
        for asked in [false, true] {
            if asked {
                shop.look(&world).await;
                // The server also notes that the invoices were paid again, too late.
                let again = [FIRST, SECOND, THIRD, FOURTH].map(|bundle| (bundle, AMOUNT));
                Payment(1, &again).seen(&world, Some(0), now()).await;
                Payment(1, &again).seen(&world, None, now()).await;
            }
            for bundle in credit_is_late {
                assert_eq!(shop.told(&world, bundle).await, DETECTED);
            }
            for bundle in answer_is_late {
                assert_eq!(shop.told(&world, bundle).await, ANSWERED);
            }
        }
        shop.arbitrum.show(chain);
        shop.look(&world).await;
        for bundle in answer_is_late {
            assert_eq!(shop.told(&world, bundle).await, DETECTED);
        }
        shop.credit().await;
        invoices(&world).observation_targets().await.unwrap();
        for bundle in [FIRST, SECOND, THIRD, FOURTH] {
            assert_eq!(shop.told(&world, bundle).await, PAID);
        }
        world.database.cleanup().await;
    });
}

#[test]
fn an_invoice_expires_when_its_transfer_does_not_pay_it() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        for bundle in [FIRST, SECOND] {
            shop.ask(&world, bundle).await;
        }
        let too_small = shop.transfer(FIRST, PRICE - 1, earlier()).await;
        shop.report(&world, FIRST, too_small).await;
        let too_late = now() + 2 * HOUR;
        let too_late = shop.transfer(SECOND, PRICE, too_late).await;
        shop.report(&world, SECOND, too_late).await;
        shop.look(&world).await;
        assert_eq!(
            shop.told(&world, FIRST).await,
            ("accepted", "confirmed", Some((true, false, false)))
        );
        assert_eq!(shop.told(&world, SECOND).await, NOT_PAID);

        end_payment(&world).await;
        let expected = expired(Some((true, false, false)));
        assert_eq!(shop.told(&world, FIRST).await, expected);
        let expected = expired(Some((true, true, false)));
        assert_eq!(shop.told(&world, SECOND).await, expected);
        world.database.cleanup().await;
    });
}

/// Anybody can name a transfer that doesn't exist.
#[test]
fn an_invoice_whose_transfer_never_shows_up_expires_after_a_day() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        shop.ask(&world, FIRST).await;
        let empty = shop.arbitrum.show(Value::Null);
        shop.arbitrum.show(empty.clone());
        shop.pay(&world, FIRST).await;
        shop.arbitrum.show(empty);
        shop.look(&world).await;
        end_payment(&world).await;
        assert_eq!(shop.told(&world, FIRST).await, ANSWERED);
        assert_eq!(shop.drain(&world).await, (1, 0));
        end_waiting(&world).await;
        assert_eq!(shop.told(&world, FIRST).await, expired(None));
        assert_eq!(shop.drain(&world).await, (0, 1));
        world.database.cleanup().await;
    });
}

/// Once such a payment is final, the server doesn't look at it any more.
#[test]
fn a_bitcoin_payment_that_comes_too_late_keeps_no_invoice_open() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        shop.ask(&world, FIRST).await;
        shop.ask_v2(&world, SECOND).await;
        let empty = shop.arbitrum.show(Value::Null);
        shop.arbitrum.show(empty.clone());
        for bundle in [FIRST, SECOND] {
            shop.pay(&world, bundle).await;
        }
        shop.arbitrum.show(empty);
        shop.look(&world).await;
        end_payment(&world).await;
        let late = [(FIRST, AMOUNT), (SECOND, AMOUNT)];
        for confirmations in [1, 6] {
            let payment = Payment(1, &late);
            payment.seen(&world, Some(confirmations), now()).await;
        }
        assert_eq!(shop.drain(&world).await, (2, 0));
        end_waiting(&world).await;
        for bundle in [FIRST, SECOND] {
            assert_eq!(shop.told(&world, bundle).await, expired(None));
        }
        assert_eq!(shop.drain(&world).await, (0, 2));
        world.database.cleanup().await;
    });
}

/// A drain that has counted the invoice as ended doesn't take that back either.
#[test]
fn an_expired_invoice_stays_so_until_its_transfer_is_credited() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        shop.ask(&world, FIRST).await;
        let empty = shop.arbitrum.show(Value::Null);
        shop.arbitrum.show(empty.clone());
        shop.pay(&world, FIRST).await;
        let chain = shop.arbitrum.show(empty);
        end_payment(&world).await;
        assert_eq!(shop.drain(&world).await, (1, 0));
        end_waiting(&world).await;
        assert_eq!(shop.drain(&world).await, (0, 1));

        // The server asks the chain for longer than it lets the invoice wait.
        shop.arbitrum.show(chain);
        shop.look(&world).await;
        let too_little = [(FIRST, AMOUNT - 1)];
        Payment(1, &too_little).seen(&world, Some(0), now()).await;
        let expected = expired(Some((false, true, true)));
        assert_eq!(shop.told(&world, FIRST).await, expected);
        assert_eq!(shop.drain(&world).await, (0, 1));
        shop.credit().await;
        assert_eq!(shop.told(&world, FIRST).await, PAID);
        assert_eq!(shop.drain(&world).await, (0, 1));
        world.database.cleanup().await;
    });
}

/// The credit counts, also while the chain doesn't show the transfer.
#[test]
fn a_credited_invoice_never_expires() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        shop.ask(&world, FIRST).await;
        let empty = shop.arbitrum.show(Value::Null);
        shop.arbitrum.show(empty.clone());
        shop.pay(&world, FIRST).await;
        shop.look(&world).await;
        shop.credit().await;
        end_payment(&world).await;
        let chain = shop.arbitrum.show(empty);
        shop.look(&world).await;
        let too_late = [(FIRST, AMOUNT)];
        Payment(1, &too_late).seen(&world, Some(0), now()).await;
        shop.arbitrum.show(chain);
        shop.look(&world).await;
        assert_eq!(shop.told(&world, FIRST).await, PAID);
        world.database.cleanup().await;
    });
}

/// The reader paid twice, and the block of the Bitcoin payment comes after the deadline of Locks.
#[test]
fn another_payment_that_is_late_takes_no_credit_back() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        shop.ask_v2(&world, FIRST).await;
        let bitcoin = [(FIRST, AMOUNT)];
        shop.pay(&world, FIRST).await;
        Payment(1, &bitcoin).seen(&world, Some(0), now()).await;
        shop.look(&world).await;
        shop.credit().await;
        end_payment(&world).await;
        assert_eq!(shop.told(&world, FIRST).await, PAID);
        Payment(1, &bitcoin).seen(&world, Some(1), now()).await;
        assert_eq!(shop.told(&world, FIRST).await, PAID);
        world.database.cleanup().await;
    });
}

#[test]
fn a_transfer_that_nobody_can_credit_any_more_opens_no_lock() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        shop.ask(&world, FIRST).await;
        shop.pay(&world, FIRST).await;
        shop.look(&world).await;
        assert_eq!(shop.told(&world, FIRST).await, DETECTED);
        shop.creator.remove(shop.creator.app()).await;
        world.setups.feeds.follow(&shop.creator.creator).await;
        assert_eq!(shop.told(&world, FIRST).await, NOT_PAID);
        assert_eq!(shop.drain(&world).await, (1, 0));
        end_payment(&world).await;
        assert_eq!(
            shop.told(&world, FIRST).await,
            expired(Some((true, true, false)))
        );
        assert_eq!(shop.drain(&world).await, (0, 1));
        world.database.cleanup().await;
    });
}

/// The reader's app can have been offline. A drain has ended with the deadline.
#[test]
fn a_proof_that_comes_after_the_deadline_still_counts() {
    for drained in [false, true] {
        run(async move |world| {
            let mut shop = Shop::open(&world).await;
            let creator = shop.creator.creator.clone();
            shop.ask(&world, FIRST).await;
            let transfer = shop.transfer(FIRST, PRICE, earlier()).await;
            if drained {
                assert_eq!(shop.drain(&world).await, (1, 0));
            }
            end_payment(&world).await;
            let ended = ("proposal_expired", "expired", None);
            assert_eq!(shop.told(&world, FIRST).await, ended);
            assert!(!drained || shop.drain(&world).await == (0, 1));
            let requests = world.setups.feeds.host().requests();
            assert!(requests.has_work(&creator).await.unwrap());
            shop.report(&world, FIRST, transfer).await;
            shop.look(&world).await;
            shop.credit().await;
            assert_eq!(shop.told(&world, FIRST).await, PAID);
            assert_eq!(receipted(&mut shop.reader).await, [FIRST]);
            assert!(!drained || shop.drain(&world).await == (0, 1));
            assert!(!requests.has_work(&creator).await.unwrap());
            world.database.cleanup().await;
        });
    }
}

/// The time of the block decides, however long the reader's app was offline.
#[test]
fn a_transfer_counts_by_the_time_of_its_block() {
    for later in [
        time::Duration::minutes(3),
        time::Duration::hours(1),
        time::Duration::days(1),
    ] {
        run(async move |world| {
            let mut shop = Shop::open(&world).await;
            let bundles = [[FIRST, SECOND, THIRD], [FOURTH, FIFTH, SIXTH]];
            for bundle in bundles[0] {
                shop.ask(&world, bundle).await;
            }
            for bundle in bundles[1] {
                shop.ask_v2(&world, bundle).await;
            }
            let deadline = (now() - later).replace_nanosecond(0).unwrap();
            end_payment_at(&world, deadline).await;
            invoices(&world).observation_targets().await.unwrap();
            let ended = ("proposal_expired", "expired", None);
            let second = time::Duration::SECOND;
            let times = [deadline - second, deadline, deadline + second];
            let expected = [PAID, PAID, expired(Some((true, true, false)))];
            for bundles in bundles {
                for ((bundle, time), expected) in bundles.into_iter().zip(times).zip(expected) {
                    assert_eq!(shop.told(&world, bundle).await, ended);
                    let transfer = shop.transfer(bundle, PRICE, time).await;
                    shop.report(&world, bundle, transfer).await;
                    // Two servers can look during a restart, and one looks again.
                    for _ in 0..2 {
                        tokio::join!(shop.look(&world), shop.look(&world));
                        shop.credit().await;
                    }
                    assert_eq!(shop.told(&world, bundle).await, expected, "{later} {time}");
                }
            }
            world.database.cleanup().await;
        });
    }
}

/// The server reads the feed of a creator soon for that time, also if nothing else is open.
#[test]
fn the_server_waits_a_week_for_the_proof_of_a_payment_for_a_lock() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        let creator = shop.creator.creator.clone();
        shop.ask(&world, FIRST).await;
        shop.pay_offline(&world, FIRST).await;
        let requests = world.setups.feeds.host().requests();
        for (days, waits) in [(6, true), (8, false)] {
            end_payment_at(&world, now() - time::Duration::days(days)).await;
            invoices(&world).observation_targets().await.unwrap();
            assert_eq!(requests.has_work(&creator).await.unwrap(), waits, "{days}");
        }
        world.database.cleanup().await;
    });
}

/// From a day after the deadline on, the server follows the feed of a creator who has given up the
/// lock only if something else is open. It still reads every feed once a day.
#[test]
fn a_proof_that_comes_days_after_the_deadline_counts_with_the_next_daily_read() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        let creator = shop.creator.creator.clone();
        shop.ask(&world, FIRST).await;
        shop.pay_offline(&world, FIRST).await;
        assert_eq!(shop.drain(&world).await, (1, 0));
        // The reader hears that the request is withdrawn.
        shop.credit().await;
        end_payment(&world).await;
        end_waiting(&world).await;
        assert_eq!(shop.drain(&world).await, (0, 1));
        let requests = world.setups.feeds.host().requests();
        assert!(!requests.has_work(&creator).await.unwrap());

        shop.reader.requests().await;
        sqlx::query("UPDATE seller_apps SET read_at = read_at - INTERVAL '2 days'")
            .execute(world.database.pool())
            .await
            .unwrap();
        world.setups.feeds.read_quiet_sellers().await.unwrap();
        shop.look(&world).await;
        shop.credit().await;
        assert_eq!(shop.told(&world, FIRST).await, PAID);
        assert_eq!(receipted(&mut shop.reader).await, [FIRST]);
        assert_eq!(shop.drain(&world).await, (0, 1));
        world.database.cleanup().await;
    });
}

#[test]
fn a_drain_waits_until_the_transfers_are_credited() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        shop.ask(&world, FIRST).await;
        shop.ask_v2(&world, SECOND).await;
        shop.pay(&world, FIRST).await;
        shop.pay(&world, SECOND).await;
        assert_eq!(shop.drain(&world).await, (2, 0));
        shop.look(&world).await;
        end_payment(&world).await;
        assert_eq!(shop.drain(&world).await, (2, 0));
        shop.credit().await;
        assert_eq!(shop.drain(&world).await, (0, 2));
        // Another payment, which comes too late, takes nothing back.
        let again = [(FIRST, AMOUNT), (SECOND, AMOUNT)];
        for confirmations in [0, 1] {
            let payment = Payment(1, &again);
            payment.seen(&world, Some(confirmations), now()).await;
        }
        for bundle in [FIRST, SECOND] {
            assert_eq!(shop.told(&world, bundle).await, PAID);
        }
        assert_eq!(shop.drain(&world).await, (0, 2));
        world.database.cleanup().await;
    });
}

/// Paykit may have the credit before the server knows of it, and the chain can take the block back in
/// between.
#[test]
fn an_invoice_waits_until_an_unclear_credit_is_known() {
    for locks_sets_the_deadline in [false, true] {
        run(async move |world| {
            let mut shop = Shop::open(&world).await;
            if locks_sets_the_deadline {
                shop.ask_v2(&world, FIRST).await;
            } else {
                shop.ask(&world, FIRST).await;
            }
            let empty = shop.arbitrum.show(Value::Null);
            shop.arbitrum.show(empty.clone());
            shop.pay(&world, FIRST).await;
            shop.look(&world).await;
            world.dispatch.lose_answer("POST", "/ops");
            shop.credit().await;
            assert_eq!(world.dispatch.faults_left(), 0);
            let chain = shop.arbitrum.show(empty);
            shop.look(&world).await;
            end_payment(&world).await;
            end_waiting(&world).await;
            assert_eq!(shop.told(&world, FIRST).await, ANSWERED);
            assert_eq!(shop.drain(&world).await, (1, 0));

            pass_pause(&world).await;
            shop.credit().await;
            assert_eq!(shop.drain(&world).await, (0, 1));
            shop.arbitrum.show(chain);
            shop.look(&world).await;
            assert_eq!(shop.told(&world, FIRST).await, PAID);
            assert_eq!(receipted(&mut shop.reader).await, [FIRST]);
            world.database.cleanup().await;
        });
    }
}

/// The reader paid before the creator gave up the lock, and their app reports it after it has heard
/// of that.
#[test]
fn a_reader_who_paid_before_the_drain_gets_access_once_their_app_reports_it() {
    for locks_sets_the_deadline in [false, true] {
        run(async move |world| {
            let mut shop = Shop::open(&world).await;
            if locks_sets_the_deadline {
                shop.ask_v2(&world, FIRST).await;
            } else {
                shop.ask(&world, FIRST).await;
            }
            shop.pay_offline(&world, FIRST).await;
            assert_eq!(shop.drain(&world).await, (1, 0));
            assert_eq!(shop.told(&world, FIRST).await, ASKED);
            // The reader hears that the request is withdrawn.
            shop.credit().await;
            assert_eq!(shop.drain(&world).await, (1, 0));

            let request = request_of(&mut shop.reader, FIRST).await;
            assert_eq!(request.status, RequestStatus::Paid);
            let feeds = &world.setups.feeds;
            feeds.read(&shop.creator.creator).await.unwrap();
            assert_eq!(shop.told(&world, FIRST).await, ANSWERED);
            shop.look(&world).await;
            assert_eq!(shop.told(&world, FIRST).await, DETECTED);
            assert_eq!(shop.drain(&world).await, (1, 0));
            for _ in 0..2 {
                shop.credit().await;
                assert_eq!(shop.told(&world, FIRST).await, PAID);
                assert_eq!(shop.drain(&world).await, (0, 1));
                assert_eq!(receipted(&mut shop.reader).await, [FIRST]);
            }
            end_payment(&world).await;
            assert_eq!(shop.told(&world, FIRST).await, PAID);
            assert_eq!(shop.drain(&world).await, (0, 1));
            world.database.cleanup().await;
        });
    }
}

#[test]
fn a_drain_waits_for_each_reader_until_they_have_paid_or_the_deadline() {
    run(async |world| {
        let mut shop = Shop::open(&world).await;
        let mut other = world.buyer("other").await;
        other.allow(&shop.creator).await;
        let creator = shop.creator.creator.clone();
        shop.ask(&world, FIRST).await;
        locks_usdt_order(&world, &creator, &other, &shop.lock, SECOND).await;
        shop.orders.send(&creator).await.unwrap();
        let transfer = shop.transfer(FIRST, PRICE, now()).await;
        assert_eq!(shop.drain(&world).await, (2, 0));
        shop.report(&world, FIRST, transfer).await;
        shop.look(&world).await;
        shop.credit().await;
        let request = request_of(&mut other, SECOND).await;
        assert_eq!(request.status, RequestStatus::Cancelled);
        assert_eq!(shop.told(&world, FIRST).await, PAID);
        assert_eq!(shop.told(&world, SECOND).await, ASKED);
        assert_eq!(shop.drain(&world).await, (1, 1));

        end_payment(&world).await;
        assert_eq!(shop.told(&world, FIRST).await, PAID);
        let ended = ("proposal_expired", "expired", None);
        assert_eq!(shop.told(&world, SECOND).await, ended);
        assert_eq!(shop.drain(&world).await, (0, 2));
        world.database.cleanup().await;
    });
}

/// Locks ends a purchase for good if it hears of a payment before the request is accepted.
#[test]
fn an_open_request_shows_no_payment() {
    run(async |world| {
        let shop = Shop::open(&world).await;
        shop.ask_v2(&world, FIRST).await;
        let payment = Payment(1, &[(FIRST, AMOUNT)]);
        payment.seen(&world, Some(0), now()).await;
        let bundle = parse_bundle_id(FIRST).unwrap();
        let status = async || {
            let creator = &shop.creator.creator;
            let status = invoices(&world).provider_v2_status(creator, &bundle).await;
            let status = status.unwrap().unwrap();
            let state = (status.request_state.as_str(), status.payment_state);
            (state, status.bitcoin.is_some())
        };
        assert_eq!(status().await, (("proposed", "undetected"), false));
        payment.seen(&world, Some(1), now()).await;
        assert_eq!(status().await, (("accepted", "confirmed"), true));
        world.database.cleanup().await;
    });
}

#[test]
fn resolved_marketplace_usdt_transfer_does_not_pay_a_lock_invoice() {
    for outcome in ["paid_manually", "refunded"] {
        run(async move |world| {
            let mut shop = Shop::open(&world).await;
            let creator = shop.creator.creator.clone();

            let order = usdt_order(&world, &creator, &shop.reader, "shop-late").await;
            shop.orders.send(&creator).await.unwrap();
            sqlx::query(
                "UPDATE marketplace_payment_preparations
                 SET payment_deadline = GREATEST(
                     clock_timestamp(),
                     activated_at + INTERVAL '1 microsecond'
                 )
                 WHERE id = $1",
            )
            .bind(order)
            .execute(world.database.pool())
            .await
            .unwrap();
            let sent = shop
                .transfer("shop-late", PRICE, now() + time::Duration::MINUTE)
                .await;
            shop.report(&world, "shop-late", sent).await;
            shop.look(&world).await;
            shop.credit().await;
            assert!(!seen(&world, &creator, order).await.paid, "{outcome}");

            let (status, answer) = resolve_with(&world, &creator, order, outcome).await;
            assert_eq!(status, StatusCode::OK, "{outcome}: {answer}");

            shop.ask_v2(&world, FIRST).await;
            shop.report(&world, FIRST, sent).await;
            shop.look(&world).await;
            shop.credit().await;
            assert_eq!(shop.told(&world, FIRST).await, NOT_PAID, "{outcome}");
            assert!(receipted(&mut shop.reader).await.is_empty(), "{outcome}");
            assert_eq!(shop.drain(&world).await, (1, 0), "{outcome}");

            end_payment(&world).await;
            assert_eq!(
                shop.told(&world, FIRST).await,
                expired(Some((true, true, false))),
                "{outcome}"
            );
            assert_eq!(shop.drain(&world).await, (0, 1), "{outcome}");
            world.database.cleanup().await;
        });
    }
}

#[test]
fn bitkit_credit_of_resolved_marketplace_transfer_does_not_pay_lock_invoice() {
    for outcome in ["paid_manually", "refunded"] {
        run(async move |world| {
            let mut shop = Shop::open(&world).await;
            let rail = BitkitRail::new(&world, &shop.arbitrum);
            let mut bitkit = world.sellers_bitkit_on(&mut shop.creator, rail).await;
            let creator = shop.creator.creator.clone();

            let order = usdt_order(&world, &creator, &shop.reader, "shop-late").await;
            shop.orders.send(&creator).await.unwrap();
            sqlx::query(
                "UPDATE marketplace_payment_preparations
                 SET payment_deadline = GREATEST(
                     clock_timestamp(),
                     activated_at + INTERVAL '1 microsecond'
                 )
                 WHERE id = $1",
            )
            .bind(order)
            .execute(world.database.pool())
            .await
            .unwrap();
            let sent = shop
                .transfer("shop-late", PRICE, now() + time::Duration::MINUTE)
                .await;
            shop.report(&world, "shop-late", sent).await;
            shop.look(&world).await;
            shop.credit().await;
            assert!(!seen(&world, &creator, order).await.paid, "{outcome}");

            let (status, answer) = resolve_with(&world, &creator, order, outcome).await;
            assert_eq!(status, StatusCode::OK, "{outcome}: {answer}");

            shop.ask_v2(&world, FIRST).await;
            shop.report(&world, FIRST, sent).await;
            credit_in(&mut bitkit, FIRST).await;
            world.setups.feeds.read(&creator).await.unwrap();
            shop.look(&world).await;
            shop.credit().await;
            assert_eq!(shop.told(&world, FIRST).await, NOT_PAID, "{outcome}");
            assert_eq!(shop.drain(&world).await, (1, 0), "{outcome}");

            end_payment(&world).await;
            assert_eq!(
                shop.told(&world, FIRST).await,
                expired(Some((true, true, false))),
                "{outcome}"
            );
            assert_eq!(shop.drain(&world).await, (0, 1), "{outcome}");
            world.database.cleanup().await;
        });
    }
}

#[test]
fn resolved_order_claims_transfer_when_concurrent_lock_invoice_credit_fails() {
    for (failure, outcome) in [
        ("refusal", "refunded"),
        ("outage", "refunded"),
        ("outage", "paid_manually"),
    ] {
        run(async move |world| {
            let mut shop = Shop::open(&world).await;
            let creator = shop.creator.creator.clone();

            let damaged = if failure == "refusal" {
                usdt_order(&world, &creator, &shop.reader, "damaged").await;
                shop.orders.send(&creator).await.unwrap();
                Some(damage_record(&world, &creator).await)
            } else {
                None
            };

            // Locks invoice FIRST reports the transfer first and starts crediting while waiting
            // Marketplace order A names the same transfer.
            shop.ask_v2(&world, FIRST).await;
            let order_a = usdt_order(&world, &creator, &shop.reader, "concurrent-a").await;
            shop.orders.send(&creator).await.unwrap();
            let sent = shop.transfer(FIRST, PRICE, now()).await;
            shop.report(&world, FIRST, sent).await;
            shop.look(&world).await;
            shop.report(&world, "concurrent-a", sent).await;
            shop.look(&world).await;

            sqlx::query(
                "UPDATE outbox SET next_attempt_at = NOW() + INTERVAL '1 hour'
                 WHERE marketplace_preparation_id = $1",
            )
            .bind(order_a)
            .execute(world.database.pool())
            .await
            .unwrap();

            let assert_claim_deferred = async {
                let crediting: bool = sqlx::query_scalar(
                    "SELECT proof.crediting
                     FROM usdt_proofs proof
                     JOIN outbox ON outbox.id = proof.outbox_id
                     WHERE outbox.invoice_id IS NOT NULL",
                )
                .fetch_one(world.database.pool())
                .await
                .unwrap();
                assert!(crediting, "{failure}/{outcome}");
                let (status, answer) = resolve_with(&world, &creator, order_a, outcome).await;
                assert_eq!(status, StatusCode::OK, "{failure}/{outcome}: {answer}");
                let taken_count: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM usdt_transfers_taken")
                        .fetch_one(world.database.pool())
                        .await
                        .unwrap();
                assert_eq!(taken_count, 0, "{failure}/{outcome}");
                let has_claim: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                         SELECT 1 FROM usdt_resolved_claims claim
                         JOIN outbox ON outbox.id = claim.outbox_id
                         WHERE outbox.marketplace_preparation_id = $1
                     )",
                )
                .bind(order_a)
                .fetch_one(world.database.pool())
                .await
                .unwrap();
                assert!(has_claim, "{failure}/{outcome}");
            };

            if failure == "refusal" {
                world.dispatch.hold_back_next("GET", "/records/");
                let resolve_mid_credit = async {
                    until_held_back(&world).await;
                    assert_claim_deferred.await;
                    world.dispatch.let_go();
                };
                let (given, ()) = tokio::join!(shop.orders.give(&creator), resolve_mid_credit);
                given.unwrap();
                repair_record(&world, &creator, damaged.unwrap()).await;
                pass_pause(&world).await;
                shop.credit().await;
            } else {
                world.dispatch.unreachable("GET", "/records/");
                let _ = as_time_passes(&world, shop.orders.give(&creator)).await;
                assert_eq!(world.dispatch.faults_left(), 0, "{failure}/{outcome}");
                assert_claim_deferred.await;
                as_time_passes(&world, shop.orders.read(&creator)).await;
                pass_pause(&world).await;
                shop.credit().await;
            }

            let pending_claims: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM usdt_resolved_claims")
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
            assert_eq!(pending_claims, 0, "{failure}/{outcome}");
            let taken_owner: Option<uuid::Uuid> = sqlx::query_scalar(
                "SELECT outbox.marketplace_preparation_id
                 FROM usdt_transfers_taken taken
                 JOIN outbox ON outbox.id = taken.outbox_id",
            )
            .fetch_optional(world.database.pool())
            .await
            .unwrap()
            .flatten();
            assert_eq!(taken_owner, Some(order_a), "{failure}/{outcome}");

            assert_eq!(
                shop.told(&world, FIRST).await,
                NOT_PAID,
                "{failure}/{outcome}"
            );
            assert_eq!(shop.drain(&world).await, (1, 0), "{failure}/{outcome}");
            if outcome == "refunded" {
                assert!(!seen(&world, &creator, order_a).await.paid, "{failure}");
                assert!(receipted(&mut shop.reader).await.is_empty(), "{failure}");
            } else {
                assert!(seen(&world, &creator, order_a).await.paid, "{failure}");
                assert_eq!(
                    receipted(&mut shop.reader).await,
                    ["concurrent-a"],
                    "{failure}"
                );
            }

            end_payment(&world).await;
            assert_eq!(
                shop.told(&world, FIRST).await,
                expired(Some((true, true, false))),
                "{failure}/{outcome}"
            );
            assert_eq!(shop.drain(&world).await, (0, 1), "{failure}/{outcome}");
            world.database.cleanup().await;
        });
    }
}

#[test]
fn resolved_order_blocks_lock_invoice_after_concurrent_credit_fails() {
    for (failure, outcome) in [
        ("cancel_crediting", "paid_manually"),
        ("cancel_crediting", "refunded"),
        ("refusal", "refunded"),
    ] {
        run(async move |world| {
            let mut shop = Shop::open(&world).await;
            let creator = shop.creator.creator.clone();

            let damaged = if failure == "refusal" {
                usdt_order(&world, &creator, &shop.reader, "damaged").await;
                shop.orders.send(&creator).await.unwrap();
                Some(damage_record(&world, &creator).await)
            } else {
                None
            };

            let order_b = usdt_order(&world, &creator, &shop.reader, "concurrent-b").await;
            let order_a = usdt_order(&world, &creator, &shop.reader, "concurrent-a").await;
            shop.orders.send(&creator).await.unwrap();
            let sent = shop.transfer("concurrent-b", PRICE, now()).await;
            shop.report(&world, "concurrent-b", sent).await;
            shop.look(&world).await;
            shop.report(&world, "concurrent-a", sent).await;
            shop.look(&world).await;

            sqlx::query(
                "UPDATE outbox SET next_attempt_at = NOW() + INTERVAL '1 hour'
                 WHERE marketplace_preparation_id = $1",
            )
            .bind(order_a)
            .execute(world.database.pool())
            .await
            .unwrap();

            if failure == "refusal" {
                world.dispatch.hold_back_next("GET", "/records/");
                let resolve_mid_credit = async {
                    until_held_back(&world).await;
                    let crediting: bool = sqlx::query_scalar(
                        "SELECT proof.crediting
                         FROM usdt_proofs proof
                         JOIN outbox ON outbox.id = proof.outbox_id
                         WHERE outbox.marketplace_preparation_id = $1",
                    )
                    .bind(order_b)
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
                    assert!(crediting, "{failure}/{outcome}");
                    let (status, answer) = resolve_with(&world, &creator, order_a, outcome).await;
                    assert_eq!(status, StatusCode::OK, "{failure}/{outcome}: {answer}");
                    let taken_count: i64 =
                        sqlx::query_scalar("SELECT COUNT(*) FROM usdt_transfers_taken")
                            .fetch_one(world.database.pool())
                            .await
                            .unwrap();
                    assert_eq!(taken_count, 0, "{failure}/{outcome}");
                    let has_claim: bool = sqlx::query_scalar(
                        "SELECT EXISTS (
                             SELECT 1 FROM usdt_resolved_claims claim
                             JOIN outbox ON outbox.id = claim.outbox_id
                             WHERE outbox.marketplace_preparation_id = $1
                         )",
                    )
                    .bind(order_a)
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
                    assert!(has_claim, "{failure}/{outcome}");
                    world.dispatch.let_go();
                };
                let (given, ()) = tokio::join!(shop.orders.give(&creator), resolve_mid_credit);
                given.unwrap();
                repair_record(&world, &creator, damaged.unwrap()).await;
            } else {
                world.dispatch.unreachable("GET", "/records/");
                let _ = as_time_passes(&world, shop.orders.give(&creator)).await;
                assert_eq!(world.dispatch.faults_left(), 0, "{failure}/{outcome}");
                let (status, answer) = resolve_with(&world, &creator, order_a, outcome).await;
                assert_eq!(status, StatusCode::OK, "{failure}/{outcome}: {answer}");

                let app = shop.creator.app();
                shop.creator.remove(app).await;
                world.setups.feeds.follow(&creator).await;
                assert_eq!(
                    ask(&world, &creator, order_b, "cancel").await.0,
                    StatusCode::OK,
                    "{failure}/{outcome}"
                );
                let taken_owner: Option<uuid::Uuid> = sqlx::query_scalar(
                    "SELECT outbox.marketplace_preparation_id
                     FROM usdt_transfers_taken taken
                     JOIN outbox ON outbox.id = taken.outbox_id",
                )
                .fetch_optional(world.database.pool())
                .await
                .unwrap()
                .flatten();
                assert_eq!(taken_owner, Some(order_a), "{failure}/{outcome}");
                world.connect_again(&mut shop.creator).await;
            }

            shop.ask_v2(&world, FIRST).await;
            shop.report(&world, FIRST, sent).await;
            shop.look(&world).await;
            pass_pause(&world).await;
            shop.credit().await;

            assert_eq!(
                shop.told(&world, FIRST).await,
                NOT_PAID,
                "{failure}/{outcome}"
            );
            assert_eq!(shop.drain(&world).await, (1, 0), "{failure}/{outcome}");
            assert!(
                !seen(&world, &creator, order_b).await.paid,
                "{failure}/{outcome}"
            );
            if outcome == "refunded" {
                assert!(!seen(&world, &creator, order_a).await.paid, "{failure}");
                assert!(receipted(&mut shop.reader).await.is_empty(), "{failure}");
            } else {
                assert!(seen(&world, &creator, order_a).await.paid, "{failure}");
                assert_eq!(
                    receipted(&mut shop.reader).await,
                    ["concurrent-a"],
                    "{failure}"
                );
            }

            end_payment(&world).await;
            assert_eq!(
                shop.told(&world, FIRST).await,
                expired(Some((true, true, false))),
                "{failure}/{outcome}"
            );
            assert_eq!(shop.drain(&world).await, (0, 1), "{failure}/{outcome}");
            world.database.cleanup().await;
        });
    }
}
