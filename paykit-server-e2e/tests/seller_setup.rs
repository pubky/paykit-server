//! Connecting sellers for Paykit v0.2.

use std::{sync::Arc, time::Duration};

use paykit_sdk_v02::JoinRequest;
use paykit_server::{
    bitkit_claim::QUERY_PARAMETER,
    domain::receiving::UsdtAddress,
    persistence::{ApprovedApp, PersistenceError, Seller, identity_key},
    runtime::{PostgresDependency, Runtime},
    seller_feeds::{SellerFeedError, SellerFeeds},
    seller_setup::{SellerSetup, SellerSetupError},
};
use paykit_server_e2e::bitkit::{
    approve_setup_link, post_account, post_approval, post_message, signed_account,
};
use pubky::{
    ClientId, EncryptedHttpRelayInboxChannel, GRANT_JWS_TYP, GrantClaims, GrantId, Keypair,
    PubkyHttpClient, PubkySigner, PublicKey,
};
use pubky_dispatch_client::approval::ApprovalLink;
use pubky_dispatch_core::{
    enc::pubky_id,
    keys::AppKeys,
    records::{AppRequest, AppRequestBody, AuthRequest, IDENTITY_PATH, app_record_path},
};
use sellers::{SellerWallet, WAIT, World, account, run, soon, stored_account};
use tokio::time::Instant;
use url::Url;
use uuid::Uuid;

#[path = "fixtures/sellers.rs"]
mod sellers;

/// For a read that finds nothing.
const SHORT: Duration = Duration::from_millis(300);
/// By then the server has read what was posted for a grant once more.
const READ_AGAIN: Duration = Duration::from_secs(3);
const FIVE_MINUTES_MS: u64 = 5 * 60 * 1000;
/// No certificate lasts longer.
const TWO_YEARS_MS: u64 = 730 * 24 * 60 * 60 * 1000;

/// What the link asks Bitkit to share.
fn asked(setup: &SellerSetup) -> String {
    let link = Url::parse(setup.url()).unwrap();
    let mut query = link.query_pairs();
    let claim = query.find(|(name, _)| name == QUERY_PARAMETER).unwrap();
    claim.1.into_owned()
}

/// The only seller's record as it is stored, which is different each time it is written.
async fn envelope(world: &World) -> Vec<u8> {
    sqlx::query_scalar("SELECT credential_envelope FROM creators")
        .fetch_one(world.database.pool())
        .await
        .unwrap()
}

fn usdt_address(bytes: &[u8; 20]) -> UsdtAddress {
    let address = alloy_primitives::Address::from(bytes);
    address.to_string().try_into().unwrap()
}

#[test]
fn one_link_connects_a_seller_with_their_account() {
    run(async |world| {
        let mut seller = world.seller("seller", 3).await;
        let mut setup = world.begin(None).await;
        assert_eq!(world.setups.complete(&mut setup, SHORT).await, Ok(None));
        assert_eq!(world.stored(&seller.creator).await, None);

        let connected = world.approve(&mut seller, &mut setup).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));
        let stored = world.stored(&seller.creator).await.unwrap();
        assert_eq!(
            stored.bitcoin_account,
            Some(stored_account(&seller.account))
        );
        assert_eq!(stored.label.unwrap().len(), 16);
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_reconnect_renews_the_app_and_changes_nothing_else() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        world.set_next_address(5).await;
        let before = world.stored(&seller.creator).await;
        let app = world.assert_one_working_app().await;
        let first = world.certificate(app).await;

        let mut setup = world.begin(Some(&seller.creator)).await;
        let connected = world.approve(&mut seller, &mut setup).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));

        assert_eq!(world.stored(&seller.creator).await, before);
        assert_eq!(world.next_address().await, 5);
        let renewed = world.certificate(app).await;
        assert_ne!(renewed, first);
        assert_eq!(world.assert_one_working_app().await, app);
        assert_eq!(world.certificate(app).await, renewed);
        world.database.cleanup().await;
    });
}

#[test]
fn a_renewal_reaches_the_app_at_a_later_read() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let app = world.assert_one_working_app().await;
        let first = world.certificate(app).await;

        let mut setup = world.begin(Some(&seller.creator)).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("GET", "/feed");
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::Unavailable)
        );
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_eq!(world.certificate(app).await, first);

        assert_eq!(world.assert_one_working_app().await, app);
        assert_ne!(world.certificate(app).await, first);
        world.database.cleanup().await;
    });
}

#[test]
fn a_renewal_counts_only_once_the_app_has_read_on() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let app = world.assert_one_working_app().await;
        let first = world.certificate(app).await;

        // The Dispatch says that it has lost the account. The app's read ends there, without
        // an error. The seller gets a link all the same.
        world.lose_account(&seller, true).await;
        let mut setup = world.begin(Some(&seller.creator)).await;
        world.lose_account(&seller, false).await;
        world.answer(&mut seller, &setup).await;
        world.lose_account(&seller, true).await;
        for _ in 0..2 {
            assert_eq!(
                world.setups.complete(&mut setup, WAIT).await,
                Err(SellerSetupError::Unavailable)
            );
        }
        assert_eq!(world.certificate(app).await, first);

        world.lose_account(&seller, false).await;
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Ok(Some(seller.creator.clone()))
        );
        assert_ne!(world.certificate(app).await, first);
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

#[test]
fn a_renewal_counts_only_once_the_app_has_its_certificate() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let app = world.assert_one_working_app().await;
        let first = world.certificate(app).await;

        // The app reads its feed to the end, but the Dispatch doesn't know the approved
        // certificate yet.
        let mut setup = world.begin(Some(&seller.creator)).await;
        world.answer_unpublished(&seller, &setup, app).await;
        for _ in 0..2 {
            assert_eq!(
                world.setups.complete(&mut setup, WAIT).await,
                Err(SellerSetupError::Unavailable)
            );
        }
        assert_eq!(world.certificate(app).await, first);

        // One that the seller approved later does as well.
        world.answer(&mut seller, &setup).await;
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Ok(Some(seller.creator.clone()))
        );
        assert_ne!(world.certificate(app).await, first);
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

/// An app reads nothing with an expired certificate, but it stays the seller's.
#[test]
fn an_app_whose_certificate_has_expired_is_renewed() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let app = world.assert_one_working_app().await;
        world.dispatch.advance_ms(TWO_YEARS_MS);

        let mut setup = world.begin(Some(&seller.creator)).await;
        // The Dispatch doesn't know the approved certificate yet.
        world.answer_unpublished(&seller, &setup, app).await;
        for _ in 0..2 {
            assert_eq!(
                world.setups.complete(&mut setup, WAIT).await,
                Err(SellerSetupError::Unavailable)
            );
        }
        world.answer(&mut seller, &setup).await;
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Ok(Some(seller.creator.clone()))
        );
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

/// An app lists the seller's requests again under each new certificate.
#[test]
fn a_renewal_counts_only_once_the_app_has_listed_its_requests() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;

        let mut setup = world.begin(Some(&seller.creator)).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("GET", "/records?collection");
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::Unavailable)
        );
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Ok(Some(seller.creator.clone()))
        );
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_link_waits_while_the_app_can_not_use_its_newest_certificate() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let app = world.assert_one_working_app().await;
        let app_id = world.app_id(app).await;
        let label = world.stored(&seller.creator).await.unwrap().label.unwrap();
        let rights = [
            format!("paykit_request:{label}"),
            "paykit_settlements".to_owned(),
            "paykit_contacts".to_owned(),
        ];

        let mut setup = world.begin(Some(&seller.creator)).await;
        world.answer(&mut seller, &setup).await;
        // Right after the approval, the seller takes two rights from the app, and it can't use
        // the last one alone. Then they give it one more, which the server doesn't know: the
        // app reads its feed to the end, but keeps the certificate it has. The app could use
        // the others, but they are not what the server asked for.
        let with = |right: &str| [&rights[..], &[right.to_owned()]].concat();
        for wrong in [
            rights[..1].to_vec(),
            with("chat"),
            with("paykit_manage_contacts"),
            rights[2..].to_vec(),
            [&["paykit_request:other".to_owned()], &rights[1..]].concat(),
        ] {
            seller.set_rights(app_id, wrong).await;
            for _ in 0..2 {
                assert_eq!(
                    world.setups.complete(&mut setup, WAIT).await,
                    Err(SellerSetupError::Unavailable)
                );
            }
        }

        // With all its rights back, the app needs one more read to list its requests.
        seller.set_rights(app_id, rights.to_vec()).await;
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::Unavailable)
        );
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Ok(Some(seller.creator.clone()))
        );
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

fn keypair(seller: &SellerWallet) -> Keypair {
    Keypair::from_secret(&seller.identity.key().secret_bytes())
}

/// The seller lets the server use their Homeserver, as Bitkit does once it has posted the approval.
async fn grant(seller: &SellerWallet, link: &str) {
    let bitkit = PubkySigner::new(keypair(seller)).unwrap();
    bitkit.approve_auth(link).await.unwrap();
}

/// A grant that names the seller and the key of the link, but that `by` has signed.
fn signed_grant(seller: &SellerWallet, link: &str, by: &SellerWallet) -> String {
    let link = ApprovalLink::parse(link).unwrap();
    let claims = GrantClaims {
        iss: keypair(seller).public_key(),
        client_id: ClientId::new("paykit.server").unwrap(),
        caps: Vec::new(),
        cnf: PublicKey::try_from_z32(&pubky_id(&link.auth().client_key)).unwrap(),
        jti: GrantId::generate(),
        iat: 1,
        exp: u64::MAX,
    };
    claims.sign(&keypair(by), GRANT_JWS_TYP)
}

/// Where the grant for this link is posted. Whoever knows the link can do that.
fn grant_channel(world: &World, link: &str) -> EncryptedHttpRelayInboxChannel {
    let secret = ApprovalLink::parse(link).unwrap().auth().secret;
    EncryptedHttpRelayInboxChannel::new(world.setups.relay.clone(), secret).unwrap()
}

/// Waits until the server has dealt with the grant for this link.
async fn wait_for_grant(world: &World, link: &str) {
    let relay = grant_channel(world, link);
    let http = PubkyHttpClient::new().unwrap();
    let taken = async {
        while relay.check_ack(&http).await.unwrap() != Some(true) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(WAIT, taken).await.unwrap();
}

/// The grant that the server keeps with the seller's app.
async fn kept_grant(world: &World, seller: &SellerWallet) -> Option<(String, [u8; 32])> {
    let apps = world.setups.feeds.host().apps();
    let (app, _) = apps.app_of(&seller.creator).await.unwrap().unwrap();
    let kept = apps.homeserver_grant(app, &seller.creator).await.unwrap();
    kept.map(|kept| (kept.grant.to_string(), *kept.client_key))
}

#[test]
fn the_grant_for_a_sellers_homeserver_is_kept_until_they_remove_the_app() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        assert_eq!(kept_grant(&world, &seller).await, None);

        let mut kept = None;
        for _ in 0..2 {
            world.dispatch.advance_ms(1_000);
            let mut setup = world.begin(Some(&seller.creator)).await;
            let connected = world.approve(&mut seller, &mut setup).await;
            assert_eq!(connected, Ok(Some(seller.creator.clone())));
            assert_eq!(kept_grant(&world, &seller).await, kept);
            grant(&seller, setup.url()).await;
            wait_for_grant(&world, setup.url()).await;
            let (grant, key) = kept_grant(&world, &seller).await.unwrap();
            let claims = GrantClaims::decode(&grant).unwrap();
            assert_eq!(claims.iss.to_string(), seller.creator.to_string());
            assert_eq!(claims.cnf, Keypair::from_secret(&key).public_key());
            let asked = ApprovalLink::parse(setup.url())
                .unwrap()
                .auth()
                .caps
                .clone();
            let granted: Vec<_> = claims.caps.iter().map(ToString::to_string).collect();
            assert_eq!(granted.join(","), asked);
            let stored: Vec<u8> =
                sqlx::query_scalar("SELECT homeserver_grant_envelope FROM seller_apps")
                    .fetch_one(world.database.pool())
                    .await
                    .unwrap();
            for secret in [grant.as_bytes(), &key] {
                assert!(!stored.windows(secret.len()).any(|it| it == secret));
            }
            kept = Some((grant, key));
        }

        // Without a new one the server still has the last.
        world.dispatch.advance_ms(1_000);
        world.connect_again(&mut seller).await;
        world.assert_one_working_app().await;
        assert_eq!(kept_grant(&world, &seller).await, kept);

        seller.remove(seller.app()).await;
        let read = world.setups.feeds.read(&seller.creator).await;
        assert!(
            matches!(read, Err(SellerFeedError::ReconnectRequired)),
            "{read:?}"
        );
        assert_eq!(kept_grant(&world, &seller).await, None);
        world.database.cleanup().await;
    });
}

/// It comes last, and may never come.
#[test]
fn a_server_that_waits_for_a_grant_can_stop() {
    run(async |mut world| {
        let postgres = PostgresDependency::new(world.database.pool().clone());
        let runtime = Arc::new(Runtime::new(Arc::new(postgres), 1));
        let feeds = SellerFeeds::new(world.host()).with_runtime_for_test(Arc::clone(&runtime));
        world.setups.feeds = Arc::new(feeds);
        let mut seller = world.seller("seller", 0).await;
        let ended = async || {
            while runtime.in_flight() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };

        world.connect(&mut seller).await;
        assert_eq!(runtime.in_flight(), 1);
        // The database isn't this server's any more.
        runtime.suspend_admission();
        soon("the end without a database", ended()).await;

        runtime.grant_ownership_until(Instant::now() + 2 * WAIT);
        world.dispatch.advance_ms(1_000);
        let mut setup = world.begin(Some(&seller.creator)).await;
        let connected = world.approve(&mut seller, &mut setup).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));
        assert_eq!(runtime.in_flight(), 1);
        runtime.begin_shutdown();
        soon("the server's end", ended()).await;
        world.database.cleanup().await;
    });
}

#[test]
fn only_the_sellers_own_grant_for_their_last_approval_is_kept() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        let other = world.seller("other", 1).await;
        let mut first = world.begin(None).await;
        let connected = world.approve(&mut seller, &mut first).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));
        world.dispatch.advance_ms(1_000);
        let mut last = world.begin(Some(&seller.creator)).await;
        let connected = world.approve(&mut seller, &mut last).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));

        grant(&seller, first.url()).await;
        wait_for_grant(&world, first.url()).await;
        assert_eq!(kept_grant(&world, &seller).await, None);

        // The seller's own can still follow one that somebody else made.
        grant(&other, last.url()).await;
        tokio::time::sleep(SHORT).await;
        assert_eq!(kept_grant(&world, &seller).await, None);
        let (relay, http) = (
            grant_channel(&world, last.url()),
            PubkyHttpClient::new().unwrap(),
        );
        let mut changed = signed_grant(&seller, last.url(), &seller).into_bytes();
        let signature = changed.iter().rposition(|byte| *byte == b'.').unwrap() + 1;
        changed[signature] = if changed[signature] == b'A' {
            b'B'
        } else {
            b'A'
        };
        for forged in [
            signed_grant(&seller, last.url(), &other).into_bytes(),
            changed,
        ] {
            relay.produce(&http, &forged).await.unwrap();
            tokio::time::sleep(READ_AGAIN).await;
            assert_eq!(relay.check_ack(&http).await.unwrap(), Some(false));
            assert_eq!(kept_grant(&world, &seller).await, None);
        }
        grant(&seller, last.url()).await;
        wait_for_grant(&world, last.url()).await;
        let (grant, _) = kept_grant(&world, &seller).await.unwrap();
        let claims = GrantClaims::decode(&grant).unwrap();
        assert_eq!(claims.iss.to_string(), seller.creator.to_string());
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_who_removed_the_app_gets_a_new_one_with_the_same_label() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        world.set_next_address(5).await;
        let before = world.stored(&seller.creator).await;
        let first = world.assert_one_working_app().await;
        let removed = world.app_id(first).await;
        seller.remove(removed).await;

        let mut setup = world.begin(Some(&seller.creator)).await;
        world
            .approve(&mut seller, &mut setup)
            .await
            .unwrap()
            .unwrap();
        let second = world.assert_one_working_app().await;
        assert_ne!(second, first);
        assert_ne!(world.app_id(second).await, removed);
        assert_eq!(world.stored(&seller.creator).await, before);
        assert_eq!(world.next_address().await, 5);
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_who_removed_the_app_can_add_and_change_the_usdt_address() {
    run(async |mut world| {
        world.setups.usdt = true;
        let mut seller = world.seller("seller", 0).await;
        let creator = seller.creator.clone();
        let bitkit = world.sellers_bitkit(&mut seller).await;
        for answer in [None, Some(&[0x22; 20]), Some(&[0x33; 20])] {
            let held = world.stored(&creator).await.is_some();
            let mut setup = world.begin(held.then_some(&creator)).await;
            let url = setup.url();
            world.answer_in(&bitkit, &mut seller, url, answer).await;
            let connected = world.setups.complete(&mut setup, WAIT).await;
            assert_eq!(connected, Ok(Some(creator.clone())));
            let stored = world.stored(&creator).await.unwrap().usdt_address;
            assert_eq!(stored, answer.map(usdt_address));
            let app = world.assert_one_working_app().await;
            seller.remove(world.app_id(app).await).await;
        }
        world.database.cleanup().await;
    });
}

#[test]
fn a_removal_counts_also_while_the_dispatch_has_lost_the_account() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let first = world.assert_one_working_app().await;
        seller.remove(world.app_id(first).await).await;

        // The app learns of its removal only from the seller's homeserver.
        world.lose_account(&seller, true).await;
        let mut setup = world.begin(Some(&seller.creator)).await;
        world.lose_account(&seller, false).await;
        world
            .approve(&mut seller, &mut setup)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(world.assert_one_working_app().await, first);
        world.database.cleanup().await;
    });
}

#[test]
fn a_missing_identity_file_never_leads_to_a_second_app() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let app = world.assert_one_working_app().await;

        // Without the file the seller seems to have no app, so the link asks for a new one. The
        // approval then shows that they still have the first.
        let files = world.dispatch.files();
        files.remove(seller.identity.public(), IDENTITY_PATH);
        let mut setup = world.begin(Some(&seller.creator)).await;
        assert_eq!(
            world.approve(&mut seller, &mut setup).await,
            Err(SellerSetupError::StillConnected)
        );
        assert_eq!(world.assert_one_working_app().await, app);

        world.connect_again(&mut seller).await;
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

#[test]
fn an_approval_for_another_link_is_refused() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        let approved = world.begin(None).await;
        let mut other = world.begin(None).await;
        let answer = approve_setup_link(
            &mut seller.signer,
            seller.identity.key(),
            &world.http,
            approved.url(),
            &seller.account,
        )
        .await
        .unwrap();

        post_account(
            seller.identity.key(),
            &world.http,
            other.url(),
            &seller.account,
        )
        .await
        .unwrap();
        post_approval(&world.http, other.url(), &answer.claim)
            .await
            .unwrap();
        assert_eq!(
            world.setups.complete(&mut other, WAIT).await,
            Err(SellerSetupError::InvalidApproval)
        );
        assert_eq!(world.stored(&seller.creator).await, None);
        assert_eq!(world.apps().await, []);
        world.database.cleanup().await;
    });
}

#[test]
fn only_the_named_seller_can_approve_their_link() {
    run(async |world| {
        let seller = world.seller("seller", 0).await;
        let mut other = world.seller("other", 1).await;
        let mut setup = world.begin(Some(&seller.creator)).await;
        assert_eq!(
            world.approve(&mut other, &mut setup).await,
            Err(SellerSetupError::OtherSeller)
        );
        assert_eq!(world.stored(&seller.creator).await, None);
        assert_eq!(world.stored(&other.creator).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn a_link_connects_one_seller_once() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        let mut other = world.seller("other", 1).await;
        let mut setup = world.begin(None).await;
        let answer = approve_setup_link(
            &mut seller.signer,
            seller.identity.key(),
            &world.http,
            setup.url(),
            &seller.account,
        )
        .await
        .unwrap();
        world.dispatch.advance_ms(1_000);
        world
            .setups
            .complete(&mut setup, WAIT)
            .await
            .unwrap()
            .unwrap();
        let app = world.assert_one_working_app().await;

        post_account(
            seller.identity.key(),
            &world.http,
            setup.url(),
            &seller.account,
        )
        .await
        .unwrap();
        post_approval(&world.http, setup.url(), &answer.claim)
            .await
            .unwrap();
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::AlreadyUsed)
        );
        assert_eq!(world.assert_one_working_app().await, app);

        // The refused answers are still on the relay; the next seller's replace them.
        assert_eq!(
            world.approve(&mut other, &mut setup).await,
            Err(SellerSetupError::AlreadyUsed)
        );
        assert_eq!(world.stored(&other.creator).await, None);
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

#[test]
fn a_link_is_refused_after_five_minutes() {
    run(async |world| {
        // Nobody waits any longer for the answer to a link that has expired.
        let mut setup = world.begin(None).await;
        world.dispatch.advance_ms(FIVE_MINUTES_MS);
        let ended = tokio::time::timeout(WAIT / 2, world.setups.complete(&mut setup, WAIT));
        assert_eq!(ended.await, Ok(Err(SellerSetupError::Expired)));

        let mut seller = world.seller("seller", 0).await;
        let mut setup = world.begin(None).await;
        world.dispatch.advance_ms(FIVE_MINUTES_MS - 1_000);
        assert_eq!(
            world.approve(&mut seller, &mut setup).await,
            Err(SellerSetupError::Expired)
        );
        assert_eq!(world.stored(&seller.creator).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn an_approval_without_an_account_waits_for_it() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        // An app that knows nothing of accounts approves the link.
        let mut setup = world.begin(None).await;
        world.approve_only(&mut seller, &setup).await;
        assert_eq!(world.setups.complete(&mut setup, SHORT).await, Ok(None));
        assert_eq!(world.stored(&seller.creator).await, None);
        assert_eq!(world.apps().await, []);

        // The seller opens the same link in Bitkit, which shares the account.
        let key = seller.identity.key();
        post_account(key, &world.http, setup.url(), &seller.account)
            .await
            .unwrap();
        world.dispatch.advance_ms(1_000);
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));
        world.assert_one_working_app().await;

        // Without an account the link ends, and the seller stays unknown.
        let mut other = world.seller("other", 1).await;
        let mut setup = world.begin(None).await;
        world.approve_only(&mut other, &setup).await;
        world.dispatch.advance_ms(FIVE_MINUTES_MS);
        assert_eq!(
            world.setups.complete(&mut setup, SHORT).await,
            Err(SellerSetupError::Expired)
        );
        assert_eq!(world.stored(&other.creator).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn a_reconnect_without_the_account_changes_nothing() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let before = world.stored(&seller.creator).await;
        let app = world.assert_one_working_app().await;

        let mut setup = world.begin(Some(&seller.creator)).await;
        world.approve_only(&mut seller, &setup).await;
        assert_eq!(world.setups.complete(&mut setup, SHORT).await, Ok(None));
        world.dispatch.advance_ms(FIVE_MINUTES_MS);
        assert_eq!(
            world.setups.complete(&mut setup, SHORT).await,
            Err(SellerSetupError::Expired)
        );

        assert_eq!(world.stored(&seller.creator).await, before);
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

/// The seller's Bitkit still has the app of such a try, and takes no second one under its label.
#[test]
fn a_try_that_came_to_nothing_does_not_stop_the_next_one() {
    run(async |world| {
        let other = world.seller("other", 1).await;
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let before = world.stored(&seller.creator).await;
        seller.remove(seller.app()).await;

        // No account comes, then one that somebody else has signed.
        let mut expired = world.begin(Some(&seller.creator)).await;
        world.approve_only(&mut seller, &expired).await;
        let tried = seller.app();
        assert_eq!(world.setups.complete(&mut expired, SHORT).await, Ok(None));
        world.dispatch.advance_ms(FIVE_MINUTES_MS);
        let late = world.setups.complete(&mut expired, SHORT).await;
        assert_eq!(late, Err(SellerSetupError::Expired));
        let mut refused = world.begin(Some(&seller.creator)).await;
        let signer = other.identity.key();
        post_account(signer, &world.http, refused.url(), &other.account)
            .await
            .unwrap();
        world.approve_only(&mut seller, &refused).await;
        world.dispatch.advance_ms(1_000);
        let refused = world.setups.complete(&mut refused, WAIT).await;
        assert_eq!(refused, Err(SellerSetupError::InvalidAccount));
        assert_eq!(world.stored(&seller.creator).await, before);

        seller.account = account(1);
        world.connect_again(&mut seller).await;
        world.assert_one_working_app().await;
        assert_eq!(seller.app(), tried);
        let stored = world.stored(&seller.creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(1))));

        // An app that the seller has removed after the try is over for good.
        seller.remove(seller.app()).await;
        let mut setup = world.begin(Some(&seller.creator)).await;
        world.approve_only(&mut seller, &setup).await;
        world.dispatch.advance_ms(1_000);
        assert_eq!(world.setups.complete(&mut setup, SHORT).await, Ok(None));
        let tried = seller.app();
        seller.remove(tried).await;
        world.connect_again(&mut seller).await;
        world.assert_one_working_app().await;
        assert_ne!(seller.app(), tried);
        world.database.cleanup().await;
    });
}

#[test]
fn the_account_has_to_come_from_the_seller_who_approves() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        let other = world.seller("other", 1).await;
        let mut setup = world.begin(None).await;
        world.approve_only(&mut seller, &setup).await;
        let key = other.identity.key();
        post_account(key, &world.http, setup.url(), &other.account)
            .await
            .unwrap();
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::InvalidAccount)
        );
        assert_eq!(world.stored(&seller.creator).await, None);
        world.database.cleanup().await;
    });
}

#[test]
fn bitkit_shares_the_account_with_its_own_key() {
    run(async |world| {
        // Bitkit approves the shop itself, once it has sent the account. An answer that got
        // lost makes it send the same message again.
        let mut seller = world.seller("seller", 0).await;
        let bitkit = world.sellers_bitkit(&mut seller).await;
        let mut setup = world.begin(None).await;
        let message = signed_account(bitkit.app(), setup.url(), &seller.account, None).unwrap();
        for _ in 0..2 {
            post_message(&world.http, setup.url(), &message)
                .await
                .unwrap();
        }
        assert_eq!(world.setups.complete(&mut setup, SHORT).await, Ok(None));
        world.approve_only(&mut seller, &setup).await;
        world.dispatch.advance_ms(1_000);
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));
        let before = world.stored(&seller.creator).await.unwrap();
        assert_eq!(
            before.bitcoin_account,
            Some(stored_account(&seller.account))
        );
        let app = world.assert_one_working_app().await;

        // Nor does it matter if the same message comes once more afterwards.
        post_message(&world.http, setup.url(), &message)
            .await
            .unwrap();
        assert_eq!(
            world.setups.complete(&mut setup, SHORT).await,
            Err(SellerSetupError::AlreadyUsed)
        );
        world.dispatch.advance_ms(1_000);
        let mut setup = world.begin(Some(&seller.creator)).await;
        let message = signed_account(bitkit.app(), setup.url(), &seller.account, None).unwrap();
        world.approve_only(&mut seller, &setup).await;
        post_message(&world.http, setup.url(), &message)
            .await
            .unwrap();
        world.dispatch.advance_ms(1_000);
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));
        assert_eq!(world.stored(&seller.creator).await, Some(before));
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

#[test]
fn bitkit_shares_the_account_after_another_app_approved_the_shop() {
    run(async |mut world| {
        let mut seller = world.seller("seller", 0).await;
        let bitkit = world.sellers_bitkit(&mut seller).await;
        let mut setup = world.begin(None).await;
        world.approve_only(&mut seller, &setup).await;
        assert_eq!(world.setups.complete(&mut setup, SHORT).await, Ok(None));
        assert_eq!(world.stored(&seller.creator).await, None);

        // This link didn't ask for the USDT address, so the server keeps nothing of it.
        world.setups.usdt = true;
        let usdt = Some(&[0x22; 20]);
        let message = signed_account(bitkit.app(), setup.url(), &seller.account, usdt).unwrap();
        post_message(&world.http, setup.url(), &message)
            .await
            .unwrap();
        world.dispatch.advance_ms(1_000);
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(seller.creator.clone())));
        let stored = world.stored(&seller.creator).await.unwrap();
        assert_eq!(
            stored.bitcoin_account,
            Some(stored_account(&seller.account))
        );
        assert_eq!(stored.usdt_address, None);
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

#[test]
fn the_link_asks_for_the_usdt_address_and_the_seller_decides() {
    run(async |mut world| {
        let mut seller = world.seller("seller", 0).await;
        let creator = seller.creator.clone();
        let bitkit = world.sellers_bitkit(&mut seller).await;
        assert_eq!(asked(&world.begin(None).await), "watch-only-account-v1");
        world.setups.usdt = true;
        let mut setup = world.begin(None).await;
        assert_eq!(asked(&setup), "watch-only-account-v1.usdt-address-v1");
        world
            .answer_in(&bitkit, &mut seller, setup.url(), None)
            .await;
        let connected = world.setups.complete(&mut setup, WAIT).await;
        assert_eq!(connected, Ok(Some(creator.clone())));
        let without = world.stored(&creator).await.unwrap();
        assert_eq!(without.usdt_address, None);
        let app = world.assert_one_working_app().await;

        // They can share it later. From then on it stays, also if they leave it out again.
        let with = Seller {
            usdt_address: Some(usdt_address(&[0x22; 20])),
            ..without
        };
        for (shared, is_new) in [
            (Some(&[0x22; 20]), true),
            (None, false),
            (Some(&[0x22; 20]), false),
        ] {
            let before = envelope(&world).await;
            let mut setup = world.begin(Some(&creator)).await;
            world
                .answer_in(&bitkit, &mut seller, setup.url(), shared)
                .await;
            let connected = world.setups.complete(&mut setup, WAIT).await;
            assert_eq!(connected, Ok(Some(creator.clone())));
            assert_eq!(world.stored(&creator).await.as_ref(), Some(&with));
            // Nothing is written if nothing is new.
            assert_eq!(envelope(&world).await != before, is_new);
            assert_eq!(world.assert_one_working_app().await, app);
        }

        world.database.cleanup().await;
    });
}

#[test]
fn an_account_that_bitkit_did_not_sign_for_this_link_is_refused() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        let bitkit = world.sellers_bitkit(&mut seller).await;
        let mut other = world.seller("other", 1).await;
        let others = world.sellers_bitkit(&mut other).await;

        let earlier = world.begin(None).await;
        let used = signed_account(bitkit.app(), earlier.url(), &seller.account, None).unwrap();
        let mut second = world.begin(None).await;
        let mut third = world.begin(None).await;
        let foreign = signed_account(others.app(), third.url(), &other.account, None).unwrap();
        for (setup, message) in [(&mut second, used), (&mut third, foreign)] {
            world.approve_only(&mut seller, setup).await;
            post_message(&world.http, setup.url(), &message)
                .await
                .unwrap();
            world.dispatch.advance_ms(1_000);
            assert_eq!(
                world.setups.complete(setup, WAIT).await,
                Err(SellerSetupError::InvalidAccount)
            );
        }

        // The seller removes this Bitkit before they approve the shop in another app.
        let mut setup = world.begin(None).await;
        let message = signed_account(bitkit.app(), setup.url(), &seller.account, None).unwrap();
        seller.remove(bitkit.app().cert().app_id()).await;
        world.approve_only(&mut seller, &setup).await;
        post_message(&world.http, setup.url(), &message)
            .await
            .unwrap();
        world.dispatch.advance_ms(1_000);
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::InvalidAccount)
        );

        // Five minutes after the link was made, the right message is too late as well.
        let mut setup = world.begin(None).await;
        world.approve_only(&mut other, &setup).await;
        assert_eq!(world.setups.complete(&mut setup, SHORT).await, Ok(None));
        world.dispatch.advance_ms(FIVE_MINUTES_MS);
        let message = signed_account(others.app(), setup.url(), &other.account, None).unwrap();
        post_message(&world.http, setup.url(), &message)
            .await
            .unwrap();
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::Expired)
        );
        assert_eq!(world.stored(&seller.creator).await, None);
        assert_eq!(world.stored(&other.creator).await, None);
        assert_eq!(world.apps().await, []);
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_from_v01_keeps_the_account_and_the_address_counter() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        let usdt = usdt_address(&[0x22; 20]);
        world.add_seller_with_usdt(&seller, usdt.as_str()).await;
        world.set_next_address(7).await;

        let mut setup = world.begin(Some(&seller.creator)).await;
        world
            .approve(&mut seller, &mut setup)
            .await
            .unwrap()
            .unwrap();
        let stored = world.stored(&seller.creator).await.unwrap();
        assert_eq!(stored.bitcoin_account, Some(stored_account(&account(0))));
        assert_eq!(stored.usdt_address, Some(usdt));
        assert!(stored.label.is_some());
        assert_eq!(world.next_address().await, 7);
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_connected_seller_keeps_their_label() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let before = world.stored(&seller.creator).await;
        let app = world.assert_one_working_app().await;

        // A link for whoever approves it has a label of its own.
        let mut setup = world.begin(None).await;
        assert_eq!(
            world.approve(&mut seller, &mut setup).await,
            Err(SellerSetupError::OtherBinding)
        );
        // So that the server can lead them to a reconnect.
        assert_eq!(setup.approved_by(), Some(&seller.creator));
        assert_eq!(world.stored(&seller.creator).await, before);
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

#[test]
fn a_second_call_goes_on_after_a_failure() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        let mut setup = world.begin(None).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("GET", "/feed");
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::Unavailable)
        );
        // The approval is recorded, so it no longer matters when the link expires.
        world.dispatch.advance_ms(FIVE_MINUTES_MS);
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Ok(Some(seller.creator.clone()))
        );
        world.assert_one_working_app().await;
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::AlreadyUsed)
        );
        world.database.cleanup().await;
    });
}

#[test]
fn an_approval_waits_until_the_server_has_its_database_again() {
    run(async |mut world| {
        let postgres = PostgresDependency::new(world.database.pool().clone());
        let runtime = Arc::new(Runtime::new(Arc::new(postgres), 1));
        let feeds = SellerFeeds::new(world.host()).with_runtime_for_test(Arc::clone(&runtime));
        world.setups.feeds = Arc::new(feeds);
        let mut seller = world.seller("seller", 0).await;
        let mut setup = world.begin(None).await;
        world.answer(&mut seller, &setup).await;

        runtime.suspend_admission();
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::Unavailable)
        );
        assert!(world.apps().await.is_empty());

        runtime.grant_ownership_until(Instant::now() + Duration::from_secs(60));
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Ok(Some(seller.creator.clone()))
        );
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_accepted_approval_is_finished_after_a_failure() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        // The new app's first read doesn't reach the Dispatch.
        let mut setup = world.begin(None).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("GET", "/feed");
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::Unavailable)
        );
        assert_eq!(world.dispatch.faults_left(), 0);
        assert_eq!(world.apps().await.len(), 1);
        let restarted = world.host();
        let restarted = Arc::new(SellerFeeds::new(restarted));
        assert_eq!(restarted.resume().await.unwrap(), 0);
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

/// The server may not hear that its first try was stored.
#[test]
fn an_approval_that_is_stored_already_is_accepted_again() {
    run(async |world| {
        let seller = world.seller("seller", 0).await;
        let apps = world.setups.feeds.host().apps();
        let first = approved(&seller, None);
        for _ in 0..2 {
            apps.accept(&first).await.unwrap();
        }

        let second = approved(&seller, Some(first.id));
        for _ in 0..2 {
            apps.accept(&second).await.unwrap();
        }
        assert_eq!(apps.accept(&first).await, Err(PersistenceError::Conflict));
        assert_eq!(world.apps().await, [(second.id, "approved".to_owned())]);
        world.database.cleanup().await;
    });
}

/// An approval of a new app in place of the `earlier` one, which nobody has signed.
fn approved(seller: &SellerWallet, earlier: Option<Uuid>) -> ApprovedApp {
    let keys = AppKeys::generate().unwrap();
    let auth = AuthRequest {
        client_id: "app.paykit.server".into(),
        client_key: [1; 32],
        caps: format!("{}:rw", app_record_path(&keys.app_id_bytes())),
        secret: [2; 32],
    };
    let request = AppRequestBody::new(&keys, vec!["paykit_contacts".into()], &auth);
    ApprovedApp {
        usdt_address: None,
        id: Uuid::new_v4(),
        earlier,
        creator: seller.creator.clone(),
        label: "label".into(),
        bitcoin_account: Some(stored_account(&seller.account)),
        join: JoinRequest {
            identity: identity_key(&seller.creator).unwrap(),
            request: AppRequest::sign(&keys, request).unwrap(),
            keys,
            approval: Vec::new(),
        },
        certified_at: 0,
    }
}

#[test]
fn an_app_whose_dispatch_hangs_holds_up_no_other() {
    run(async |world| {
        for (index, name) in ["first", "second"].into_iter().enumerate() {
            let mut seller = world.seller(name, index as u32).await;
            let mut setup = world.begin(None).await;
            world.answer(&mut seller, &setup).await;
            world.dispatch.unreachable("GET", "/feed");
            assert_eq!(
                world.setups.complete(&mut setup, WAIT).await,
                Err(SellerSetupError::Unavailable)
            );
        }
        world.dispatch.hold_back_next("GET", "/feed");
        let restarted = world.host();
        let restarted = Arc::new(SellerFeeds::new(restarted));
        let resumed = tokio::time::timeout(Duration::from_secs(60), restarted.resume());
        assert_eq!(resumed.await.unwrap().unwrap(), 1);
        let stages: Vec<_> = world.apps().await.into_iter().map(|app| app.1).collect();
        assert_eq!(stages, ["approved", "ready"]);
        world.dispatch.let_go();
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_whose_approval_expired_before_the_app_joined_connects_again() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        // The app's record, with which it joins, doesn't reach the Dispatch.
        let mut setup = world.begin(None).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("POST", "/ops");
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::Unavailable)
        );
        assert_eq!(world.dispatch.faults_left(), 0);
        let [(app, _)] = world.apps().await[..] else {
            panic!("one app");
        };
        world.dispatch.advance_ms(TWO_YEARS_MS);

        world.begin(Some(&seller.creator)).await;
        let app_id = world.app_id(app).await;
        seller.remove(app_id).await;
        let mut setup = world.begin(Some(&seller.creator)).await;
        world
            .approve(&mut seller, &mut setup)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(world.assert_one_working_app().await, app);

        // The same with a new app that waits for an account.
        seller.remove(seller.app()).await;
        let mut setup = world.begin(Some(&seller.creator)).await;
        world.approve_only(&mut seller, &setup).await;
        world.dispatch.advance_ms(1_000);
        assert_eq!(world.setups.complete(&mut setup, SHORT).await, Ok(None));
        let tried = seller.app();
        world.dispatch.advance_ms(TWO_YEARS_MS);
        world.begin(Some(&seller.creator)).await;
        seller.remove(tried).await;
        world.connect_again(&mut seller).await;
        assert_ne!(seller.app(), tried);
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

#[test]
fn an_app_joins_before_it_is_renewed() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        // The app's record, with which it joins, doesn't reach the Dispatch.
        let mut setup = world.begin(None).await;
        world.answer(&mut seller, &setup).await;
        world.dispatch.unreachable("POST", "/ops");
        assert_eq!(
            world.setups.complete(&mut setup, WAIT).await,
            Err(SellerSetupError::Unavailable)
        );
        assert_eq!(world.dispatch.faults_left(), 0);
        let [(app, stage)] = world.apps().await.try_into().unwrap();
        assert_eq!(stage, "approved");

        let mut setup = world.begin(Some(&seller.creator)).await;
        world
            .approve(&mut seller, &mut setup)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

#[test]
fn a_seller_can_remove_an_app_that_was_about_to_join() {
    removed_before_it_joins(async |world, seller, setup| {
        world.dispatch.unreachable("POST", "/ops");
        let failed = world.setups.complete(setup, WAIT).await;
        assert_eq!(failed, Err(SellerSetupError::Unavailable));
        assert_eq!(world.dispatch.faults_left(), 0);
        seller.remove(seller.app()).await;
    });
}

#[test]
fn a_seller_can_remove_an_app_before_the_server_knows_it() {
    removed_before_it_joins(async |world, seller, setup| {
        seller.remove(seller.app()).await;
        // Trying again can't help, so the seller has to start with a new link.
        for _ in 0..2 {
            let failed = world.setups.complete(setup, WAIT).await;
            assert_eq!(failed, Err(SellerSetupError::AlreadyUsed));
        }
    });
}

fn removed_before_it_joins(
    remove: impl AsyncFnOnce(&World, &mut SellerWallet, &mut SellerSetup) + Send + 'static,
) {
    run(async move |world| {
        let mut seller = world.seller("seller", 0).await;
        let mut setup = world.begin(None).await;
        world.answer(&mut seller, &setup).await;
        remove(&world, &mut seller, &mut setup).await;
        let label = world.stored(&seller.creator).await.unwrap().label;
        let first = world.apps().await[0].0;

        let mut setup = world.begin(Some(&seller.creator)).await;
        world
            .approve(&mut seller, &mut setup)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(world.assert_one_working_app().await, first);
        let stored = world.stored(&seller.creator).await.unwrap();
        assert_eq!(stored.label, label);
        world.database.cleanup().await;
    });
}

#[test]
fn an_approval_that_the_server_missed_does_not_stop_the_next_one() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        for creator in [None, Some(seller.creator.clone())] {
            // The server stops before it picks this one up, and forgets the link.
            let missed = world.begin(creator.as_ref()).await;
            world.answer(&mut seller, &missed).await;
            drop(missed);

            let mut setup = world.begin(creator.as_ref()).await;
            assert_eq!(
                world.approve(&mut seller, &mut setup).await,
                Ok(Some(seller.creator.clone()))
            );
            world.assert_one_working_app().await;
        }
        world.database.cleanup().await;
    });
}
