//! The setup addresses on Paykit v0.2, with the requests that the apps around the server send.

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::ConnectInfo,
    http::{Method, Request, StatusCode},
};
use paykit_server::{
    application::setup_status::{AcceptedAsset, SetupStatus},
    domain::{invoice::CriterionAsset, locks::CreatorPubky},
    http::setup::setup_router,
    seller_connections::{SellerConnections, seller_status},
    seller_setup::SellerSetups,
    setup::{SetupLimits, SetupService, SystemClock},
};
use paykit_server_e2e::bitkit::approve_setup_link;
use pubky_dispatch_core::records::IDENTITY_PATH;
use sellers::{SellerWallet, World, run};
use serde_json::{Value, json};
use tower::ServiceExt;

#[path = "fixtures/sellers.rs"]
mod sellers;

/// Pubky App sends `window.location.origin` and a random UUID.
const PUBKY_APP_QUERY: &str =
    "return_to=https%3A%2F%2Fpubky.app&state=0b9f1c5e-6a55-4a0e-9d0c-3f1f1d2b7c11";
const SHOP_QUERY: &str =
    "return_to=https%3A%2F%2Fshop.example%2Fmarketplace%2Fsettings&state=opaque-state";

fn routes(world: &World) -> Router {
    let setups = SellerSetups {
        feeds: Arc::clone(&world.setups.feeds),
        client_id: world.setups.client_id.clone(),
        relay: world.setups.relay.clone(),
        network: world.setups.network.clone(),
        usdt: world.setups.usdt,
        http: world.http.clone(),
        companion: Arc::clone(&world.setups.companion),
    };
    setup_router(SetupService::with_poll_timeout(
        vec!["https://pubky.app".into(), "https://shop.example".into()],
        Arc::new(SellerConnections::new(setups)),
        Arc::new(SystemClock::default()),
        SetupLimits {
            max_polls_per_flow: 2,
            max_polls: 200,
            setup_per_ip_per_minute: 100,
            creator_held_per_ip_per_minute: 600,
            max_pending_setup_flows: 100,
        },
        Duration::from_secs(5),
    ))
}

async fn send(routes: &Router, method: Method, address: &str) -> (StatusCode, String) {
    let peer = SocketAddr::from((Ipv4Addr::LOCALHOST, 12345));
    let request = Request::builder()
        .method(method)
        .uri(address)
        .extension(ConnectInfo(peer))
        .body(Body::empty())
        .unwrap();
    let response = routes.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

async fn get_json(routes: &Router, address: &str) -> (StatusCode, Value) {
    let (status, body) = send(routes, Method::GET, address).await;
    (status, serde_json::from_str(&body).unwrap())
}

/// The setup page: what its script knows and the link it shows.
struct Page {
    flow: String,
    link: String,
    state: String,
    origin: String,
}

async fn open_page(routes: &Router, address: &str) -> Page {
    let (status, html) = send(routes, Method::GET, address).await;
    assert_eq!(status, StatusCode::OK, "{html}");
    assert!(html.contains("postMessage({type:'paykit-setup-ready',state},targetOrigin)"));
    let constant = |name: &str| {
        let after = html.split_once(&format!("const {name}=")).unwrap().1;
        let literal = after.split_once(';').unwrap().0;
        serde_json::from_str::<String>(literal).unwrap()
    };
    let shown = html.split_once("data-url=\"").unwrap().1;
    Page {
        flow: constant("flowId"),
        link: shown.split_once('"').unwrap().0.replace("&amp;", "&"),
        state: constant("state"),
        origin: constant("targetOrigin"),
    }
}

/// The seller approves the link of a page in Bitkit.
async fn approve(world: &World, seller: &mut SellerWallet, page: &Page) {
    approve_setup_link(
        &mut seller.signer,
        seller.identity.key(),
        &world.http,
        &page.link,
        &seller.account,
    )
    .await
    .unwrap();
    world.dispatch.advance_ms(1_000);
}

/// The page asks for the outcome.
async fn outcome(routes: &Router, page: &Page) -> (StatusCode, Value) {
    let address = format!("/setup/{}/complete", page.flow);
    let (status, body) = send(routes, Method::POST, &address).await;
    (status, serde_json::from_str(&body).unwrap())
}

fn completed() -> (StatusCode, Value) {
    (StatusCode::OK, json!({"status": "complete"}))
}

/// Pubky App's server: `url.searchParams.set('creator', …)` on `/setup/creator-held`.
async fn held(routes: &Router, creator: &CreatorPubky) -> (StatusCode, Value) {
    get_json(routes, &format!("/setup/creator-held?creator={creator}")).await
}

/// Pubky App's frame for a creator that the server holds.
fn pubky_app_reconnect(creator: &CreatorPubky) -> String {
    format!("/setup/reconnect?creator={creator}&{PUBKY_APP_QUERY}")
}

fn shop_setup(creator: &CreatorPubky) -> String {
    format!("/setup?creator={creator}&{SHOP_QUERY}")
}

#[test]
fn pubky_app_learns_whether_the_server_holds_a_creator() {
    run(async |world| {
        let routes = routes(&world);
        let mut seller = world.seller("seller", 0).await;
        let earlier = world.seller("earlier", 1).await;
        world.add_v01_seller(&earlier).await;
        let answer = |held: bool| (StatusCode::OK, json!({"held": held}));

        assert_eq!(held(&routes, &seller.creator).await, answer(false));
        world.connect(&mut seller).await;
        assert_eq!(held(&routes, &seller.creator).await, answer(true));
        assert_eq!(held(&routes, &earlier.creator).await, answer(true));

        world.database.pool().close().await;
        assert_eq!(
            held(&routes, &seller.creator).await,
            (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "unavailable"})
            )
        );
        world.database.cleanup().await;
    });
}

#[test]
fn pubky_app_reconnects_a_creator_that_the_server_holds() {
    run(async |mut world| {
        let routes = routes(&world);
        let mut seller = world.seller("seller", 0).await;
        let reconnect = pubky_app_reconnect(&seller.creator);
        assert_eq!(
            get_json(&routes, &reconnect).await,
            (StatusCode::BAD_REQUEST, json!({"error": "invalid_request"}))
        );

        // Pubky App opens the first setup without the creator.
        let page = open_page(&routes, &format!("/setup?{PUBKY_APP_QUERY}")).await;
        approve(&world, &mut seller, &page).await;
        assert_eq!(outcome(&routes, &page).await, completed());
        let app = world.assert_one_working_app().await;
        let before = world.stored(&seller.creator).await;
        let first = world.certificate(app).await;

        let page = open_page(&routes, &reconnect).await;
        assert_eq!(page.state, "0b9f1c5e-6a55-4a0e-9d0c-3f1f1d2b7c11");
        assert_eq!(page.origin, "https://pubky.app");
        approve(&world, &mut seller, &page).await;
        assert_eq!(outcome(&routes, &page).await, completed());
        assert_eq!(world.assert_one_working_app().await, app);
        assert_ne!(world.certificate(app).await, first);
        assert_eq!(world.stored(&seller.creator).await, before);

        for usdt in [false, true] {
            world.setups.usdt = usdt;
            let routes = self::routes(&world);
            let for_usdt = format!("{reconnect}&asset=USDT");
            let (status, _) = send(&routes, Method::GET, &for_usdt).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{usdt}");
        }
        world.database.cleanup().await;
    });
}

#[test]
fn pubky_app_reconnects_a_creator_from_paykit_v01() {
    run(async |world| {
        let routes = routes(&world);
        let mut seller = world.seller("seller", 0).await;
        world.add_v01_seller(&seller).await;
        let page = open_page(&routes, &pubky_app_reconnect(&seller.creator)).await;
        approve(&world, &mut seller, &page).await;
        assert_eq!(outcome(&routes, &page).await, completed());
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

#[test]
fn the_shop_sets_a_seller_up_and_reconnects_them_on_one_address() {
    run(async |world| {
        let routes = routes(&world);
        let mut seller = world.seller("seller", 0).await;
        let mut other = world.seller("other", 1).await;
        let address = shop_setup(&seller.creator);

        let page = open_page(&routes, &address).await;
        approve(&world, &mut other, &page).await;
        let refused = (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({"error": "setup_failed"}),
        );
        assert_eq!(outcome(&routes, &page).await, refused);
        assert_eq!(world.apps().await, []);

        let page = open_page(&routes, &address).await;
        assert_eq!(page.origin, "https://shop.example");
        approve(&world, &mut seller, &page).await;
        assert_eq!(outcome(&routes, &page).await, completed());
        let app = world.assert_one_working_app().await;

        let page = open_page(&routes, &address).await;
        approve(&world, &mut seller, &page).await;
        assert_eq!(outcome(&routes, &page).await, completed());
        assert_eq!(world.assert_one_working_app().await, app);
        world.database.cleanup().await;
    });
}

#[test]
fn a_known_seller_who_approves_a_link_for_anyone_is_led_to_a_reconnect() {
    run(async |world| {
        let routes = routes(&world);
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let app = world.assert_one_working_app().await;
        let before = world.stored(&seller.creator).await;

        let page = open_page(&routes, &format!("/setup?{PUBKY_APP_QUERY}")).await;
        approve(&world, &mut seller, &page).await;
        let creator = seller.creator.to_string();
        assert_eq!(
            outcome(&routes, &page).await,
            (
                StatusCode::CONFLICT,
                json!({"error": "reconnect_required", "creator": creator})
            )
        );
        assert_eq!(world.stored(&seller.creator).await, before);

        // The page goes on with the origin and the state it already has.
        let next = format!("/setup?creator={creator}&{PUBKY_APP_QUERY}");
        let page = open_page(&routes, &next).await;
        approve(&world, &mut seller, &page).await;
        assert_eq!(outcome(&routes, &page).await, completed());
        assert_eq!(world.assert_one_working_app().await, app);
        assert_eq!(world.stored(&seller.creator).await, before);
        world.database.cleanup().await;
    });
}

#[test]
fn a_known_seller_s_page_waits_for_their_identity_file() {
    run(async |world| {
        let routes = routes(&world);
        let mut seller = world.seller("seller", 0).await;
        world.connect(&mut seller).await;
        let address = shop_setup(&seller.creator);
        let unavailable = (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "unavailable"}),
        );

        // Neither a Homeserver that is down nor a broken file says that the seller has removed
        // the app.
        let files = world.dispatch.files();
        files.set_down(true);
        assert_eq!(get_json(&routes, &address).await, unavailable);
        files.set_down(false);
        let identity = seller.identity.public();
        let file = files.file(identity, IDENTITY_PATH).unwrap();
        files.put(identity, IDENTITY_PATH, b"{}".to_vec());
        assert_eq!(get_json(&routes, &address).await, unavailable);

        files.put(identity, IDENTITY_PATH, file);
        open_page(&routes, &address).await;
        world.database.cleanup().await;
    });
}

#[test]
fn a_setup_goes_on_after_a_failure_once_the_approval_is_recorded() {
    run(async |world| {
        let routes = routes(&world);
        let mut seller = world.seller("seller", 0).await;
        let page = open_page(&routes, &shop_setup(&seller.creator)).await;
        approve(&world, &mut seller, &page).await;
        world.dispatch.unreachable("GET", "/feed");
        assert_eq!(outcome(&routes, &page).await, completed());
        assert_eq!(world.dispatch.faults_left(), 0);
        world.assert_one_working_app().await;
        world.database.cleanup().await;
    });
}

#[test]
fn the_status_tells_a_new_seller_from_one_who_has_to_reconnect() {
    run(async |world| {
        let mut seller = world.seller("seller", 0).await;
        let earlier = world.seller("earlier", 1).await;
        world.add_v01_seller(&earlier).await;
        let status = seller_status(Arc::clone(&world.setups.feeds), false);
        let bitcoin = AcceptedAsset::Btc;

        assert_eq!(
            status.status(&seller.creator).await,
            SetupStatus::SetupRequired
        );
        assert_eq!(
            status.status(&earlier.creator).await,
            SetupStatus::ReconnectRequired
        );
        for creator in [&seller.creator, &earlier.creator] {
            let answer = status.status_for_accepted_asset(creator, bitcoin).await;
            assert_eq!(answer, SetupStatus::SetupRequired);
        }

        // Approved, but the app hasn't joined yet.
        let mut setup = world.begin(None).await;
        world.dispatch.unreachable("POST", "/ops");
        world.approve(&mut seller, &mut setup).await.unwrap_err();
        assert_eq!(
            status.status(&seller.creator).await,
            SetupStatus::Unavailable
        );
        assert_eq!(world.setups.feeds.resume().await.unwrap(), 0);
        assert_eq!(status.status(&seller.creator).await, SetupStatus::Ready);
        for (asset, accepted, expected) in [
            (CriterionAsset::Usd, bitcoin, SetupStatus::Ready),
            (
                CriterionAsset::Usd,
                AcceptedAsset::Usdt,
                SetupStatus::SetupRequired,
            ),
        ] {
            let answer = status
                .status_for_asset_and_accepted_asset(&seller.creator, asset, accepted)
                .await;
            assert_eq!(answer, expected);
        }

        world.database.pool().close().await;
        assert_eq!(
            status.status(&seller.creator).await,
            SetupStatus::Unavailable
        );
        world.database.cleanup().await;
    });
}
