use std::{
    any::Any,
    collections::VecDeque,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use axum::{
    body::{Body, to_bytes},
    extract::ConnectInfo,
    http::{Method, Request, StatusCode},
    response::Response,
};

use bitcoin::{
    Network,
    bip32::{ChildNumber, Xpriv, Xpub},
    secp256k1::Secp256k1,
};
use ed25519_dalek::SigningKey;
use paykit_server::{
    bitkit_claim::LOCAL_DEMO_CAPABILITIES,
    bitkit_setup::append_bitkit_claim,
    config::{BitcoinNetwork, PAYKIT_CLIENT_ID},
    http::setup::{setup_router, setup_router_with_trusted_proxy_hops},
    real_setup::validate_xpub,
    setup::{
        BeginError, Completion, ManualClock, PollResult, ReconnectScope, SetupAttempt,
        SetupCompleter, SetupLimits, SetupService, StartedSetup,
    },
};
use tokio::sync::{Mutex, Notify, Semaphore};
use tower::ServiceExt;
use tracing::{Event, Subscriber, instrument::WithSubscriber};
use tracing_subscriber::{Layer, layer::Context, prelude::*};

fn account_xpub(network: Network, coin_type: u32, account_index: u32) -> Xpub {
    let secp = Secp256k1::new();
    let account = Xpriv::new_master(network, &[42; 32])
        .unwrap()
        .derive_priv(
            &secp,
            &[
                ChildNumber::from_hardened_idx(84).unwrap(),
                ChildNumber::from_hardened_idx(coin_type).unwrap(),
                ChildNumber::from_hardened_idx(account_index).unwrap(),
            ],
        )
        .unwrap();
    Xpub::from_priv(&secp, &account)
}

#[test]
fn setup_claim_accepts_only_a_usable_canonical_bip84_account_xpub() {
    let xpub = account_xpub(Network::Bitcoin, 0, 7);

    let canonical =
        validate_xpub(&xpub.encode(), 7, &BitcoinNetwork::Mainnet).expect("valid account claim");

    assert_eq!(canonical, xpub.to_string());
    assert!(
        paykit_server::application::create_invoice::derive_bip84_p2wpkh_address(
            &canonical,
            7,
            &BitcoinNetwork::Mainnet,
            0,
        )
        .is_ok(),
        "claim validation must cover external-chain child-zero address derivation"
    );
}

#[test]
fn setup_claim_rejects_xpub_for_the_wrong_configured_network() {
    let testnet = account_xpub(Network::Testnet, 1, 0);
    assert!(validate_xpub(&testnet.encode(), 0, &BitcoinNetwork::Mainnet).is_err());

    let mainnet = account_xpub(Network::Bitcoin, 0, 0);
    assert!(validate_xpub(&mainnet.encode(), 0, &BitcoinNetwork::Testnet).is_err());
}

#[test]
fn setup_claim_rejects_non_account_depth_xpub() {
    let secp = Secp256k1::new();
    let master = Xpriv::new_master(Network::Bitcoin, &[42; 32]).unwrap();
    let master_xpub = Xpub::from_priv(&secp, &master);

    assert!(validate_xpub(&master_xpub.encode(), 0, &BitcoinNetwork::Mainnet).is_err());
}

#[test]
fn setup_claim_rejects_account_xpub_for_a_different_hardened_account_index() {
    let account_one = account_xpub(Network::Bitcoin, 0, 1);

    assert!(validate_xpub(&account_one.encode(), 0, &BitcoinNetwork::Mainnet).is_err());
}

#[test]
fn setup_claim_rejects_malformed_public_key_bytes() {
    let mut malformed = account_xpub(Network::Bitcoin, 0, 0).encode();
    malformed[45..78].fill(0);

    assert!(validate_xpub(&malformed, 0, &BitcoinNetwork::Mainnet).is_err());
}

struct MockCompleter {
    calls: AtomicUsize,
    results: Mutex<VecDeque<Completion>>,
}

impl MockCompleter {
    fn new(results: impl IntoIterator<Item = Completion>) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            results: Mutex::new(results.into_iter().collect()),
        }
    }
}

struct MockAttempt;
impl SetupAttempt for MockAttempt {
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
}

struct InstructionCompleter;

struct ReconnectCompleter(paykit_server::domain::locks::CreatorPubky);

struct PresenceCompleter {
    result: Result<bool, Completion>,
    presence_calls: AtomicUsize,
    start_calls: AtomicUsize,
}

#[async_trait]
impl SetupCompleter for PresenceCompleter {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        self.start_calls.fetch_add(1, Ordering::SeqCst);
        Ok(StartedSetup::new(
            "pubkyauth://signin?secret=presence-test".to_owned(),
            Box::new(MockAttempt),
        ))
    }

    async fn creator_held(
        &self,
        _creator: &paykit_server::domain::locks::CreatorPubky,
    ) -> Result<bool, Completion> {
        self.presence_calls.fetch_add(1, Ordering::SeqCst);
        self.result.clone()
    }

    async fn complete(&self, _: Box<dyn SetupAttempt>) -> Completion {
        Completion::DurableSuccess
    }
}

/// Starts setups for anyone and for the creator it knows.
struct KnownCreatorCompleter(paykit_server::domain::locks::CreatorPubky);

#[async_trait]
impl SetupCompleter for KnownCreatorCompleter {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        Ok(StartedSetup::new(
            "pubkyauth://signin_grant?for=anyone".to_owned(),
            Box::new(MockAttempt),
        ))
    }

    async fn start_for(
        &self,
        creator: &paykit_server::domain::locks::CreatorPubky,
    ) -> Result<StartedSetup, Completion> {
        assert_eq!(creator, &self.0);
        Ok(StartedSetup::new(
            "pubkyauth://signin_grant?for=creator".to_owned(),
            Box::new(MockAttempt),
        ))
    }

    async fn creator_held(
        &self,
        _creator: &paykit_server::domain::locks::CreatorPubky,
    ) -> Result<bool, Completion> {
        Ok(true)
    }

    async fn complete(&self, _: Box<dyn SetupAttempt>) -> Completion {
        Completion::ReconnectRequired(self.0.clone())
    }
}

#[async_trait]
impl SetupCompleter for ReconnectCompleter {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        panic!("reconnect must not fall back to initial setup")
    }

    async fn start_reconnect(
        &self,
        creator: &paykit_server::domain::locks::CreatorPubky,
        scope: ReconnectScope,
    ) -> Result<StartedSetup, Completion> {
        assert_eq!(creator, &self.0);
        let selection = match scope {
            ReconnectScope::Full => "paykit-access-v1",
            ReconnectScope::UsdtOnly => "paykit-access-v1.usdt-address-v1",
        };
        Ok(StartedSetup::new(
            format!("pubkyauth://signin_grant?x-bitkit-claim={selection}"),
            Box::new(MockAttempt),
        ))
    }

    async fn complete(&self, _: Box<dyn SetupAttempt>) -> Completion {
        Completion::DurableSuccess
    }
}

#[tokio::test]
async fn reconnect_route_requires_one_explicit_canonical_creator() {
    let creator = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
    let router = setup_router(service(
        Arc::new(ReconnectCompleter(
            paykit_server::domain::locks::parse_creator(creator).unwrap(),
        )),
        Arc::new(ManualClock::default()),
    ));
    let query = "return_to=https%3A%2F%2Fapp.example&state=reconnect";
    for uri in [
        format!("/setup/reconnect?{query}"),
        format!("/setup/reconnect?{query}&creator=invalid"),
        format!("/setup/reconnect?{query}&creator={creator}&creator={creator}"),
        format!("/setup/reconnect?{query}&creator={creator}&cid=app.paykit.server"),
        format!("/setup/reconnect?{query}&creator={creator}&asset=BTC"),
        format!("/setup/reconnect?{query}&creator={creator}&asset=usdt"),
        format!("/setup/reconnect?{query}&creator={creator}&asset=USDT&asset=USDT"),
        format!("/setup?{query}&creator={creator}"),
        format!("/setup?{query}&asset=USDT"),
    ] {
        assert_eq!(
            request(router.clone(), Method::GET, &uri).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
    let response = request(
        router.clone(),
        Method::GET,
        &format!("/setup/reconnect?{query}&creator={creator}"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = String::from_utf8(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(body.contains("x-bitkit-claim=paykit-access-v1"));
    assert!(!body.contains("watch-only-account-v1"));

    let response = request(
        router,
        Method::GET,
        &format!("/setup/reconnect?{query}&creator={creator}&asset=USDT"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = String::from_utf8(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(body.contains("x-bitkit-claim=paykit-access-v1.usdt-address-v1"));
}

const CREATOR: &str = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
const SETUP_QUERY: &str = "return_to=https%3A%2F%2Fapp.example%2Fsettings&state=state-1";

fn known_creator() -> Arc<KnownCreatorCompleter> {
    let creator = paykit_server::domain::locks::parse_creator(CREATOR).unwrap();
    Arc::new(KnownCreatorCompleter(creator))
}

#[tokio::test]
async fn setup_takes_the_creator_who_has_to_approve_it() {
    let router = setup_router(service(known_creator(), Arc::new(ManualClock::default())));
    for uri in [
        format!("/setup?{SETUP_QUERY}&creator=invalid"),
        format!("/setup?{SETUP_QUERY}&creator={}", &CREATOR["pubky".len()..]),
        format!("/setup?{SETUP_QUERY}&creator={CREATOR}&creator={CREATOR}"),
        format!("/setup?{SETUP_QUERY}&creator={CREATOR}&asset=USDT"),
        format!("/setup?creator={CREATOR}"),
    ] {
        let response = request(router.clone(), Method::GET, &uri).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
    }
    for (query, link) in [
        (SETUP_QUERY.to_owned(), "for=anyone"),
        (format!("creator={CREATOR}&{SETUP_QUERY}"), "for=creator"),
    ] {
        let response = request(router.clone(), Method::GET, &format!("/setup?{query}")).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()["content-security-policy"],
            "frame-ancestors https://app.example"
        );
        let shell = body(response).await;
        assert!(shell.contains(link));
        assert!(!shell.contains(CREATOR));
    }
}

#[tokio::test]
async fn a_setup_for_a_creator_counts_against_both_budgets() {
    let service = |setup_per_ip_per_minute, creator_held_per_ip_per_minute| {
        setup_router(SetupService::with_poll_timeout(
            vec!["https://app.example".to_owned()],
            known_creator(),
            Arc::new(ManualClock::default()),
            SetupLimits {
                max_polls_per_flow: 2,
                max_polls: 4,
                setup_per_ip_per_minute,
                creator_held_per_ip_per_minute,
                max_pending_setup_flows: 100,
            },
            Duration::ZERO,
        ))
    };
    let anyone = format!("/setup?{SETUP_QUERY}");
    let creator = format!("/setup?{SETUP_QUERY}&creator={CREATOR}");
    let held = format!("/setup/creator-held?creator={CREATOR}");
    let refused = format!("/setup?return_to=https://other.example&state=s&creator={CREATOR}");
    use StatusCode as Status;
    for (router, requests) in [
        (
            service(100, 2),
            [
                (&refused, Status::BAD_REQUEST),
                (&held, Status::OK),
                (&creator, Status::OK),
                (&creator, Status::TOO_MANY_REQUESTS),
                (&held, Status::TOO_MANY_REQUESTS),
                (&anyone, Status::OK),
            ],
        ),
        (
            service(2, 100),
            [
                (&refused, Status::BAD_REQUEST),
                (&creator, Status::OK),
                (&anyone, Status::OK),
                (&creator, Status::TOO_MANY_REQUESTS),
                (&anyone, Status::TOO_MANY_REQUESTS),
                (&held, Status::OK),
            ],
        ),
    ] {
        for (uri, status) in requests {
            let response = request(router.clone(), Method::GET, uri).await;
            assert_eq!(response.status(), status, "{uri}");
            if status == Status::TOO_MANY_REQUESTS {
                assert_eq!(response.headers()["retry-after"], "60");
                assert_eq!(body(response).await, r#"{"error":"rate_limited"}"#);
            }
        }
    }
}

#[tokio::test]
async fn a_known_creator_who_approves_a_link_for_anyone_goes_on_with_one_for_them() {
    let setup = service(known_creator(), Arc::new(ManualClock::default()));
    let flow = setup
        .begin(peer(), "https://app.example/settings", "state-1")
        .await
        .unwrap();
    let router = setup_router(setup);
    // The page may ask again, for example after its browser was in the background.
    for _ in 0..2 {
        let response = request(
            router.clone(),
            Method::POST,
            &format!("/setup/{}/complete", flow.flow_id),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body(response).await).unwrap(),
            serde_json::json!({"error": "reconnect_required", "creator": CREATOR})
        );
    }
}

#[tokio::test]
async fn the_page_that_goes_on_for_a_known_creator_counts_once_against_the_limits() {
    let setup = limited_service(known_creator(), Arc::new(ManualClock::default()), 1, 2);
    let return_to = "https://app.example/settings";
    let flow = setup.begin(peer(), return_to, "state-1").await.unwrap();
    let router = setup_router(setup);
    let next = |flow: &str| {
        format!(
            "/setup?return_to=https%3A%2F%2Fapp.example%2Fsettings&state=state-1&creator={CREATOR}&after={flow}"
        )
    };
    let get = |uri: String| {
        let router = router.clone();
        async move { request(router, Method::GET, &uri).await.status() }
    };
    // The flow hasn't ended yet, and an unknown one never does.
    assert_eq!(
        get(next(&flow.flow_id)).await,
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(get(next("unknown")).await, StatusCode::TOO_MANY_REQUESTS);

    let complete = format!("/setup/{}/complete", flow.flow_id);
    let ended = request(router.clone(), Method::POST, &complete).await;
    assert_eq!(ended.status(), StatusCode::CONFLICT);
    assert_eq!(get(next(&flow.flow_id)).await, StatusCode::OK);
    assert_eq!(
        get(next(&flow.flow_id)).await,
        StatusCode::TOO_MANY_REQUESTS
    );
}

/// The page before it is visible already, so its embedder has to hear of the failure.
#[tokio::test]
async fn a_page_that_can_not_go_on_tells_its_embedder() {
    let setup = limited_service(known_creator(), Arc::new(ManualClock::default()), 1, 2);
    setup
        .begin(peer(), "https://app.example/settings", "state-1")
        .await
        .unwrap();
    let router = setup_router(setup);
    let get = |origin: &str, after: &str| {
        let uri = format!("/setup?return_to={origin}&state=%3C1&creator={CREATOR}{after}");
        let router = router.clone();
        async move { request(router, Method::GET, &uri).await }
    };
    let failed = get("https://app.example", "&after=flow").await;
    assert_eq!(failed.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(failed.headers()["retry-after"], "60");
    assert_eq!(failed.headers()["content-type"], "text/html; charset=utf-8");
    assert_eq!(
        failed.headers()["content-security-policy"],
        "frame-ancestors https://app.example"
    );
    let page = body(failed).await;
    assert!(
        page.contains(
            r#"window.parent.postMessage({type:'paykit-setup-callback',state:"\u003c1",error:'setup-failed'},"https://app.example")"#
        ),
        "{page}"
    );

    // Nobody waits for a first page like that, and nothing goes to an origin that isn't allowed.
    for response in [
        get("https://app.example", "").await,
        get("https://other.example", "&after=flow").await,
    ] {
        assert_eq!(response.headers()["content-type"], "application/json");
    }
}

#[tokio::test]
async fn creator_held_route_returns_only_persisted_presence_without_setup_inputs_or_side_effects() {
    let creator = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
    let completer = Arc::new(PresenceCompleter {
        result: Ok(true),
        presence_calls: AtomicUsize::new(0),
        start_calls: AtomicUsize::new(0),
    });
    let response = request(
        setup_router(service(completer.clone(), Arc::new(ManualClock::default()))),
        Method::GET,
        &format!("/setup/creator-held?creator={creator}"),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert!(
        !response
            .headers()
            .contains_key("access-control-allow-origin")
    );
    assert!(!response.headers().contains_key("set-cookie"));
    assert_eq!(body(response).await, r#"{"held":true}"#);
    assert_eq!(completer.presence_calls.load(Ordering::SeqCst), 1);
    assert_eq!(completer.start_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn creator_held_route_distinguishes_absence_malformed_input_and_storage_failure() {
    let creator = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
    let absent = Arc::new(PresenceCompleter {
        result: Ok(false),
        presence_calls: AtomicUsize::new(0),
        start_calls: AtomicUsize::new(0),
    });
    let absent_router = setup_router(service(absent.clone(), Arc::new(ManualClock::default())));
    let response = request(
        absent_router.clone(),
        Method::GET,
        &format!("/setup/creator-held?creator={creator}"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body(response).await, r#"{"held":false}"#);

    let malformed = [
        "/setup/creator-held".to_owned(),
        "/setup/creator-held?creator=invalid".to_owned(),
        format!("/setup/creator-held?creator={creator}&creator={creator}"),
        format!("/setup/creator-held?creator={creator}&return_to=https://app.example"),
        format!("/setup/creator-held?creator={creator}&state=unused"),
    ];
    for uri in malformed {
        let response = request(absent_router.clone(), Method::GET, &uri).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(body(response).await, r#"{"error":"invalid_request"}"#);
    }
    assert_eq!(absent.presence_calls.load(Ordering::SeqCst), 1);
    assert_eq!(absent.start_calls.load(Ordering::SeqCst), 0);

    let unavailable = Arc::new(PresenceCompleter {
        result: Err(Completion::TransientUnavailable),
        presence_calls: AtomicUsize::new(0),
        start_calls: AtomicUsize::new(0),
    });
    let response = request(
        setup_router(service(
            unavailable.clone(),
            Arc::new(ManualClock::default()),
        )),
        Method::GET,
        &format!("/setup/creator-held?creator={creator}"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()["retry-after"], "1");
    assert_eq!(body(response).await, r#"{"error":"unavailable"}"#);
    assert_eq!(unavailable.presence_calls.load(Ordering::SeqCst), 1);
    assert_eq!(unavailable.start_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn creator_held_reads_have_a_dedicated_budget_and_do_not_reserve_pending_setup_capacity() {
    let completer = Arc::new(PresenceCompleter {
        result: Ok(false),
        presence_calls: AtomicUsize::new(0),
        start_calls: AtomicUsize::new(0),
    });
    let setup = SetupService::with_poll_timeout(
        vec!["https://app.example".to_owned()],
        completer.clone(),
        Arc::new(ManualClock::default()),
        SetupLimits {
            max_polls_per_flow: 2,
            max_polls: 4,
            setup_per_ip_per_minute: 1,
            creator_held_per_ip_per_minute: 3,
            max_pending_setup_flows: 1,
        },
        Duration::ZERO,
    );
    let router = setup_router(setup);

    for seed in [1_u8, 2, 3] {
        let signing_key = SigningKey::from_bytes(&[seed; 32]);
        let creator = pubky::PublicKey::from(
            pubky::pkarr::PublicKey::try_from(signing_key.verifying_key().as_bytes()).unwrap(),
        );
        let response = request(
            router.clone(),
            Method::GET,
            &format!("/setup/creator-held?creator={creator}"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(body(response).await, r#"{"held":false}"#);
    }
    let fourth_key = SigningKey::from_bytes(&[4; 32]);
    let fourth = pubky::PublicKey::from(
        pubky::pkarr::PublicKey::try_from(fourth_key.verifying_key().as_bytes()).unwrap(),
    );
    let limited = request(
        router.clone(),
        Method::GET,
        &format!("/setup/creator-held?creator={fourth}"),
    )
    .await;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers()["retry-after"], "60");
    assert_eq!(body(limited).await, r#"{"error":"rate_limited"}"#);

    let setup = request(
        router,
        Method::GET,
        "/setup?return_to=https://app.example&state=real-setup",
    )
    .await;
    assert_eq!(setup.status(), StatusCode::OK);
    assert_eq!(completer.presence_calls.load(Ordering::SeqCst), 3);
    assert_eq!(completer.start_calls.load(Ordering::SeqCst), 1);
}

#[async_trait]
impl SetupCompleter for InstructionCompleter {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        Ok(StartedSetup::new(
            "pubkyauth://signin?secret=mock&label=<approve>".to_owned(),
            Box::new(MockAttempt),
        ))
    }

    async fn complete(&self, _: Box<dyn SetupAttempt>) -> Completion {
        Completion::DurableSuccess
    }
}

struct TrackingAttempt(Arc<AtomicUsize>);

impl Drop for TrackingAttempt {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl SetupAttempt for TrackingAttempt {
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
}

struct TrackingCompleter {
    dropped: Arc<AtomicUsize>,
}

#[async_trait]
impl SetupCompleter for TrackingCompleter {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        Ok(StartedSetup::new(
            "pubkyauth://signin?secret=tracking".to_owned(),
            Box::new(TrackingAttempt(self.dropped.clone())),
        ))
    }

    async fn complete(&self, _: Box<dyn SetupAttempt>) -> Completion {
        Completion::DurableSuccess
    }
}

struct BlockingCompleter {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

struct BlockingStartCompleter {
    entered: Arc<AtomicUsize>,
    changed: Arc<Notify>,
    release: Arc<Semaphore>,
}

#[async_trait]
impl SetupCompleter for BlockingStartCompleter {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        self.changed.notify_waiters();
        self.release
            .acquire()
            .await
            .expect("test release semaphore remains open")
            .forget();
        Ok(StartedSetup::new(
            "pubkyauth://signin?secret=blocked-start".to_owned(),
            Box::new(MockAttempt),
        ))
    }

    async fn complete(&self, _: Box<dyn SetupAttempt>) -> Completion {
        Completion::DurableSuccess
    }
}

struct FailFirstStartCompleter(AtomicUsize);

#[async_trait]
impl SetupCompleter for FailFirstStartCompleter {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(Completion::TransientUnavailable);
        }
        Ok(StartedSetup::new(
            "pubkyauth://signin?secret=recovered".to_owned(),
            Box::new(MockAttempt),
        ))
    }

    async fn complete(&self, _: Box<dyn SetupAttempt>) -> Completion {
        Completion::DurableSuccess
    }
}

#[async_trait]
impl SetupCompleter for BlockingCompleter {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        Ok(StartedSetup::new(
            "pubkyauth://signin?secret=blocked".to_owned(),
            Box::new(MockAttempt),
        ))
    }

    async fn complete(&self, _: Box<dyn SetupAttempt>) -> Completion {
        self.entered.notify_one();
        self.release.notified().await;
        Completion::DurableSuccess
    }
}

#[async_trait]
impl SetupCompleter for MockCompleter {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        Ok(StartedSetup::new(
            "pubkyauth://signin?secret=mock".to_owned(),
            Box::new(MockAttempt),
        ))
    }

    async fn complete(&self, _: Box<dyn SetupAttempt>) -> Completion {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.results
            .lock()
            .await
            .pop_front()
            .unwrap_or(Completion::DurableSuccess)
    }
}

/// A completer that hands back a caller-chosen authorization URL, for asserting how the shell
/// renders one.
struct UrlCompleter(String);

#[async_trait]
impl SetupCompleter for UrlCompleter {
    async fn start(&self) -> Result<StartedSetup, Completion> {
        Ok(StartedSetup::new(self.0.clone(), Box::new(MockAttempt)))
    }

    async fn complete(&self, _: Box<dyn SetupAttempt>) -> Completion {
        Completion::DurableSuccess
    }
}

fn service_with_authorization_url(authorization_url: &str) -> SetupService {
    service(
        Arc::new(UrlCompleter(authorization_url.to_owned())),
        Arc::new(ManualClock::default()),
    )
}

fn service(completer: Arc<dyn SetupCompleter>, clock: Arc<ManualClock>) -> SetupService {
    let limits = runtime_limits(2, 4, 100, 100);
    SetupService::with_poll_timeout(
        vec!["https://app.example".to_owned()],
        completer,
        clock,
        limits,
        Duration::ZERO,
    )
}

fn runtime_limits(
    max_polls_per_flow: usize,
    max_polls: usize,
    setup_per_ip_per_minute: usize,
    max_pending_setup_flows: usize,
) -> SetupLimits {
    SetupLimits {
        max_pending_setup_flows,
        setup_per_ip_per_minute,
        creator_held_per_ip_per_minute: 600,
        max_polls_per_flow,
        max_polls,
    }
}

fn limited_service(
    completer: Arc<dyn SetupCompleter>,
    clock: Arc<ManualClock>,
    setup_per_ip_per_minute: usize,
    max_pending_setup_flows: usize,
) -> SetupService {
    let limits = runtime_limits(2, 4, setup_per_ip_per_minute, max_pending_setup_flows);
    SetupService::with_poll_timeout(
        vec!["https://app.example".to_owned()],
        completer,
        clock,
        limits,
        Duration::ZERO,
    )
}

fn peer() -> IpAddr {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}

type CapturedEventFields = Vec<Vec<(String, String)>>;

#[derive(Clone, Default)]
struct EventCapture(Arc<std::sync::Mutex<CapturedEventFields>>);

impl<S> Layer<S> for EventCapture
where
    S: Subscriber,
{
    fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
        let mut fields = Vec::new();
        event.record(&mut FieldVisitor(&mut fields));
        self.0.lock().unwrap().push(fields);
    }
}

struct FieldVisitor<'a>(&'a mut Vec<(String, String)>);

impl tracing::field::Visit for FieldVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn core::fmt::Debug) {
        self.0.push((field.name().to_owned(), format!("{value:?}")));
    }
}

fn authorization_url_events(capture: &EventCapture) -> Vec<Vec<(String, String)>> {
    capture
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|fields| {
            fields.iter().any(|(name, value)| {
                name == "event" && value.contains("paykit_setup_authorization_url")
            })
        })
        .cloned()
        .collect()
}

#[tokio::test]
async fn authorization_url_event_is_emitted_once_only_when_enabled() {
    let authorization_url = "pubkyauth://signin?secret=log-only-when-enabled";
    for (enabled, expected_count) in [(false, 0), (true, 1)] {
        let capture = EventCapture::default();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        let setup = SetupService::with_poll_timeout_and_logging(
            vec!["https://app.example".to_owned()],
            Arc::new(UrlCompleter(authorization_url.to_owned())),
            Arc::new(ManualClock::default()),
            runtime_limits(2, 4, 100, 100),
            Duration::ZERO,
            enabled,
        );

        async {
            setup
                .begin(peer(), "https://app.example/callback", "state")
                .await
                .unwrap();
        }
        .with_subscriber(subscriber)
        .await;

        let events = authorization_url_events(&capture);
        assert_eq!(events.len(), expected_count);
        if enabled {
            assert!(events[0].iter().any(|(name, value)| {
                name == "authorization_url" && value.contains(authorization_url)
            }));
        } else {
            assert!(
                !capture
                    .0
                    .lock()
                    .unwrap()
                    .iter()
                    .flatten()
                    .any(|(_, value)| value.contains(authorization_url))
            );
        }
    }
}

#[tokio::test]
async fn started_flow_has_no_companion_handle_surface() {
    let flow = service(
        Arc::new(MockCompleter::new([])),
        Arc::new(ManualClock::default()),
    )
    .begin(peer(), "https://app.example/callback", "state")
    .await
    .unwrap();

    let paykit_server::setup::StartedFlow {
        flow_id,
        state,
        origin,
        authorization_url,
    } = flow;
    assert!(!flow_id.is_empty());
    assert_eq!(state, "state");
    assert_eq!(origin, "https://app.example");
    assert!(!authorization_url.is_empty());
}

#[tokio::test]
async fn companion_auth_request_route_is_not_mounted() {
    let response = request_json(
        setup_router(service(
            Arc::new(MockCompleter::new([])),
            Arc::new(ManualClock::default()),
        )),
        "/setup/companion-auth-request",
        serde_json::json!({"version": 1}),
    )
    .await;

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert!(!response.headers().contains_key("cache-control"));
    assert!(body(response).await.is_empty());
}

async fn request(router: axum::Router, method: Method, uri: &str) -> Response {
    request_with_body(router, method, uri, Body::empty()).await
}

async fn request_with_body(
    router: axum::Router,
    method: Method,
    uri: &str,
    request_body: Body,
) -> Response {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .body(request_body)
        .unwrap();
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(peer(), 12345)));
    router.oneshot(request).await.unwrap()
}

async fn request_json(router: axum::Router, uri: &str, payload: serde_json::Value) -> Response {
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(payload.to_string()))
        .unwrap();
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(peer(), 12345)));
    router.oneshot(request).await.unwrap()
}

async fn body(response: Response) -> String {
    String::from_utf8(
        to_bytes(response.into_body(), 512 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}

#[tokio::test]
async fn invalid_and_unknown_setup_queries_are_rejected_without_a_flow_or_completion() {
    let completer = Arc::new(MockCompleter::new([]));
    let router = setup_router(service(completer.clone(), Arc::new(ManualClock::default())));
    for uri in [
        "/setup?return_to=https://evil.example&state=ok",
        "/setup?return_to=https://app.example&state=ok&delivery=redirect",
        "/setup?return_to=https://app.example&state=ok&extra=x",
        "/setup?return_to=https://app.example&state=ok&state=twice",
        "/setup?return_to=https://user:pass@app.example&state=ok",
        "/setup?return_to=https://app.example&state=%00",
    ] {
        let response = request(router.clone(), Method::GET, uri).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(body(response).await, r#"{"error":"invalid_request"}"#);
    }
    assert_eq!(completer.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn flow_ids_are_random_base64url_32_byte_values() {
    let completer = Arc::new(MockCompleter::new([]));
    let setup = service(completer, Arc::new(ManualClock::default()));
    let first = setup
        .begin(peer(), "https://app.example/path", "one")
        .await
        .unwrap();
    let second = setup
        .begin(peer(), "https://app.example/path", "two")
        .await
        .unwrap();
    assert_eq!(first.flow_id.len(), 43);
    assert!(
        first
            .flow_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    );
    assert_ne!(first.flow_id, second.flow_id);
}

#[tokio::test]
async fn flow_lifecycle_is_memory_only_single_initiation_and_expiry_is_terminal() {
    let completer = Arc::new(MockCompleter::new([Completion::DurableSuccess]));
    let clock = Arc::new(ManualClock::default());
    let setup = service(completer, clock.clone());
    let flow = setup
        .begin(peer(), "https://app.example", "state")
        .await
        .unwrap();
    assert_eq!(
        setup.trigger_completion(&flow.flow_id).await,
        PollResult::Complete
    );
    assert_eq!(setup.poll(&flow.flow_id).await, PollResult::Complete);
    clock.advance(Duration::from_secs(300));
    assert_eq!(setup.poll(&flow.flow_id).await, PollResult::Expired);
    let replacement = service(Arc::new(MockCompleter::new([])), clock);
    assert_eq!(replacement.poll(&flow.flow_id).await, PollResult::Unknown);
}

#[tokio::test]
async fn expired_flows_drop_secret_attempts_but_retain_a_bounded_expired_tombstone() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let clock = Arc::new(ManualClock::default());
    let setup = service(
        Arc::new(TrackingCompleter {
            dropped: dropped.clone(),
        }),
        clock.clone(),
    );
    let flow = setup
        .begin(peer(), "https://app.example", "state")
        .await
        .unwrap();
    assert_eq!(dropped.load(Ordering::SeqCst), 0);

    clock.advance(Duration::from_secs(300));
    assert_eq!(setup.poll(&flow.flow_id).await, PollResult::Expired);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert!(!setup.flow_exists(&flow.flow_id).await);
    assert_eq!(
        setup.trigger_completion(&flow.flow_id).await,
        PollResult::Expired
    );
    clock.advance(Duration::from_secs(300));
    assert_eq!(setup.poll(&flow.flow_id).await, PollResult::Unknown);
}

#[tokio::test]
async fn completion_port_results_map_to_terminal_and_transient_states_without_secret_details() {
    let clock = Arc::new(ManualClock::default());
    let completer = Arc::new(MockCompleter::new([
        Completion::DurableSuccess,
        Completion::DefinitiveFailure,
        Completion::TransientOverload,
        Completion::TransientUnavailable,
    ]));
    let setup = service(completer, clock);
    let complete = setup
        .begin(peer(), "https://app.example", "a")
        .await
        .unwrap();
    let failed = setup
        .begin(peer(), "https://app.example", "b")
        .await
        .unwrap();
    let overloaded = setup
        .begin(peer(), "https://app.example", "c")
        .await
        .unwrap();
    let unavailable = setup
        .begin(peer(), "https://app.example", "d")
        .await
        .unwrap();
    assert_eq!(
        setup.trigger_completion(&complete.flow_id).await,
        PollResult::Complete
    );
    assert_eq!(
        setup.trigger_completion(&failed.flow_id).await,
        PollResult::Failed
    );
    assert_eq!(
        setup.trigger_completion(&overloaded.flow_id).await,
        PollResult::Failed
    );
    assert_eq!(setup.poll(&overloaded.flow_id).await, PollResult::Failed);
    assert_eq!(
        setup.trigger_completion(&unavailable.flow_id).await,
        PollResult::Failed
    );
    assert_eq!(setup.poll(&unavailable.flow_id).await, PollResult::Failed);
    let router = setup_router(setup);
    for (id, expected) in [
        (complete.flow_id, StatusCode::OK),
        (failed.flow_id, StatusCode::UNPROCESSABLE_ENTITY),
        (overloaded.flow_id, StatusCode::UNPROCESSABLE_ENTITY),
        (unavailable.flow_id, StatusCode::UNPROCESSABLE_ENTITY),
        ("missing".to_owned(), StatusCode::NOT_FOUND),
    ] {
        let response = request(
            router.clone(),
            Method::POST,
            &format!("/setup/{id}/complete"),
        )
        .await;
        assert_eq!(response.status(), expected);
        let response_body = body(response).await;
        assert!(!response_body.contains("xpub"));
        assert!(!response_body.contains("authorization_url"));
    }
}

#[tokio::test]
async fn complete_route_returns_safe_json_and_preserves_expired_status() {
    let completer = Arc::new(MockCompleter::new([
        Completion::DefinitiveFailure,
        Completion::DurableSuccess,
    ]));
    let clock = Arc::new(ManualClock::default());
    let setup = service(completer, clock.clone());
    let complete = setup
        .begin(peer(), "https://app.example", "complete")
        .await
        .unwrap();
    let failed = setup
        .begin(peer(), "https://app.example", "failed")
        .await
        .unwrap();
    assert_eq!(
        setup.trigger_completion(&failed.flow_id).await,
        PollResult::Failed
    );
    let router = setup_router(setup.clone());

    let completed = request(
        router.clone(),
        Method::POST,
        &format!("/setup/{}/complete", complete.flow_id),
    )
    .await;
    assert_eq!(completed.status(), StatusCode::OK);
    assert_eq!(body(completed).await, r#"{"status":"complete"}"#);
    let failed = request(
        router.clone(),
        Method::POST,
        &format!("/setup/{}/complete", failed.flow_id),
    )
    .await;
    assert_eq!(failed.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body(failed).await, r#"{"error":"setup_failed"}"#);

    let expired = setup
        .begin(peer(), "https://app.example", "expired")
        .await
        .unwrap();
    clock.advance(Duration::from_secs(300));
    let expired = request(
        router.clone(),
        Method::POST,
        &format!("/setup/{}/complete", expired.flow_id),
    )
    .await;
    assert_eq!(expired.status(), StatusCode::GONE);
    assert_eq!(body(expired).await, r#"{"error":"expired"}"#);
    let missing = request(router, Method::POST, "/setup/missing/complete").await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(body(missing).await, r#"{"error":"not_found"}"#);
}

#[tokio::test]
async fn manual_claim_route_is_not_mounted() {
    let completer = Arc::new(MockCompleter::new([]));
    let setup = service(completer.clone(), Arc::new(ManualClock::default()));
    let flow = setup
        .begin(peer(), "https://app.example", "state")
        .await
        .unwrap();

    let response = request_with_body(
        setup_router(setup),
        Method::POST,
        &format!("/setup/{}/claim", flow.flow_id),
        Body::from(r#"{"xpub":"xpub-FAKE-NON-SECRET-REGRESSION-MARKER"}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(completer.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn xpub_bearing_completion_request_cannot_override_normal_completion_failure() {
    let completer = Arc::new(MockCompleter::new([Completion::DefinitiveFailure]));
    let setup = service(completer.clone(), Arc::new(ManualClock::default()));
    let flow = setup
        .begin(peer(), "https://app.example", "state")
        .await
        .unwrap();

    let response = request_with_body(
        setup_router(setup),
        Method::POST,
        &format!("/setup/{}/complete", flow.flow_id),
        Body::from(r#"{"xpub":"xpub-FAKE-NON-SECRET-REGRESSION-MARKER"}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body(response).await, r#"{"error":"setup_failed"}"#);
    assert_eq!(completer.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn complete_route_uses_the_bounded_poll_path_and_maps_poll_limits() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let limits = runtime_limits(1, 1, 10, 10);
    let setup = SetupService::with_poll_timeout(
        vec!["https://app.example".to_owned()],
        Arc::new(BlockingCompleter {
            entered: entered.clone(),
            release: release.clone(),
        }),
        Arc::new(ManualClock::default()),
        limits,
        Duration::from_secs(5),
    );
    let flow = setup
        .begin(peer(), "https://app.example", "state")
        .await
        .unwrap();
    let router = setup_router(setup);

    let entered_wait = entered.notified();
    let first_uri = format!("/setup/{}/complete", flow.flow_id);
    let first_router = router.clone();
    let first = tokio::spawn(async move { request(first_router, Method::POST, &first_uri).await });
    entered_wait.await;
    let second_uri = format!("/setup/{}/complete", flow.flow_id);
    let second_router = router.clone();
    let second =
        tokio::spawn(async move { request(second_router, Method::POST, &second_uri).await });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    let limited = request(
        router,
        Method::POST,
        &format!("/setup/{}/complete", flow.flow_id),
    )
    .await;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body(limited).await, r#"{"error":"overloaded"}"#);

    release.notify_one();
    assert_eq!(first.await.unwrap().status(), StatusCode::OK);
    assert_eq!(second.await.unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn concurrent_polls_are_limited_per_flow_and_globally() {
    let completer = Arc::new(MockCompleter::new([]));
    let limits = runtime_limits(2, 2, 10, 10);
    let setup = SetupService::new(
        vec!["https://app.example".to_owned()],
        completer,
        Arc::new(ManualClock::default()),
        limits,
    );
    let first = setup
        .begin(peer(), "https://app.example", "one")
        .await
        .unwrap();
    let second = setup
        .begin(peer(), "https://app.example", "two")
        .await
        .unwrap();
    let first_poll = tokio::spawn({
        let setup = setup.clone();
        let id = first.flow_id.clone();
        async move { setup.poll(&id).await }
    });
    let second_poll = tokio::spawn({
        let setup = setup.clone();
        let id = second.flow_id.clone();
        async move { setup.poll(&id).await }
    });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert_eq!(setup.poll(&first.flow_id).await, PollResult::Unavailable);
    // Joined, not sequential: one flow's completion wakes every waiting poll, and a poll woken
    // before its own flow completes returns pending.
    assert_eq!(
        tokio::join!(
            setup.trigger_completion(&first.flow_id),
            setup.trigger_completion(&second.flow_id),
        ),
        (PollResult::Complete, PollResult::Complete)
    );
    assert_eq!(first_poll.await.unwrap(), PollResult::Complete);
    assert_eq!(second_poll.await.unwrap(), PollResult::Complete);

    let limits = runtime_limits(2, 3, 10, 10);
    let per_flow_setup = SetupService::new(
        vec!["https://app.example".to_owned()],
        Arc::new(MockCompleter::new([])),
        Arc::new(ManualClock::default()),
        limits,
    );
    let per_flow = per_flow_setup
        .begin(peer(), "https://app.example", "three")
        .await
        .unwrap();
    let poll_one = tokio::spawn({
        let setup = per_flow_setup.clone();
        let id = per_flow.flow_id.clone();
        async move { setup.poll(&id).await }
    });
    let poll_two = tokio::spawn({
        let setup = per_flow_setup.clone();
        let id = per_flow.flow_id.clone();
        async move { setup.poll(&id).await }
    });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        per_flow_setup.poll(&per_flow.flow_id).await,
        PollResult::Overloaded
    );
    assert_eq!(
        per_flow_setup.trigger_completion(&per_flow.flow_id).await,
        PollResult::Complete
    );
    assert_eq!(poll_one.await.unwrap(), PollResult::Complete);
    assert_eq!(poll_two.await.unwrap(), PollResult::Complete);
}

#[tokio::test]
async fn concurrent_starts_never_exceed_pending_setup_capacity() {
    let entered = Arc::new(AtomicUsize::new(0));
    let changed = Arc::new(Notify::new());
    let release = Arc::new(Semaphore::new(0));
    let setup = limited_service(
        Arc::new(BlockingStartCompleter {
            entered: entered.clone(),
            changed: changed.clone(),
            release: release.clone(),
        }),
        Arc::new(ManualClock::default()),
        100,
        2,
    );
    let mut starts = Vec::new();
    for state in ["one", "two"] {
        let setup = setup.clone();
        starts.push(tokio::spawn(async move {
            setup.begin(peer(), "https://app.example", state).await
        }));
    }
    while entered.load(Ordering::SeqCst) < 2 {
        let notified = changed.notified();
        if entered.load(Ordering::SeqCst) < 2 {
            notified.await;
        }
    }
    assert_eq!(
        setup.begin(peer(), "https://app.example", "three").await,
        Err(BeginError::Unavailable)
    );
    assert_eq!(entered.load(Ordering::SeqCst), 2);
    release.add_permits(2);
    for start in starts {
        assert!(start.await.unwrap().is_ok());
    }
}

#[tokio::test]
async fn setup_policy_uses_transport_ip_and_ignores_forwarded_for() {
    let setup = limited_service(
        Arc::new(MockCompleter::new([])),
        Arc::new(ManualClock::default()),
        1,
        10,
    );
    let router = setup_router(setup);
    let make_request = |peer_ip: IpAddr, forwarded_for: &str, state: &str| {
        let mut request = Request::builder()
            .method(Method::GET)
            .uri(format!(
                "/setup?return_to=https://app.example&state={state}"
            ))
            .header("X-Forwarded-For", forwarded_for)
            .body(Body::empty())
            .unwrap();
        request
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(peer_ip, 12345)));
        request
    };
    assert_eq!(
        router
            .clone()
            .oneshot(make_request(peer(), "198.51.100.1", "one"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let limited = router
        .clone()
        .oneshot(make_request(peer(), "203.0.113.2", "two"))
        .await
        .unwrap();
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers()["retry-after"], "60");
    assert_eq!(
        router
            .oneshot(make_request(
                IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)),
                "203.0.113.2",
                "three",
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn setup_policy_keys_forwarded_clients_only_behind_trusted_proxies() {
    let creator = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
    let proxy = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
    let begin = "/setup?return_to=https://app.example".to_owned();
    let reconnect = format!("/setup/reconnect?return_to=https://app.example&creator={creator}");
    for trusted_proxy_hops in [0, 1] {
        for route in [&begin, &reconnect] {
            let completer: Arc<dyn SetupCompleter> = if route == &begin {
                Arc::new(MockCompleter::new([]))
            } else {
                Arc::new(ReconnectCompleter(
                    paykit_server::domain::locks::parse_creator(creator).unwrap(),
                ))
            };
            let router = setup_router_with_trusted_proxy_hops(
                limited_service(completer, Arc::new(ManualClock::default()), 1, 10),
                trusted_proxy_hops,
            );
            let status = async |forwarded_for: &str, state: &str| {
                let mut request = Request::builder()
                    .method(Method::GET)
                    .uri(format!("{route}&state={state}"))
                    .header("X-Forwarded-For", forwarded_for)
                    .body(Body::empty())
                    .unwrap();
                request
                    .extensions_mut()
                    .insert(ConnectInfo(SocketAddr::new(proxy, 443)));
                router.clone().oneshot(request).await.unwrap().status()
            };

            assert_eq!(status("198.51.100.1", "one").await, StatusCode::OK);
            assert_eq!(
                status("203.0.113.2", "two").await,
                if trusted_proxy_hops == 0 {
                    StatusCode::TOO_MANY_REQUESTS
                } else {
                    StatusCode::OK
                },
                "{route} trusted_proxy_hops={trusted_proxy_hops}"
            );
            assert_eq!(
                status("203.0.113.2", "three").await,
                StatusCode::TOO_MANY_REQUESTS
            );
            assert_eq!(
                status("203.0.113.4, 198.51.100.1", "four").await,
                StatusCode::TOO_MANY_REQUESTS,
                "{route}: a client-prepended entry must not select a fresh bucket"
            );
        }
    }
}

#[tokio::test]
async fn creator_held_policy_uses_the_same_trusted_proxy_client_ip_semantics() {
    let creator = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
    let proxy = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
    for trusted_proxy_hops in [0, 1] {
        let completer = Arc::new(PresenceCompleter {
            result: Ok(false),
            presence_calls: AtomicUsize::new(0),
            start_calls: AtomicUsize::new(0),
        });
        let service = SetupService::with_poll_timeout(
            vec!["https://app.example".to_owned()],
            completer,
            Arc::new(ManualClock::default()),
            SetupLimits {
                max_polls_per_flow: 2,
                max_polls: 4,
                setup_per_ip_per_minute: 1,
                creator_held_per_ip_per_minute: 1,
                max_pending_setup_flows: 1,
            },
            Duration::ZERO,
        );
        let router = setup_router_with_trusted_proxy_hops(service, trusted_proxy_hops);
        let status = async |forwarded_for: &str| {
            let mut request = Request::builder()
                .method(Method::GET)
                .uri(format!("/setup/creator-held?creator={creator}"))
                .header("X-Forwarded-For", forwarded_for)
                .body(Body::empty())
                .unwrap();
            request
                .extensions_mut()
                .insert(ConnectInfo(SocketAddr::new(proxy, 443)));
            router.clone().oneshot(request).await.unwrap().status()
        };

        assert_eq!(status("198.51.100.1").await, StatusCode::OK);
        assert_eq!(
            status("203.0.113.2").await,
            if trusted_proxy_hops == 0 {
                StatusCode::TOO_MANY_REQUESTS
            } else {
                StatusCode::OK
            }
        );
        assert_eq!(status("203.0.113.2").await, StatusCode::TOO_MANY_REQUESTS);
    }
}

#[tokio::test]
async fn reservation_releases_after_start_failure_terminal_completion_and_expiry() {
    let failed_start = limited_service(
        Arc::new(FailFirstStartCompleter(AtomicUsize::new(0))),
        Arc::new(ManualClock::default()),
        100,
        1,
    );
    assert_eq!(
        failed_start
            .begin(peer(), "https://app.example", "first")
            .await,
        Err(BeginError::Unavailable)
    );
    assert!(
        failed_start
            .begin(peer(), "https://app.example", "second")
            .await
            .is_ok()
    );

    let clock = Arc::new(ManualClock::default());
    let setup = limited_service(
        Arc::new(MockCompleter::new([Completion::DurableSuccess])),
        clock.clone(),
        100,
        1,
    );
    let completed = setup
        .begin(peer(), "https://app.example", "completed")
        .await
        .unwrap();
    assert_eq!(
        setup.begin(peer(), "https://app.example", "blocked").await,
        Err(BeginError::Unavailable)
    );
    assert_eq!(
        setup.trigger_completion(&completed.flow_id).await,
        PollResult::Complete
    );

    let failed = limited_service(
        Arc::new(MockCompleter::new([Completion::DefinitiveFailure])),
        Arc::new(ManualClock::default()),
        100,
        1,
    );
    let failed_flow = failed
        .begin(peer(), "https://app.example", "failed")
        .await
        .unwrap();
    assert_eq!(
        failed.trigger_completion(&failed_flow.flow_id).await,
        PollResult::Failed
    );
    assert!(
        failed
            .begin(peer(), "https://app.example", "after-failure")
            .await
            .is_ok()
    );

    let expiring = setup
        .begin(peer(), "https://app.example", "expiring")
        .await
        .unwrap();
    clock.advance(Duration::from_secs(300));
    assert!(
        setup
            .begin(peer(), "https://app.example", "after-expiry")
            .await
            .is_ok()
    );
    assert_eq!(setup.poll(&expiring.flow_id).await, PollResult::Expired);
}

#[tokio::test]
async fn cancelling_start_releases_reservation() {
    let entered = Arc::new(AtomicUsize::new(0));
    let changed = Arc::new(Notify::new());
    let release = Arc::new(Semaphore::new(0));
    let setup = limited_service(
        Arc::new(BlockingStartCompleter {
            entered: entered.clone(),
            changed: changed.clone(),
            release: release.clone(),
        }),
        Arc::new(ManualClock::default()),
        100,
        1,
    );
    let first = tokio::spawn({
        let setup = setup.clone();
        async move {
            setup
                .begin(peer(), "https://app.example", "cancelled")
                .await
        }
    });
    while entered.load(Ordering::SeqCst) < 1 {
        let notified = changed.notified();
        if entered.load(Ordering::SeqCst) < 1 {
            notified.await;
        }
    }
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let second = tokio::spawn({
        let setup = setup.clone();
        async move {
            setup
                .begin(peer(), "https://app.example", "replacement")
                .await
        }
    });
    while entered.load(Ordering::SeqCst) < 2 {
        let notified = changed.notified();
        if entered.load(Ordering::SeqCst) < 2 {
            notified.await;
        }
    }
    release.add_permits(1);
    assert!(second.await.unwrap().is_ok());
}

#[tokio::test]
async fn completion_survives_a_cancelled_request_and_then_releases_reservation() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let setup = SetupService::with_poll_timeout(
        vec!["https://app.example".to_owned()],
        Arc::new(BlockingCompleter {
            entered: entered.clone(),
            release: release.clone(),
        }),
        Arc::new(ManualClock::default()),
        runtime_limits(2, 4, 100, 1),
        Duration::from_secs(5),
    );
    let flow = setup
        .begin(peer(), "https://app.example", "complete")
        .await
        .unwrap();
    let flow_id = flow.flow_id.clone();
    let entered_wait = entered.notified();
    let request = tokio::spawn({
        let setup = setup.clone();
        let flow_id = flow_id.clone();
        async move { setup.trigger_completion(&flow_id).await }
    });
    entered_wait.await;
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert_eq!(
        setup
            .begin(peer(), "https://app.example", "still-completing")
            .await,
        Err(BeginError::Unavailable)
    );

    release.notify_one();
    assert_eq!(setup.poll(&flow_id).await, PollResult::Complete);
    assert!(
        setup
            .begin(peer(), "https://app.example", "after-complete")
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn setup_shell_renders_a_scannable_qr_for_a_full_length_auth_url() {
    // Real Bitkit setup URLs carry the shared capability and permission list, so they are far
    // longer than the mock ones elsewhere in this file. Assert that a realistic URL fits instead
    // of panicking at request time.
    let auth_request = paykit_sdk::PubkySessionBootstrap::new(PAYKIT_CLIENT_ID)
        .unwrap()
        .start_sign_in_auth(LOCAL_DEMO_CAPABILITIES)
        .await
        .unwrap();
    let authorization_url =
        append_bitkit_claim(auth_request.authorization_url(), LOCAL_DEMO_CAPABILITIES).unwrap();
    let response = request(
        setup_router(service_with_authorization_url(&authorization_url)),
        Method::GET,
        "/setup?return_to=https://app.example&state=state-1",
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 512 * 1024)
        .await
        .expect("setup shell body");
    let shell = String::from_utf8(bytes.to_vec()).expect("utf8 shell");
    assert!(shell.contains(r#"<svg aria-label="Bitkit authorization QR code""#));
    // The same URL stays in the DOM as a deep link for touch devices, HTML-escaped.
    assert!(shell.contains("x-bitkit-claim=paykit-access-v1.watch-only-account-v1"));
    assert!(shell.contains(r#"class="bitkit-btn""#));
}

#[tokio::test]
async fn setup_shell_renders_a_qr_for_a_link_with_a_signed_approval_request() {
    let request = "A".repeat(1_500);
    let link = format!("pubkyauth://signin_grant?x-pubky-dispatch-request={request}");
    let shell = setup_shell(service_with_authorization_url(&link)).await;
    assert!(shell.contains(r#"<svg aria-label="Bitkit authorization QR code""#));
}

#[tokio::test]
async fn valid_setup_preserves_polling_and_secret_free_callback_shell() {
    let response = request(
        setup_router(service(
            Arc::new(MockCompleter::new([])),
            Arc::new(ManualClock::default()),
        )),
        Method::GET,
        "/setup?return_to=https://app.example/path?x=1&state=%3C%2Fscript%3E%3Cimg%3E",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-security-policy"],
        "frame-ancestors https://app.example"
    );
    assert_eq!(response.headers()["cache-control"], "no-store");
    let shell = body(response).await;
    assert!(shell.contains("new Set([408,425,429,502,503,504])"));
    assert!(shell.contains("delay=500"));
    assert!(shell.contains("Math.min(delay*2,5000)"));
    assert!(shell.contains("postMessage({type:'paykit-setup-callback',state},targetOrigin)"));
    assert!(shell.contains(
        "postMessage({type:'paykit-setup-callback',state,error:'setup-failed'},targetOrigin)"
    ));
    assert_eq!(shell.matches("postMessage(").count(), 3);
    // The ready report is posted once, before the first poll is scheduled.
    let ready = "postMessage({type:'paykit-setup-ready',state},targetOrigin)";
    assert_eq!(shell.matches(ready).count(), 1);
    assert!(shell.find(ready).unwrap() < shell.find("setTimeout(poll,delay)").unwrap());
    // It is the script's first statement after the constants it reads, so a throw in the Bitkit
    // deep-link or QR clipboard wiring cannot keep a rendered page from reporting ready.
    let script = &shell[shell.find("<script>").unwrap()..];
    let ready_at = script.find(ready).unwrap();
    assert!(ready_at < script.find("const bitkitButton=").unwrap());
    assert!(ready_at < script.find("const qr=").unwrap());
    assert!(!shell.contains("</script><img"));
    assert!(shell.contains("\\u003c/script\\u003e\\u003cimg\\u003e"));
    assert!(shell.contains(r#"data-testid="paykit-auth-qr""#));
    assert!(!shell.contains("companion"));
    assert!(!shell.contains("authenticate-paykit"));
    assert!(!shell.contains("docker compose exec"));
    assert!(shell.contains(r#"<svg aria-label="Bitkit authorization QR code""#));
    // The SVG is inlined into HTML, so the standalone-document prolog must be gone.
    assert!(!shell.contains("<?xml"));

    let script = shell
        .split_once("<script>")
        .expect("setup shell contains polling script")
        .1;
    // The only answer the page reads names the creator that the next setup is for.
    assert_eq!(
        script
            .matches("if(response.status===409){const {creator}=await response.json();")
            .count(),
        1
    );
    assert_eq!(script.matches("response.json").count(), 1);
    for forbidden in ["pubkyauth://", "response.text", "console."] {
        assert!(
            !script.contains(forbidden),
            "setup script contained forbidden value {forbidden}"
        );
    }
    for forbidden in [
        "xpub",
        "/claim",
        "window.location.assign",
        "location.href",
        "<input",
    ] {
        assert!(
            !shell.contains(forbidden),
            "setup shell contained forbidden value {forbidden}"
        );
    }
}

#[tokio::test]
async fn setup_shell_matches_the_bitkit_qr_and_touch_deep_link_shape() {
    let authorization_url = "pubkyauth://signin?secret=mock&label=<approve>";
    let response = request(
        setup_router(service_with_authorization_url(authorization_url)),
        Method::GET,
        "/setup?return_to=https://app.example/callback&state=opaque",
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert_eq!(
        response.headers()["content-security-policy"],
        "frame-ancestors https://app.example"
    );
    let shell = body(response).await;
    assert!(shell.contains(
        "<main><div class=\"qr-wrap\"><button type=\"button\" class=\"qr\" data-testid=\"paykit-auth-qr\" data-url=\"pubkyauth://signin?secret=mock&amp;label=&lt;approve&gt;\" aria-label=\"Copy authorization link\">"
    ));
    assert!(shell.contains(
        "<a class=\"bitkit-btn\" href=\"pubkyauth://signin?secret=mock&amp;label=&lt;approve&gt;\">Continue with Bitkit</a></main>"
    ));
    assert!(
        shell.contains("main{width:100%;display:flex;align-items:center;justify-content:center}")
    );
    assert!(shell.contains("@media (pointer:coarse){.qr-wrap{display:none}"));
    assert!(!shell.contains("companion"));
    assert!(!shell.contains("authenticate-paykit"));
    assert!(!shell.contains("xpub"));
    // The QR's copy value and the touch link.
    assert_eq!(shell.matches("pubkyauth://signin?").count(), 2);
    assert!(shell.contains("new Set([408,425,429,502,503,504])"));
    assert!(shell.contains("delay=500"));
    assert!(shell.contains("Math.min(delay*2,5000)"));
    assert!(shell.contains("navigator.clipboard.writeText(qr.dataset.url)"));
    assert!(shell.contains("const state=\"opaque\";const targetOrigin=\"https://app.example\""));
    assert!(shell.contains("postMessage({type:'paykit-setup-callback',state},targetOrigin)"));
    assert!(shell.contains(
        "postMessage({type:'paykit-setup-callback',state,error:'setup-failed'},targetOrigin)"
    ));
}

#[tokio::test]
async fn setup_iframe_escapes_the_auth_url_and_keeps_it_out_of_the_script() {
    let response = request(
        setup_router(service(
            Arc::new(InstructionCompleter),
            Arc::new(ManualClock::default()),
        )),
        Method::GET,
        "/setup?return_to=https://app.example/callback&state=opaque",
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let shell = body(response).await;
    let (instructions, script) = shell
        .split_once("<script>")
        .expect("setup shell contains polling script");
    // The URL reaches the page only in the markup, HTML-escaped, as the QR's copy value and the
    // touch-device deep link, and never in the script source.
    assert!(
        instructions
            .contains(r#"data-url="pubkyauth://signin?secret=mock&amp;label=&lt;approve&gt;""#)
    );
    assert!(instructions.contains(
        r#"<a class="bitkit-btn" href="pubkyauth://signin?secret=mock&amp;label=&lt;approve&gt;""#
    ));
    assert!(!script.contains("pubkyauth://signin?secret=mock"));
}

async fn setup_shell(service: SetupService) -> String {
    let response = request(
        setup_router(service),
        Method::GET,
        "/setup?return_to=https://app.example/callback&state=opaque",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    body(response).await
}

async fn reconnect_shell(service: SetupService, creator: &str) -> String {
    let response = request(
        setup_router(service),
        Method::GET,
        &format!(
            "/setup/reconnect?return_to=https://app.example/callback&state=opaque&creator={creator}"
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    body(response).await
}

fn qr_markup(shell: &str) -> &str {
    let start = shell
        .find("<button type=\"button\" class=\"qr\"")
        .expect("setup shell contains the QR");
    let end = shell[start..].find("</button>").expect("QR button closes") + start;
    &shell[start..end]
}

#[tokio::test]
async fn android_bitkit_button_targets_the_configured_bitkit_package() {
    // A canonical grant URL can still carry `'`, `&` and percent-encoded markup in its query.
    let authorization_url = "pubkyauth://signin_grant?secret=mock&label='%22%3E%3C/script%3E;end&x-bitkit-claim=watch-only-account-v1";
    let plain_href = "pubkyauth://signin_grant?secret=mock&amp;label=&#39;%22%3E%3C/script%3E;end&amp;x-bitkit-claim=watch-only-account-v1";
    let without_network = setup_shell(service_with_authorization_url(authorization_url)).await;

    for (network, package) in [
        (BitcoinNetwork::Mainnet, "to.bitkit"),
        (BitcoinNetwork::Testnet, "to.bitkit.tnet"),
        (BitcoinNetwork::Regtest, "to.bitkit.dev"),
    ] {
        let shell = setup_shell(
            service_with_authorization_url(authorization_url).with_bitcoin_network(network),
        )
        .await;
        let (markup, script) = shell
            .split_once("<script>")
            .expect("setup shell contains polling script");

        // The plain link stays the default href; the intent URL is an escaped attribute value.
        assert!(markup.contains(&format!(
            "<a class=\"bitkit-btn\" href=\"{plain_href}\" data-android-href=\"intent://signin_grant?secret=mock&amp;label=&#39;%22%3E%3C/script%3E;end&amp;x-bitkit-claim=watch-only-account-v1#Intent;scheme=pubkyauth;package={package};end\" data-ios-href=\"bitkit://pubky-auth/setup?secret=mock&amp;label=&#39;%22%3E%3C/script%3E;end&amp;x-bitkit-claim=watch-only-account-v1\">Continue with Bitkit</a></main>"
        )));
        assert_eq!(qr_markup(&shell), qr_markup(&without_network));
        assert_eq!(shell.matches("<script>").count(), 1);
        assert_eq!(shell.matches("</script>").count(), 1);
        assert!(script.contains(
            "if(bitkitButton.dataset.androidHref&&/Android/i.test(userAgent)){bitkitButton.href=bitkitButton.dataset.androidHref;}else if(bitkitButton.dataset.iosHref&&(/iPhone|iPad|iPod/i.test(userAgent)||(/Macintosh/i.test(userAgent)&&navigator.maxTouchPoints>1))){bitkitButton.href=bitkitButton.dataset.iosHref;bitkitButton.target='_top';}"
        ));
        for forbidden in ["intent://", "bitkit://", "pubkyauth", "secret=mock"] {
            assert!(
                !script.contains(forbidden),
                "setup script contained forbidden value {forbidden}"
            );
        }
    }
}

#[tokio::test]
async fn android_reconnect_targets_bitkit_and_keeps_the_paykit_only_qr() {
    let creator = "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo";
    let reconnect_service = || {
        service(
            Arc::new(ReconnectCompleter(
                paykit_server::domain::locks::parse_creator(creator).unwrap(),
            )),
            Arc::new(ManualClock::default()),
        )
    };
    let without_network = reconnect_shell(reconnect_service(), creator).await;
    let with_network = reconnect_shell(
        reconnect_service().with_bitcoin_network(BitcoinNetwork::Testnet),
        creator,
    )
    .await;

    assert!(with_network.contains(
        "<a class=\"bitkit-btn\" href=\"pubkyauth://signin_grant?x-bitkit-claim=paykit-access-v1\" data-android-href=\"intent://signin_grant?x-bitkit-claim=paykit-access-v1#Intent;scheme=pubkyauth;package=to.bitkit.tnet;end\" data-ios-href=\"bitkit://pubky-auth/setup?x-bitkit-claim=paykit-access-v1\">Continue with Bitkit</a>"
    ));
    assert_eq!(
        with_network
            .matches("x-bitkit-claim=paykit-access-v1")
            .count(),
        // The touch link, its Android and iOS variants, and the QR's copy value.
        4
    );
    assert!(!with_network.contains("watch-only-account-v1"));
    assert_eq!(qr_markup(&with_network), qr_markup(&without_network));
}

#[tokio::test]
async fn bitkit_button_has_no_android_link_without_an_android_package() {
    let grant_url = "pubkyauth://signin_grant?secret=mock&x-bitkit-claim=watch-only-account-v1";
    // The iOS handoff needs no package: Bitkit iOS registers `bitkit` on every network.
    let plain_anchor = "<a class=\"bitkit-btn\" href=\"pubkyauth://signin_grant?secret=mock&amp;x-bitkit-claim=watch-only-account-v1\" data-ios-href=\"bitkit://pubky-auth/setup?secret=mock&amp;x-bitkit-claim=watch-only-account-v1\">Continue with Bitkit</a>";
    for service in [
        service_with_authorization_url(grant_url),
        service_with_authorization_url(grant_url).with_bitcoin_network(BitcoinNetwork::Signet),
    ] {
        let shell = setup_shell(service).await;
        assert!(shell.contains(plain_anchor));
        assert!(!shell.contains("data-android-href"));
    }

    let shell = setup_shell(
        service_with_authorization_url("pubkyauth://signin?secret=mock&label=<approve>")
            .with_bitcoin_network(BitcoinNetwork::Mainnet),
    )
    .await;
    assert!(shell.contains(
        "<a class=\"bitkit-btn\" href=\"pubkyauth://signin?secret=mock&amp;label=&lt;approve&gt;\">Continue with Bitkit</a>"
    ));
    assert!(!shell.contains("data-android-href"));
    assert!(!shell.contains("data-ios-href"));
    assert!(!shell.contains("intent://"));
}

#[tokio::test]
async fn wildcard_setup_policy_uses_the_callers_concrete_origin() {
    let setup = SetupService::with_poll_timeout(
        vec!["*".to_owned()],
        Arc::new(MockCompleter::new([])),
        Arc::new(ManualClock::default()),
        runtime_limits(2, 4, 100, 100),
        Duration::ZERO,
    );
    let response = request(
        setup_router(setup),
        Method::GET,
        "/setup?return_to=https://creator.example/callback&state=opaque",
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-security-policy"],
        "frame-ancestors https://creator.example"
    );
    let shell = body(response).await;
    assert!(shell.contains("targetOrigin=\"https://creator.example\""));
    assert!(!shell.contains("targetOrigin=\"*\""));

    let wildcard = SetupService::with_poll_timeout(
        vec!["*".to_owned()],
        Arc::new(MockCompleter::new([])),
        Arc::new(ManualClock::default()),
        runtime_limits(2, 4, 100, 100),
        Duration::ZERO,
    );
    for return_to in [
        "not a URL",
        "/relative/callback",
        "//creator.example/callback",
        "pubky://creator.example/callback",
        "https://",
        "https://user:password@creator.example/callback",
    ] {
        assert_eq!(
            wildcard.begin(peer(), return_to, "opaque").await,
            Err(BeginError::InvalidRequest),
            "wildcard accepted invalid return_to {return_to:?}"
        );
    }
    let oversized = format!("https://creator.example/{}", "x".repeat(2049));
    assert_eq!(
        wildcard.begin(peer(), &oversized, "opaque").await,
        Err(BeginError::InvalidRequest)
    );
}
