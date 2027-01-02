use std::sync::Arc;

use async_trait::async_trait;
use axum::{
    Extension,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ed25519_dalek::{Signer, SigningKey};
use paykit_server::{
    application::{
        connection_status::{ConnectionStatusService, RequestDeliveries, RequestDelivery},
        create_invoice::{SessionValidationError, SessionValidator},
    },
    config::{Config, ConfigEnvironment},
    domain::locks::{BundleId, CreatorPubky},
    http::{auth::SignedServiceAuth, connection_status::connection_status_router},
    persistence::PersistenceError,
};
use tower::ServiceExt;

const CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
const BUNDLE: &str = "000G40R40M30E209185GR38E1W";

type Delivery = Result<Option<RequestDelivery>, PersistenceError>;
type Creator = Result<(), SessionValidationError>;

struct FakeRequests(Delivery);

#[async_trait]
impl RequestDeliveries for FakeRequests {
    async fn delivery(&self, creator: &CreatorPubky, bundle_id: &BundleId) -> Delivery {
        assert_eq!(creator.to_string(), CREATOR);
        assert_eq!(bundle_id.to_string(), BUNDLE);
        self.0
    }
}

struct FakeCreators(Creator);

#[async_trait]
impl SessionValidator for FakeCreators {
    async fn validate(&self, _: &CreatorPubky) -> Creator {
        self.0
    }
}

fn config_for(key: &SigningKey) -> Config {
    let key = pubky::PublicKey::from(
        pubky::pkarr::PublicKey::try_from(key.verifying_key().as_bytes()).unwrap(),
    )
    .to_string();
    Config::from_toml_and_environment(
        &format!(
            r#"
[http]
listen_addr = "127.0.0.1:8080"
[signed_services]
trusted_public_keys = ["{key}"]
[setup]
allowed_origins = ["https://app.example"]
[paykit]
client_id = "app.paykit.server"
app_id = "paykit-server"
network = "testnet"
[bitcoin]
network = "testnet"
[electrum]
endpoint = "ssl://electrum.example:50002"
[outbox]
poll_interval = "5s"
[limits]
request_body_bytes = 16384
[rate_limits]
signed_requests_per_second = 100
signed_burst = 200
"#,
        ),
        ConfigEnvironment {
            database_url: Some("postgres://paykit:secret@localhost/paykit".to_owned()),
            master_key: Some("AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE".to_owned()),
        },
    )
    .unwrap()
}

fn signed_request(key: &SigningKey, body: Vec<u8>) -> Request<Body> {
    let preimage =
        paykit_server::http::auth::signature_preimage("POST", "/connections/status", &body);
    Request::builder()
        .method(Method::POST)
        .uri("/connections/status")
        .header(
            "X-Paykit-Signature",
            URL_SAFE_NO_PAD.encode(key.sign(&preimage).to_bytes()),
        )
        .body(Body::from(body))
        .unwrap()
}

async fn body(response: axum::response::Response) -> String {
    String::from_utf8(
        to_bytes(response.into_body(), 32 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}

async fn ask(
    delivery: Delivery,
    creator: Creator,
    signed_by: [u8; 32],
    request: String,
) -> (StatusCode, String) {
    let service = ConnectionStatusService::new(
        Arc::new(FakeRequests(delivery)),
        Arc::new(FakeCreators(creator)),
    );
    let trusted = config_for(&SigningKey::from_bytes(&[7; 32]));
    let router = connection_status_router(Arc::new(service)).layer(Extension(Arc::new(
        SignedServiceAuth::from_config(&trusted),
    )));
    let key = SigningKey::from_bytes(&signed_by);
    let response = router.oneshot(signed_request(&key, request.into_bytes()));
    let response = response.await.unwrap();
    (response.status(), body(response).await)
}

fn request() -> String {
    format!(r#"{{"bundle_id":"{BUNDLE}","creator":"{CREATOR}"}}"#)
}

/// Every word that there is.
#[tokio::test]
async fn the_state_says_how_far_the_request_has_come() {
    use RequestDelivery::{Delivered, Sent, Unsent};
    use SessionValidationError::{Invalid, ReconnectRequired, Unavailable};
    for (delivery, creator, state) in [
        (Unsent, Ok(()), "none"),
        (Sent, Ok(()), "handshake"),
        (Delivered, Ok(()), "connected"),
        (Unsent, Err(ReconnectRequired), "recovery_required"),
        (Sent, Err(ReconnectRequired), "recovery_required"),
        (Delivered, Err(ReconnectRequired), "connected"),
        (Unsent, Err(Invalid), "recovery_required"),
        // The app still joins the creator's Dispatch, which needs nobody.
        (Unsent, Err(Unavailable), "none"),
    ] {
        let answer = ask(Ok(Some(delivery)), creator, [7; 32], request()).await;
        let expected = format!(r#"{{"state":"{state}"}}"#);
        assert_eq!(answer, (StatusCode::OK, expected));
    }
}

#[tokio::test]
async fn an_error_is_no_state() {
    let known = Ok(Some(RequestDelivery::Unsent));
    let no_bundle = request().replace(BUNDLE, "bundle");
    for (delivery, signed_by, request, status, code) in [
        (Ok(None), 7, request(), StatusCode::NOT_FOUND, "not_found"),
        (
            Err(PersistenceError::Unavailable),
            7,
            request(),
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
        ),
        (
            known,
            8,
            request(),
            StatusCode::UNAUTHORIZED,
            "invalid_signature",
        ),
        (
            known,
            7,
            no_bundle,
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
    ] {
        let (answered, answer) = ask(delivery, Ok(()), [signed_by; 32], request).await;
        assert_eq!(answered, status, "{answer}");
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(answer["error"]["code"], code);
        assert!(answer.get("state").is_none());
    }
}
