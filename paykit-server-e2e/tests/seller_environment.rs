//! What the sellers' apps run on, against a real Homeserver.

use std::sync::Arc;

use paykit_sdk_v02::rail::FakeRail;
use paykit_server::{config::PaykitNetwork, seller_app::SellerAppEnv};
use pubky::{ClientId, Keypair};
use pubky_dispatch_client::transport::TransportError;
use pubky_testnet::{EphemeralTestnet, pubky_homeserver::ConnectionString};

const LARGEST: usize = 512 * 1024;

#[tokio::test]
async fn public_files_are_read_up_to_a_limit() {
    let database = std::env::var("TEST_DATABASE_URL").expect("isolated PostgreSQL required");
    let testnet = EphemeralTestnet::builder()
        .postgres(ConnectionString::new(&database).unwrap())
        .build()
        .await
        .unwrap();
    let pubky = testnet.sdk().unwrap();
    let seller = Keypair::random();
    let signer = pubky.signer(seller.clone());
    let homeserver = testnet.homeserver_app().public_key();
    signer.signup(&homeserver, None).await.unwrap();
    let client = ClientId::new("app.paykit.server").unwrap();
    let files = signer.signin(client).await.unwrap().storage();
    files.put("/pub/shop/small", b"{}".to_vec()).await.unwrap();
    for (path, size) in [("largest", LARGEST), ("larger", LARGEST + 1)] {
        let path = format!("/pub/shop/{path}");
        files.put(path, vec![b'a'; size]).await.unwrap();
    }

    let env = SellerAppEnv::new(PaykitNetwork::Testnet, &pubky, Arc::new(FakeRail::new())).unwrap();
    let read = async |name: &str| {
        let owner = seller.public_key().to_bytes();
        env.homeserver
            .get(owner, format!("/pub/shop/{name}"), None)
            .await
    };
    assert_eq!(read("small").await, Ok(Some(b"{}".to_vec())));
    assert_eq!(read("largest").await, Ok(Some(vec![b'a'; LARGEST])));
    assert_eq!(
        read("larger").await,
        Err(TransportError::TooLarge(LARGEST as u64))
    );
    assert_eq!(read("missing").await, Ok(None));
    // The caller gives no time for this one.
    let owner = seller.public_key().to_bytes();
    let in_no_time = env.homeserver.get(owner, "/pub/shop/small".into(), Some(0));
    assert_eq!(in_no_time.await, Err(TransportError::Timeout));

    // An identity without a Homeserver doesn't count as one without the file.
    let stranger = Keypair::random().public_key().to_bytes();
    let unknown = env
        .homeserver
        .get(stranger, "/pub/shop/small".into(), None)
        .await;
    assert!(matches!(unknown, Err(TransportError::Other(_))));
}
