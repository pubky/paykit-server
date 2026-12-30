//! What the sellers' apps run on, against a real Homeserver.

use std::{sync::Arc, time::Duration};

use paykit_sdk_v02::rail::FakeRail;
use paykit_server::{config::PaykitNetwork, seller_app::SellerAppEnv};
use pubky::{ClientId, Keypair, Pubky};
use pubky_dispatch_client::transport::{Request, TimeoutClass, Transport, TransportError};
use pubky_testnet::{EphemeralTestnet, pubky_homeserver::ConnectionString};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
    time::timeout,
};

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

/// No app's requests wait for room on another's connection, and a closed app leaves none behind.
#[tokio::test]
async fn each_way_to_an_own_dispatch_has_connections_of_its_own() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (opened, mut connections) = mpsc::unbounded_channel();
    let (closed, mut closings) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        for number in 0.. {
            let (mut connection, _) = listener.accept().await.unwrap();
            opened.send(number).unwrap();
            let closed = closed.clone();
            tokio::spawn(async move {
                let (mut request, mut part) = (Vec::new(), [0; 4096]);
                while let Ok(read @ 1..) = connection.read(&mut part).await {
                    request.extend_from_slice(&part[..read]);
                    // None of these requests has a body, so each ends with its headers.
                    if request.ends_with(b"\r\n\r\n") {
                        let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
                        connection.write_all(answer).await.unwrap();
                        request.clear();
                    }
                }
                closed.send(number).unwrap();
            });
        }
    });

    let pubky = Pubky::testnet().unwrap();
    let env = SellerAppEnv::new(PaykitNetwork::Testnet, &pubky, Arc::new(FakeRail::new())).unwrap();
    let ask = async |way: &Arc<dyn Transport>| {
        let request = Request {
            method: "GET".into(),
            origin: origin.clone(),
            path_and_query: "/".into(),
            headers: Vec::new(),
            body: Vec::new(),
            timeout: TimeoutClass::Ordinary,
        };
        assert_eq!(way.send(request).await.unwrap().status, 200);
    };
    let (one, another) = (
        (env.own_transport)().unwrap(),
        (env.own_transport)().unwrap(),
    );
    ask(&one).await;
    ask(&another).await;
    ask(&one).await;
    assert_eq!(connections.try_recv(), Ok(0));
    assert_eq!(connections.try_recv(), Ok(1));
    assert!(connections.try_recv().is_err(), "a connection was not kept");

    let wait = Duration::from_secs(5);
    drop(one);
    assert_eq!(timeout(wait, closings.recv()).await, Ok(Some(0)));
    drop(another);
    assert_eq!(timeout(wait, closings.recv()).await, Ok(Some(1)));
}
