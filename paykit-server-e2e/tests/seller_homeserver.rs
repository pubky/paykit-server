//! A seller's folder on a real Homeserver, as the server works in it.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use paykit_sdk_v02::rail::FakeRail;
use paykit_server::{
    config::PaykitNetwork, persistence::HomeserverGrant, seller_app::SellerAppEnv,
};
use pubky::{ClientId, GRANT_JWS_TYP, GrantClaims, GrantId, GrantManager, Keypair, PubkySigner};
use pubky_dispatch_client::{app::HistoryHomeserver, transport::TransportError};
use pubky_dispatch_core::history::MAX_STORED_LEN;
use pubky_testnet::{EphemeralTestnet, pubky_homeserver::ConnectionString};
use tokio::task::JoinSet;

const HISTORY: &str = "/priv/paykit/v1/payee/labels/shop/history/file/";
const CAPABILITY: &str = "/priv/paykit/v1/payee/labels/shop/:rw";

struct Shop {
    testnet: EphemeralTestnet,
    env: SellerAppEnv,
    seller: Keypair,
    signer: PubkySigner,
}

impl Shop {
    /// A seller with a Homeserver. They and the server look for it on their own.
    async fn open() -> Self {
        let database = std::env::var("TEST_DATABASE_URL").expect("isolated PostgreSQL required");
        let testnet = EphemeralTestnet::builder()
            .postgres(ConnectionString::new(&database).unwrap())
            .build()
            .await
            .unwrap();
        let server = testnet.sdk().unwrap();
        let rail = Arc::new(FakeRail::new());
        let env = SellerAppEnv::new(PaykitNetwork::Testnet, &server, rail).unwrap();
        let seller = Keypair::random();
        let signer = testnet.sdk().unwrap().signer(seller.clone());
        let homeserver = testnet.homeserver_app().public_key();
        signer.signup(&homeserver, None).await.unwrap();
        Self {
            testnet,
            env,
            seller,
            signer,
        }
    }

    /// The seller lets the server into the folder of their history.
    fn grant(&self) -> Grant {
        let key = Keypair::random();
        let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs();
        let claims = GrantClaims {
            iss: self.seller.public_key(),
            client_id: ClientId::new("app.paykit.server").unwrap(),
            caps: vec![CAPABILITY.parse().unwrap()],
            cnf: key.public_key(),
            jti: GrantId::generate(),
            iat: now,
            exp: now + 3_600,
        };
        Grant {
            id: claims.jti.clone(),
            text: claims.sign(&self.seller, GRANT_JWS_TYP),
            key: key.secret(),
        }
    }

    async fn open_with(&self, grant: &Grant) -> Result<Box<dyn HistoryHomeserver>, TransportError> {
        let grant = HomeserverGrant {
            grant: grant.text.clone().into(),
            client_key: grant.key.into(),
        };
        self.env.homeservers.open(self.key(), grant).await
    }

    fn key(&self) -> [u8; 32] {
        self.seller.public_key().to_bytes()
    }

    async fn put(&self, at: &dyn HistoryHomeserver, name: &str, file: &[u8]) {
        let put = at.put(self.key(), format!("{HISTORY}{name}"), file.to_vec());
        assert_eq!(put.await, Ok(()));
    }

    async fn get(
        &self,
        at: &dyn HistoryHomeserver,
        name: &str,
    ) -> Result<Option<Vec<u8>>, TransportError> {
        at.get(self.key(), format!("{HISTORY}{name}"), None).await
    }
}

struct Grant {
    id: GrantId,
    text: String,
    key: [u8; 32],
}

#[tokio::test]
async fn files_are_kept_read_listed_and_removed() {
    let shop = Shop::open().await;
    let grant = shop.grant();
    let homeserver: Arc<dyn HistoryHomeserver> = shop.open_with(&grant).await.unwrap().into();
    let at = homeserver.as_ref();
    let list = async || at.list(shop.key(), HISTORY.to_owned()).await;
    assert_eq!(at.is_current(shop.key()).await, Ok(true));
    assert_eq!(list().await, Ok(Vec::new()));
    assert_eq!(shop.get(at, "missing").await, Ok(None));
    // The caller gives no time for this one.
    let in_no_time = at.get(shop.key(), format!("{HISTORY}missing"), Some(0));
    assert_eq!(in_no_time.await, Err(TransportError::Timeout));

    // More than the Homeserver lists at once.
    let names: Vec<_> = (0..2_100).map(|name| format!("file-{name:04}")).collect();
    for names in names.chunks(50) {
        let mut puts = JoinSet::new();
        for name in names.iter().cloned() {
            let (homeserver, key) = (Arc::clone(&homeserver), shop.key());
            puts.spawn(async move {
                let path = format!("{HISTORY}{name}");
                homeserver.put(key, path, name.into_bytes()).await
            });
        }
        assert!(puts.join_all().await.iter().all(Result::is_ok));
    }
    shop.put(at, "folder/file", b"not in this folder").await;
    let listed = list().await.unwrap();
    assert_eq!(listed.len(), names.len());
    assert_eq!(
        listed.into_iter().collect::<BTreeSet<_>>(),
        names.into_iter().collect()
    );
    let file = shop.get(at, "file-2099").await;
    assert_eq!(file, Ok(Some(b"file-2099".to_vec())));

    for _ in 0..2 {
        let removed = at.delete(shop.key(), format!("{HISTORY}file-0000"));
        assert_eq!(removed.await, Ok(()));
    }
    assert_eq!(shop.get(at, "file-0000").await, Ok(None));

    let mut large = vec![b'a'; MAX_STORED_LEN];
    shop.put(at, "largest", &large).await;
    assert_eq!(shop.get(at, "largest").await, Ok(Some(large.clone())));
    large.push(b'a');
    shop.put(at, "larger", &large).await;
    assert_eq!(
        shop.get(at, "larger").await,
        Err(TransportError::TooLarge(MAX_STORED_LEN as u64))
    );
}

#[tokio::test]
async fn only_a_refusal_counts_as_one() {
    let shop = Shop::open().await;
    let grant = shop.grant();
    let homeserver = shop.open_with(&grant).await.unwrap();
    let at = homeserver.as_ref();
    shop.put(at, "file", b"kept").await;
    let elsewhere = "/priv/paykit/v1/payer/history/file/".to_owned();
    let refused = [
        at.list(shop.key(), elsewhere.clone()).await.err(),
        at.get(shop.key(), format!("{elsewhere}file"), None)
            .await
            .err(),
        at.put(shop.key(), format!("{elsewhere}file"), vec![1])
            .await
            .err(),
        at.delete(shop.key(), format!("{elsewhere}file"))
            .await
            .err(),
    ];
    for refused in refused {
        assert!(
            matches!(refused, Some(TransportError::Refused(_))),
            "{refused:?}"
        );
    }

    // The next session takes the place of this one.
    let next = shop.open_with(&grant).await.unwrap();
    let replaced = shop.get(at, "file").await;
    assert!(
        matches!(replaced, Err(TransportError::Other(_))),
        "{replaced:?}"
    );
    let at = next.as_ref();
    assert_eq!(shop.get(at, "file").await, Ok(Some(b"kept".to_vec())));

    let bitkit = ClientId::new("bitkit").unwrap();
    let bitkit = shop.signer.signin(bitkit).await.unwrap();
    GrantManager::new(&bitkit).revoke(&grant.id).await.unwrap();
    let ended = [
        shop.get(at, "file").await.err(),
        at.list(shop.key(), HISTORY.to_owned()).await.err(),
    ];
    for ended in ended {
        assert!(matches!(ended, Some(TransportError::Other(_))), "{ended:?}");
    }
    let opened = shop.open_with(&grant).await.err();
    assert!(
        matches!(opened, Some(TransportError::Refused(_))),
        "{opened:?}"
    );
}

#[tokio::test]
async fn a_seller_who_moves_is_found_at_the_next_homeserver() {
    let mut shop = Shop::open().await;
    let grant = shop.grant();
    let first = shop.open_with(&grant).await.unwrap();
    shop.put(first.as_ref(), "file", b"left behind").await;
    let next = shop.testnet.create_random_homeserver().await.unwrap();
    let next = next.public_key();
    shop.signer.signup(&next, None).await.unwrap();
    assert_eq!(first.is_current(shop.key()).await, Ok(false));

    let second = shop.open_with(&grant).await.unwrap();
    assert_eq!(second.is_current(shop.key()).await, Ok(true));
    assert_eq!(shop.get(second.as_ref(), "file").await, Ok(None));
    // The one before still answers. So nothing that it says counts without the question above.
    let file = shop.get(first.as_ref(), "file").await;
    assert_eq!(file, Ok(Some(b"left behind".to_vec())));
}

#[tokio::test]
async fn a_homeserver_that_is_gone_says_nothing() {
    let shop = Shop::open().await;
    let grant = shop.grant();
    let homeserver = shop.open_with(&grant).await.unwrap();
    shop.put(homeserver.as_ref(), "file", b"kept").await;
    let key = shop.key();
    let Shop { testnet, env, .. } = shop;
    drop(testnet);
    let path = || format!("{HISTORY}file");
    let answers = async {
        let granted = HomeserverGrant {
            grant: grant.text.clone().into(),
            client_key: grant.key.into(),
        };
        [
            ("list", homeserver.list(key, HISTORY.to_owned()).await.err()),
            ("get", homeserver.get(key, path(), None).await.err()),
            ("put", homeserver.put(key, path(), vec![1]).await.err()),
            ("delete", homeserver.delete(key, path()).await.err()),
            ("open", env.homeservers.open(key, granted).await.err()),
        ]
    };
    let answers = tokio::time::timeout(Duration::from_secs(120), answers).await;
    let answers = answers.expect("every call ends");
    let is_unknown = |answer: &Option<_>| matches!(answer, Some(TransportError::Other(_)));
    assert!(
        answers.iter().all(|(_, answer)| is_unknown(answer)),
        "{answers:?}"
    );
}
