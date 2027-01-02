//! Sellers for tests: the real server side and the real Dispatch signer, with a local relay,
//! PostgreSQL and a scripted Dispatch.
#![allow(dead_code)]

use std::{future::Future, sync::Arc, thread, time::Duration};

use bitcoin::{
    Network,
    bip32::{ChildNumber, Xpriv, Xpub},
    secp256k1::Secp256k1,
};
use http_relay::HttpRelay;
use paykit_lib_v02::{Label, signer::PaykitProtocol};
use paykit_sdk_v02::{
    AppScopes, PayOptions, PayOutcome, Paykit, PaykitConfig, PaykitError, Refusal, RequestStatus,
    RequestView, RequestedScopes, Timer,
    rail::{FakeRail, Rail},
};
use paykit_server::{
    config::{BitcoinNetwork, Config, ConfigEnvironment},
    crypto::Crypto,
    domain::{
        locks::{CreatorPubky, ReaderPubky, parse_creator, parse_reader},
        receiving::{BitcoinAccount, UsdtAddress},
    },
    persistence::{HomeserverGrant, Seller, SellerApps, run_migrations},
    seller_app::{NewTransport, SellerAppEnv, SellerAppHost, can_sell},
    seller_feeds::SellerFeeds,
    seller_history::SellerHomeservers,
    seller_payments::SellerPayments,
    seller_setup::{SellerSetup, SellerSetupError, SellerSetups},
    setup_orchestration::PubkyCompanionRelay,
};
use paykit_server_e2e::{
    auth_relay_inbox,
    bitkit::{
        Account, approve_setup_link, post_account, post_approval, post_message, signed_account,
    },
    postgres::TestDatabase,
};
use pubky::{EncryptedHttpRelayInboxChannel, Keypair, PubkyHttpClient, PubkySigner};
use pubky_dispatch::limits::Limits;
use pubky_dispatch_client::{
    app::{HistoryHomeserver, HomeserverReader, Protocol as _},
    approval::ApprovalLink,
    clock::{Clock, TestClock},
    store::{MemoryStore, StoreHandle, WriteBatch, client_namespace},
    testing::TestIdentity,
    transport::{BoxFuture, Transport, TransportError},
};
use pubky_dispatch_core::{
    records::{
        AppCert, AppCertBody, AppRecord, AppRecordBody, Approval, ApprovalClaim, IdentityDoc,
        app_record_path,
    },
    scopes::Permission,
};
use pubky_dispatch_harness::{Backend, World as DispatchWorld, parties::Asking};
use pubky_dispatch_signer::{
    AppStanding, CertChange, Protocol, Protocols, ScopeDef, Signer, UserConfirmed,
};
use sqlx::{Executor, PgPool};
use tokio::sync::Notify;
use url::Url;
use uuid::Uuid;

/// Long enough for a local relay to answer with what is there.
pub const WAIT: Duration = Duration::from_secs(5);

/// The key that the Shop's server signs its requests with.
pub const SHOP_KEY: [u8; 32] = [11; 32];

/// Where the grant for this link is posted. Whoever knows the link can do that.
pub fn grant_channel(world: &World, link: &str) -> EncryptedHttpRelayInboxChannel {
    let secret = ApprovalLink::parse(link).unwrap().auth().secret;
    EncryptedHttpRelayInboxChannel::new(world.setups.relay.clone(), secret).unwrap()
}

/// Waits until the server has dealt with the grant for this link.
pub async fn wait_for_grant(world: &World, link: &str) {
    let relay = grant_channel(world, link);
    let http = PubkyHttpClient::new().unwrap();
    let taken = async {
        while relay.check_ack(&http).await.unwrap() != Some(true) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(WAIT, taken).await.unwrap();
}

pub struct World {
    pub database: TestDatabase,
    pub crypto: Arc<Crypto>,
    pub dispatch: DispatchWorld,
    /// Every payment of the buyers.
    pub rail: Arc<FakeRail>,
    pub http: reqwest::Client,
    pub setups: SellerSetups,
    _relay: HttpRelay,
}

impl World {
    pub async fn new() -> Self {
        let database = TestDatabase::create().await;
        run_migrations(database.pool()).await.unwrap();
        Self::on(database).await
    }

    pub async fn on(database: TestDatabase) -> Self {
        let crypto = Arc::new(Crypto::from_master_key(&[1; 32]).unwrap());
        let dispatch = DispatchWorld::start(Backend::Scripted).unwrap().unwrap();
        let clock = Arc::clone(dispatch.clock()) as Arc<dyn Clock>;
        let rail = Arc::new(FakeRail::with_clock(clock));
        let relay = HttpRelay::builder().http_port(0).run().await.unwrap();
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let setups = SellerSetups {
            feeds: Arc::new(SellerFeeds::new(host(
                database.pool(),
                &crypto,
                &dispatch,
                dispatch.transport(),
                Arc::clone(dispatch.files()) as _,
                Arc::new(ClosedHomeservers),
            ))),
            client_id: pubky::ClientId::new("app.paykit.server").unwrap(),
            relay: Url::parse(&auth_relay_inbox(&relay.local_url())).unwrap(),
            network: BitcoinNetwork::Regtest,
            usdt: false,
            http: http.clone(),
            companion: Arc::new(PubkyCompanionRelay::new(
                pubky::PubkyHttpClient::new().unwrap(),
            )),
        };
        Self {
            database,
            crypto,
            dispatch,
            rail,
            http,
            setups,
            _relay: relay,
        }
    }

    /// The server's side as after a restart.
    pub fn host(&self) -> SellerAppHost {
        self.host_on(self.database.pool())
    }

    /// The server's side with database connections of its own.
    pub fn host_on(&self, pool: &PgPool) -> SellerAppHost {
        let (transport, files) = (self.dispatch.transport(), self.files());
        let closed = Arc::new(ClosedHomeservers);
        host(pool, &self.crypto, &self.dispatch, transport, files, closed)
    }

    /// The server's side that reads everybody's public files from here.
    pub fn host_reading(&self, files: Arc<dyn HomeserverReader>) -> SellerAppHost {
        self.host_with(
            self.dispatch.transport(),
            files,
            Arc::new(ClosedHomeservers),
        )
    }

    /// The server's side that is let into the sellers' own Homeservers.
    pub fn host_keeping(&self, homeservers: Arc<dyn SellerHomeservers>) -> SellerAppHost {
        self.host_with(self.dispatch.transport(), self.files(), homeservers)
    }

    /// The server's side that asks every Dispatch on this way.
    pub fn host_asking(&self, transport: Arc<dyn Transport>) -> SellerAppHost {
        self.host_with(transport, self.files(), Arc::new(ClosedHomeservers))
    }

    fn host_with(
        &self,
        transport: Arc<dyn Transport>,
        files: Arc<dyn HomeserverReader>,
        homeservers: Arc<dyn SellerHomeservers>,
    ) -> SellerAppHost {
        host(
            self.database.pool(),
            &self.crypto,
            &self.dispatch,
            transport,
            files,
            homeservers,
        )
    }

    /// The server's side that makes each app's way to its seller's own Dispatch like this.
    pub fn host_opening(&self, own_transport: NewTransport) -> SellerAppHost {
        let pool = self.database.pool();
        let (transport, files) = (self.dispatch.transport(), self.files());
        let closed = Arc::new(ClosedHomeservers);
        let mut env = env(pool, &self.crypto, &self.dispatch, transport, files, closed);
        env.own_transport = own_transport;
        SellerAppHost::new(pool, Arc::clone(&self.crypto), env)
    }

    /// Everybody's public files.
    fn files(&self) -> Arc<dyn HomeserverReader> {
        Arc::clone(self.dispatch.files()) as _
    }

    /// The configuration of a whole server that trusts [`SHOP_KEY`].
    pub fn config(&self) -> Config {
        self.config_for(&SHOP_KEY)
    }

    /// The configuration of a whole server that trusts this signing key. Nothing listens at its
    /// Electrum address.
    pub fn config_for(&self, shop: &[u8; 32]) -> Config {
        let shop = pubky::Keypair::from_secret(shop).public_key();
        let relay = &self.setups.relay;
        let source = format!(
            r#"
[http]
listen_addr = "127.0.0.1:0"

[signed_services]
trusted_public_keys = ["{shop}"]

[setup]
allowed_origins = ["https://shop.example"]
auth_relay = "{relay}"

[paykit]
client_id = "app.paykit.server"
app_id = "paykit-server"
network = "testnet"

[bitcoin]
network = "regtest"

[electrum]
endpoint = "tcp://127.0.0.1:1"
poll_interval = "1s"

[outbox]
poll_interval = "1s"

[rate_limits]
signed_requests_per_second = 1000
signed_burst = 5000
"#
        );
        let environment = ConfigEnvironment {
            database_url: Some(self.database.database_url().to_owned()),
            master_key: Some("AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE".to_owned()),
        };
        Config::from_toml_and_environment(&source, environment).unwrap()
    }

    pub async fn seller(&self, name: &str, account_index: u32) -> SellerWallet {
        self.seller_on(name, account_index, Limits::default()).await
    }

    /// A seller whose Dispatch has these limits.
    pub async fn seller_on(&self, name: &str, account_index: u32, limits: Limits) -> SellerWallet {
        let (identity, origin, signer) = self.signer(name, limits).await;
        SellerWallet {
            creator: parse_creator(&format!("pubky{}", identity.key().id())).unwrap(),
            identity,
            origin,
            signer,
            account: account(account_index),
        }
    }

    /// A buyer's Bitkit.
    pub async fn buyer(&self, name: &str) -> Buyer {
        let (identity, _, mut signer) = self.signer(name, Limits::default()).await;
        let rights = AppScopes::new().pay().manage_contacts().build().unwrap();
        let rail = Arc::clone(&self.rail) as _;
        let app = self.wallet_app(&identity, &mut signer, rights, rail).await;
        Buyer {
            reader: parse_reader(&format!("pubky{}", identity.key().id())).unwrap(),
            app,
        }
    }

    /// Paykit in the seller's own Bitkit, which reads payments as the server does.
    pub async fn sellers_bitkit(&self, seller: &mut SellerWallet) -> Paykit {
        let rail = SellerPayments::new(self.database.pool(), Arc::clone(&self.crypto));
        self.sellers_bitkit_on(seller, rail).await
    }

    /// Paykit in the seller's own Bitkit, which reads payments its own way.
    pub async fn sellers_bitkit_on(
        &self,
        seller: &mut SellerWallet,
        rail: impl Rail + 'static,
    ) -> Paykit {
        let rights = AppScopes::new().pay().request().manage_contacts();
        let rights = rights.build().unwrap();
        let (identity, signer) = (&seller.identity, &mut seller.signer);
        self.wallet_app(identity, signer, rights, Arc::new(rail))
            .await
    }

    /// Somebody whose only app may not pay, as its public record says.
    pub async fn requester(&self, name: &str) -> ReaderPubky {
        let (identity, _, mut signer) = self.signer(name, Limits::default()).await;
        let rights = AppScopes::new().request().build().unwrap();
        let rail = Arc::clone(&self.rail) as _;
        let app = self.wallet_app(&identity, &mut signer, rights, rail).await;
        let cert = app.app().cert();
        let record = AppRecordBody::new(cert, Vec::new(), self.dispatch.now_ms());
        let keys = self.dispatch.app_keys(&identity, "bitkit").unwrap();
        let record = AppRecord::sign(&keys, record).unwrap();
        let file = serde_json::to_vec(record.signed()).unwrap();
        let path = app_record_path(&cert.app_id());
        self.dispatch.files().put(cert.identity(), &path, file);
        parse_reader(&format!("pubky{}", identity.key().id())).unwrap()
    }

    /// Another shop's server that sells for the seller, under a label of its own.
    pub async fn other_shop(&self, seller: &mut SellerWallet) -> Paykit {
        let label = Label::parse("other-shop").unwrap();
        let rights = AppScopes::new().request_label(&label).build().unwrap();
        let rail = Arc::clone(&self.rail) as _;
        self.wallet_app(&seller.identity, &mut seller.signer, rights, rail)
            .await
    }

    async fn wallet_app(
        &self,
        identity: &TestIdentity,
        signer: &mut Signer,
        rights: RequestedScopes,
        rail: Arc<dyn Rail>,
    ) -> Paykit {
        let rights: Vec<_> = rights.scopes.iter().map(String::as_str).collect();
        let keys = self.dispatch.app_keys(identity, "bitkit").unwrap();
        let asking = Asking::for_scopes(keys, &rights).unwrap();
        let review = signer
            .review(asking.request.signed(), &asking.auth)
            .unwrap();
        let approved = Box::pin(signer.approve(review)).await.unwrap();
        let mut app = Box::pin(Paykit::join(
            self.dispatch.app_env(Arc::new(MemoryStore::new())),
            PaykitConfig::default(),
            asking.join_request(identity.public(), &approved).unwrap(),
            rail,
            Arc::new(TestTimer(Arc::clone(self.dispatch.clock()))),
        ))
        .await
        .unwrap();
        // Nobody else uses it, so each call can send what it queues.
        app.send_apart(false);
        read_all(&mut app).await;
        app
    }

    async fn signer(&self, name: &str, limits: Limits) -> (TestIdentity, String, Signer) {
        let identity = self.dispatch.identity(name).unwrap();
        let origin = format!("https://{name}.public.test");
        self.dispatch
            .add_dispatch_with(&origin, &[&identity], limits)
            .await
            .unwrap();
        let mut env = self
            .dispatch
            .signer_env(&identity, Arc::new(MemoryStore::new()))
            .unwrap();
        env.protocols = Protocols::new(vec![Arc::new(AnyRights), Arc::new(Chat)]).unwrap();
        let keyring = self.dispatch.keyring(&identity).unwrap();
        let mut signer = Box::pin(Signer::create(env, keyring, &origin))
            .await
            .unwrap();
        signer.resume().await.unwrap();
        (identity, origin, signer)
    }

    pub async fn begin(&self, creator: Option<&CreatorPubky>) -> SellerSetup {
        self.setups.begin(creator).await.unwrap()
    }

    /// The seller approves the link, and the server picks the approval up.
    pub async fn approve(
        &self,
        seller: &mut SellerWallet,
        setup: &mut SellerSetup,
    ) -> Result<Option<CreatorPubky>, SellerSetupError> {
        self.answer(seller, setup).await;
        self.setups.complete(setup, WAIT).await
    }

    /// The seller approves the link and shares the account. The server hasn't looked yet.
    pub async fn answer(&self, seller: &mut SellerWallet, setup: &SellerSetup) {
        approve_setup_link(
            &mut seller.signer,
            seller.identity.key(),
            &self.http,
            setup.url(),
            &seller.account,
        )
        .await
        .unwrap();
        self.dispatch.advance_ms(1_000);
    }

    /// Answers a link that renews `app` with a certificate that nobody has published.
    pub async fn answer_unpublished(&self, seller: &SellerWallet, setup: &SellerSetup, app: Uuid) {
        self.dispatch.advance_ms(1_000);
        let key = seller.identity.key();
        let asked = ApprovalLink::parse(setup.url()).unwrap();
        let paykit = self.open(app).await;
        let current = paykit.app().cert();
        let now = self.dispatch.now_ms();
        let body = AppCertBody::new(
            current.identity(),
            current.signing_key(),
            current.bundle_key(),
            current.scopes().to_vec(),
            current.permissions(),
            now,
            now + (current.expires_at() - current.issued_at()),
        );
        let certificate = AppCert::issue(key, body).unwrap();
        let mut identity = paykit.app().own_identity().body().clone();
        identity.version += 1;
        for app in &mut identity.apps {
            if app.app_id == certificate.app_id() {
                app.cert = certificate.hash();
            }
        }
        let identity = IdentityDoc::sign(key, identity).unwrap();
        let has_keys = |scope: &str| paykit_sdk_v02::PaykitProtocol::new().has_keys(scope);
        let approval =
            Approval::issue(key, asked.request(), certificate, identity, &has_keys).unwrap();
        let claim = ApprovalClaim::sign(key, asked.auth(), &approval).unwrap();
        post_account(key, &self.http, setup.url(), &seller.account)
            .await
            .unwrap();
        post_approval(&self.http, setup.url(), &claim.plaintext())
            .await
            .unwrap();
        self.dispatch.advance_ms(1_000);
    }

    /// The seller approves the link in an app that shares no account.
    pub async fn approve_only(&self, seller: &mut SellerWallet, setup: &SellerSetup) {
        self.approve_link(seller, setup.url()).await;
    }

    async fn approve_link(&self, seller: &mut SellerWallet, link: &str) {
        let asked = ApprovalLink::parse(link).unwrap();
        let review = seller
            .signer
            .review(asked.request().signed(), asked.auth())
            .unwrap();
        let answer = Box::pin(seller.signer.approve(review)).await.unwrap();
        post_approval(&self.http, link, &answer.claim)
            .await
            .unwrap();
    }

    /// The seller approves the link in `bitkit`, which shares the account and maybe the USDT
    /// address. The server hasn't looked yet.
    pub async fn answer_in(
        &self,
        bitkit: &Paykit,
        seller: &mut SellerWallet,
        link: &str,
        usdt_address: Option<&[u8; 20]>,
    ) {
        let message = signed_account(bitkit.app(), link, &seller.account, usdt_address).unwrap();
        post_message(&self.http, link, &message).await.unwrap();
        self.approve_link(seller, link).await;
        self.dispatch.advance_ms(1_000);
    }

    /// Lets the seller's Dispatch lose their account, or find it again.
    pub async fn lose_account(&self, seller: &SellerWallet, lost: bool) {
        self.dispatch
            .set_account_missing(&seller.origin, &seller.identity, lost)
            .await
            .unwrap();
    }

    /// The seller's Dispatch has lost their account for good, and they go on at another one.
    pub async fn go_on_elsewhere(&self, seller: &mut SellerWallet) {
        self.lose_account(seller, true).await;
        let origin = seller.origin.replace("https://", "https://next-");
        self.dispatch
            .add_dispatch(&origin, &[&seller.identity])
            .await
            .unwrap();
        let confirmed = UserConfirmed::shown_and_confirmed();
        let declared = Box::pin(seller.signer.declare_provider_loss(&origin, confirmed));
        declared.await.unwrap();
        Box::pin(seller.signer.end_staged_admission())
            .await
            .unwrap();
        seller.origin = origin;
    }

    /// Connects a seller with a link for whoever approves it.
    pub async fn connect(&self, seller: &mut SellerWallet) {
        let mut setup = self.begin(None).await;
        let connected = self.approve(seller, &mut setup).await.unwrap();
        assert_eq!(connected.as_ref(), Some(&seller.creator));
    }

    /// The seller connects again with a link of their own, which this returns.
    pub async fn connect_again(&self, seller: &mut SellerWallet) -> String {
        let mut setup = self.begin(Some(&seller.creator)).await;
        let connected = self.approve(seller, &mut setup).await.unwrap();
        assert_eq!(connected.as_ref(), Some(&seller.creator));
        setup.url().to_owned()
    }

    /// The server's record of a seller, as a restarted server reads it.
    pub async fn stored(&self, creator: &CreatorPubky) -> Option<Seller> {
        self.host().apps().seller(creator).await.unwrap()
    }

    /// Every stored app with its stage.
    pub async fn apps(&self) -> Vec<(Uuid, String)> {
        sqlx::query_as("SELECT id, stage FROM seller_apps ORDER BY created_at")
            .fetch_all(self.database.pool())
            .await
            .unwrap()
    }

    /// The only app, which has to be in use, opened and read by a restarted server.
    pub async fn assert_one_working_app(&self) -> Uuid {
        let apps = self.apps().await;
        let [(id, stage)] = apps.as_slice() else {
            panic!("one app, not {apps:?}");
        };
        assert_eq!(stage, "ready");
        let host = self.host();
        let app = host.apps().load(*id).await.unwrap();
        assert!(app.join.is_none(), "a joined app's approval is forgotten");
        let (mut paykit, _) = Box::pin(host.open(&app)).await.unwrap();
        Box::pin(paykit.receive(None)).await.unwrap();
        assert!(can_sell(&paykit, &app.label));
        *id
    }

    pub async fn app_id(&self, id: Uuid) -> [u8; 16] {
        let app = self.setups.feeds.host().apps().load(id).await.unwrap();
        app.keys.app_id_bytes()
    }

    /// The hash of the certificate that an app has taken, without a read.
    pub async fn certificate(&self, id: Uuid) -> [u8; 32] {
        self.open(id).await.app().cert().hash()
    }

    async fn open(&self, id: Uuid) -> Paykit {
        let host = self.setups.feeds.host();
        let app = host.apps().load(id).await.unwrap();
        Box::pin(host.open(&app)).await.unwrap().0
    }

    /// Leaves the app's state as another version of the server would, which this one can't read.
    pub async fn write_other_version(&self, id: Uuid) {
        let host = self.setups.feeds.host();
        let app = host.apps().load(id).await.unwrap();
        let (paykit, store) = Box::pin(host.open(&app)).await.unwrap();
        drop(paykit);
        let mut other_version = WriteBatch::new();
        let namespace = client_namespace(&app.keys.app_id_bytes());
        other_version
            .put(&namespace, "meta", br#"{"v":4294967295,"d":{}}"#.to_vec())
            .unwrap();
        let store = StoreHandle::blocking(store);
        store.commit(other_version).await.unwrap();
    }

    /// Keeps a copy of the whole database.
    pub async fn back_up(&self) {
        let copy = "
            DROP SCHEMA IF EXISTS backup CASCADE;
            CREATE SCHEMA backup;
            DO $$ DECLARE name TEXT; BEGIN
                FOR name IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' LOOP
                    EXECUTE FORMAT('CREATE TABLE backup.%1$I AS TABLE public.%1$I', name);
                END LOOP;
            END $$;";
        self.database.pool().execute(copy).await.unwrap();
    }

    /// Puts the whole database back to the last copy.
    pub async fn put_back(&self) {
        let put_back = "
            DO $$ DECLARE name TEXT; BEGIN
                -- The copy is consistent as a whole, but not after each table.
                PERFORM set_config('session_replication_role', 'replica', TRUE);
                FOR name IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' LOOP
                    EXECUTE FORMAT('DELETE FROM public.%I', name);
                    EXECUTE FORMAT('INSERT INTO public.%1$I SELECT * FROM backup.%1$I', name);
                END LOOP;
            END $$;";
        self.database.pool().execute(put_back).await.unwrap();
    }

    /// Moves a seller's address counter, as orders do.
    pub async fn set_next_address(&self, next: i64) {
        sqlx::query("UPDATE creators SET next_child_index = $1")
            .bind(next)
            .execute(self.database.pool())
            .await
            .unwrap();
    }

    pub async fn next_address(&self) -> i64 {
        sqlx::query_scalar("SELECT next_child_index FROM creators")
            .fetch_one(self.database.pool())
            .await
            .unwrap()
    }

    /// Adds a seller whom the server knows, and who hasn't connected.
    pub async fn add_seller(&self, seller: &SellerWallet) {
        self.add_seller_in(seller, None).await;
    }

    /// The same for a seller who takes USDT too.
    pub async fn add_seller_with_usdt(&self, seller: &SellerWallet, address: &str) {
        let address = address.to_owned().try_into().unwrap();
        self.add_seller_in(seller, Some(address)).await;
    }

    async fn add_seller_in(&self, seller: &SellerWallet, usdt: Option<UsdtAddress>) {
        SellerApps::new(self.database.pool(), Arc::clone(&self.crypto))
            .add_seller(&seller.creator, Some(stored_account(&seller.account)), usdt)
            .await
            .unwrap();
    }
}

/// A seller's Bitkit.
pub struct SellerWallet {
    pub creator: CreatorPubky,
    pub identity: TestIdentity,
    /// The seller's Dispatch.
    pub origin: String,
    pub signer: Signer,
    pub account: Account,
}

impl SellerWallet {
    pub fn keypair(&self) -> Keypair {
        Keypair::from_secret(&self.identity.key().secret_bytes())
    }

    /// The seller lets the server use their Homeserver, as Bitkit does once it has posted the approval
    /// of this link.
    pub async fn grant(&self, link: &str) {
        let bitkit = PubkySigner::new(self.keypair()).unwrap();
        bitkit.approve_auth(link).await.unwrap();
    }

    /// The only app that the seller has approved and not removed.
    pub fn app(&self) -> [u8; 16] {
        let mut apps = self.signer.apps().unwrap();
        apps.retain(|app| app.standing == AppStanding::Listed);
        let [app] = apps.try_into().unwrap();
        app.app_id
    }

    /// The app that may send requests under this label only.
    pub fn app_that_sells(&self, label: &str) -> [u8; 16] {
        let right = format!("paykit_request:{label}");
        let mut apps = self.signer.apps().unwrap().into_iter();
        let app = apps.find(|app| {
            let cert = app.cert.as_ref();
            cert.is_some_and(|cert| cert.scopes().contains(&right))
        });
        app.unwrap().app_id
    }

    /// The rights that this app has now.
    pub fn rights(&self, app_id: [u8; 16]) -> Vec<String> {
        let mut apps = self.signer.apps().unwrap().into_iter();
        let app = apps.find(|app| app.app_id == app_id).unwrap();
        app.cert.unwrap().scopes().to_vec()
    }

    /// Removes a shop's app from the seller's apps.
    pub async fn remove(&mut self, app_id: [u8; 16]) {
        let confirmed = UserConfirmed::shown_and_confirmed();
        Box::pin(self.signer.revoke(app_id, None, confirmed))
            .await
            .unwrap();
    }

    /// Gives an app a certificate with exactly these rights.
    pub async fn set_rights(&mut self, app_id: [u8; 16], rights: Vec<String>) {
        let change = CertChange {
            scopes: Some(rights),
            expires_at: None,
        };
        Box::pin(self.signer.renew(app_id, change)).await.unwrap();
    }

    /// Gives the apps the keys that they have asked for, as the seller's Bitkit does while it is open.
    pub async fn answer_apps(&mut self) {
        Box::pin(self.signer.serve_full_bundles()).await.unwrap();
    }

    /// Takes the right to sell from the only app, and leaves it the others.
    pub async fn take_right_to_sell(&mut self) {
        let app = self.app();
        let mut others = self.rights(app);
        others.retain(|right| !right.starts_with("paykit_request:"));
        self.set_rights(app, others).await;
    }

    /// Gives an app a certificate that expires at `ms`.
    pub async fn set_expiry(&mut self, app_id: [u8; 16], ms: u64) {
        let change = CertChange {
            scopes: None,
            expires_at: Some(ms),
        };
        Box::pin(self.signer.renew(app_id, change)).await.unwrap();
    }
}

pub struct Buyer {
    pub reader: ReaderPubky,
    pub app: Paykit,
}

impl Buyer {
    /// Without this the buyer's Dispatch takes nothing from the seller.
    pub async fn allow(&mut self, seller: &SellerWallet) {
        let seller = seller.identity.public();
        self.app.app_mut().invite(&seller).await.unwrap();
    }

    /// What the buyer has received so far. As in Bitkit, what still waits in their app is tried
    /// again after each read.
    pub async fn requests(&mut self) -> Vec<RequestView> {
        read_all(&mut self.app).await;
        Box::pin(self.app.flush()).await.unwrap();
        self.app.requests().await.unwrap().entries
    }

    /// The only request that is still open.
    pub async fn open_request(&mut self) -> RequestView {
        let mut open = self.requests().await;
        open.retain(|request| request.status == RequestStatus::Open);
        assert_eq!(open.len(), 1);
        open.remove(0)
    }

    /// Pays the only request that is still open.
    pub async fn pay(&mut self) {
        let request = self.open_request().await;
        let paid = self.try_pay(&request).await;
        assert!(matches!(paid, Ok(PayOutcome::Paid { .. })), "{paid:?}");
    }

    pub async fn try_pay(&mut self, request: &RequestView) -> Result<PayOutcome, PaykitError> {
        self.pay_with(request, PayOptions::default()).await
    }

    /// Pays a request in another currency. The buyer agrees to the amount that they see.
    pub async fn try_pay_converted(
        &mut self,
        request: &RequestView,
    ) -> Result<PayOutcome, PaykitError> {
        let quote = self.try_pay(request).await;
        let Err(Some(Refusal::PricedByRate { payment })) = quote.as_ref().map_err(|e| e.refusal())
        else {
            return quote;
        };
        let options = PayOptions::default().with_rate_authorized((**payment).clone());
        self.pay_with(request, options).await
    }

    async fn pay_with(
        &mut self,
        request: &RequestView,
        options: PayOptions,
    ) -> Result<PayOutcome, PaykitError> {
        Box::pin(self.app.pay_request(&request.request, options))
            .await
            .outcome
    }
}

/// Reads an app's feed to its end.
pub async fn read_all(app: &mut Paykit) {
    while Box::pin(app.receive(None)).await.unwrap().report.more {}
}

/// Paykit in the sellers' wallets, which also give an app rights that it can't use.
struct AnyRights;

impl Protocol for AnyRights {
    fn name(&self) -> &str {
        PaykitProtocol.name()
    }

    fn scopes(&self) -> Vec<ScopeDef> {
        PaykitProtocol.scopes()
    }

    fn check_scopes(&self, _: &[&str]) -> Result<(), String> {
        Ok(())
    }

    fn permissions(&self, scopes: &[&str]) -> Vec<Permission> {
        PaykitProtocol.permissions(scopes)
    }
}

/// A protocol that the sellers' wallets know and the server doesn't.
struct Chat;

impl Protocol for Chat {
    fn name(&self) -> &str {
        "chat"
    }

    fn scopes(&self) -> Vec<ScopeDef> {
        vec![ScopeDef::unkeyed("chat")]
    }

    fn check_scopes(&self, _: &[&str]) -> Result<(), String> {
        Ok(())
    }

    fn permissions(&self, _: &[&str]) -> Vec<Permission> {
        Vec::new()
    }
}

fn host(
    pool: &PgPool,
    crypto: &Arc<Crypto>,
    dispatch: &DispatchWorld,
    transport: Arc<dyn Transport>,
    homeserver: Arc<dyn HomeserverReader>,
    homeservers: Arc<dyn SellerHomeservers>,
) -> SellerAppHost {
    let env = env(pool, crypto, dispatch, transport, homeserver, homeservers);
    SellerAppHost::new(pool, Arc::clone(crypto), env)
}

fn env(
    pool: &PgPool,
    crypto: &Arc<Crypto>,
    dispatch: &DispatchWorld,
    transport: Arc<dyn Transport>,
    homeserver: Arc<dyn HomeserverReader>,
    homeservers: Arc<dyn SellerHomeservers>,
) -> SellerAppEnv {
    let clock = Arc::clone(dispatch.clock());
    SellerAppEnv {
        own_transport: one_for_all(Arc::clone(&transport)),
        transport,
        homeserver,
        homeservers,
        rail: Arc::new(SellerPayments::new(pool, Arc::clone(crypto))),
        timer: Arc::new(TestTimer(Arc::clone(&clock))),
        clock,
    }
}

/// Every app's own Dispatch is asked on this way as well.
fn one_for_all(transport: Arc<dyn Transport>) -> NewTransport {
    Arc::new(move || Ok(Arc::clone(&transport)))
}

/// Sellers' Homeservers that let nobody in.
struct ClosedHomeservers;

impl SellerHomeservers for ClosedHomeservers {
    fn open(
        &self,
        _: [u8; 32],
        _: HomeserverGrant,
    ) -> BoxFuture<'_, Result<Box<dyn HistoryHomeserver>, TransportError>> {
        Box::pin(async { Err(TransportError::Refused("closed".into())) })
    }
}

pub struct TestTimer(Arc<TestClock>);

impl Timer for TestTimer {
    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        self.0.advance_ms(ms);
        Box::pin(async {})
    }
}

pub fn account(index: u32) -> Account {
    let secp = Secp256k1::new();
    let path = [84, 1, index].map(|i| ChildNumber::from_hardened_idx(i).unwrap());
    let key = Xpriv::new_master(Network::Regtest, &[42; 32])
        .unwrap()
        .derive_priv(&secp, &path)
        .unwrap();
    Account {
        index,
        xpub: Xpub::from_priv(&secp, &key).encode(),
    }
}

pub fn stored_account(account: &Account) -> BitcoinAccount {
    BitcoinAccount {
        xpub: Xpub::decode(&account.xpub).unwrap().to_string().into(),
        account_index: account.index,
    }
}

/// Begins work on the app that nobody waits for, and that ends when it is told to go on.
pub async fn occupy(feeds: &Arc<SellerFeeds>, seller: &SellerWallet) -> Arc<Notify> {
    let (started, go_on) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let work = feeds.with(&seller.creator, {
        let (started, go_on) = (Arc::clone(&started), Arc::clone(&go_on));
        move |_| {
            Box::pin(async move {
                started.notify_one();
                go_on.notified().await;
                Ok(())
            })
        }
    });
    tokio::select! {
        _ = work => panic!("the work can't end yet"),
        () = started.notified() => {}
    }
    go_on
}

/// Waits for something that nobody holds up.
pub async fn soon<T>(what: &str, work: impl Future<Output = T>) -> T {
    let work = tokio::time::timeout(Duration::from_secs(30), work).await;
    work.unwrap_or_else(|_| panic!("{what} takes too long"))
}

/// Waits until a request is held back.
pub async fn until_held_back(world: &World) {
    let held_back = async {
        while world.dispatch.held_back_now() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    soon("a request", held_back).await;
}

/// The end of `work`, while time passes. A Dispatch that has no news for a question waits for that
/// before it says so.
pub async fn as_time_passes<T>(world: &World, work: impl Future<Output = T>) -> T {
    let time = async {
        loop {
            tokio::time::sleep(Duration::from_millis(10)).await;
            world.dispatch.advance_ms(1_000);
        }
    };
    tokio::select! {
        done = work => done,
        () = time => unreachable!("time doesn't end"),
    }
}

/// Runs `test` on a runtime with several threads, as the server's, whose stacks hold the SDK's
/// futures in a debug build.
pub fn run<F: Future<Output = ()>>(test: impl FnOnce(World) -> F + Send + 'static) {
    run_in(World::new, test);
}

/// The same with the world that `create` returns.
pub fn run_in<W, C: Future<Output = W>, F: Future<Output = ()>>(
    create: impl FnOnce() -> C + Send + 'static,
    test: impl FnOnce(W) -> F + Send + 'static,
) {
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(16 << 20)
                .enable_all()
                .build()
                .unwrap()
                .block_on(async { test(create().await).await });
        })
        .unwrap()
        .join()
        .unwrap();
}

/// Does `work` for all of them at the same time, because it takes seconds for each.
pub fn at_once<T: Send, R: Send>(
    all: impl Iterator<Item = T>,
    work: impl AsyncFn(T) -> R + Sync,
) -> Vec<R> {
    let work = |one| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        runtime.unwrap().block_on(work(one))
    };
    let in_threads = || {
        thread::scope(|scope| {
            let threads = all.map(|one| {
                let thread = thread::Builder::new().stack_size(16 << 20);
                let work = &work;
                thread.spawn_scoped(scope, move || work(one)).unwrap()
            });
            let threads: Vec<_> = threads.collect();
            threads.into_iter().map(|it| it.join().unwrap()).collect()
        })
    };
    tokio::task::block_in_place(in_threads)
}
