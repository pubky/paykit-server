//! The sellers' own Homeservers, and a history there for Paykit to look up.
#![allow(dead_code)]

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use paykit_lib_v02::{Label, collections::Collection, derive::natural_key};
use paykit_sdk_v02::{HistoryWork, Paykit};
use paykit_server::{
    persistence::{HomeserverGrant, identity_key},
    seller_app::SellerAppHost,
    seller_feeds::SellerFeeds,
    seller_history::SellerHomeservers,
};
use pubky::GrantClaims;
use pubky_dispatch_client::{
    app::{
        Collection as DispatchCollection, HistoryHomeserver, HomeserverReader, HomeserverWriter,
        RecordTarget, SharedRecord,
    },
    testing::TestHomeserver,
    transport::{BoxFuture, TransportError},
};
use pubky_dispatch_core::{
    enc::{b64, derive, hash},
    history::{HistoryFile, HistoryPointer, key_prefix},
    sealed::SealedValue,
};
use serde_json::json;

use crate::sellers::{SellerWallet, World, read_all};

/// What is wrong with a seller's Homeserver.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trouble {
    /// It takes every connection, and doesn't answer until this is over.
    Silent,
    /// Nobody can connect.
    Away,
    /// It doesn't know the session any more.
    NoSession,
    /// It doesn't take the grant any more.
    NoGrant,
    /// It takes the grant, and lets nobody into the folder.
    NoFolder,
    /// It has the index at hand, but none of the files.
    NoFiles,
    /// The seller has moved to another one.
    Left,
    /// The seller has moved to another one, and their files are gone from here.
    Gone,
    /// The seller has moved to another one, and nobody gets into the folder here any more.
    Shut,
    /// The seller has moved here, without their files.
    Empty,
}

/// The Homeservers of all sellers, with the files of the world.
pub struct OwnHomeservers {
    files: Arc<TestHomeserver>,
    troubles: Mutex<HashMap<[u8; 32], Trouble>>,
    visits: Mutex<Visits>,
}

#[derive(Default)]
struct Visits {
    /// How often the server has come to each.
    begun: HashMap<[u8; 32], usize>,
    /// How many it is at now, and was at once at most.
    now: usize,
    most: usize,
}

impl OwnHomeservers {
    pub fn new(world: &World) -> Arc<Self> {
        Arc::new(Self {
            files: Arc::clone(world.dispatch.files()),
            troubles: Mutex::default(),
            visits: Mutex::default(),
        })
    }

    /// From now on, this is wrong with the seller's.
    pub fn set(&self, seller: &SellerWallet, trouble: Option<Trouble>) {
        let mut troubles = self.troubles.lock().unwrap();
        match trouble {
            Some(trouble) => troubles.insert(key(seller), trouble),
            None => troubles.remove(&key(seller)),
        };
    }

    /// How often the server has come to the seller's.
    pub fn visits(&self, seller: &SellerWallet) -> usize {
        let visits = self.visits.lock().unwrap();
        visits.begun.get(&key(seller)).copied().unwrap_or_default()
    }

    /// How many the server is at now.
    pub fn now(&self) -> usize {
        self.visits.lock().unwrap().now
    }

    /// How many the server was at at once.
    pub fn most(&self) -> usize {
        self.visits.lock().unwrap().most
    }

    /// Waits until the server is at so many.
    pub async fn until(&self, now: usize) {
        until(&format!("the server is at {now} Homeservers"), || {
            self.now() == now
        })
        .await;
    }

    /// How often the server has asked for each file of the seller's history.
    pub fn reads(&self, seller: &SellerWallet, history: &History) -> [u64; 2] {
        [&history.root, &history.page].map(|path| self.files.reads(&key(seller), path))
    }

    /// Tells [`Self::reads`] to work on the seller's app.
    pub fn reader(
        self: &Arc<Self>,
        seller: &SellerWallet,
        history: &History,
    ) -> impl Fn() -> [u64; 2] + Send + Sync + use<> {
        let (all, key) = (Arc::clone(self), key(seller));
        let paths = [history.root.clone(), history.page.clone()];
        move || paths.each_ref().map(|path| all.files.reads(&key, path))
    }

    fn trouble(&self, seller: &[u8; 32]) -> Option<Trouble> {
        self.troubles.lock().unwrap().get(seller).copied()
    }

    /// Waits for the seller's Homeserver to answer.
    async fn answer(&self, seller: &[u8; 32]) -> Result<(), TransportError> {
        while self.trouble(seller) == Some(Trouble::Silent) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        match self.trouble(seller) {
            Some(Trouble::Away) => Err(TransportError::Connect("away".into())),
            Some(Trouble::NoSession) => Err(TransportError::Other("401".into())),
            Some(Trouble::NoFolder) => Err(TransportError::Refused("403".into())),
            Some(
                Trouble::Silent
                | Trouble::NoFiles
                | Trouble::NoGrant
                | Trouble::Left
                | Trouble::Gone
                | Trouble::Shut
                | Trouble::Empty,
            )
            | None => Ok(()),
        }
    }
}

/// How the server comes to them.
pub struct Door(pub Arc<OwnHomeservers>);

impl SellerHomeservers for Door {
    fn open(
        &self,
        seller: [u8; 32],
        grant: HomeserverGrant,
    ) -> BoxFuture<'_, Result<Box<dyn HistoryHomeserver>, TransportError>> {
        // The seller's own comes through the relay.
        let is_own = GrantClaims::decode(&grant.grant).is_ok_and(|it| it.iss.to_bytes() == seller);
        assert!(is_own || grant.grant.as_str() == GRANT);
        let visit = Visit::begin(&self.0, seller);
        Box::pin(async move {
            match self.0.trouble(&seller) {
                Some(Trouble::Away) => return Err(TransportError::Connect("away".into())),
                Some(Trouble::NoGrant) => return Err(TransportError::Refused("403".into())),
                _ => {}
            }
            Ok(Box::new(visit) as Box<dyn HistoryHomeserver>)
        })
    }
}

/// The server at a seller's Homeserver, until it has done what it came for.
struct Visit(Arc<OwnHomeservers>);

impl Visit {
    fn begin(homeservers: &Arc<OwnHomeservers>, seller: [u8; 32]) -> Self {
        let mut visits = homeservers.visits.lock().unwrap();
        *visits.begun.entry(seller).or_default() += 1;
        visits.now += 1;
        visits.most = visits.most.max(visits.now);
        Self(Arc::clone(homeservers))
    }
}

impl Drop for Visit {
    fn drop(&mut self) {
        self.0.visits.lock().unwrap().now -= 1;
    }
}

impl HomeserverReader for Visit {
    fn get(
        &self,
        identity: [u8; 32],
        path: String,
        limit_ms: Option<u64>,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        Box::pin(async move {
            self.0.answer(&identity).await?;
            match self.0.trouble(&identity) {
                Some(Trouble::NoFiles) if path.contains("/history/file/") => {
                    Err(TransportError::Other("503".into()))
                }
                Some(Trouble::Gone | Trouble::Empty) => Ok(None),
                Some(Trouble::Shut) => Err(TransportError::Refused("403".into())),
                _ => self.0.files.get(identity, path, limit_ms).await,
            }
        })
    }
}

impl HomeserverWriter for Visit {
    fn put(
        &self,
        identity: [u8; 32],
        path: String,
        bytes: Vec<u8>,
    ) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            self.0.answer(&identity).await?;
            HomeserverWriter::put(&*self.0.files, identity, path, bytes).await
        })
    }

    fn delete(
        &self,
        identity: [u8; 32],
        path: String,
    ) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            self.0.answer(&identity).await?;
            self.0.files.delete(identity, path).await
        })
    }
}

impl HistoryHomeserver for Visit {
    fn list(
        &self,
        identity: [u8; 32],
        folder: String,
    ) -> BoxFuture<'_, Result<Vec<String>, TransportError>> {
        Box::pin(async move {
            self.0.answer(&identity).await?;
            match self.0.trouble(&identity) {
                Some(Trouble::Gone | Trouble::Empty) => Ok(Vec::new()),
                Some(Trouble::Shut) => Err(TransportError::Refused("403".into())),
                _ => self.0.files.list(identity, folder).await,
            }
        })
    }

    fn is_current(&self, identity: [u8; 32]) -> BoxFuture<'_, Result<bool, TransportError>> {
        Box::pin(async move {
            self.0.answer(&identity).await?;
            let trouble = self.0.trouble(&identity);
            Ok(!matches!(
                trouble,
                Some(Trouble::Left | Trouble::Gone | Trouble::Shut)
            ))
        })
    }
}

const GRANT: &str = "the seller's grant";

/// The seller lets the server into their Homeserver.
pub async fn grant(host: &SellerAppHost, seller: &SellerWallet) {
    let apps = host.apps();
    let (id, _) = apps.app_of(&seller.creator).await.unwrap().unwrap();
    let certified_at = apps.load(id).await.unwrap().certified_at;
    let grant = HomeserverGrant {
        grant: GRANT.to_owned().into(),
        client_key: [5; 32].into(),
    };
    apps.keep_grant(id, &seller.creator, certified_at, &grant)
        .await
        .unwrap();
}

/// Where the files of a seller's history are.
pub struct History {
    root: String,
    page: String,
}

/// Another app of the seller has moved finished payments to their Homeserver.
pub async fn begin_history(
    world: &World,
    feeds: &Arc<SellerFeeds>,
    seller: &SellerWallet,
) -> History {
    let label = label_of(feeds, seller).await;
    let files = Arc::clone(world.dispatch.files());
    let work = feeds.with(&seller.creator, move |paykit| {
        Box::pin(async move { Ok(keep_history(&files, paykit, &label, None).await) })
    });
    work.await.unwrap()
}

/// This app of the seller moves the `record` of a finished payment that it sees in their feed, once it
/// is old enough. A file has room for many, and Paykit waits until one is full, so this one is made
/// here. Paykit first reads it, and then deletes the record at the Dispatch.
pub async fn move_payment(
    world: &World,
    feeds: &Arc<SellerFeeds>,
    seller: &SellerWallet,
    app: &mut Paykit,
    record: &[u8; 32],
) {
    let label = label_of(feeds, seller).await;
    let held = app.app().shared_record(record).await.unwrap().unwrap();
    let files = world.dispatch.files();
    keep_history(files, app, &label, Some(&held)).await;
    read_all(app).await;
    for mut work in [HistoryWork::idle(), HistoryWork::idle()] {
        while let Some(step) = app.next_history_step(&mut work).await.unwrap() {
            let answer = step.run(files.as_ref()).await;
            app.finish_history_step(&mut work, answer).await.unwrap();
        }
    }
    let held = app.app().shared_record(record).await.unwrap();
    let is_there = held.is_some_and(|held| held.content.value().is_some());
    assert!(!is_there, "the record has moved");
}

/// The label under which the server sells for them.
async fn label_of(feeds: &Arc<SellerFeeds>, seller: &SellerWallet) -> Label {
    let apps = feeds.host().apps();
    let (id, _) = apps.app_of(&seller.creator).await.unwrap().unwrap();
    Label::parse(&apps.load(id).await.unwrap().label).unwrap()
}

/// The record at the Dispatch names the root of the index, and that one page, and that one file with
/// the `moved` record. Without one, the file is missing.
async fn keep_history(
    files: &TestHomeserver,
    paykit: &mut Paykit,
    label: &Label,
    moved: Option<&SharedRecord>,
) -> History {
    let records = Collection::PayeeActivity.history().unwrap();
    let policy = records.policy(Some(label));
    let own = paykit.identity();
    let target = RecordTarget::new(
        DispatchCollection::new(records.name(), policy.clone()),
        &natural_key::history(&own),
    );
    let app = paykit.app();
    let naming = app.naming_key();
    let collection =
        pubky_dispatch_core::ident::collection_id(&own, naming, &target.collection.name);
    let key = naming.record_key(&collection, &target.natural_key, &policy);
    let key = key.unwrap();
    let epoch = app.data_epoch();
    let scope = policy.read_scope.clone();
    let scope_key = app.scope_key(epoch, &scope).unwrap();
    let folder = format!("/priv/paykit/v1/payee/labels/{}/history", label.as_str());
    let keep = |kind: &str, json: Vec<u8>| {
        let place = derive(
            "pubky-dispatch/v1/history-file",
            &[key.as_slice(), kind.as_bytes()],
        );
        let sealed = SealedValue::seal(&scope_key, &own, epoch, &scope, &place, &json);
        let file = serde_json::to_vec(&sealed.unwrap()).unwrap();
        let name = hash(&file);
        let path = format!("{folder}/{kind}/{}", b64(&name));
        files.put(own, &path, file);
        (name, path)
    };
    let index = |json: serde_json::Value| serde_json::to_vec(&json).unwrap();
    let file = match moved {
        Some(moved) => {
            let mut file = HistoryFile::default();
            let value = moved.content.value().unwrap();
            assert!(file.add(&moved.collection, moved.key, value).unwrap());
            let (name, _) = keep("file", file.to_json().unwrap());
            json!({"name": b64(&name), "keys": b64(&key_prefix(&moved.key))})
        }
        None => json!({"name": b64(&[7; 32]), "keys": b64(&[7; 12])}),
    };
    let (page, page_path) = keep("page", index(json!({"v": 1, "files": [file]})));
    let (root, root_path) = keep("root", index(json!({"v": 1, "pages": [b64(&page)]})));
    let record = HistoryPointer::new(root).to_json().unwrap();
    let app = paykit.app_mut();
    app.put_record(&target, &record, Vec::new()).await.unwrap();
    History {
        root: root_path,
        page: page_path,
    }
}

/// Waits until it is `there`, at most a minute.
pub async fn until(what: &str, there: impl Fn() -> bool) {
    let waited = async {
        while !there() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(60), waited).await;
    assert!(waited.is_ok(), "{what}");
}

fn key(seller: &SellerWallet) -> [u8; 32] {
    identity_key(&seller.creator).unwrap()
}
