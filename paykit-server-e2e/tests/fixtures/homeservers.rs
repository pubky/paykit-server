//! Everybody's public files, some of them on a Homeserver that takes a connection and never
//! answers.
#![allow(dead_code)]

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use paykit_server::persistence::identity_key;
use pubky_dispatch_client::{
    app::HomeserverReader,
    testing::TestHomeserver,
    transport::{BoxFuture, TransportError},
};
use tokio::sync::Notify;

use crate::sellers::{Buyer, World};

pub struct Homeservers {
    files: Arc<TestHomeserver>,
    silent: Mutex<HashSet<[u8; 32]>>,
    gave_up: Notify,
    waiting: AtomicUsize,
    given_up: Mutex<HashMap<[u8; 32], usize>>,
}

impl Homeservers {
    pub fn new(world: &World) -> Arc<Self> {
        Arc::new(Self {
            files: Arc::clone(world.dispatch.files()),
            silent: Mutex::default(),
            gave_up: Notify::new(),
            waiting: AtomicUsize::new(0),
            given_up: Mutex::default(),
        })
    }

    /// From now on, whoever asks for a file of this buyer waits.
    pub fn silence(&self, buyer: &Buyer) {
        let key = identity_key(&buyer.reader).unwrap();
        self.silent.lock().unwrap().insert(key);
    }

    /// Whoever asks for a file of this buyer from now on gets it again. Those who wait get it with
    /// [`Self::give_up`].
    pub fn restore(&self, buyer: &Buyer) {
        let key = identity_key(&buyer.reader).unwrap();
        self.silent.lock().unwrap().remove(&key);
    }

    /// Whether somebody waits for a silent Homeserver.
    pub fn keep_waiting(&self) -> bool {
        self.waiting.load(Ordering::SeqCst) > 0
    }

    /// Waits until somebody does, or nobody any more.
    pub async fn until(&self, waiting: bool) {
        let there = async {
            while self.keep_waiting() != waiting {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let there = tokio::time::timeout(Duration::from_secs(60), there).await;
        assert!(there.is_ok(), "somebody waits: {}", !waiting);
    }

    /// How often somebody has waited too long for a file of each buyer since the last call. Whoever
    /// stopped before that counts for nothing.
    pub fn take_given_up(&self) -> HashMap<[u8; 32], usize> {
        std::mem::take(&mut self.given_up.lock().unwrap())
    }

    /// Everybody who waits has waited too long, unless the Homeserver answers again. No other limit
    /// passes here.
    pub fn give_up(&self) {
        self.gave_up.notify_waiters();
    }
}

impl HomeserverReader for Homeservers {
    fn get(
        &self,
        identity: [u8; 32],
        path: String,
        limit_ms: Option<u64>,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        if !self.silent.lock().unwrap().contains(&identity) {
            return self.files.get(identity, path, limit_ms);
        }
        Box::pin(async move {
            let gave_up = self.gave_up.notified();
            let waiting = Waiting::begin(&self.waiting);
            gave_up.await;
            drop(waiting);
            if self.silent.lock().unwrap().contains(&identity) {
                *self.given_up.lock().unwrap().entry(identity).or_default() += 1;
                return Err(TransportError::Timeout);
            }
            self.files.get(identity, path, limit_ms).await
        })
    }
}

/// Somebody who waits, until they stop.
struct Waiting<'a>(&'a AtomicUsize);

impl<'a> Waiting<'a> {
    fn begin(waiting: &'a AtomicUsize) -> Self {
        waiting.fetch_add(1, Ordering::SeqCst);
        Self(waiting)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}
