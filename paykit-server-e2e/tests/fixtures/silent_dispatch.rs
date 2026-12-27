//! The way to every Dispatch, on which one seller's account can stop answering.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use pubky_dispatch_client::transport::{
    BoxFuture, FirstSend, Request, Response, TimeoutClass, Transport, TransportError,
};
use tokio::sync::Notify;

use crate::sellers::{SellerWallet, World, soon};

pub struct SilentDispatch {
    dispatch: Arc<dyn Transport>,
    /// How the paths of the account begin.
    silent: Mutex<Option<String>>,
    gave_up: Notify,
    /// Whoever waits for an answer holds a copy.
    waiting: Arc<()>,
}

impl SilentDispatch {
    pub fn new(world: &World) -> Arc<Self> {
        Arc::new(Self {
            dispatch: world.dispatch.transport(),
            silent: Mutex::default(),
            gave_up: Notify::new(),
            waiting: Arc::default(),
        })
    }

    /// From now on, whoever asks for something in this seller's account waits.
    pub fn silence(&self, seller: &SellerWallet) {
        let account = format!("/v1/{}/", seller.identity.key().id());
        *self.silent.lock().unwrap() = Some(account);
    }

    /// It answers again. Those who wait still get no answer.
    pub fn restore(&self) {
        *self.silent.lock().unwrap() = None;
        self.give_up();
    }

    /// Waits until somebody waits for an answer.
    pub async fn until_waiting(&self) {
        let waiting = async {
            while Arc::strong_count(&self.waiting) == 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        soon("a request to the silent account", waiting).await;
    }

    /// Everybody who waits has waited too long.
    pub fn give_up(&self) {
        self.gave_up.notify_waiters();
    }

    async fn answer(
        &self,
        path: String,
        answer: BoxFuture<'_, Result<Response, TransportError>>,
    ) -> Result<Response, TransportError> {
        let gave_up = self.gave_up.notified();
        let silent = self.silent.lock().unwrap().clone();
        if silent.is_none_or(|account| !path.starts_with(&account)) {
            return answer.await;
        }
        let _waiting = Arc::clone(&self.waiting);
        gave_up.await;
        Err(TransportError::Timeout)
    }
}

impl Transport for SilentDispatch {
    fn send(&self, request: Request) -> BoxFuture<'_, Result<Response, TransportError>> {
        let path = request.path_and_query.clone();
        Box::pin(self.answer(path, self.dispatch.send(request)))
    }

    fn send_to_another(&self, request: Request) -> BoxFuture<'_, Result<Response, TransportError>> {
        let path = request.path_and_query.clone();
        Box::pin(self.answer(path, self.dispatch.send_to_another(request)))
    }

    fn send_before<'a>(
        &'a self,
        request: Request,
        first: &'a FirstSend,
    ) -> BoxFuture<'a, Result<Response, TransportError>> {
        let path = request.path_and_query.clone();
        Box::pin(self.answer(path, self.dispatch.send_before(request, first)))
    }

    fn limit_ms(&self, class: TimeoutClass) -> Option<u64> {
        self.dispatch.limit_ms(class)
    }

    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        self.dispatch.sleep(ms)
    }
}
