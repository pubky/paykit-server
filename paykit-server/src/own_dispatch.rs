//! Whether the sellers' own Dispatches answer, as the requests of their apps show it.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use pubky_dispatch_client::transport::{
    BoxFuture, FirstSend, Request, Response, TimeoutClass, Transport, TransportError,
};
use pubky_dispatch_core::enc::pubky_id;

use crate::{
    domain::locks::CreatorPubky,
    persistence::{PersistenceError, identity_key},
};

/// The sellers whose last request to their own account got no answer, and why.
#[derive(Default)]
pub(crate) struct Unanswered(Mutex<HashMap<CreatorPubky, TransportError>>);

impl Unanswered {
    pub(crate) fn of(&self, creator: &CreatorPubky) -> Option<TransportError> {
        self.sellers().get(creator).cloned()
    }

    fn note(&self, creator: &CreatorPubky, answer: &Result<Response, TransportError>) {
        match answer {
            // These two are answers as well.
            Ok(_)
            | Err(TransportError::TooLarge(_) | TransportError::UnreadableSignedHeader { .. }) => {
                self.sellers().remove(creator);
            }
            Err(error) => {
                self.sellers().insert(creator.clone(), error.clone());
            }
        }
    }

    fn sellers(&self) -> MutexGuard<'_, HashMap<CreatorPubky, TransportError>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The way of a seller's app to every Dispatch: one to the seller's own, and one to other
/// people's. It notes what comes of the requests to the seller's own account.
pub(crate) struct OwnDispatch {
    own: Arc<dyn Transport>,
    others: Arc<dyn Transport>,
    seller: CreatorPubky,
    /// How the path of each of these requests begins (Dispatch wire 7.4).
    account: String,
    unanswered: Arc<Unanswered>,
}

impl OwnDispatch {
    pub(crate) fn of(
        seller: &CreatorPubky,
        own: Arc<dyn Transport>,
        others: Arc<dyn Transport>,
        unanswered: Arc<Unanswered>,
    ) -> Result<Self, PersistenceError> {
        Ok(Self {
            own,
            others,
            seller: seller.clone(),
            account: format!("/v1/{}/", pubky_id(&identity_key(seller)?)),
            unanswered,
        })
    }

    async fn noted(
        &self,
        is_own: bool,
        answer: BoxFuture<'_, Result<Response, TransportError>>,
    ) -> Result<Response, TransportError> {
        let answer = answer.await;
        if is_own {
            self.unanswered.note(&self.seller, &answer);
        }
        answer
    }
}

impl Transport for OwnDispatch {
    fn send(&self, request: Request) -> BoxFuture<'_, Result<Response, TransportError>> {
        let is_own = request.path_and_query.starts_with(&self.account);
        Box::pin(self.noted(is_own, self.own.send(request)))
    }

    fn send_to_another(&self, request: Request) -> BoxFuture<'_, Result<Response, TransportError>> {
        self.others.send_to_another(request)
    }

    fn send_before<'a>(
        &'a self,
        request: Request,
        first: &'a FirstSend,
    ) -> BoxFuture<'a, Result<Response, TransportError>> {
        let is_own = request.path_and_query.starts_with(&self.account);
        Box::pin(self.noted(is_own, self.own.send_before(request, first)))
    }

    fn limit_ms(&self, class: TimeoutClass) -> Option<u64> {
        self.own.limit_ms(class)
    }

    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        self.own.sleep(ms)
    }
}

#[cfg(test)]
mod tests {
    use pubky::Keypair;

    use super::*;
    use crate::domain::locks::parse_creator;

    /// Every request ends in this.
    struct Always(Result<Response, TransportError>);

    impl Transport for Always {
        fn send(&self, _: Request) -> BoxFuture<'_, Result<Response, TransportError>> {
            Box::pin(async { self.0.clone() })
        }

        fn sleep(&self, _: u64) -> BoxFuture<'static, ()> {
            Box::pin(std::future::pending())
        }
    }

    /// Only a request to somebody else that says so is answered.
    struct OnlyOthers;

    impl Transport for OnlyOthers {
        fn send(&self, _: Request) -> BoxFuture<'_, Result<Response, TransportError>> {
            Box::pin(async { panic!("the own Dispatch has its own way") })
        }

        fn send_to_another(&self, _: Request) -> BoxFuture<'_, Result<Response, TransportError>> {
            Box::pin(async { status(200) })
        }

        fn sleep(&self, _: u64) -> BoxFuture<'static, ()> {
            Box::pin(std::future::pending())
        }
    }

    const SELLER: [u8; 32] = [1; 32];
    const BUYER: [u8; 32] = [2; 32];

    fn key(secret: [u8; 32]) -> [u8; 32] {
        Keypair::from_secret(&secret).public_key().to_bytes()
    }

    fn seller() -> CreatorPubky {
        parse_creator(&format!("pubky{}", pubky_id(&key(SELLER)))).unwrap()
    }

    /// A request to the account of the person with this `secret`.
    fn request(secret: [u8; 32]) -> Request {
        Request {
            method: "GET".into(),
            origin: "https://dispatch.example".into(),
            path_and_query: format!("/v1/{}/feed?limit=1", pubky_id(&key(secret))),
            headers: Vec::new(),
            body: Vec::new(),
            timeout: TimeoutClass::Ordinary,
        }
    }

    /// What is noted once a request to the seller's own account got no answer, and one to the account
    /// of the person with this `secret` then ended in `answer`.
    async fn noted(
        secret: [u8; 32],
        answer: Result<Response, TransportError>,
    ) -> Option<TransportError> {
        let seller = seller();
        let unanswered = Arc::<Unanswered>::default();
        for (secret, answer) in [(SELLER, Err(TransportError::Timeout)), (secret, answer)] {
            let way = Arc::new(Always(answer.clone()));
            let noted = Arc::clone(&unanswered);
            let dispatch = OwnDispatch::of(&seller, way.clone(), way, noted).unwrap();
            assert_eq!(dispatch.send(request(secret)).await, answer);
        }
        unanswered.of(&seller)
    }

    fn status(status: u16) -> Result<Response, TransportError> {
        Ok(Response {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        })
    }

    #[tokio::test]
    async fn whatever_comes_back_is_an_answer() {
        for answer in [
            status(200),
            status(429),
            status(503),
            Err(TransportError::TooLarge(1)),
            Err(TransportError::UnreadableSignedHeader { status: 200 }),
        ] {
            assert_eq!(noted(SELLER, answer.clone()).await, None, "{answer:?}");
        }
    }

    #[tokio::test]
    async fn a_request_that_nothing_answered_is_noted_with_its_error() {
        for error in [
            TransportError::Connect("offline".into()),
            TransportError::Other("closed".into()),
            TransportError::FirstSendExpired,
        ] {
            assert_eq!(noted(SELLER, Err(error.clone())).await, Some(error));
        }
    }

    #[tokio::test]
    async fn what_somebody_else_answers_changes_nothing() {
        for answer in [status(200), Err(TransportError::Other("closed".into()))] {
            assert_eq!(noted(BUYER, answer).await, Some(TransportError::Timeout));
        }
    }

    /// The servers of others are kept apart from the seller's own, and each has its way.
    #[tokio::test]
    async fn a_request_to_somebody_else_still_says_so() {
        let (seller, unanswered) = (seller(), Arc::<Unanswered>::default());
        let own = Arc::new(Always(Err(TransportError::Timeout)));
        let others = Arc::new(OnlyOthers);
        let dispatch = OwnDispatch::of(&seller, own, others, Arc::clone(&unanswered));
        let dispatch = dispatch.unwrap();
        let own = dispatch.send(request(SELLER)).await;
        assert_eq!(own, Err(TransportError::Timeout));
        assert_eq!(dispatch.send_to_another(request(BUYER)).await, status(200));
        assert_eq!(unanswered.of(&seller), Some(TransportError::Timeout));
    }
}
