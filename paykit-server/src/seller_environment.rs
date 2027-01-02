//! What the sellers' apps run on in a running server.

use std::{sync::Arc, time::Duration};

use paykit_sdk_v02::{Timer, rail::Rail};
use pubky::{
    Pubky, PublicStorage, StatusCode,
    errors::{Error, RequestError},
};
use pubky_dispatch_client::{
    app::HomeserverReader,
    clock::SystemClock,
    transport::{BoxFuture, HttpConfig, HttpTransport, Transport, TransportError},
};
use pubky_dispatch_core::{enc::pubky_id, ops::MAX_OP_BYTES};

use crate::{
    config::PaykitNetwork,
    seller_app::SellerAppEnv,
    seller_homeserver::{Homeservers, read, within},
};

impl SellerAppEnv {
    /// The Dispatches of `network` over HTTPS, and the Homeservers through `pubky`.
    /// `rail` answers Paykit's questions about payments.
    pub fn new(
        network: PaykitNetwork,
        pubky: &Pubky,
        rail: Arc<dyn Rail>,
    ) -> Result<Self, TransportError> {
        let new_transport: fn() -> Result<HttpTransport, TransportError> = match network {
            PaykitNetwork::Mainnet => || HttpTransport::new(HttpConfig::default()),
            // This network is a local one, where a Dispatch has no public address.
            PaykitNetwork::Testnet => {
                || HttpTransport::without_address_checks_for_loopback_tests(HttpConfig::default())
            }
        };
        Ok(Self {
            own_transport: Arc::new(move || Ok(Arc::new(new_transport()?) as Arc<dyn Transport>)),
            transport: Arc::new(new_transport()?),
            homeserver: Arc::new(PublicFiles(pubky.public_storage())),
            homeservers: Arc::new(Homeservers(pubky.clone())),
            clock: Arc::new(SystemClock),
            rail,
            timer: Arc::new(TokioTimer),
        })
    }
}

/// The public files on a seller's or a buyer's Homeserver.
struct PublicFiles(PublicStorage);

impl PublicFiles {
    async fn read(&self, address: String) -> Result<Option<Vec<u8>>, TransportError> {
        match self.0.get(address).await {
            // Anyone can put a file of any size there.
            Ok(answer) => read(answer, MAX_OP_BYTES).await.map(Some),
            Err(Error::Request(RequestError::Server {
                status: StatusCode::NOT_FOUND | StatusCode::GONE,
                ..
            })) => Ok(None),
            Err(_) => Err(TransportError::Other("the Homeserver can't be read".into())),
        }
    }
}

impl HomeserverReader for PublicFiles {
    fn get(
        &self,
        identity: [u8; 32],
        path: String,
        limit_ms: Option<u64>,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        let file = self.read(format!("pubky{}{path}", pubky_id(&identity)));
        Box::pin(within(limit_ms, file))
    }
}

struct TokioTimer;

impl Timer for TokioTimer {
    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(Duration::from_millis(ms)))
    }
}
