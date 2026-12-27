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
    transport::{BoxFuture, HttpConfig, HttpTransport, TransportError},
};
use pubky_dispatch_core::{enc::pubky_id, ops::MAX_OP_BYTES};

use crate::{config::PaykitNetwork, seller_app::SellerAppEnv};

impl SellerAppEnv {
    /// The Dispatches of `network` over HTTPS, and the sellers' public files through `pubky`.
    /// `rail` answers Paykit's questions about payments.
    pub fn new(
        network: PaykitNetwork,
        pubky: &Pubky,
        rail: Arc<dyn Rail>,
    ) -> Result<Self, TransportError> {
        let transport = match network {
            PaykitNetwork::Mainnet => HttpTransport::new(HttpConfig::default()),
            // This network is a local one, where a Dispatch has no public address.
            PaykitNetwork::Testnet => {
                HttpTransport::without_address_checks_for_loopback_tests(HttpConfig::default())
            }
        };
        Ok(Self {
            transport: Arc::new(transport?),
            homeserver: Arc::new(PublicFiles(pubky.public_storage())),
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
        let unreadable = || TransportError::Other("the Homeserver can't be read".into());
        let mut answer = match self.0.get(address).await {
            Ok(answer) => answer,
            Err(Error::Request(RequestError::Server {
                status: StatusCode::NOT_FOUND | StatusCode::GONE,
                ..
            })) => return Ok(None),
            Err(_) => return Err(unreadable()),
        };
        // Anyone can put a file of any size there.
        let mut file = Vec::new();
        while let Some(chunk) = answer.chunk().await.map_err(|_| unreadable())? {
            if file.len() + chunk.len() > MAX_OP_BYTES {
                return Err(TransportError::TooLarge(MAX_OP_BYTES as u64));
            }
            file.extend_from_slice(&chunk);
        }
        Ok(Some(file))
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

/// Gives `answer` up after `limit_ms`, if there is a limit.
async fn within<T>(
    limit_ms: Option<u64>,
    answer: impl Future<Output = Result<T, TransportError>>,
) -> Result<T, TransportError> {
    let Some(limit_ms) = limit_ms else {
        return answer.await;
    };
    let answer = tokio::time::timeout(Duration::from_millis(limit_ms), answer).await;
    answer.unwrap_or(Err(TransportError::Timeout))
}

struct TokioTimer;

impl Timer for TokioTimer {
    fn sleep(&self, ms: u64) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(Duration::from_millis(ms)))
    }
}
