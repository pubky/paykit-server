//! The folders on a seller's own Homeserver that they let the server into.

use std::time::Duration;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use pubky::{
    Method, Pubky, PubkyHttpClient, PubkyResource, PublicKey, StatusCode,
    errors::{Error, RequestError},
    pkarr::{ResolvePolicy, SignedPacket, dns::rdata::RData},
};
use pubky_dispatch_client::{
    app::{HistoryHomeserver, HomeserverReader, HomeserverWriter},
    transport::{BoxFuture, TransportError},
};
use pubky_dispatch_core::{enc::pubky_id, history::MAX_STORED_LEN};
use reqwest::Response;
use url::Url;
use zeroize::Zeroizing;

use crate::{persistence::HomeserverGrant, seller_history::SellerHomeservers};

/// How many names a Homeserver is asked for at once. It may give fewer.
const PAGE: &str = "1000";
/// The longest list of files that is read, as the Homeserver writes it. There is room for some hundred
/// thousand files.
const LONGEST_LIST: usize = 32 * 1024 * 1024;

pub(crate) struct Homeservers(pub(crate) Pubky);

impl SellerHomeservers for Homeservers {
    fn open(
        &self,
        seller: [u8; 32],
        grant: HomeserverGrant,
    ) -> BoxFuture<'_, Result<Box<dyn HistoryHomeserver>, TransportError>> {
        Box::pin(async move {
            let folders = Folders::open(&self.0, seller, grant).await?;
            Ok(Box::new(folders) as Box<dyn HistoryHomeserver>)
        })
    }
}

/// A seller's files on one Homeserver.
struct Folders {
    client: PubkyHttpClient,
    seller: PublicKey,
    homeserver: PublicKey,
    /// It lasts much longer than this is used. So nothing here renews it, and each answer is about the
    /// file that was asked for.
    bearer: Zeroizing<String>,
}

impl Folders {
    async fn open(
        pubky: &Pubky,
        seller: [u8; 32],
        grant: HomeserverGrant,
    ) -> Result<Self, TransportError> {
        let seller = PublicKey::try_from_z32(&pubky_id(&seller)).map_err(|_| unavailable())?;
        let homeserver = homeserver_of(pubky.client(), &seller).await?;
        let homeserver = homeserver.ok_or_else(unavailable)?;
        let key = Zeroizing::new(URL_SAFE_NO_PAD.encode(grant.client_key.as_slice()));
        // The form in which pubky stores a session.
        let session = Zeroizing::new(format!(
            "pubky-grant-credential-v1:{}:{}:{}",
            homeserver.z32(),
            key.as_str(),
            grant.grant.as_str(),
        ));
        let session = pubky.restore_session(&session).await;
        let session = session.map_err(|error| match error {
            // The grant has ended.
            Error::Request(RequestError::Server {
                status: StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN,
                ..
            }) => refused(),
            _ => unavailable(),
        })?;
        let grant = session.as_grant().ok_or_else(unavailable)?;
        Ok(Self {
            client: pubky.client().clone(),
            seller,
            homeserver,
            bearer: grant.current_bearer().await.into(),
        })
    }

    /// The seller's own address would lead to another Homeserver once they have moved.
    fn address(&self, path: &str) -> Result<Url, TransportError> {
        let invalid = || TransportError::InvalidRequest("not a path on a Homeserver".into());
        let file = PubkyResource::new(self.seller.clone(), path).map_err(|_| invalid())?;
        let mut address = file.to_transport_url().map_err(|_| invalid())?;
        let homeserver = self.homeserver.z32();
        address.set_host(Some(&homeserver)).map_err(|_| invalid())?;
        Ok(address)
    }

    /// Returns `None` if there is nothing at the address. The Homeserver's own words stay out of the
    /// error.
    async fn ask(
        &self,
        method: Method,
        address: Url,
        file: Option<Vec<u8>>,
    ) -> Result<Option<Response>, TransportError> {
        let request = self.client.request_async(method, address).await;
        let mut request = request
            .map_err(|_| unavailable())?
            .bearer_auth(self.bearer.as_str());
        let mut len = 0;
        if let Some(file) = file {
            len = file.len() as u64;
            request = request.body(file);
        }
        let answer = request.send().await.map_err(|_| unavailable())?;
        match answer.status() {
            status if status.is_success() => Ok(Some(answer)),
            StatusCode::NOT_FOUND | StatusCode::GONE => Ok(None),
            StatusCode::FORBIDDEN => Err(refused()),
            StatusCode::PAYLOAD_TOO_LARGE => Err(TransportError::TooLarge(len)),
            // All of these can pass, also a 401: another session has taken the place of this one.
            status => Err(TransportError::Other(format!(
                "the seller's Homeserver answers {}",
                status.as_u16()
            ))),
        }
    }

    async fn list(&self, folder: &str) -> Result<Vec<String>, TransportError> {
        let mut names = Vec::new();
        let mut last: Option<String> = None;
        let mut room = LONGEST_LIST;
        loop {
            let mut address = self.address(folder)?;
            address.query_pairs_mut().append_key_only("shallow");
            address.query_pairs_mut().append_pair("limit", PAGE);
            if let Some(last) = &last {
                address.query_pairs_mut().append_pair("cursor", last);
            }
            let Some(answer) = self.ask(Method::GET, address, None).await? else {
                // Only the first answer says that there is no folder. After it, a part would be missing.
                return if last.is_none() {
                    Ok(names)
                } else {
                    Err(unavailable())
                };
            };
            let page = read(answer, room).await?;
            room -= page.len();
            let page = std::str::from_utf8(&page).map_err(|_| unavailable())?;
            // A page can be short, so only an empty one is the end.
            let Some(end) = page.lines().last() else {
                return Ok(names);
            };
            last = Some(end.to_owned());
            for file in page.lines() {
                let file: PubkyResource = file.parse().map_err(|_| unavailable())?;
                let name = file.path.as_str().strip_prefix(folder);
                let name = name.ok_or_else(unavailable)?;
                // The rest are folders.
                if !name.contains('/') {
                    names.push(name.to_owned());
                }
            }
        }
    }
}

impl HomeserverReader for Folders {
    fn get(
        &self,
        _: [u8; 32],
        path: String,
        limit_ms: Option<u64>,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        Box::pin(within(limit_ms, async move {
            match self.ask(Method::GET, self.address(&path)?, None).await? {
                Some(file) => read(file, MAX_STORED_LEN).await.map(Some),
                None => Ok(None),
            }
        }))
    }
}

impl HomeserverWriter for Folders {
    fn put(
        &self,
        _: [u8; 32],
        path: String,
        bytes: Vec<u8>,
    ) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            let put = self.ask(Method::PUT, self.address(&path)?, Some(bytes));
            put.await?.map(|_| ()).ok_or_else(unavailable)
        })
    }

    fn delete(&self, _: [u8; 32], path: String) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            let deleted = self.ask(Method::DELETE, self.address(&path)?, None);
            deleted.await.map(|_| ())
        })
    }
}

impl HistoryHomeserver for Folders {
    fn list(
        &self,
        _: [u8; 32],
        folder: String,
    ) -> BoxFuture<'_, Result<Vec<String>, TransportError>> {
        Box::pin(async move { self.list(&folder).await })
    }

    fn is_current(&self, _: [u8; 32]) -> BoxFuture<'_, Result<bool, TransportError>> {
        Box::pin(async {
            let current = homeserver_of(&self.client, &self.seller).await?;
            Ok(current.as_ref() == Some(&self.homeserver))
        })
    }
}

/// The Homeserver that a seller has now, by their record on the network. `None` if it names none, or
/// if the server knows a later record that names another one: right after a move, the network can still
/// answer with the one before.
async fn homeserver_of(
    client: &PubkyHttpClient,
    seller: &PublicKey,
) -> Result<Option<PublicKey>, TransportError> {
    let records = client.pkarr();
    let before = records.resolve(seller, ResolvePolicy::CacheOnly).await;
    let current = records.resolve(seller, ResolvePolicy::NetworkOnly).await;
    let current = current.map_err(|_| unavailable())?;
    // Somebody else can have looked meanwhile.
    let after = records.resolve(seller, ResolvePolicy::CacheOnly).await;
    let homeserver = named_in(&current);
    let moves = [before, after]
        .iter()
        .flatten()
        .any(|known| known.more_recent_than(&current) && named_in(known) != homeserver);
    Ok(homeserver.filter(|_| !moves))
}

fn named_in(record: &SignedPacket) -> Option<PublicKey> {
    let mut records = record.resource_records("_pubky");
    let homeserver = records.find_map(|record| match &record.rdata {
        RData::SVCB(record) => Some(record.target.to_string()),
        RData::HTTPS(record) => Some(record.0.target.to_string()),
        _ => None,
    })?;
    PublicKey::try_from_z32(&homeserver).ok()
}

/// Gives `answer` up after `limit_ms`, if there is a limit.
pub(crate) async fn within<T>(
    limit_ms: Option<u64>,
    answer: impl Future<Output = Result<T, TransportError>>,
) -> Result<T, TransportError> {
    let Some(limit_ms) = limit_ms else {
        return answer.await;
    };
    let answer = tokio::time::timeout(Duration::from_millis(limit_ms), answer).await;
    answer.unwrap_or(Err(TransportError::Timeout))
}

/// Reads an answer of up to `limit` bytes.
pub(crate) async fn read(mut answer: Response, limit: usize) -> Result<Vec<u8>, TransportError> {
    let mut read = Vec::new();
    while let Some(chunk) = answer.chunk().await.map_err(|_| unavailable())? {
        if read.len() + chunk.len() > limit {
            return Err(TransportError::TooLarge(limit as u64));
        }
        read.extend_from_slice(&chunk);
    }
    Ok(read)
}

fn refused() -> TransportError {
    TransportError::Refused("the seller doesn't let the server in".into())
}

fn unavailable() -> TransportError {
    TransportError::Other("the Homeserver can't be reached".into())
}
