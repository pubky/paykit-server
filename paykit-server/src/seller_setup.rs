//! Connecting a seller for Paykit v0.2: one link that the seller approves in Bitkit.
//!
//! The link asks for two things at once. The Dispatch approval makes this server one of the
//! seller's apps, which may sell under one label and nothing else. The claim says where the
//! seller's money goes: a watch-only account and, if the seller agrees, their USDT address. A
//! reconnect asks for both again and renews the same app, so its open requests can still be
//! paid. If it brings another account or USDT address, new orders use that one, and the requests
//! that name the one before are canceled, unless their buyer has accepted or paid them.
//!
//! Both answers count for exactly this link. The seller's key signs the approval, whichever app
//! holds it, and Bitkit signs what it shares with the key of its own app, which the approval's
//! `identity.json` has to list.

use std::{sync::Arc, time::Duration};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bitcoin::bip32::Xpub;
use ed25519_dalek::{Signature, VerifyingKey};
use paykit_lib_v02::{Label, scopes::check_own_certificate};
use paykit_sdk_v02::{JoinRequest, PaykitProtocol};
use pubky::{
    Capabilities, ClientId, GRANT_JWS_TYP, GrantClaims, Keypair,
    deep_links::{DeepLinkScheme, SigninGrantDeepLink, SigninGrantParams},
};
use pubky_dispatch_client::{
    app::Protocol,
    approval::{ApprovalLink, Error as ApprovalError, Receipt},
};
use pubky_dispatch_core::{
    enc::{pubky_id, random_bytes, zbase32_encode},
    keys::AppKeys,
    records::{
        self, AppCertBody, AppRequest, AppRequestBody, Approval, ApprovalClaim, AuthRequest,
        IdentityDoc,
    },
    sig::SignedDoc,
};
use serde::Deserialize;
use thiserror::Error;
use url::Url;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    account_statement,
    application::create_invoice::derive_bip84_p2wpkh_address,
    bitkit_claim::{
        self, ACCOUNT_AND_USDT_CLAIM, ClaimError, QUERY_PARAMETER, WATCH_ONLY_ACCOUNT_CLAIM,
        decrypt_and_verify_account,
    },
    config::BitcoinNetwork,
    domain::{
        locks::{CreatorPubky, parse_creator},
        receiving::{BitcoinAccount, UsdtAddress},
    },
    persistence::{ApprovedApp, HomeserverGrant, PersistenceError, Seller, identity_key},
    seller_app::{EarlierApp, rights, same_rights},
    seller_feeds::{SellerFeedError, SellerFeeds},
    setup_orchestration::CompanionRelay,
};

/// How long a link can be approved.
const LIFETIME: Duration = Duration::from_secs(5 * 60);
/// The pause before the next look for a grant when the relay or the database failed, or the message
/// there isn't the seller's grant.
const GRANT_PAUSE: Duration = Duration::from_secs(2);

/// Why a setup failed. The seller starts again with a new link, except after
/// [`SellerSetupError::Unavailable`].
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum SellerSetupError {
    #[error("the approval doesn't answer this link")]
    InvalidApproval,
    #[error("another seller approved the link")]
    OtherSeller,
    #[error("the approved rights are not the ones asked for")]
    OtherRights,
    #[error("the seller's account is invalid")]
    InvalidAccount,
    #[error("the seller is connected under another label")]
    OtherBinding,
    #[error("the seller has to remove the earlier connection first")]
    StillConnected,
    #[error("the link can't be used any more")]
    AlreadyUsed,
    #[error("the link has expired")]
    Expired,
    #[error("the setup is unavailable")]
    Unavailable,
}

impl From<PersistenceError> for SellerSetupError {
    fn from(error: PersistenceError) -> Self {
        match error {
            PersistenceError::Conflict => Self::AlreadyUsed,
            PersistenceError::ReauthenticationMismatch => Self::OtherBinding,
            _ => Self::Unavailable,
        }
    }
}

/// Connects sellers.
pub struct SellerSetups {
    pub feeds: Arc<SellerFeeds>,
    pub client_id: ClientId,
    pub relay: Url,
    pub network: BitcoinNetwork,
    /// Whether the links also ask for the seller's USDT address.
    pub usdt: bool,
    /// Reads approvals from the relay. It must not follow redirects.
    pub http: reqwest::Client,
    pub companion: Arc<dyn CompanionRelay>,
}

impl SellerSetups {
    /// Makes a link for one seller, new or known, or for whoever approves it.
    ///
    /// A known seller renews their app. After they removed it, they get a new one under the
    /// same label, which can still answer for the requests of the old one. If they approved that
    /// one already and the setup came to nothing, the next link asks for the same app again.
    pub async fn begin(
        &self,
        creator: Option<&CreatorPubky>,
    ) -> Result<SellerSetup, SellerSetupError> {
        let (known, earlier) = match creator {
            Some(creator) => (
                self.feeds.host().apps().seller(creator).await?,
                self.feeds.earlier_app(creator).await.map_err(unavailable)?,
            ),
            None => (None, None),
        };
        let expires_at_ms = self.feeds.host().now_ms() + LIFETIME.as_millis() as u64;
        let claim = match self.usdt {
            true => ACCOUNT_AND_USDT_CLAIM,
            false => WATCH_ONLY_ACCOUNT_CLAIM,
        };
        SellerSetup::new(
            &self.client_id,
            &self.relay,
            creator,
            known.as_ref(),
            earlier,
            claim,
            expires_at_ms,
        )
    }

    /// Waits for the seller's answers and connects the seller; `None` if one of them isn't
    /// there yet. `wait` bounds the wait for each.
    ///
    /// A seller may approve in an app that can't share an account. The link then stays open,
    /// and nothing changes, until Bitkit shares the account or the link expires.
    ///
    /// Once the approval is recorded, a failure ends only this call: the next one goes on
    /// from there, unless the app is over or the seller has approved another link since. If no
    /// call follows, a new app joins at [`SellerFeeds::resume`], and a renewed one takes its
    /// certificate at its next read. One that needed the renewal to go on stays as it was, and
    /// the seller connects again.
    pub async fn complete(
        &self,
        setup: &mut SellerSetup,
        wait: Duration,
    ) -> Result<Option<CreatorPubky>, SellerSetupError> {
        if setup.connected {
            return Err(SellerSetupError::AlreadyUsed);
        }
        if setup.recorded.is_none() && !self.record(setup, wait).await? {
            return Ok(None);
        }
        let newest = self.feeds.host().apps().load(setup.app).await?;
        // The seller has approved another link since, and the app goes on with what that says.
        if setup.recorded != Some(newest.certified_at) {
            return Err(SellerSetupError::AlreadyUsed);
        }
        let connected = self.feeds.connect(setup.app).await;
        connected.map_err(|error| match error {
            // The seller removed the app after approving it.
            SellerFeedError::App(error) if error.is_removal() => SellerSetupError::AlreadyUsed,
            // The approval doesn't help the app, which the seller still has.
            SellerFeedError::App(error) if error.needs_reconnect() => {
                SellerSetupError::StillConnected
            }
            _ => SellerSetupError::Unavailable,
        })?;
        setup.connected = true;
        if let Some(creator) = &setup.approved_by {
            self.keep_grant(setup, creator, newest.certified_at);
        }
        Ok(setup.approved_by.clone())
    }

    /// Keeps the grant for the seller's Homeserver with the key that it names. With both, the server
    /// keeps their finished payments there.
    ///
    /// Bitkit posts the grant last, and may fail to. So the seller is connected without it, and only an
    /// order whose payment may be in their files waits for it.
    fn keep_grant(&self, setup: &SellerSetup, creator: &CreatorPubky, certified_at: u64) {
        let (feeds, relay) = (Arc::clone(&self.feeds), Arc::clone(&self.companion));
        let (app, link, client) = (setup.app, setup.account.clone(), setup.client.clone());
        let creator = creator.clone();
        self.await_grant(&creator);
        let kept = async move {
            loop {
                if let Ok(message) = relay.receive_grant(&link).await
                    && let Some(grant) = own_grant(message, &creator, &client)
                {
                    let apps = feeds.host().apps();
                    let kept = apps.keep_grant(app, &creator, certified_at, &grant).await;
                    if let Ok(kept) = kept {
                        if kept {
                            feeds.histories().granted(&creator);
                        }
                        let _ = relay.acknowledge_grant(&link).await;
                        if kept {
                            // Otherwise a quiet seller's files are read a day later.
                            feeds.read_in_turn(&creator).await;
                        }
                        return;
                    }
                }
                tokio::time::sleep(GRANT_PAUSE).await;
            }
        };
        self.feeds.run_apart(async move {
            let _ = tokio::time::timeout(LIFETIME, kept).await;
        });
    }

    /// Until the server has the seller's grant or no longer looks for it, nothing counts as read from
    /// their files.
    fn await_grant(&self, creator: &CreatorPubky) {
        let until = self.feeds.host().now_ms() + LIFETIME.as_millis() as u64;
        self.feeds.histories().await_grant(creator, until);
    }

    /// Checks and records the seller's answers; `false` if one of them isn't there yet.
    async fn record(
        &self,
        setup: &mut SellerSetup,
        wait: Duration,
    ) -> Result<bool, SellerSetupError> {
        let expired = || self.feeds.host().now_ms() >= setup.expires_at_ms;
        if expired() {
            return Err(SellerSetupError::Expired);
        }
        let received = Box::pin(setup.receive(self, wait)).await?;
        if expired() {
            return Err(SellerSetupError::Expired);
        }
        let Some(received) = received else {
            return Ok(false);
        };
        // The relay keeps the answers for the next call.
        if !self.feeds.owns_database() {
            return Err(SellerSetupError::Unavailable);
        }
        setup.approved_by = Some(received.approved.creator.clone());
        // Once the approval is recorded, [`SellerFeeds::resume`] can connect the app too. After a failure
        // it can also be recorded, so the wait goes on then.
        self.await_grant(&received.approved.creator);
        self.feeds.host().apps().accept(&received.approved).await?;
        setup.recorded = Some(received.approved.certified_at);
        setup
            .acknowledge(&self.http, self.companion.as_ref(), received)
            .await;
        Ok(true)
    }
}

/// One link and what it takes to check the answers. It lives in memory: after a restart the
/// seller scans a new link.
pub struct SellerSetup {
    app: Uuid,
    earlier: Option<Uuid>,
    /// The App ID of an app that is over. It must not be one of the seller's apps any more:
    /// two apps with one label could cancel each other's requests.
    ended: Option<[u8; 16]>,
    /// Who approved the link, once the answers have passed their checks.
    approved_by: Option<CreatorPubky>,
    /// When the recorded approval was given; `None` until then.
    recorded: Option<u64>,
    connected: bool,
    url: Zeroizing<String>,
    link: ApprovalLink,
    /// The key that the seller's grant names.
    client: Keypair,
    keys: AppKeys,
    label: Label,
    /// The only seller who may approve; `None` if anyone may connect with this link.
    creator: Option<CreatorPubky>,
    account: bitkit_claim::AuthRequest,
    expires_at_ms: u64,
}

/// An approval that passed the link's checks, and the relay messages to delete once it is
/// recorded.
struct ReceivedApproval {
    approved: ApprovedApp,
    receipt: Receipt,
}

impl SellerSetup {
    fn new(
        client_id: &ClientId,
        relay: &Url,
        creator: Option<&CreatorPubky>,
        known: Option<&Seller>,
        earlier: Option<EarlierApp>,
        claim: &str,
        expires_at_ms: u64,
    ) -> Result<Self, SellerSetupError> {
        let label = match known.and_then(|seller| seller.label.as_deref()) {
            Some(label) => Label::parse(label).map_err(unavailable)?,
            None => new_label()?,
        };
        let earlier_id = earlier.as_ref().map(|app| app.id);
        let (app, keys, ended) = match earlier {
            Some(app) if app.renewable => (app.id, app.keys, None),
            earlier => (
                Uuid::new_v4(),
                AppKeys::generate().map_err(unavailable)?,
                earlier.map(|app| app.keys.app_id_bytes()),
            ),
        };
        let rights = rights(label.as_str()).map_err(unavailable)?;
        // The link and the request in it have to name the same paths: the app's own record, and the
        // folders for the history of the seller's payments (Paykit spec 3.4). The seller can decline a
        // folder. The server uses none of them, so it doesn't ask what was granted.
        let caps = rights.capabilities(&keys.app_id_bytes());
        let capabilities = Capabilities::try_from(caps.as_str()).map_err(unavailable)?;
        let client = Keypair::random();
        let auth = AuthRequest {
            client_id: client_id.to_string(),
            client_key: *client.public_key().as_bytes(),
            caps,
            secret: random_bytes().map_err(unavailable)?,
        };
        let params = SigninGrantParams::new(
            capabilities,
            relay.clone(),
            auth.secret,
            client_id.clone(),
            pubky::pkarr::PublicKey::try_from(&auth.client_key)
                .map_err(unavailable)?
                .into(),
        );
        let mut url = SigninGrantDeepLink::new(DeepLinkScheme::PubkyAuth, params).to_url();
        if let Some(creator) = creator {
            url.query_pairs_mut()
                .append_pair("spk", &pubky_id(&identity_key(creator)?));
        }
        url.query_pairs_mut().append_pair(QUERY_PARAMETER, claim);
        let account = bitkit_claim::AuthRequest::with_approval(relay.clone(), auth.secret, claim);

        let request = AppRequestBody::new(&keys, rights.scopes, &auth);
        let request = AppRequest::sign(&keys, request).map_err(unavailable)?;
        let signed = serde_json::to_vec(request.signed()).map_err(unavailable)?;
        let url = ApprovalLink::attach(url.as_str(), &signed, None)
            .map(Zeroizing::new)
            .map_err(unavailable)?;
        Ok(Self {
            app,
            earlier: earlier_id,
            ended,
            approved_by: None,
            recorded: None,
            connected: false,
            link: ApprovalLink::parse(&url).map_err(unavailable)?,
            url,
            client,
            keys,
            label,
            creator: creator.cloned(),
            account,
            expires_at_ms,
        })
    }

    /// The link to show to the seller. It holds the secret of this setup.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The seller who approved the link, also if the server then refused to connect them.
    pub fn approved_by(&self) -> Option<&CreatorPubky> {
        self.approved_by.as_ref()
    }

    /// Waits for the approval and the account, and checks both; `None` if one isn't there yet.
    async fn receive(
        &self,
        setups: &SellerSetups,
        wait: Duration,
    ) -> Result<Option<ReceivedApproval>, SellerSetupError> {
        let delivery = match self.link.inbox().read(&setups.http, wait).await {
            Ok(Some(delivery)) => delivery,
            Ok(None) => return Ok(None),
            Err(
                ApprovalError::InvalidMessage
                | ApprovalError::InvalidClaim
                | ApprovalError::Oversized { .. },
            ) => return Err(SellerSetupError::InvalidApproval),
            Err(_) => return Err(SellerSetupError::Unavailable),
        };
        let now_ms = setups.feeds.host().now_ms();
        let (creator, join, approved) = self.check_approval(&delivery.claim, now_ms)?;
        let mut accepted = ApprovedApp {
            id: self.app,
            earlier: self.earlier,
            creator,
            label: self.label.to_string(),
            bitcoin_account: None,
            usdt_address: None,
            join,
            certified_at: approved.cert.issued_at(),
        };
        // A new app in the place of one that the seller has removed.
        if self.ended.is_some() {
            if !setups.feeds.owns_database() {
                return Err(SellerSetupError::Unavailable);
            }
            setups.feeds.host().apps().accept(&accepted).await?;
        }
        let received = setups.companion.receive(&self.account, wait).await;
        let Some(body) = received.map_err(unavailable)? else {
            return Ok(None);
        };
        // The wait can have taken a while.
        let now_ms = setups.feeds.host().now_ms();
        let (bitcoin_account, usdt_address) =
            self.check_account(&body, &approved.identity, setups, now_ms)?;
        accepted.bitcoin_account = Some(bitcoin_account);
        accepted.usdt_address = usdt_address;
        Ok(Some(ReceivedApproval {
            approved: accepted,
            receipt: delivery.receipt,
        }))
    }

    /// Deletes the answers from the relay once the approval is recorded. They expire there
    /// by themselves, so a failure costs nothing.
    async fn acknowledge(
        &self,
        http: &reqwest::Client,
        companion: &dyn CompanionRelay,
        mut received: ReceivedApproval,
    ) {
        let _ = self
            .link
            .inbox()
            .acknowledge(http, &mut received.receipt)
            .await;
        let _ = companion.acknowledge(&self.account).await;
    }

    /// Who approved, what the app joins with, and the approval as Dispatch reads it.
    fn check_approval(
        &self,
        claim: &[u8],
        now_ms: u64,
    ) -> Result<(CreatorPubky, JoinRequest, records::ApprovedApp), SellerSetupError> {
        let claim = ApprovalClaim::from_plaintext(claim).map_err(invalid)?;
        let identity = self.approver(&claim)?;
        let creator = parse_creator(&format!("pubky{}", pubky_id(&identity))).map_err(invalid)?;
        if self.creator.as_ref().is_some_and(|only| *only != creator) {
            return Err(SellerSetupError::OtherSeller);
        }
        let paykit = PaykitProtocol::new();
        let approved = Approval::read(
            claim.json(),
            self.link.request(),
            &identity,
            &self.keys.bundle_secret(),
            &|scope| paykit.has_keys(scope),
        )
        .map_err(invalid)?;
        // An app can't use another certificate, so nothing may be stored for one.
        if !same_rights(approved.cert.scopes(), &self.link.request().body().scopes)
            || check_own_certificate(&approved.cert).is_err()
        {
            return Err(SellerSetupError::OtherRights);
        }
        if approved.cert.expired_at(now_ms) {
            return Err(SellerSetupError::InvalidApproval);
        }
        if self
            .ended
            .is_some_and(|app| approved.identity.listed_cert(&app).is_some())
        {
            return Err(SellerSetupError::StillConnected);
        }
        let join = JoinRequest {
            identity,
            keys: self.keys.clone(),
            request: self.link.request().clone(),
            approval: claim.json().to_vec(),
        };
        Ok((creator, join, approved))
    }

    /// The only place that decides whose account it is: Bitkit signed it for this link's app
    /// request, and `identity`, which the approval brought, lists this Bitkit.
    fn check_account(
        &self,
        body: &[u8],
        identity: &IdentityDoc,
        setups: &SellerSetups,
        now_ms: u64,
    ) -> Result<(BitcoinAccount, Option<UsdtAddress>), SellerSetupError> {
        let message = bitkit_claim::decrypt(body, &self.account).map_err(invalid_account)?;
        let (account, usdt) = if message.first() == Some(&1) {
            // The form that the seller's own key signs. It goes away with
            // `decrypt_and_verify_account`.
            let seller = VerifyingKey::from_bytes(&identity.identity()).map_err(invalid_account)?;
            decrypt_and_verify_account(body, &self.account, &seller).map(|account| (account, None))
        } else {
            let request = self.link.request().hash();
            account_statement::read(&message, &request, identity, now_ms)
        }
        .map_err(invalid_account)?;
        let xpub = validate_xpub(
            &account.serialized_xpub,
            account.account_index,
            &setups.network,
        )
        .map_err(invalid_account)?;
        let account = BitcoinAccount {
            xpub: Zeroizing::new(xpub),
            account_index: account.account_index,
        };
        // Nothing is stored that the link didn't ask for.
        let asked = self.account.claim_type() == ACCOUNT_AND_USDT_CLAIM;
        Ok((account, usdt.filter(|_| asked)))
    }

    /// Who approved the link: the seller that the certificate names, whose signature covers
    /// this link's secret. Nothing else says so. In particular the Pubky grant doesn't: it comes
    /// later or not at all, and the server never uses it here.
    fn approver(&self, claim: &ApprovalClaim) -> Result<[u8; 32], SellerSetupError> {
        #[derive(Deserialize)]
        struct Approved {
            cert: SignedDoc,
        }
        let approved: Approved = serde_json::from_slice(claim.json()).map_err(invalid)?;
        let certificate: AppCertBody = approved.cert.peek().map_err(invalid)?;
        claim
            .verify(&certificate.identity, self.link.auth())
            .map_err(invalid)?;
        Ok(certificate.identity)
    }
}

/// The grant in a relay message, if `creator` gave it to the key of this link. Whoever has seen the
/// link can post there, so only the seller's signature shows whose it is.
fn own_grant(
    message: Vec<u8>,
    creator: &CreatorPubky,
    client: &Keypair,
) -> Option<HomeserverGrant> {
    let grant = Zeroizing::new(String::from_utf8(message).ok()?);
    let seller = identity_key(creator).ok()?;
    check_signature(&grant, &VerifyingKey::from_bytes(&seller).ok()?)?;
    let claims = GrantClaims::decode(&grant).ok()?;
    let own = claims.iss.as_bytes() == &seller && claims.cnf == client.public_key();
    own.then(|| HomeserverGrant {
        grant,
        client_key: Zeroizing::new(client.secret()),
    })
}

/// `None` unless `grant` is a Pubky grant that `signer` has signed. [`GrantClaims::decode`] doesn't look
/// at that.
fn check_signature(grant: &str, signer: &VerifyingKey) -> Option<()> {
    #[derive(Deserialize)]
    struct Header {
        alg: String,
        typ: String,
    }
    let (signed, signature) = grant.rsplit_once('.')?;
    let (header, _) = signed.split_once('.')?;
    let header: Header = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).ok()?).ok()?;
    if header.alg != "EdDSA" || header.typ != GRANT_JWS_TYP {
        return None;
    }
    let signature = Signature::from_slice(&URL_SAFE_NO_PAD.decode(signature).ok()?).ok()?;
    signer.verify_strict(signed.as_bytes(), &signature).ok()
}

/// Buyers see the label, so it says nothing. It is random because the seller's apps on two
/// servers must not see each other's orders.
fn new_label() -> Result<Label, SellerSetupError> {
    let random: [u8; 10] = random_bytes().map_err(unavailable)?;
    Label::parse(&zbase32_encode(&random)).map_err(unavailable)
}

fn unavailable<E>(_: E) -> SellerSetupError {
    SellerSetupError::Unavailable
}

fn invalid<E>(_: E) -> SellerSetupError {
    SellerSetupError::InvalidApproval
}

fn invalid_account<E>(_: E) -> SellerSetupError {
    SellerSetupError::InvalidAccount
}

/// The account as text, if its key belongs to `configured_network` and to that account.
fn validate_xpub(
    serialized_xpub: &[u8; 78],
    account_index: u32,
    configured_network: &BitcoinNetwork,
) -> Result<String, ClaimError> {
    let xpub = Xpub::decode(serialized_xpub).map_err(|_| ClaimError::InvalidPayload)?;
    let canonical = xpub.to_string();
    derive_bip84_p2wpkh_address(&canonical, account_index, configured_network, 0)
        .map_err(|_| ClaimError::InvalidPayload)?;
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use bitcoin::{
        Network,
        bip32::{ChildNumber, Xpriv},
        secp256k1::Secp256k1,
    };
    use ed25519_dalek::{Signer as _, SigningKey};
    use paykit_lib_v02::scopes::permissions_for;
    use pubky::GrantId;
    use pubky_dispatch_client::{
        clock::TestClock,
        testing::{
            AppSpec, ProtocolSpec, START_MS, Seeds, TestHomeserver, TestIdentity, TestSigner,
        },
    };
    use pubky_dispatch_core::{records::claim_signed_bytes, scopes::Permission};

    use super::*;

    fn names(rights: &[&str]) -> Vec<String> {
        rights.iter().map(|right| (*right).to_owned()).collect()
    }

    /// A link for a new seller, or for a known one who sells under `label`.
    fn setup(label: Option<&str>) -> SellerSetup {
        let known = label.map(|label| Seller {
            label: Some(label.to_owned()),
            bitcoin_account: None,
            usdt_address: None,
        });
        SellerSetup::new(
            &ClientId::new("paykit.server").unwrap(),
            &Url::parse("https://relay.example/inbox").unwrap(),
            None,
            known.as_ref(),
            None,
            WATCH_ONLY_ACCOUNT_CLAIM,
            u64::MAX,
        )
        .unwrap()
    }

    fn has_keys(scope: &str) -> bool {
        PaykitProtocol::new().has_keys(scope)
    }

    fn signer(name: &str, rights: &[String]) -> TestSigner {
        TestSigner::at(
            TestIdentity::new(&Seeds::default(), name),
            "https://seller-dispatch.example",
            Arc::new(TestClock::new(START_MS)),
            Arc::new(TestHomeserver::new()),
            ProtocolSpec {
                keyed_scopes: rights.iter().filter(|r| has_keys(r)).cloned().collect(),
                ..ProtocolSpec::default()
            },
        )
    }

    /// An approval of `setup` by `name` whose certificate grants `rights`, whatever the link
    /// asked for.
    fn approval(setup: &SellerSetup, name: &str, rights: &[String]) -> Vec<u8> {
        approval_by(&signer(name, rights), setup, rights)
    }

    fn approval_by(signer: &TestSigner, setup: &SellerSetup, rights: &[String]) -> Vec<u8> {
        approval_with(signer, setup, rights, &permissions_for(rights))
    }

    fn approval_with(
        signer: &TestSigner,
        setup: &SellerSetup,
        rights: &[String],
        permissions: &[Permission],
    ) -> Vec<u8> {
        let rights: Vec<&str> = rights.iter().map(String::as_str).collect();
        let app = AppSpec::new(&rights).with_permissions(permissions);
        let own = signer.approve(&setup.keys, &app).unwrap();
        let key = signer.identity().key();
        let approved = Approval::read(
            &own.approval,
            &own.request,
            &key.public(),
            &setup.keys.bundle_secret(),
            &has_keys,
        )
        .unwrap();
        let request = setup.link.request();
        let approval =
            Approval::issue(key, request, approved.cert, approved.identity, &has_keys).unwrap();
        ApprovalClaim::sign(key, setup.link.auth(), &approval)
            .unwrap()
            .plaintext()
    }

    #[test]
    fn the_link_names_the_app_s_record_and_the_folders_for_its_history() {
        let setup = setup(Some("one"));
        let url = Url::parse(setup.url()).unwrap();
        let paths: Vec<_> = url
            .query_pairs()
            .filter_map(|(name, value)| (name == "caps").then(|| value.into_owned()))
            .collect();
        let app_id = zbase32_encode(&setup.keys.app_id_bytes());
        assert_eq!(
            paths,
            [format!(
                "/pub/pubky-dispatch/v1/apps/{app_id}.json:rw,\
                 /priv/paykit/v1/payee/labels/one/:rw,/priv/paykit/v1/settlements/:rw"
            )]
        );
    }

    #[test]
    fn the_server_asks_for_three_rights_and_takes_no_others() {
        let setup = setup(Some("one"));
        let asked = names(&[
            "paykit_request:one",
            "paykit_settlements",
            "paykit_contacts",
        ]);
        assert_eq!(setup.link.request().body().scopes, asked);
        assert!(
            setup
                .check_approval(&approval(&setup, "seller", &asked), START_MS)
                .is_ok()
        );
        for other in [
            names(&["paykit_request:one", "paykit_settlements"]),
            names(&[
                "paykit_request:two",
                "paykit_settlements",
                "paykit_contacts",
            ]),
            names(&["paykit_request", "paykit_settlements", "paykit_contacts"]),
            [asked.clone(), names(&["paykit_manage_contacts"])].concat(),
        ] {
            let checked = setup.check_approval(&approval(&setup, "seller", &other), START_MS);
            assert_eq!(
                checked.err(),
                Some(SellerSetupError::OtherRights),
                "{other:?}"
            );
        }
    }

    #[test]
    fn a_certificate_that_the_app_could_not_use_is_refused() {
        let setup = setup(Some("one"));
        let rights = setup.link.request().body().scopes.clone();
        let needed = permissions_for(&rights);
        let check = |permissions| {
            let approval = approval_with(&signer("seller", &rights), &setup, &rights, permissions);
            setup.check_approval(&approval, START_MS).err()
        };
        assert_eq!(check(&needed[1..]), Some(SellerSetupError::OtherRights));
        assert_eq!(check(&Permission::ALL), None);

        let approval = approval(&setup, "seller", &rights);
        assert!(setup.check_approval(&approval, START_MS).is_ok());
        assert_eq!(
            setup.check_approval(&approval, u64::MAX).err(),
            Some(SellerSetupError::InvalidApproval)
        );
    }

    /// `json` as a claim that `name` signs for `setup`.
    fn claim(setup: &SellerSetup, name: &str, json: &[u8]) -> Vec<u8> {
        let identity = TestIdentity::new(&Seeds::default(), name);
        let signed = claim_signed_bytes(&setup.link.auth().secret, json);
        let signature = SigningKey::from_bytes(&identity.key().secret_bytes()).sign(&signed);
        [json, signature.to_bytes().as_slice()].concat()
    }

    #[test]
    fn one_seller_signs_every_part_of_an_approval() {
        let setup = setup(Some("one"));
        let rights = setup.link.request().body().scopes.clone();
        let [own, foreign] = ["seller", "other"].map(|name| {
            let approval = approval(&setup, name, &rights);
            ApprovalClaim::from_plaintext(&approval)
                .unwrap()
                .json()
                .to_vec()
        });
        assert!(
            setup
                .check_approval(&claim(&setup, "seller", &own), START_MS)
                .is_ok()
        );

        let mut mixed: serde_json::Value = serde_json::from_slice(&own).unwrap();
        let other: serde_json::Value = serde_json::from_slice(&foreign).unwrap();
        mixed["identity"] = other["identity"].clone();
        let mixed = serde_json::to_vec(&mixed).unwrap();
        for refused in [
            claim(&setup, "other", &own),
            claim(&setup, "seller", &mixed),
            claim(&setup, "other", &mixed),
        ] {
            assert_eq!(
                setup.check_approval(&refused, START_MS).err(),
                Some(SellerSetupError::InvalidApproval)
            );
        }
    }

    #[test]
    fn a_new_app_waits_until_the_ended_one_is_disconnected() {
        let ended = AppKeys::generate().unwrap();
        let known = Seller {
            label: Some("one".to_owned()),
            bitcoin_account: None,
            usdt_address: None,
        };
        let setup = SellerSetup::new(
            &ClientId::new("paykit.server").unwrap(),
            &Url::parse("https://relay.example/inbox").unwrap(),
            None,
            Some(&known),
            Some(EarlierApp {
                id: Uuid::new_v4(),
                keys: ended.clone(),
                renewable: false,
            }),
            WATCH_ONLY_ACCOUNT_CLAIM,
            u64::MAX,
        )
        .unwrap();
        assert_eq!(setup.label.as_str(), "one");
        assert_ne!(setup.keys.app_id_bytes(), ended.app_id_bytes());

        let rights = setup.link.request().body().scopes.clone();
        let approved = approval(&setup, "seller", &rights);
        assert!(setup.check_approval(&approved, START_MS).is_ok());

        let signer = signer("seller", &rights);
        let names: Vec<&str> = rights.iter().map(String::as_str).collect();
        signer.approve(&ended, &AppSpec::new(&names)).unwrap();
        let approved = approval_by(&signer, &setup, &rights);
        assert_eq!(
            setup.check_approval(&approved, START_MS).err(),
            Some(SellerSetupError::StillConnected)
        );
    }

    fn account_xpub(network: Network, coin_type: u32, account_index: u32) -> Xpub {
        let path = [84, coin_type, account_index]
            .map(|index| ChildNumber::from_hardened_idx(index).unwrap());
        let secp = Secp256k1::new();
        let master = Xpriv::new_master(network, &[42; 32]).unwrap();
        Xpub::from_priv(&secp, &master.derive_priv(&secp, &path).unwrap())
    }

    #[test]
    fn only_the_named_bip84_account_of_the_right_network_is_taken() {
        let account = account_xpub(Network::Bitcoin, 0, 7);
        let testnet = account_xpub(Network::Testnet, 1, 0);
        let taken = validate_xpub(&account.encode(), 7, &BitcoinNetwork::Mainnet).unwrap();
        assert_eq!(taken, account.to_string());

        let master = Xpriv::new_master(Network::Bitcoin, &[42; 32]).unwrap();
        let master = Xpub::from_priv(&Secp256k1::new(), &master);
        let mut malformed = account.encode();
        malformed[45..78].fill(0);
        for (label, key, index, network) in [
            (
                "another index",
                account.encode(),
                0,
                BitcoinNetwork::Mainnet,
            ),
            (
                "a testnet key",
                testnet.encode(),
                0,
                BitcoinNetwork::Mainnet,
            ),
            (
                "a mainnet key",
                account.encode(),
                7,
                BitcoinNetwork::Testnet,
            ),
            ("no account", master.encode(), 0, BitcoinNetwork::Mainnet),
            ("no key", malformed, 7, BitcoinNetwork::Mainnet),
        ] {
            assert!(validate_xpub(&key, index, &network).is_err(), "{label}");
        }
    }

    #[test]
    fn a_grant_counts_only_from_the_seller_and_for_the_key_of_the_link() {
        let [seller, other, client] = [1, 2, 3].map(|key| Keypair::from_secret(&[key; 32]));
        let creator = parse_creator(&seller.public_key().to_string()).unwrap();
        let claims = |from: &Keypair, to: &Keypair| GrantClaims {
            iss: from.public_key(),
            client_id: ClientId::new("paykit.server").unwrap(),
            caps: Vec::new(),
            cnf: to.public_key(),
            jti: GrantId::generate(),
            iat: 1,
            exp: 2,
        };
        let grant = |by: &Keypair, to: &Keypair| claims(by, to).sign(by, GRANT_JWS_TYP);
        let own = grant(&seller, &client);
        let kept = own_grant(own.clone().into(), &creator, &client).unwrap();
        assert_eq!((&*kept.grant, *kept.client_key), (&own, client.secret()));

        let with_header = |header: serde_json::Value| {
            let header = URL_SAFE_NO_PAD.encode(header.to_string());
            let payload = own.split('.').nth(1).unwrap();
            let signed = format!("{header}.{payload}");
            let signature = seller.sign(signed.as_bytes()).to_bytes();
            format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature))
        };
        let right = with_header(serde_json::json!({ "alg": "EdDSA", "typ": "pubky-grant" }));
        assert!(own_grant(right.into(), &creator, &client).is_some());
        let (signed, signature) = own.rsplit_once('.').unwrap();
        let mut changed = URL_SAFE_NO_PAD.decode(signature).unwrap();
        changed[0] ^= 1;
        for (refused, label) in [
            (grant(&other, &client), "from somebody else"),
            (grant(&seller, &other), "for another key"),
            ("grant".to_owned(), "no grant"),
            (
                claims(&seller, &client).sign(&other, GRANT_JWS_TYP),
                "signed by somebody else",
            ),
            (
                format!("{signed}.{}", URL_SAFE_NO_PAD.encode(changed)),
                "a changed signature",
            ),
            (format!("{signed}."), "no signature"),
            (
                claims(&seller, &client).sign(&seller, "pubky-pop"),
                "signed as something else",
            ),
            (
                with_header(serde_json::json!({ "alg": "none", "typ": "pubky-grant" })),
                "another algorithm",
            ),
        ] {
            assert!(
                own_grant(refused.into(), &creator, &client).is_none(),
                "{label}"
            );
        }
    }

    #[test]
    fn every_new_seller_gets_a_label_of_their_own() {
        let labels: HashSet<_> = (0..100).map(|_| setup(None).label.to_string()).collect();
        assert_eq!(labels.len(), 100);
        assert!(labels.iter().all(|label| label.len() == 16));
        assert_eq!(setup(Some("one")).label.as_str(), "one");
    }
}
