//! Bitkit's part of connecting a seller, for tests and test setups.

use anyhow::{Context, Result};
use crypto_secretbox::{
    KeyInit, XSalsa20Poly1305,
    aead::{Aead, OsRng, rand_core::RngCore},
};
use ed25519_dalek::{Signer as _, SigningKey};
use paykit_server::bitkit_claim::{AuthRequest, QUERY_PARAMETER, derive_channel_id};
use pubky_dispatch_client::{app::App, approval::ApprovalLink};
use pubky_dispatch_core::keys::IdentityKey;
use pubky_dispatch_signer::{ApprovedRequest, Signer};
use sha2::{Digest, Sha256};
use std::time::Duration;
use url::Url;

/// Relay slots for one approval, more than any app here needs.
const SLOTS: usize = 100;

/// The watch-only account a seller shares.
#[derive(Clone)]
pub struct Account {
    pub index: u32,
    pub xpub: [u8; 78],
}

impl Account {
    fn payload(&self) -> Vec<u8> {
        let mut payload = vec![1];
        payload.extend(self.index.to_be_bytes());
        payload.push(0);
        payload.extend(self.xpub);
        payload
    }
}

/// Approves a setup link as Bitkit does: it posts the account, then the signed approval.
/// Bitkit then posts the Pubky grant too, which the seller is connected without. The account comes in
/// the earlier form, see [`signed_account`] for today's.
pub async fn approve_setup_link(
    signer: &mut Signer,
    key: &IdentityKey,
    http: &reqwest::Client,
    link: &str,
    account: &Account,
) -> Result<ApprovedRequest> {
    let asked = ApprovalLink::parse(link)?;
    post_account(key, http, link, account).await?;
    let review = signer.review(asked.request().signed(), asked.auth())?;
    let approved = Box::pin(signer.approve(review)).await?;
    post_approval(http, link, &approved.claim).await?;
    signer.claim_delivered(&approved.request).await?;
    Ok(approved)
}

/// Posts a signed approval where the server waits for the one of `link`.
pub async fn post_approval(http: &reqwest::Client, link: &str, claim: &[u8]) -> Result<()> {
    let asked = ApprovalLink::parse(link)?;
    let sealed = asked.inbox().seal(claim)?;
    asked
        .inbox()
        .post_sealed(http, &sealed, SLOTS, || Duration::MAX)
        .await?;
    Ok(())
}

/// Posts the account in the earlier form, signed by the seller's identity key, where the server
/// waits for the one of `link`.
pub async fn post_account(
    key: &IdentityKey,
    http: &reqwest::Client,
    link: &str,
    account: &Account,
) -> Result<()> {
    let secret = ApprovalLink::parse(link)?.auth().secret;
    let mut claim = account.payload();
    let asked = query(link, QUERY_PARAMETER)?;
    let mut signed = format!("{QUERY_PARAMETER}|{asked}|").into_bytes();
    signed.extend(Sha256::digest(secret));
    signed.extend(&claim);
    let key = SigningKey::from_bytes(&key.secret_bytes());
    claim.extend(key.sign(&signed).to_bytes());
    post_message(http, link, &claim).await
}

/// The account for `link` as a seller's Bitkit signs it with the key of its own app, and the
/// USDT address if the seller shares it.
pub fn signed_account(
    bitkit: &App,
    link: &str,
    account: &Account,
    usdt_address: Option<&[u8; 20]>,
) -> Result<Vec<u8>> {
    let request = ApprovalLink::parse(link)?.request().hash();
    let seller = bitkit.cert().identity();
    let sign = |label, shared: &[u8]| bitkit.sign_protocol(label, &[&request, &seller, shared]);

    let account = account.payload();
    let mut message = vec![2];
    message.extend(&account);
    message.extend(sign("paykit-server/v1/watch-only-account", &account)?);
    message.extend(bitkit.cert().signed().doc_bytes()?);
    if let Some(address) = usdt_address {
        message.extend(address);
        message.extend(sign("paykit-server/v1/usdt-address", address)?);
    }
    Ok(message)
}

fn query(link: &str, name: &str) -> Result<String> {
    Url::parse(link)?
        .query_pairs()
        .find_map(|(key, value)| (key == name).then(|| value.into_owned()))
        .with_context(|| format!("a setup link has `{name}`"))
}

/// Posts a message that holds the account where the server waits for the one of `link`.
pub async fn post_message(http: &reqwest::Client, link: &str, message: &[u8]) -> Result<()> {
    let secret = ApprovalLink::parse(link)?.auth().secret;
    let relay = Url::parse(&query(link, "relay")?)?;

    let mut nonce = [0; 24];
    OsRng.fill_bytes(&mut nonce);
    let sealed = XSalsa20Poly1305::new((&secret).into())
        .encrypt((&nonce).into(), message)
        .map_err(|_| anyhow::anyhow!("the message does not encrypt"))?;
    let request = AuthRequest::with_approval(relay.clone(), secret, &query(link, QUERY_PARAMETER)?);
    let channel = format!(
        "{}/{}",
        relay.as_str().trim_end_matches('/'),
        derive_channel_id(&request)
    );
    http.post(channel)
        .body([nonce.to_vec(), sealed].concat())
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}
