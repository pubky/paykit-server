//! Bitkit's part of connecting a seller, for tests and test setups.

use anyhow::{Context, Result};
use crypto_secretbox::{
    KeyInit, XSalsa20Poly1305,
    aead::{Aead, OsRng, rand_core::RngCore},
};
use ed25519_dalek::{Signer as _, SigningKey};
use paykit_server::bitkit_claim::{
    AuthRequest, QUERY_PARAMETER, WATCH_ONLY_ACCOUNT_CLAIM, derive_channel_id,
};
use pubky_dispatch_client::approval::ApprovalLink;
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

/// Approves a setup link as Bitkit does: it posts the account, then the signed approval.
/// Bitkit also posts the Pubky grant, which the server never reads.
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

/// Posts the account, signed by `key`, where the server waits for the one of `link`.
pub async fn post_account(
    key: &IdentityKey,
    http: &reqwest::Client,
    link: &str,
    account: &Account,
) -> Result<()> {
    let secret = ApprovalLink::parse(link)?.auth().secret;
    let relay = Url::parse(link)?
        .query_pairs()
        .find_map(|(name, value)| (name == "relay").then(|| Url::parse(&value)))
        .context("a setup link names its relay")??;

    let mut claim = vec![1];
    claim.extend(account.index.to_be_bytes());
    claim.push(0);
    claim.extend(account.xpub);
    let mut signed = format!("{QUERY_PARAMETER}|{WATCH_ONLY_ACCOUNT_CLAIM}|").into_bytes();
    signed.extend(Sha256::digest(secret));
    signed.extend(&claim);
    let key = SigningKey::from_bytes(&key.secret_bytes());
    claim.extend(key.sign(&signed).to_bytes());

    let mut nonce = [0; 24];
    OsRng.fill_bytes(&mut nonce);
    let sealed = XSalsa20Poly1305::new((&secret).into())
        .encrypt((&nonce).into(), claim.as_slice())
        .map_err(|_| anyhow::anyhow!("the account claim does not encrypt"))?;
    let request = AuthRequest::watch_only_account(relay.clone(), secret);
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
