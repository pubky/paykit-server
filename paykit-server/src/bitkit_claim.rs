//! What Bitkit shares about where a seller's money goes, next to their approval of the server.
//!
//! This is only Bitkit's own payload and the relay envelope around it, which is specified in
//! `paykit-rs/specs/pubky-auth-companion-claims.md`.

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use crypto_secretbox::{
    XSalsa20Poly1305,
    aead::{Aead, KeyInit},
};
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use sha2::{Digest, Sha256};
use thiserror::Error;
use url::Url;
use zeroize::Zeroizing;

pub const QUERY_PARAMETER: &str = "x-bitkit-claim";
pub const WATCH_ONLY_ACCOUNT_CLAIM: &str = "watch-only-account-v1";
pub(crate) const ACCOUNT_PAYLOAD_LEN: usize = 84;
/// The account and, if the seller agrees, the USDT address.
pub const ACCOUNT_AND_USDT_CLAIM: &str = "watch-only-account-v1.usdt-address-v1";
const NONCE_LEN: usize = 24;
const MAX_PAYLOAD_LEN: usize = 2048;

#[derive(Clone, PartialEq, Eq)]
pub struct AuthRequest {
    relay: Url,
    secret: Zeroizing<[u8; 32]>,
    claim_type: String,
}

impl core::fmt::Debug for AuthRequest {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("AuthRequest")
            .field("relay", &self.relay)
            .field("secret", &"<redacted>")
            .field("claim_type", &self.claim_type)
            .finish()
    }
}

impl AuthRequest {
    /// What a link asks Bitkit to share next to a Paykit v0.2 approval with the same `secret`.
    pub fn with_approval(relay: Url, secret: [u8; 32], claim_type: &str) -> Self {
        Self {
            relay,
            secret: Zeroizing::new(secret),
            claim_type: claim_type.to_owned(),
        }
    }

    pub fn relay(&self) -> &Url {
        &self.relay
    }
    pub fn secret(&self) -> &[u8; 32] {
        &self.secret
    }
    /// The exact list that Bitkit signs and that the channel is derived from.
    pub fn claim_type(&self) -> &str {
        &self.claim_type
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimBitcoinAccount {
    pub account_index: u32,
    pub serialized_xpub: [u8; 78],
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ClaimError {
    #[error("invalid companion auth request")]
    InvalidAuthRequest,
    #[error("invalid companion payload")]
    InvalidPayload,
    #[error("invalid companion envelope")]
    InvalidEnvelope,
    #[error("companion authentication failed")]
    AuthenticationFailed,
    #[error("setup dependencies temporarily unavailable")]
    TransientUnavailable,
}

/// The relay channel that Bitkit posts to, derived from the list as the link has it.
pub fn derive_channel_id(request: &AuthRequest) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(request.claim_type().as_bytes());
    hasher.update(b"|");
    hasher.update(request.secret());
    URL_SAFE_NO_PAD.encode(hasher.finalize().as_bytes())
}

/// Reads a payload that holds the watch-only account and nothing else.
pub(crate) fn parse_account_payload(value: &[u8]) -> Result<ClaimBitcoinAccount, ClaimError> {
    if value.len() != ACCOUNT_PAYLOAD_LEN || value[0] != 1 || value[5] != 0 {
        return Err(ClaimError::InvalidPayload);
    }
    let account_index = u32::from_be_bytes(value[1..5].try_into().expect("checked length"));
    if account_index >= (1 << 31) {
        return Err(ClaimError::InvalidPayload);
    }
    Ok(ClaimBitcoinAccount {
        account_index,
        serialized_xpub: value[6..].try_into().expect("checked length"),
    })
}

/// Decrypts and verifies the answer to an [`AuthRequest::with_approval`] in the form that
/// the seller's identity key signs. Bitkit signs with its own key now, see `account_statement`.
pub fn decrypt_and_verify_account(
    relay_body: &[u8],
    request: &AuthRequest,
    creator: &VerifyingKey,
) -> Result<ClaimBitcoinAccount, ClaimError> {
    parse_account_payload(&verify_envelope(relay_body, request, creator)?)
}

/// Decrypts what was posted for `request`. Anyone who has the link can post, so the signature in
/// it still has to be checked.
pub(crate) fn decrypt(
    relay_body: &[u8],
    request: &AuthRequest,
) -> Result<Zeroizing<Vec<u8>>, ClaimError> {
    if !(NONCE_LEN + 16 + 64..=NONCE_LEN + 16 + MAX_PAYLOAD_LEN + 64).contains(&relay_body.len()) {
        return Err(ClaimError::InvalidEnvelope);
    }
    let cipher = XSalsa20Poly1305::new(request.secret().into());
    cipher
        .decrypt((&relay_body[..NONCE_LEN]).into(), &relay_body[NONCE_LEN..])
        .map(Zeroizing::new)
        .map_err(|_| ClaimError::AuthenticationFailed)
}

fn verify_envelope(
    relay_body: &[u8],
    request: &AuthRequest,
    creator: &VerifyingKey,
) -> Result<Zeroizing<Vec<u8>>, ClaimError> {
    let plaintext = decrypt(relay_body, request)?;
    let unsigned_len = plaintext
        .len()
        .checked_sub(64)
        .ok_or(ClaimError::InvalidEnvelope)?;
    let signature = Signature::from_slice(&plaintext[unsigned_len..])
        .map_err(|_| ClaimError::InvalidEnvelope)?;
    let mut signable = Zeroizing::new(Vec::with_capacity(
        QUERY_PARAMETER.len() + request.claim_type().len() + 2 + 32 + unsigned_len,
    ));
    signable.extend_from_slice(format!("{QUERY_PARAMETER}|{}|", request.claim_type()).as_bytes());
    signable.extend_from_slice(&Sha256::digest(request.secret()));
    signable.extend_from_slice(&plaintext[..unsigned_len]);
    creator
        .verify(&signable, &signature)
        .map_err(|_| ClaimError::AuthenticationFailed)?;
    Ok(Zeroizing::new(plaintext[..unsigned_len].to_vec()))
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::{Signer, SigningKey};

    use super::*;

    const SECRET: [u8; 32] = [7; 32];

    fn seller() -> SigningKey {
        SigningKey::from_bytes(&[5; 32])
    }

    fn request(secret: [u8; 32], claim_type: &str) -> AuthRequest {
        let relay = "https://relay.example/inbox".parse().unwrap();
        AuthRequest::with_approval(relay, secret, claim_type)
    }

    /// Version 1, account 7, native SegWit, and an xpub that only has the right length.
    fn account() -> [u8; ACCOUNT_PAYLOAD_LEN] {
        let mut account = [9; ACCOUNT_PAYLOAD_LEN];
        account[..6].copy_from_slice(&[1, 0, 0, 0, 7, 0]);
        account
    }

    fn sealed(plaintext: &[u8]) -> Vec<u8> {
        let nonce = [3; NONCE_LEN];
        let ciphertext = XSalsa20Poly1305::new((&SECRET).into())
            .encrypt((&nonce).into(), plaintext)
            .unwrap();
        [nonce.to_vec(), ciphertext].concat()
    }

    /// `payload` as the seller signs it for one query name, list and secret.
    fn signed(query: &str, claim_type: &str, secret: [u8; 32], payload: &[u8]) -> Vec<u8> {
        let mut signed = format!("{query}|{claim_type}|").into_bytes();
        signed.extend_from_slice(&Sha256::digest(secret));
        signed.extend_from_slice(payload);
        [payload, &seller().sign(&signed).to_bytes()].concat()
    }

    fn read(body: &[u8], request: &AuthRequest) -> Result<ClaimBitcoinAccount, ClaimError> {
        decrypt_and_verify_account(body, request, &seller().verifying_key())
    }

    #[test]
    fn the_account_that_the_seller_signed_is_read() {
        let body = sealed(&signed(
            QUERY_PARAMETER,
            WATCH_ONLY_ACCOUNT_CLAIM,
            SECRET,
            &account(),
        ));
        let account = read(&body, &request(SECRET, WATCH_ONLY_ACCOUNT_CLAIM)).unwrap();
        assert_eq!(account.account_index, 7);
        assert_eq!(account.serialized_xpub, [9; 78]);
        // Nobody else can sign it.
        assert_eq!(
            decrypt_and_verify_account(
                &body,
                &request(SECRET, WATCH_ONLY_ACCOUNT_CLAIM),
                &SigningKey::from_bytes(&[6; 32]).verifying_key(),
            ),
            Err(ClaimError::AuthenticationFailed)
        );
    }

    #[test]
    fn the_signature_counts_for_one_query_list_and_secret() {
        let asked = request(SECRET, WATCH_ONLY_ACCOUNT_CLAIM);
        for (query, claim_type, secret) in [
            ("x-other-claim", WATCH_ONLY_ACCOUNT_CLAIM, SECRET),
            (QUERY_PARAMETER, ACCOUNT_AND_USDT_CLAIM, SECRET),
            (QUERY_PARAMETER, WATCH_ONLY_ACCOUNT_CLAIM, [8; 32]),
        ] {
            let body = sealed(&signed(query, claim_type, secret, &account()));
            assert_eq!(read(&body, &asked), Err(ClaimError::AuthenticationFailed));
        }
        let body = sealed(&signed(
            QUERY_PARAMETER,
            WATCH_ONLY_ACCOUNT_CLAIM,
            SECRET,
            &account(),
        ));
        for other in [
            request([8; 32], WATCH_ONLY_ACCOUNT_CLAIM),
            request(SECRET, ACCOUNT_AND_USDT_CLAIM),
        ] {
            assert_eq!(read(&body, &other), Err(ClaimError::AuthenticationFailed));
        }
    }

    #[test]
    fn a_changed_body_is_refused() {
        let asked = request(SECRET, WATCH_ONLY_ACCOUNT_CLAIM);
        let plaintext = signed(
            QUERY_PARAMETER,
            WATCH_ONLY_ACCOUNT_CLAIM,
            SECRET,
            &account(),
        );
        let mut other_account = plaintext.clone();
        other_account[20] ^= 1;
        let mut other_ciphertext = sealed(&plaintext);
        other_ciphertext[NONCE_LEN] ^= 1;
        for body in [sealed(&other_account), other_ciphertext] {
            assert_eq!(read(&body, &asked), Err(ClaimError::AuthenticationFailed));
        }
        assert_eq!(read(&[0; 24], &asked), Err(ClaimError::InvalidEnvelope));
    }

    #[test]
    fn only_an_account_of_the_known_form_is_read() {
        let asked = request(SECRET, WATCH_ONLY_ACCOUNT_CLAIM);
        let payloads = [(0, 0), (0, 2), (5, 1), (1, 128)]
            .map(|(offset, value)| {
                let mut payload = account().to_vec();
                payload[offset] = value;
                payload
            })
            .into_iter()
            .chain([0, 41, 83, 85, 124].map(|length| vec![1; length]));
        for payload in payloads {
            let body = sealed(&signed(
                QUERY_PARAMETER,
                WATCH_ONLY_ACCOUNT_CLAIM,
                SECRET,
                &payload,
            ));
            assert_eq!(read(&body, &asked), Err(ClaimError::InvalidPayload));
        }
    }

    #[test]
    fn the_secret_stays_out_of_the_debug_output() {
        let shown = format!("{:?}", request(SECRET, WATCH_ONLY_ACCOUNT_CLAIM));
        assert!(shown.contains("<redacted>") && !shown.contains("7, 7"));
    }
}
