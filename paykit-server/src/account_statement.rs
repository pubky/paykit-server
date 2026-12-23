//! What a seller's Bitkit shares with an approval, signed by Bitkit's own app: the account and,
//! if the seller agreed, the USDT address.
//!
//! Another app may hold the seller's identity key, so Bitkit signs with the key of its app and
//! sends the certificate that the seller gave this app. The signature covers the app request
//! of the link and the seller, so the message counts for nothing else.

use paykit_lib_v02::scopes::{self, verify_certificate};
use pubky_dispatch_core::{
    records::IdentityDoc,
    sig::{SignedDoc, verify},
};

use crate::{
    bitkit_claim::{ACCOUNT_PAYLOAD_LEN, ClaimBitcoinAccount, ClaimError, parse_account_payload},
    domain::receiving::UsdtAddress,
};

/// The first byte of the message.
const VERSION: u8 = 2;

const ACCOUNT_LABEL: &str = "paykit-server/v1/watch-only-account";
const USDT_LABEL: &str = "paykit-server/v1/usdt-address";

/// The parts of a message, as they follow each other after the version.
struct Message<'a> {
    account: &'a [u8; ACCOUNT_PAYLOAD_LEN],
    signature: &'a [u8; 64],
    certificate: SignedDoc,
    /// The seller's USDT address with its signature, if they share it.
    usdt: Option<(&'a [u8; 20], &'a [u8; 64])>,
}

impl<'a> Message<'a> {
    fn split(message: &'a [u8]) -> Option<Self> {
        let rest = message.strip_prefix(&[VERSION])?;
        let (account, rest) = rest.split_first_chunk()?;
        let (signature, rest) = rest.split_first_chunk()?;
        let (certificate, rest) = split_certificate(rest)?;
        let usdt = match rest {
            [] => None,
            rest => {
                let (address, signature) = rest.split_first_chunk()?;
                Some((address, signature.try_into().ok()?))
            }
        };
        Some(Self {
            account,
            signature,
            certificate,
            usdt,
        })
    }
}

/// Splits a certificate off the front. It is there in its signed document bytes, the body and
/// the signature, each after its length (Dispatch wire 2.2).
fn split_certificate(bytes: &[u8]) -> Option<(SignedDoc, &[u8])> {
    let (body, rest) = split_part(bytes)?;
    let (signature, rest) = split_part(rest)?;
    Some((
        SignedDoc::from_parts(body, signature.try_into().ok()?),
        rest,
    ))
}

fn split_part(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = bytes.split_first_chunk()?;
    rest.split_at_checked(u32::from_be_bytes(*length).try_into().ok()?)
}

/// Reads the message for the app request with the hash `request`. `identity` is the seller's
/// `identity.json` from the approval of the same request.
pub(crate) fn read(
    message: &[u8],
    request: &[u8; 32],
    identity: &IdentityDoc,
    now_ms: u64,
) -> Result<(ClaimBitcoinAccount, Option<UsdtAddress>), ClaimError> {
    let message = Message::split(message).ok_or(ClaimError::InvalidPayload)?;
    let seller = identity.identity();
    let bitkit = verify_certificate(&message.certificate, &seller).map_err(refused)?;
    let key = bitkit.signing_key();
    verify(
        &key,
        ACCOUNT_LABEL,
        &[request, &seller, message.account],
        message.signature,
    )
    .map_err(refused)?;
    if let Some((address, signature)) = message.usdt {
        verify(&key, USDT_LABEL, &[request, &seller, address], signature).map_err(refused)?;
    }
    // Every app of the seller can sign this, also another shop's server. Such a server may sell
    // under its label only; the plain right is the wallet's.
    if !bitkit.holds_scope(scopes::REQUEST)
        || bitkit.expired_at(now_ms)
        || !identity.current_now(&bitkit.app_id(), &bitkit.hash())
    {
        return Err(ClaimError::AuthenticationFailed);
    }
    let usdt = message
        .usdt
        .map(|(address, _)| UsdtAddress::from_bytes(address));
    let usdt = usdt.transpose().map_err(|_| ClaimError::InvalidPayload)?;
    Ok((parse_account_payload(message.account)?, usdt))
}

fn refused<E>(_: E) -> ClaimError {
    ClaimError::AuthenticationFailed
}

#[cfg(test)]
mod tests {
    use paykit_lib_v02::scopes::{check_certificate, permissions_for};
    use pubky_dispatch_client::testing::{AppSpec, START_MS, Seeds, TestIdentity, issue_cert};
    use pubky_dispatch_core::{
        keys::AppKeys,
        records::{
            AppCert, IdentityBody, IdentityPolicy, Inbox, ListedApp, RemovedApp, RenewedCert,
        },
        scopes::Permission,
    };

    use super::*;

    const REQUEST: [u8; 32] = [7; 32];
    /// Version 1, account 3, native SegWit, and an xpub that only has the right length.
    const ACCOUNT: [u8; ACCOUNT_PAYLOAD_LEN] = {
        let mut account = [9; ACCOUNT_PAYLOAD_LEN];
        (account[0], account[1], account[2]) = (1, 0, 0);
        (account[3], account[4], account[5]) = (0, 3, 0);
        account
    };
    const ADDRESS: [u8; 20] = [0x22; 20];
    /// What a wallet that sells holds. The last two go with the right to request.
    const WALLET: [&str; 4] = [
        scopes::PAY,
        scopes::REQUEST,
        scopes::SETTLEMENTS,
        scopes::CONTACTS,
    ];

    type Read = Result<(ClaimBitcoinAccount, Option<UsdtAddress>), ClaimError>;

    /// A seller with one app.
    struct Seller {
        identity: TestIdentity,
        keys: AppKeys,
        certificate: AppCert,
    }

    impl Seller {
        fn new(name: &str, rights: &[&str]) -> Self {
            let names: Vec<_> = rights.iter().map(|right| (*right).to_owned()).collect();
            Self::with_permissions(name, rights, &permissions_for(&names))
        }

        fn with_permissions(name: &str, rights: &[&str], permissions: &[Permission]) -> Self {
            let identity = TestIdentity::new(&Seeds::default(), name);
            let keys = identity.app_keys("bitkit");
            let app = AppSpec::new(rights).with_permissions(permissions);
            let certificate = issue_cert(identity.key(), &keys, &app, START_MS).unwrap();
            Self {
                identity,
                keys,
                certificate,
            }
        }

        /// The seller's `identity.json`, which lists the app, after `change`.
        fn identity(&self, change: impl FnOnce(&mut IdentityBody)) -> IdentityDoc {
            let inbox = Inbox::new("https://dispatch.example", [5; 32]);
            let mut body = IdentityBody::first(
                self.identity.public(),
                self.identity.signer_id(),
                inbox,
                IdentityPolicy::default(),
            );
            body.apps.push(ListedApp {
                app_id: self.certificate.app_id(),
                cert: self.certificate.hash(),
            });
            change(&mut body);
            IdentityDoc::sign(self.identity.key(), body).unwrap()
        }

        fn sign(&self, label: &str, request: &[u8; 32], shared: &[u8]) -> [u8; 64] {
            let seller = self.certificate.identity();
            self.keys.sign(label, &[request, &seller, shared])
        }

        /// A message with this account, and the statement that the app signs for `signed`.
        fn message_as(&self, request: &[u8; 32], account: &[u8], signed: &[u8]) -> Vec<u8> {
            let mut message = vec![VERSION];
            message.extend(account);
            message.extend(self.sign(ACCOUNT_LABEL, request, signed));
            message.extend(self.certificate.signed().doc_bytes().unwrap());
            message
        }

        fn message(&self) -> Vec<u8> {
            self.message_as(&REQUEST, &ACCOUNT, &ACCOUNT)
        }

        fn message_with_usdt(&self) -> Vec<u8> {
            self.message_with_usdt_at(&ADDRESS)
        }

        fn message_with_usdt_at(&self, address: &[u8; 20]) -> Vec<u8> {
            let mut message = self.message();
            message.extend(address);
            message.extend(self.sign(USDT_LABEL, &REQUEST, address));
            message
        }

        fn read(&self, message: &[u8]) -> Read {
            read(message, &REQUEST, &self.identity(|_| {}), START_MS)
        }
    }

    const NOT_SIGNED: Read = Err(ClaimError::AuthenticationFailed);
    const NOT_READ: Read = Err(ClaimError::InvalidPayload);

    #[test]
    fn a_seller_s_bitkit_shares_the_account() {
        let seller = Seller::new("seller", &WALLET);
        let address = UsdtAddress::from_bytes(&ADDRESS).unwrap();
        for (message, shared) in [
            (seller.message(), None),
            (seller.message_with_usdt(), Some(address)),
        ] {
            let (account, usdt) = seller.read(&message).unwrap();
            assert_eq!(account.account_index, 3);
            assert_eq!(account.serialized_xpub, [9; 78]);
            assert_eq!(usdt, shared);
        }
    }

    /// Paykit's wallet signed the message of the fixture, for a real link and its approval.
    #[test]
    fn the_message_of_a_wallet_is_read() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/bitkit-account-statement.json"
        ))
        .unwrap();
        let bytes = |name: &str| -> Vec<u8> {
            let hex = fixture[name].as_str().unwrap();
            (0..hex.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
                .collect()
        };
        let signed = serde_json::from_value(fixture["identity_json"].clone()).unwrap();
        let seller = bytes("seller_public_key_hex").try_into().unwrap();
        let identity = IdentityDoc::verify(&signed, &seller).unwrap();
        let request = bytes("request_hash_hex").try_into().unwrap();
        let now_ms = fixture["read_at_ms"].as_u64().unwrap();
        let address: [u8; 20] = bytes("usdt_address_hex").try_into().unwrap();
        let address = UsdtAddress::from_bytes(&address).unwrap();
        for (message, shared) in [
            ("message_hex", None),
            ("message_with_usdt_address_hex", Some(address)),
        ] {
            let (account, usdt) = read(&bytes(message), &request, &identity, now_ms).unwrap();
            assert_eq!(usdt, shared);
            assert_eq!(fixture["account_index"], account.account_index);
            assert_eq!(
                account.serialized_xpub[..],
                bytes("serialized_xpub_hex"),
                "{message}"
            );
        }
    }

    #[test]
    fn a_statement_counts_for_one_link_one_seller_and_one_account() {
        let seller = Seller::new("seller", &WALLET);
        let other = Seller::new("other", &WALLET);
        assert_eq!(seller.read(&other.message()), NOT_SIGNED);
        assert_eq!(other.read(&seller.message()), NOT_SIGNED);

        // The app of this seller, for another one.
        let mut message = seller.message();
        let named = other.certificate.identity();
        let signature = seller
            .keys
            .sign(ACCOUNT_LABEL, &[&REQUEST, &named, &ACCOUNT]);
        message[85..149].copy_from_slice(&signature);
        assert_eq!(seller.read(&message), NOT_SIGNED);

        let message = seller.message_as(&[8; 32], &ACCOUNT, &ACCOUNT);
        assert_eq!(seller.read(&message), NOT_SIGNED);

        let mut changed = ACCOUNT;
        changed[4] += 1;
        let message = seller.message_as(&REQUEST, &changed, &ACCOUNT);
        assert_eq!(seller.read(&message), NOT_SIGNED);

        // A signature under one label is none under the other.
        let mut message = seller.message();
        message[85..149].copy_from_slice(&seller.sign(USDT_LABEL, &REQUEST, &ACCOUNT));
        assert_eq!(seller.read(&message), NOT_SIGNED);
        let mut message = seller.message();
        message.extend(ADDRESS);
        message.extend(seller.sign(ACCOUNT_LABEL, &REQUEST, &ADDRESS));
        assert_eq!(seller.read(&message), NOT_SIGNED);
    }

    #[test]
    fn only_an_app_that_may_request_under_any_label_speaks_for_the_seller() {
        for rights in [
            &["paykit_request:shop", scopes::SETTLEMENTS, scopes::CONTACTS][..],
            &[scopes::PAY, scopes::CONTACTS],
        ] {
            let shop = Seller::new("seller", rights);
            assert!(check_certificate(&shop.certificate).is_ok());
            assert_eq!(shop.read(&shop.message()), NOT_SIGNED, "{rights:?}");
        }

        // Paykit takes no certificate whose permissions aren't those of its rights.
        for permissions in [&[][..], &Permission::ALL] {
            let seller = Seller::with_permissions("seller", &WALLET, permissions);
            assert_eq!(seller.read(&seller.message()), NOT_SIGNED);
        }
    }

    #[test]
    fn only_an_app_that_the_seller_still_has_speaks_for_them() {
        let seller = Seller::new("seller", &WALLET);
        let message = seller.message();
        let (app_id, cert) = (seller.certificate.app_id(), seller.certificate.hash());

        let expires_at = seller.certificate.expires_at();
        let read_at = |now_ms| read(&message, &REQUEST, &seller.identity(|_| {}), now_ms);
        assert!(read_at(expires_at - 1).is_ok());
        assert_eq!(read_at(expires_at), NOT_SIGNED);

        let read_after = |change: &dyn Fn(&mut IdentityBody)| {
            let identity = seller.identity(change);
            read(&message, &REQUEST, &identity, START_MS)
        };
        assert_eq!(read_after(&|body| body.apps.clear()), NOT_SIGNED);
        let removed = RemovedApp {
            app_id,
            distrust_from: START_MS + 1,
        };
        let remove = |body: &mut IdentityBody| {
            body.apps.clear();
            body.removed.push(removed);
        };
        assert_eq!(read_after(&remove), NOT_SIGNED);

        // After a renewal the app may use the earlier certificate until it has taken the new
        // one, but not once the seller has ended that.
        let renew = |body: &mut IdentityBody| body.apps[0].cert = [1; 32];
        assert_eq!(read_after(&renew), NOT_SIGNED);
        let renewed = |until| {
            read_after(&|body| {
                renew(body);
                body.renewed = vec![RenewedCert {
                    app_id,
                    cert,
                    until,
                }];
            })
        };
        assert!(renewed(None).is_ok());
        assert_eq!(renewed(Some(START_MS + 1)), NOT_SIGNED);
    }

    #[test]
    fn a_message_is_read_to_its_end_and_no_further() {
        let seller = Seller::new("seller", &WALLET);
        let [bitcoin, usdt] = [seller.message(), seller.message_with_usdt()];
        assert_eq!(usdt.len(), bitcoin.len() + 84);

        for end in (0..usdt.len()).filter(|end| *end != bitcoin.len()) {
            assert_eq!(seller.read(&usdt[..end]), NOT_READ, "{end}");
        }
        for whole in [&bitcoin, &usdt] {
            for added in [1, 20, 64, 83, 85, 168] {
                let longer = [&whole[..], &vec![0; added]].concat();
                assert_eq!(seller.read(&longer), NOT_READ, "{added}");
            }
        }
        // As long as an address, but nobody signed it.
        let longer = [&bitcoin[..], &[0; 84]].concat();
        assert_eq!(seller.read(&longer), NOT_SIGNED);

        // A second certificate isn't an address, and doesn't take the place of the first.
        let certificate = &bitcoin[149..];
        let other = Seller::new("other", &WALLET);
        let others = other.certificate.signed().doc_bytes().unwrap();
        for second in [certificate, &others] {
            let longer = [&bitcoin[..], second].concat();
            assert_eq!(seller.read(&longer), NOT_READ);
        }
        let swapped = [&bitcoin[..149], &others].concat();
        assert_eq!(seller.read(&swapped), NOT_SIGNED);
    }

    #[test]
    fn a_certificate_says_itself_where_it_ends() {
        let seller = Seller::new("seller", &WALLET);
        let message = seller.message();
        let body = u32::from_be_bytes(message[149..153].try_into().unwrap());
        let signature = 153 + body as usize;
        assert_eq!(message[signature..signature + 4], 64_u32.to_be_bytes());
        assert_eq!(message.len(), signature + 4 + 64);

        let with_length = |at: usize, length: u32| {
            let mut message = message.clone();
            message[at..at + 4].copy_from_slice(&length.to_be_bytes());
            seller.read(&message)
        };
        for length in [0, body - 1, body + 1, body + 68, u32::MAX] {
            assert_eq!(with_length(149, length), NOT_READ, "{length}");
        }
        for length in [0, 63, 65, u32::MAX] {
            assert_eq!(with_length(signature, length), NOT_READ, "{length}");
        }
    }

    #[test]
    fn a_signed_account_still_has_to_be_one() {
        let seller = Seller::new("seller", &WALLET);
        for (at, value) in [(0, 2), (1, 0x80), (5, 1)] {
            let mut account = ACCOUNT;
            account[at] = value;
            let message = seller.message_as(&REQUEST, &account, &account);
            assert_eq!(seller.read(&message), NOT_READ, "{at}");
        }
        let mut message = seller.message();
        message[0] = 1;
        assert_eq!(seller.read(&message), NOT_READ);
        assert_eq!(
            seller.read(&seller.message_with_usdt_at(&[0; 20])),
            NOT_READ
        );
    }
}
