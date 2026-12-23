# Bitkit companion claim contract

The setup page connects sellers with Paykit v0.2 and asks for one claim next to the Dispatch
approval, the same at the first setup and at every reconnect:

- `x-bitkit-claim=watch-only-account-v1` on a deployment without `[usdt]`,
- `x-bitkit-claim=watch-only-account-v1.usdt-address-v1` on one with it. The seller may leave the
  USDT address out.

The next section describes the answer. Everything after that section, about `paykit-access-v1`
and `usdt-address-v1` alone too, belongs to the setup of Paykit v0.1, which only the local
demo's helper still uses.

## The account and the USDT address for Paykit v0.2

Bitkit signs both with the key of its own app. So it can also share them when another
app, such as Pubky Ring, holds the seller's identity key and approves the server. The message
is these bytes, one after the other:

| Size | Value |
| ---: | --- |
| 1 | Version `0x02` |
| 84 | The account, bytes `0..84` of the [payload below](#fixed-payload-order) |
| 64 | Ed25519 signature of the account |
| varies | Bitkit's Dispatch certificate in its signed document bytes |
| 20 | The seller's USDT address on Arbitrum One, only if shared |
| 64 | Ed25519 signature of the USDT address, only if shared |

The certificate is the body and the 64-byte signature, each after its length, so it says itself
where it ends. After it comes nothing, or the 84 bytes of the USDT address.

A signature covers a label and then each field, all of them after their length as 4 bytes,
big-endian (Dispatch wire 1.4 and 2.1). Paykit's `signStatement` returns it together with the
certificate.

| Label | Fields |
| --- | --- |
| `paykit-server/v1/watch-only-account` | Hash of the link's app request (32), the seller's public key (32), the account (84) |
| `paykit-server/v1/usdt-address` | Hash of the link's app request (32), the seller's public key (32), the address (20) |

The message is encrypted with XSalsa20-Poly1305 under the link's secret, the 24-byte nonce
first, and posted to the relay channel described below for the claim type of the link. With the
nonce and the 16-byte tag, the server takes at most 2,152 bytes. The message can arrive before or
after the approval, and more than once.

The server takes the account if all of this holds:

- The seller who approved the link signed the certificate, and it hasn't expired.
- The certificate holds the plain `paykit_request` right. Any app of the seller can sign such a
  message, and another shop's server is one of them, but it only holds `paykit_request:<label>`.
- The key in the certificate signed the account for this link and this seller, and the USDT
  address too if there is one.
- The `identity.json` in the approval lists this certificate, or a renewed one while Bitkit
  may still use this one (Dispatch wire 3.8). The seller therefore approves Bitkit itself
  before they approve a shop.

[`bitkit-account-statement.json`](../paykit-server/tests/fixtures/bitkit-account-statement.json)
holds such a message with and without the USDT address, and what it is checked against.

Until Bitkit has moved to this message, the server also takes the earlier one: the 84-byte
payload below, version `0x01`, with the signature of the seller's identity key as described
there.

## The setup of Paykit v0.1

Initial setup requests Paykit access and a new watch-only BIP84 account. Enabling USDT additionally requests optional `usdt-address-v1`. Reconnect retains the Bitcoin account and can add optional USDT receiving details.
The SDK companion API signs and encrypts the application payload. The request
requires the exact `/pub/paykit/:rw` capability.

The `x-bitkit-claim` query parameter must occur exactly once. Its value is a
dot-separated list of independent permission identifiers: `paykit-access-v1`
`watch-only-account-v1`, and optional `usdt-address-v1`. Selections without USDT use these binary layouts:

| Permission list (SDK `claim_type`) | Unsigned bytes | Contents |
| --- | ---: | --- |
| `watch-only-account-v1` | 84 | Version, account index, address kind, serialized xpub only |
| `paykit-access-v1` | 41 | Version, key generation, Paykit identity secret only |
| `paykit-access-v1.watch-only-account-v1` | 124 | 84 watch-only bytes, generation, secret |

Server builders compose the last list in Paykit-then-watch-only order:

```text
pubkyauth://signin_grant?...&x-bitkit-claim=paykit-access-v1.watch-only-account-v1
```

The reverse list `watch-only-account-v1.paykit-access-v1` requests the same two
permissions, but is a different signed string and relay channel. The SDK accepts
the dot within its protocol identifier grammar. Pass the exact received list
string, including order, as `claim_type`; never sort or reconstruct it for a reply.

Unknown, duplicate, or empty items, duplicate query parameters, and mismatched
responses fail closed. Bitkit displays each requested permission
independently and must not export a Paykit secret for watch-only approval, or
allocate/track an account for Paykit-only approval.

Initial setup requires Paykit access and a receiving detail. Reconnect requests Paykit access, optionally with USDT, and rejects new Bitcoin account material.
The demo validates that both were
requested before deriving or exporting any key. `AuthRequest` retains the exact
validated list and AUTH secret; channel derivation and verification take that
request together so a caller cannot accidentally normalize the list at either
boundary.

## Fixed payload order

The payload layout does not follow list order. Watch-only uses version `0x01`,
the 4-byte big-endian account index, kind `0x00`, and 78-byte serialized xpub
(84 bytes). Paykit-only uses version `0x01`, the 8-byte big-endian generation,
and 32-byte identity secret (41 bytes). When both are requested, use the
84 watch-only bytes followed by generation and secret, with no second version
byte (124 bytes), even if Paykit access appears first in the request.

Offsets are zero-based and ranges below are half-open:

| Offset | Width | Value |
| --- | ---: | --- |
| `0` | 1 | Version `0x01` |
| `1..5` | 4 | Account index, unsigned big-endian, less than `2^31` |
| `5` | 1 | Address kind `0x00` (BIP84) |
| `6..84` | 78 | Serialized account xpub |
| `84..92` | 8 | Nonzero Paykit key generation, unsigned big-endian |
| `92..124` | 32 | Paykit identity secret |

The signature is Ed25519 over these concatenated bytes:

```text
UTF8("x-bitkit-claim|") || UTF8(received_claim_type) || UTF8("|")
|| SHA256(auth_secret)
|| unsigned_payload
```

Append the 64-byte signature to the 124-byte payload. Encrypt those 188 bytes
with the existing XSalsa20-Poly1305 companion transport keyed by the 32-byte AUTH
secret. The relay body is the 24-byte nonce followed by the 16-byte authenticator
and ciphertext (228 bytes total). The channel ID remains unpadded base64url of:

```text
BLAKE3(UTF8(received_claim_type) || UTF8("|") || auth_secret)
```

Verification uses the Creator established by normal Pubky AUTH, not a name or
query hint. It checks the exact length/schema, signature, xpub network/depth/index,
and delegated key against the identity-signed Paykit Noise Key Authorization
before durable writes.
Each setup attempt is consumed once. A prior claim cannot be rebound to a new
AUTH secret, query parameter, permission selection, or list order.

## Reconnection

The caller opens `GET /setup/reconnect` with `creator`, `return_to`, and `state`.
The canonical Creator must already exist before an AUTH request is created. It is
retained in the in-memory flow and must exactly match the identity authenticated
by Pubky AUTH; a different authorizer fails before credential writes or publication.
Reconnect requests `paykit-access-v1.watch-only-account-v1`, plus
`usdt-address-v1` when enabled. `asset=USDT` requests
`paykit-access-v1.usdt-address-v1` alone, so Bitkit prepares no account and the
current one is retained; a reply carrying account material fails. It is refused
when USDT is not enabled. A 124-byte binary response explicitly supplies
the authenticated Bitcoin account; a 41-byte Paykit-only response is an
authenticated omission and preserves the current account. Client IDs, display
names, and relay URLs never select an account.

Under the Creator setup lock, an omitted or identical Bitcoin account is a no-op.
A different valid BIP84 account for the configured network atomically advances the
Creator account generation, fences stale address issuance, voids unpublished
Bitcoin Marketplace preparations, and durably enqueues cancellation for unaccepted
old-account requests. A missing Creator cannot be created by reconnect. Initial
setup cannot overwrite an existing binding, including one awaiting publication retry.
The same Paykit generation must retain the same secret; lower
generations are rejected, and the delegated key and generation must match the
Creator's identity-signed Paykit Noise Key Authorization. Bitkit publishes that
record before delegation using its owner-only authorizer session; Server receives
neither the Pubky root secret nor authorization-path write access. The App Registry
is discovery metadata, not key authority.
Invalid account material and failed verification leave existing credentials and setup
readiness unchanged. An abandoned approval performs no durable writes. Bitkit
must retain existing account tracking/data on rejection or cancellation.

Successful reauthorization replaces credentials before republishing the server
app, preserving invoices, reader assignments, old accepted-address observation,
and the next address allocation index. Cancellation delivery is durable,
asynchronous, and remains pending until canonical Paykit state confirms cancellation
or prior acceptance. Publication failure retains retryable
credentials. An initial or never-ready setup stays incomplete, while a failed
reconnect keeps the Creator's prior readiness, including after a Bitcoin account
rotation. Neither deletes history or compensates by rewriting shared registry state.

## Wire fixture

[`bitkit-combined-claim-v1.json`](../paykit-server/tests/fixtures/bitkit-combined-claim-v1.json)
is language-neutral and checked by the server encoder and decoder. Its
`claim_type` is `paykit-access-v1.watch-only-account-v1`. It uses index
`0x01020304`, 78 bytes of `09`, generation `0x0102030405060708`, and 32 bytes of
`0b`. The expected unsigned hex is fixed. The synthetic xpub field tests byte
layout only, not Bitcoin key validity. Use an exact unsigned 64-bit integer for
generation; do not round it through a floating-point JSON representation.

The local SDK relay test exercises both list orders through the generic
signing/encryption API and rejects a reordered response binding. Single-permission
payload tests check the 84/41-byte forms, initial setup rejection, and reconnect
with explicit or omitted account material. The
PostgreSQL/Pubky setup composition covers valid BIP84 accounts,
rejected and cancelled reconnects, preserved pending invoices, and key rotation.

## Optional USDT permission

If the exact permission list includes `usdt-address-v1`, the unsigned payload is
UTF-8 JSON. It contains `paykit_access` when requested, `bitcoin_account` when
requested, and `usdt-arbitrum-address` only if the user approves USDT sharing:

```json
{
  "paykit_access": {"key_generation": 3, "secret": "<32 bytes, unpadded base64url>"},
  "bitcoin_account": {"account_index": 7, "address_type": "nativeSegwit", "xpub": "<account xpub>"},
  "usdt-arbitrum-address": {"value": "0x2222222222222222222222222222222222222222", "chain_id": "42161", "token": "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9"}
}
```

Omitting the USDT field is an authenticated decline, not malformed setup. An
unavailable address can be skipped while approving Bitcoin. No BTC or USDT
spending key is shared. Reconnect also requests `watch-only-account-v1` when enabled; omission retains the
existing Bitcoin account or USDT address, and a different existing
address is rejected. JSON order is irrelevant to parsing, but the signature is
verified over the original bytes. The same signature/channel/encryption rules
above apply to the variable-length JSON payload (maximum 2048 unsigned bytes).
Generation is a nonzero unsigned 64-bit integer; parse it without floating point.
The receiver rejects unknown fields, unsupported token/network and zero or
malformed receiving addresses. Binary-only selections remain fixed-size.
