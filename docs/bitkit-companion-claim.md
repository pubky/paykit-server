# Bitkit companion claim contract

The setup page connects sellers with Paykit v0.2 and asks for one claim next to the Dispatch
approval, the same at the first setup and at every reconnect:

- `x-bitkit-claim=watch-only-account-v1` on a deployment without `[usdt]`,
- `x-bitkit-claim=watch-only-account-v1.usdt-address-v1` on one with it. The seller may leave the
  USDT address out.

## The account and the USDT address

Bitkit signs both with the key of its own app. So it can also share them when another
app, such as Pubky Ring, holds the seller's identity key and approves the server. The message
is these bytes, one after the other:

| Size | Value |
| ---: | --- |
| 1 | Version `0x02` |
| 84 | The account, as [below](#the-account) |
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
first, and posted to [the link's relay channel](#the-relay-channel). With the nonce and the 16-byte
tag, the server takes at most 2,152 bytes. The message can arrive before or after the approval, and
more than once.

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

Until Bitkit has moved to this message, the server also takes the earlier one: the 84 bytes of the
account and the 64-byte Ed25519 signature that the seller's identity key made of

```text
UTF8("x-bitkit-claim|") || UTF8(claim_type) || UTF8("|") || SHA256(secret) || account
```

where `claim_type` is the value of `x-bitkit-claim` in the link and `secret` the link's secret.

## The account

Offsets are zero-based and ranges are half-open:

| Offset | Width | Value |
| --- | ---: | --- |
| `0` | 1 | Version `0x01` |
| `1..5` | 4 | Account index, unsigned big-endian, less than `2^31` |
| `5` | 1 | Address kind `0x00` (BIP84) |
| `6..84` | 78 | Serialized account xpub |

The xpub has to be the BIP84 account with this index on the deployment's Bitcoin network.

## The relay channel

The channel ID is the unpadded base64url form of

```text
BLAKE3(UTF8(claim_type) || UTF8("|") || secret)
```

with `claim_type` exactly as the link has it. Never sort or rebuild the list.
