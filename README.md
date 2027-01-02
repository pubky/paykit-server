# Paykit Server

A PostgreSQL-backed, receiver-side Paykit service for Locks invoices. It observes invoice-specific Bitcoin addresses and optionally verifies direct USDT0 payments on Arbitrum One using authenticated Paykit ERC-20 proofs. Locks makes the access decision; the server never spends funds.

This repository is pre-production: stable releases and production deployment support are not yet provided. A new version always takes over the database of the version before it.

## Development quickstart

The workspace pins Rust in [`rust-toolchain.toml`](rust-toolchain.toml). PostgreSQL is required only for the database-backed E2E suite.

```bash
git clone https://github.com/pubky/paykit-server.git
cd paykit-server
cargo check --locked
cargo test --locked -p paykit-server -- --test-threads=1
cargo test --locked -p paykit-server-e2e --no-run
```

To run the database-backed E2E suite, set `TEST_DATABASE_URL` to a PostgreSQL database whose role may create and drop databases:

```bash
TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres \
  cargo test --locked -p paykit-server-e2e -- --test-threads=1
```

Provider-v2 drain fencing also has a deterministic Compose gate:

```bash
docker compose -p paykit-provider-v2-drain \
  -f docker-compose.provider-v2-drain-e2e.yml \
  up --abort-on-container-exit --exit-code-from provider-v2-drain-e2e
```

The gate starts PostgreSQL and tests whole servers with signed HTTP requests: drains, exact replays,
refused invoices for a drained lock, and restarts on one durable database. It then runs the complete
invoice, drain, and migration integration targets, where a delayed create races a drain.

The live Electrum test is ignored by default because it needs a recorded output on a public server. See [`docs/live-adapter-smoke.md`](docs/live-adapter-smoke.md) before running it.

For a complete local SDK payment without a frontend or Bitkit, run
[`sdk-example/run.sh`](sdk-example/README.md). It starts disposable Docker
infrastructure, connects a Creator, delivers an invoice over Paykit, and pays
it with regtest Bitcoin.

Before submitting changes, read [`CONTRIBUTING.md`](CONTRIBUTING.md). Report security problems through the private process in [`SECURITY.md`](SECURITY.md), not a public issue.

The [architecture contract](docs/architecture.md) describes who owns which state and how payments
find their order. Rust dependencies pin
`paykit-sdk` and `paykit-lib` to the paykit-rs `v0.2.0-rc22` release tag in `Cargo.toml`, as
`paykit-sdk-v02` and `paykit-lib-v02`. `paykit-lib` `v0.1.1-rc9` is there for the types in which
orders are stored. Paykit release candidates are published as Git tags, not on crates.io. Direct
`pubky` and `pubky-testnet` dependencies are pinned to `0.16.2`.

A deployment that still runs a server on Paykit v0.1 moves to this version
[in these steps](#from-paykit-v01-to-v02).

## Executable boundary

`paykit-server` composes and supervises the production HTTP routes, Paykit workers, and BDK Electrum observer in one process.

Public operational routes:

- `GET /health/live`
- `GET /health/ready`
- `GET /metrics`

Business routes:

- `GET /setup`
- `GET /setup/reconnect`
- `GET /setup/creator-held`
- `POST /setup/{flow_id}/complete`
- signed `POST /invoices`
- signed `POST /v2/invoices`
- signed `POST /v2/invoices/status`
- signed `POST /marketplace/payment-requests/prepare`
- signed `POST /marketplace/payment-requests/activate`
- signed `POST /marketplace/payment-requests/void`
- signed `POST /marketplace/payment-requests/cancel`
- signed `POST /marketplace/payment-requests/resolve`
- signed `POST /marketplace/payment-requests/status`
- signed `POST /connections/status`
- signed `POST /transactions/status`
- signed `POST /setup/status`
- signed `POST /payment-requests/status`
- signed `POST /payment-request-drains`
- signed `POST /payment-request-drain-lookups`
- signed `POST /payment-request-drain-cleanups`

Business-route signatures use one shared `signed_services.trusted_public_keys`
authority domain. Every listed Locks or Marketplace Ed25519 key may call every
signed route; there is no route-specific authorization. Shop/browser code must
never receive a service signing secret. Setup uses the Bitkit Pubky Auth
companion-claim flow and an exact configured browser origin.

Successful invoice creation and exact replay return `200 OK` with only RFC 3339
`invoice_created_at` and `payment_deadline` timestamps. `POST /connections/status`
tells how far the invoice's request has come to the Reader. Its closed body is
`{"bundle_id":"...","creator":"pubky..."}`, and it answers from the server's own
records with one of four states:

- `none`: the request hasn't gone out yet.
- `handshake`: it has gone out, but it hasn't reached the Reader's Dispatch. That can
  wait for the Reader to allow the Creator.
- `connected`: the Reader's Dispatch has it. That says nothing about a payment.
- `recovery_required`: it goes no further until the Creator has connected this server
  again.

Unknown invoices return `404`; authentication and storage failures remain typed errors.

The additive provider-v2 API supports a closed denomination vocabulary of exact
uppercase `BTC` and `USDT`; every v1 route remains unchanged. `POST /v2/invoices`
accepts one normalized payment object (`recipient_pubky`, a positive integer
base-unit `amount`, exact `asset`, and `minimum_confirmations` from 0 through 6)
plus an exact canonical UTC `deadline`. BTC amounts are satoshis (8 decimal
places); USDT amounts are millionths (6 decimal places). Lowercase and other
asset names are rejected. The Creator is derived from `lock_resource`, and
`recipient_pubky` must match it.

Denomination and settlement rail are distinct. BTC-denominated requests offer
the approved derived Bitcoin endpoint. USDT-denominated requests require the
Creator's approved direct USDT0/Arbitrum One address and offer only that. Partial
payments on separate rails never combine. Direct USDT qualifies only once Paykit has
credited the transfer that the Reader's signed proof names, see
[Direct USDT0 invoices](#direct-usdt0-invoices); a transaction hash alone is not proof.
Exact replay is local and returns the persisted `invoice_created_at`, separate
`proposal_expires_at`, and exact accepted `deadline`. That expiry lies right before
the deadline: the reader can start to pay until then. A
changed binding, a v1/v2 handle collision, or a new request at or after its deadline returns `409`. If
the Creator changes the account or USDT address while an invoice is created on either route, the
answer is `503 dependency_unavailable`, and the next try names the new one. A
successful `POST /payment-request-drains` durably fences this canonical lock
resource before acknowledging its immutable snapshot. Provider-v2 creates that
won the database order are included; later new creates return `409`. The drain needs only the
database, so it also begins while the Creator's Dispatch, a Homeserver or Electrum can't be reached.
It withdraws at once the requests that nobody has accepted or paid yet, and their Readers hear of
that as soon as the Creator's app can tell them. A payment that a Reader has already made still counts
until the deadline, however the server learns of it. So a withdrawn request stays `proposed`, and the
drain is `active` until each request that may have gone out is paid or declined, or its deadline has
passed two minutes ago. One that hasn't gone out never does, and is `canceled`. A provider-v2 invoice
in BTC is paid once a full payment that came in time has its `minimum_confirmations`, also if it gets
them after the deadline. One in USDT is paid once Paykit has credited its transfer. Exact replay of
an included provider-v2 invoice remains valid. Operational drain cleanup
keeps this provider-v2 tombstone while preserving the existing v1 generation boundary.

`POST /v2/invoices/status` is a pure persisted read keyed by `creator` and
`bundle_id`. It returns the persisted denomination and request/payment state.
BTC keeps the bounded latest factual sample plus immutable first
threshold-satisfying evidence. USDT adds independent `bitcoin` and
`usdt_arbitrum` rail evidence from the canonical payment-status projection, both `null`
while the request is `proposed`. Both fields are always there; `bitcoin` stays `null` for a
request that offers only USDT.
Threshold zero still requires a detected amount-matched output. Later replacement, disappearance,
reorg, or confirmation decrease may change `current_sample` but never rewrites first evidence.
A Bitcoin payment counts if it came by the deadline, however long it takes until the server knows
that or until it has its confirmations:

- A look at Electrum shows it that began by the deadline and was answered within two seconds after
  it. Besides its regular looks, the server looks once more right before each deadline.
- Or it is in a block whose time isn't after the deadline. That covers a time in which the server or
  its Electrum server was down.
- Or it has replaced such a payment. One whose fee was raised after the deadline counts like the one
  it replaces, if it spends all the coins of that one and still pays the full amount.

The `observed_at` of the evidence is the time at which the payment counted, never after the deadline.
A payment in time that still waits for its `minimum_confirmations`, at least one, keeps the invoice
from expiring. It shows in `current_sample`, also after the deadline, once the request is
`accepted`: the reader's proof has arrived, or the payment is in a block. Until then the request
stays `proposed`. Without such a payment, `payment_state` is `expired` from two minutes after the
deadline on. That can still change: the server watches the address for a week, and an expired
invoice becomes paid once such a payment has its confirmations. A payment that came late stays late,
however many it gets.
The status route performs no Pubky, Paykit SDK, registry, pricing, or Electrum call.

Marketplace prepare and activate carry one request for every asset the buyer may pay
with, derived from the seller's Paykit setup exactly as Locks invoices are.
`POST /marketplace/payment-requests/prepare` takes a closed body of `creator`, `reader`,
`reference`, `operation_id`, `payment_window_seconds`, optional `description`, `amount`
(a base-unit integer string: sats, cents or millionths, the Locks criterion format) and
`asset` (the denomination: `BTC`, `USD` or `USDT`). The optional `accepted_assets` (a
non-empty, unique subset of `BTC` and `USDT`; order is not significant; `null` and `[]`
are invalid) only narrows. When it is omitted the request offers every asset the seller
has set up: a Bitcoin address from the seller's xpub, and the seller's shared USDT address
when this deployment has `[usdt]`. When present it never adds a rail, and a requested rail
the seller has not set up is absent rather than a refusal. Every combination is supported,
including both assets in one request. USD and USDT are fixed parity (rate `"1"`). Any
pairing that crosses BTC reads the configured BTC/USD feed once at prepare (ten-minute
freshness, as Locks invoices do) and stores it as a fixed conversion in the preparation;
activation never refetches it. The preparation's whole life is fixed on the database clock
when that quote is accepted: `prepare_expires_at` is the acceptance time plus the
preparation TTL (15 minutes by default), whatever happens afterwards. A wait for the
Creator row that outlasts it, including one that also crosses the 15-second request
deadline, commits nothing and answers `503 dependency_timeout`; the exact retry reads the
feed again, so a stale rate is never given a new TTL. A quote is therefore at most the
feed's ten-minute freshness plus the TTL old when it can last be activated. Exact replay of
an already committed preparation still returns it, with its original rate and expiry.
Each payable amount is rounded up to its own endpoint
unit. The `200` response echoes `amount`, `asset`, the offered `accepted_assets`,
`payment_amounts` (per offered asset, in that asset's base units), the fixed `rates`
(payment-asset units per one requested-asset unit; `{}` when none) and
`prepare_expires_at`. Typed refusals: `503 seller_setup_pending` when nothing can be
offered (the message names the rail: Bitcoin, USDT, or both, never a rail this deployment
cannot offer; an omitted filter on a seller with no rail names Bitcoin), `409 asset_unsupported` (the filter asks only for USDT and this
deployment has no `[usdt]` configuration), `400 payment_window_exceeds_cap` (the window is
over `min(payment_window, conversion_payment_window)` when what is offered crosses BTC,
else over `payment_window`; never clamped) and, when the feed is unavailable or stale,
`503 dependency_unavailable`. Changing the amount, asset, window, description or the
filter (omitted counts as different from any list) under the same `operation_id` is
`409 operation_conflict`. `POST /marketplace/payment-requests/activate` takes a closed
`{creator, invoice_id, amount, asset}`; a different amount or asset is `409 total_mismatch`,
and a `reference` of another activated invoice of the Creator is `409 reference_in_use`;
the response echoes `amount`, `asset`, `accepted_assets` and `payment_amounts`. The
buyer can start to pay until a minute before the payment deadline (the request's
`proposal_expires_at`), because a payment counts from when the server first sees it: a
1,800 second window gives 29 minutes to start and a 30 minute payment deadline. A request
that offers only USDT has no Bitcoin address: its settlement is never an Electrum target.
Fixtures captured from the real services over PostgreSQL are under
`docs/fixtures/marketplace-payment-request-prepare-activate/`.

Before anything is stored, prepare checks the two people:

- **The seller.** It reads the seller's Dispatch feed first, which shows whether they have
  removed the server's app. A seller who isn't connected or has to reconnect is
  `409 creator_session_invalid`; one whose Dispatch can't be read or has no room, or whose app
  can't send for now, is `503 creator_session_unavailable`.
- **The buyer.** They need a wallet that takes Paykit requests, which their public Dispatch
  identity shows. Without one it is `409 buyer_wallet_required`; if the identity can't be
  read it is `503 dependency_unavailable`. The app with which the buyer sells on this
  server is no wallet. The buyer doesn't have to have allowed the seller yet: such an order
  waits as `waiting_for_buyer`.

The buyer's wallet doesn't show `reference`. The request carries a payment reference of its
own, 32 hex characters that tell nothing about the order.

Marketplace preparation reserves invoice identity and private payment material but
does not create an active invoice or enqueue publication. Its Creator-scoped
`operation_id` exactly replays the stored preparation when the closed request is
unchanged, conflicts on changed binding, and remains replayable after the
preparation TTL. Activation, void, and business resolution are separate lifecycle
operations. Signed activation starts the bound payment window from the database
clock and atomically enqueues one proposal; exact replay returns its stored result.
Signed void wins only while prepared, never publishes, and never invokes SDK
cancellation. Activate and void serialize on the preparation row. Signed cancellation is
for an activated invoice that isn't paid: a request that hasn't gone out never does, and
one that has is withdrawn. It answers `{"invoice_id","canceled_at"}`, and an exact repeat
returns the stored answer. The address stays watched. A payment that crosses the
cancellation is still reported, while `request_state` stays `canceled`, so that payment is
never settled automatically. Signed resolution
records one immutable `paid_manually`, `refunded`, or `abandoned` business outcome
using database time. Exact outcome replay returns its stored timestamp; a different
outcome conflicts. Resolution never changes payment-request or Bitcoin facts and
never invokes SDK cancellation. Resolving a prepared invoice blocks activation but
still permits void.

Marketplace status uses closed `{"creator","invoice_id"}` input. Prepared and voided
responses keep proposal and payment facts null; active responses project proposal
delivery, canonical SDK request state, producer-owned payment state, business outcome,
and active Bitcoin txid/amount/confirmations. A 0-confirmation replacement may change
the active outpoint, while immutable per-outpoint amount and first-observation evidence
continues to determine `amount_matched` and `paid_on_time`. When an active output is
missing after a reorg, its Bitcoin object remains as evidence, but confirmations are
zero and `amount_matched` and `paid_on_time` are false. `proposal_delivery_state` is
`pending` until the request is with the buyer, `waiting_for_buyer` as long as the buyer
hasn't allowed the seller, then `delivered`, or `failed` if it never went out. A payment is
reported in each of these states. `request_state: null` means no
SDK lifecycle has been projected yet; `proposed` means proposal is projected but
acceptance is not. Neither lag state means rejection or expiry. `payment_state` becomes
`expired` after the inclusive payment deadline passes without the current active
outpoint carrying durable timely amount-match evidence; a late match remains visible
but does not restore eligibility. Exact route-emitted consumer and error fixtures live
under `docs/fixtures/marketplace-payment-request-status/`. Unknown invoices and wrong
Creators return the same `404`.

Marketplace status also echoes `accepted_assets` and `payment_amounts` for every state,
and reports USDT0 on Arbitrum One next to Bitcoin. All orders of a seller share one USDT
address, so only the buyer's payment proof says which transfer paid which order. The account
that made the transfer signs the proof for this buyer and this seller. The server looks the
transfer up on the chain, and the order is paid once Paykit has credited it: the seller's other
apps, such as their Bitkit, take payments to the same address, and Paykit credits each transfer
only once. `usdt_arbitrum` is `null` until the server has found the transfer, again after a reorg
removes it, and if the transfer belongs to something else, see below. Otherwise it carries `tx_hash`,
`observed_amount` (base-unit string), `confirmations`, `amount_matched`, `paid_on_time` and
`finalized`, `not_credited` in the last case, and `payment_address` in the last two:

| The transfer | `confirmations` | `amount_matched` and `paid_on_time` | `paid_asset` |
| --- | --- | --- | --- |
| pays the order, and Paykit hasn't credited it yet | 0 | `true` | `null` |
| is credited to the order | from the chain | `true` | `"USDT"` |
| doesn't pay the order | from the chain | `false` | `null` |

In the last case the money has arrived and the seller has to decide what becomes of it.
`not_credited` says why the transfer doesn't pay the order. It is left out if the transfer is too
small, and otherwise one of:

- `late`: its block came after the payment deadline.
- `request_ended`: the order was canceled or declined before the credit.
- `seller_disconnected`: the seller's app can't credit it. They removed the app, or Paykit couldn't
  rule out in nine tries, which take about 45 minutes, that the transfer has paid for something else.
  A try counts only if the seller's Dispatch answered, and for an old payment also their Homeserver,
  so an outage only delays the credit. An order that isn't paid otherwise can still be canceled
  then, unless Paykit has already issued a receipt for it. It is the same if another seller here
  with the same address tried to credit the transfer, and nobody
  knows how that ended, or if one
  [couldn't be restored in time](#a-database-put-back-to-an-earlier-copy).

A transfer that belongs to something else never pays the order, and nobody has to decide about it.
The order is like one without a payment: `usdt_arbitrum` is `null`, and it can expire or be canceled.
That is so if:

- Paykit has credited the transfer to something else, here or in another app of the seller;
- the seller resolved another Marketplace order with that verified transfer as `paid_manually` or
  `refunded` (so the transfer belongs to that resolved order and never pays another order or
  invoice);
- another seller here with the same address has it;
- Paykit had credited it to an order when that was canceled, and the server didn't know yet: only the
  canceled order shows it, with `request_ended`;
- the server saw it for an order or an invoice on Paykit v0.1;
- the buyer reported it for several orders and it pays none of them: only the first one that the
  server found it for shows it.

One exception: if the seller's app still issued a receipt for this order with a transfer recorded
for another resolved order of the same seller, this order stays unpaid, cannot be canceled, and
shows the transfer without `payment_address` so the seller can decide on it (unless an active
timely Bitcoin payment covers it).

Paykit doesn't say what it has credited a transfer to. So if only another order of the seller got that
answer, every order that the transfer could have paid shows it, also after a cancellation: it can be
the one that Paykit has credited.

A transfer that is shown can still turn out to belong to something else: one that was too late for
one order can pay a later one, and then the first order shows `null`.

`payment_address` is the account that the transfer came from as the chain shows it, `0x` and 40
lower-case hex digits. It is there to help with a refund, only for orders on Paykit v0.2, and left
out in any doubt:

- while the transfer can still be credited to an order here that the buyer reported it for, also
  after the seller has removed the app, because a new one would go on with it;
- if Paykit couldn't rule out that it paid for something else, also after a cancellation.

The server returns nothing by itself, and it doesn't know everything: a transfer that is late or
too small here, or came for an order that has ended, can have paid something that the seller sold
with their Bitkit. So before a refund the seller checks in their wallet that it paid nothing else.
Refund a transfer only once it is `finalized`, and each `tx_hash` at most once: a transfer that was
too late for one order can still pay a later one, which then shows it instead.

Resolving an order with a verified transfer as `refunded` records the transfer here so it does not
pay another order or invoice, and keeps the refunded order unpaid even if the seller's app credits
it. Paykit itself doesn't know about refunds, so if a transfer was not verified here at resolution
time or was refunded outside this record, it can still be credited to another order it fits. Record
each `tx_hash` you refund, and don't deliver an order that shows one of them.

A transfer from more than two hours before the buyer's request isn't shown, because it paid
something else. The time of the block counts, not the time of the credit, so a payment in time stays
`detected` after the deadline until Paykit has credited it. The buyer's proof can also come after
the deadline: the server reads the seller's feed often for one more day, and then once a day. It
looks at a transfer until its block is final, for at most seven days after the payment deadline.
Partial transfers are never added up.

`paid_asset` is `"BTC"` or `"USDT"` for the rail that has paid the order, the earlier one if both
have (Bitcoin by first observation, USDT by the block time), else `null`. The two times come from different
clocks, this server's first sighting of the output and the chain's whole-second block
time, so they order two qualifying payments only approximately: a close race can name
either rail, and Bitcoin wins an exact tie. Consumers that must not depend on the order
should read both rail objects, which stay populated. A second payment on the other rail
leaves both rail objects populated for the consumer to flag; partial payments across rails
are never combined. A request takes one proof of payment. If the buyer reports another payment of
the same order, it isn't credited, and the log says so once (`paykit_order_paid_twice`) without
naming the order. `payment_state` is `confirmed` when either rail has an included
payment, `detected` when a receipt is present with no confirmations, and `expired` once the
deadline has passed with no qualifying payment on either rail. Fixtures captured from the
real services are under `docs/fixtures/marketplace-payment-request-status/`.

Marketplace lifecycle conflicts use recovery-specific `409` codes. `prepare_expired`
requires a new preparation attempt; `lifecycle_terminal` means activation lost to
void or prepared-state resolution and must stop; `invoice_active` means void lost to
activation, so the caller must keep observing the live invoice, or that the request to
cancel can't be withdrawn: it may have gone out through Paykit v0.1, or the Creator's app can't
tell whether it went out; `invoice_not_activated`
means cancellation came before activation, so the caller voids instead; `payment_detected`
means cancellation lost to a timely payment of the full amount, also after a reorg once the
buyer's Receipt was issued, or as long as they may have one for a USDT transfer; `total_mismatch` means the caller amount or asset differs from Paykit Server's authoritative prepared
terms and requires operator attention; `reference_in_use` means another activated invoice
of the Creator already has this `reference`, so the caller voids this one and prepares one
with a `reference` of its own. Exact activation and void replay still return their
stored `200` response. Persisted-state and database-integrity faults fail with
non-retryable `500 internal_error`, not `503 dependency_unavailable`.

`POST /setup/status` is the readiness check for an authenticated Creator. Its closed body is `{"creator":"pubky..."}` with optional `asset: "BTC"`, `"USD"`, or `"USDT"` to check whether approved receiving details can accept that denomination, and optional `accepted_asset: "BTC"` or `"USDT"` to check whether the Creator has approved receiving details for that payment asset (see [Direct USDT0 invoices](#direct-usdt0-invoices)). Every signed route verifies Ed25519 over `b"paykit-http-signature-v1\0" + uppercase_method + b"\0" + exact_query_free_path + b"\0" + exact_raw_body`; there is no body-only fallback. It returns one coarse state from what the server has stored, and reads nothing over the network:

- `ready`: the seller's app is connected and the server holds receiving details for what was asked.
- `setup_required`: the seller is unknown, or has to connect again and the question named an asset, or hasn't shared what was asked for. A seller adds a USDT address by connecting again.
- `reconnect_required`: the server knows the seller, who has to approve it again, for example after removing the app or taking a right from it that it needs. Only a question without an asset gets this answer.
- `unavailable`: the app is approved but hasn't joined yet, the seller's Dispatch has no room for the record of another payment, or the database can't be read. Callers must not turn it into a new authorization flow.

A seller's feed is read often while they have open orders, for one more day after an order that can be paid in USDT, or a week if it is for a lock, and otherwise once a day, so it can take a day until a removed app shows here. The seller can also give the app its rights back in their wallet: the server looks for that every minute, so the status is `ready` again soon after. `prepare` always reads the feed first.

### Setup iframe

`GET /setup/creator-held?creator=pubky...` is a public, server-to-server,
read-only presence lookup. It accepts exactly one canonical `creator` query
parameter and returns only `200 {"held":true}` or `200 {"held":false}`. It needs
no cookie, CORS permission, `return_to`, state, signed service request, Pubky
session validation, or browser flow. Malformed input returns `400`; exhausted
read budget returns `429`; storage failure returns `503`. Neither failure is
reported as `held:false`.

`held` means only that persisted Creator credentials exist. It does not mean
payment readiness or reconnect eligibility. Call signed `POST /setup/status` for
readiness. The endpoint intentionally exposes presence publicly: the previous
public reconnect route already revealed the same fact through its 200/400 result,
while adding credentials would create a new cross-service deployment secret.
Pubky App caches a held answer for 2 minutes, an absent answer for 15 seconds,
coalesces concurrent checks for the same Creator, and does not cache failures.

`GET /setup` is the production Bitkit setup surface. With `creator=pubky...` only that
Creator can approve. If a Creator whom the server already knows approves a link without it,
the page goes on with a link for them. On desktop it renders the
normal secret-bearing Pubky Auth request as a QR code; on touch devices it
offers the same request through a `Continue with Bitkit` deep link. On Android
the link becomes an intent URL naming the Bitkit build for `bitcoin.network`
(`to.bitkit`, `to.bitkit.tnet` or `to.bitkit.dev`), because Pubky Ring also
handles `pubkyauth://` links; signet has no Bitkit build and keeps the plain
link. The QR always carries the plain `pubkyauth://` request, and clicking it
copies that request to the clipboard; in Chromium browsers the embedding iframe
needs `allow="clipboard-write"` for the copy.

The iframe continues polling `POST /setup/{flow_id}/complete`. Completion runs
in a server-owned task, so a dropped poll does not fail the flow: on a touch
device the browser is backgrounded while the Creator approves in Bitkit, and
the next poll after the browser returns reports the outcome. pubky-app applies
the same rule to its Pubky Ring sign-in: the hand-off to the signer app does not
cancel the wait for approval (pubky/pubky-app#1411).

The iframe never sends the auth URL, Creator secret, xpub, or companion payload
through `postMessage`.
There is no manual claim route. Completion posts only
`{ type: "paykit-setup-callback", state }` or the same callback with a coarse
error to the exact caller origin.

As soon as it renders, before its first poll, the page also posts
`{ type: "paykit-setup-ready", state }` once to the same origin. Embedders can keep
the frame hidden until it arrives: an error body (`429 rate_limited`,
`503 unavailable`, a proxy page) never sends it, so it is never shown. It is a
separate type because a `paykit-setup-callback` without `error` means setup
completed. The page on screen may go on with a link for a Creator that the server
knows. If the server can't make one, the page posts the callback with an error.

The link asks the Creator for these things at once, and each answer counts for exactly this
link:

- **A Dispatch approval.** It makes the server one of the Creator's apps, which may sell under
  one label: send and cancel payment requests, receive the answers and send receipts. Paykit
  requires two more rights for that: to mark the payments that the Creator's selling apps
  have credited (`paykit_settlements`), and to read whom the Creator keeps and has blocked on
  their Dispatch (`paykit_contacts`). The server can't change those lists or pay, and never
  receives the Creator's identity key or Bitcoin spending keys.
- **The watch-only Bitcoin account** (`x-bitkit-claim=watch-only-account-v1`), a BIP84
  account xpub for `bitcoin.network`. Orders get their addresses from it.
- **The USDT address on Arbitrum One**, if this deployment has `[usdt]` (then
  `x-bitkit-claim=watch-only-account-v1.usdt-address-v1`). The Creator can leave it out and
  sell for Bitcoin only.

Bitkit signs what it shares as one of the Creator's apps, also when another app, such as Pubky
Ring, approves the server. The Creator has to have approved Bitkit before. See the
[companion contract](docs/bitkit-companion-claim.md) for exact wire bytes.

A link can be approved for five minutes. If it was approved in an app that can't share an
account, it stays open until Bitkit shares one or it expires. A pending setup lives in
memory, so after a restart the Creator scans a new link. Once an approval is stored, the
server finishes joining by itself, also after a restart. Before new orders use a new app or
another account, the server asks its Electrum server for payments to that account. If it doesn't
answer, the setup page goes on waiting and the server tries again.

`GET /setup/reconnect?creator=pubky...&return_to=...&state=...` asks a known Creator for all of
it again. The approval renews the same app, so open requests stay payable. A Creator who removed
the app gets a new one, and so does one whose app this version
[can't read](#persistence-startup-and-upgrades). The server can still answer for the requests of the
old app. It cancels those that nobody has paid. If a Creator approves the new app and shares no
account, they stay disconnected, and the next link is for that same app. A Creator from Paykit v0.1
connects the same way and keeps their Bitcoin account and address counter. A Creator can add a USDT
address at a reconnect; if they leave out one that they shared before, it stays. `asset=USDT` is
refused, because Bitkit shares no USDT address without an account. A rejected or abandoned approval
changes neither the account nor the address.

A Creator who shares another Bitcoin account or USDT address at a reconnect switches to it. Once
the app has the renewed approval and has read its feed to the end, all of this happens at once:

- New orders use the new account or address. An account that the Creator had before goes on with
  its next unused address.
- Prepared orders are voided, and requests that haven't gone out never do.
- Sent requests that name the account or address from before are canceled, and the buyers are
  told. Those that a buyer has accepted, or whose payment has been seen, stay open and are watched
  at their address to the end. So are requests that went out on Paykit v0.1, and those that the
  app can't find in its records although they may have gone out, because no cancellation would
  reach their buyers. If it turns out that one of all these never reached its buyer, it isn't sent
  any more, and ends as soon as no payment for it is seen.

## Deployment model and Creator cardinality

Run exactly **one Paykit Server process** for a deployment. Horizontal replicas and active-active operation are unsupported, because setup flows live in memory and a Creator's app can be open in one process only. PostgreSQL locks and constraints provide concurrency control and crash recovery inside this one-process model, not multi-replica coordination.

The server enforces the one-process rule per database. Before migrating, each
process takes a PostgreSQL session advisory lock on a dedicated connection and
holds it until exit. At startup a process waits up to 60 seconds for the lock,
and for PostgreSQL to accept connections. If another process still holds the
lock, it exits with `another Paykit Server process is using this database`; if
PostgreSQL never answered, with `postgres connection failed`.

Before mutating database startup state (`DeploymentStore::initialize`, legacy
USDT receipt attribution, integrity scans, and post-0030 migrations), opening
business HTTP admission, spawning workers, or opening the Creators' apps, the
server claims a durable monotonic generation lease in `process_ownership`. On a
fresh or pre-0030 database where `process_ownership` does not yet exist,
migrations create the table first and ownership is claimed immediately before
deployment initialization and legacy receipt attribution. Post-claim startup
work (migrations, deployment initialization, legacy receipt attribution,
integrity scans, `Server::build`, and listener bind) runs under continuous
periodic lease renewal and cancels immediately if the lock session drops or is
fenced. After a clean
shutdown, ownership transfers immediately. If the previous holder ended
uncleanly, the replacement fences the old generation and stays in takeover
quarantine until the previous holder finishes draining cleanly and clears its
lease, or until the previous lease expires.

If the lock session ends while serving, for example because PostgreSQL restarted
or failed over, the process immediately revokes HTTP business admission, worker
claims, readiness, and work on the Creators' apps before attempting to retake the
lock (permanent worker loops stay alive while paused and skip claims until
ownership is reconfirmed or shutdown begins). It resumes serving only if it
retakes the advisory lock and PostgreSQL confirms the same unfenced ownership
generation. It stops if another process took or fenced ownership, or if it
can't retake the lock for 20 seconds: because PostgreSQL stays unreachable, or
because it still runs the last query of the old lock session. On lock loss, complete
termination, including active settling work and detached setup completions, is
bounded by one shared deadline of at most `min(shutdown.drain_timeout, 5s)`.
Tasks still running at the deadline are aborted and joined while leaving
durable ownership quarantined until lease expiry rather than clearing ownership
early; the process then exits with an error so its supervisor can restart it on
failure. Assuming `shutdown.drain_timeout >= 5s`, a process cut off from
PostgreSQL closes admission within 10 seconds and completes lock-loss
termination within 35 seconds (`10s + 20s + min(shutdown.drain_timeout, 5s)`),
before its 40-second durable lease (`+ 5s` safety margin) expires and before
PostgreSQL ends the unreachable session after about 50 seconds of TCP
keepalives. Lease-based takeover quarantine assumes bounded scheduling pauses
shorter than that safety margin rather than serializing every concurrent
business database transaction on the singleton `process_ownership` row; blocking
Electrum transport calls in `observer_loop` have their async continuation
cancelled on shutdown (preventing further database writes) and exit with the
process. `Server::run` and `Runtime::new` remain unfenced in-process entry
points for embedded test harnesses; the `paykit-server` binary always runs the
process-locked startup path.

The lock needs a direct PostgreSQL connection or a session-mode pooler. Behind a
transaction- or statement-mode pooler, such as PgBouncer with `pool_mode =
transaction` or `statement`, it fails silently: two processes can land on one
server session, where the lock is re-entrant and both take it, and the unlock can
run on another server session. Behind a session-mode pooler, detecting a dead
holder depends on the pooler's own client keepalives. The lock session sets
`application_name` to `paykit-server process lock`, so this query shows which
client holds it:

```sql
SELECT pid, client_addr, backend_start FROM pg_stat_activity
WHERE application_name = 'paykit-server process lock';
```

Deploy by stopping the old process before starting the new one. Docker Compose
recreation does this for a single-replica service. On Kubernetes, use the
`Recreate` deployment strategy or a single-replica StatefulSet; on Railway,
attach a volume to the service, which makes a deploy stop the old deployment
first. A platform that starts the new deployment and waits for its health check
before stopping the old one cannot complete that deployment, because the new
process never binds its listener while the old one holds the lock: it waits 60
seconds, then exits.

The server can need 4,096 open files, because each buyer whom it has asked in the last three minutes
can keep a connection open. At its start it raises its own limit that far, so only the hard limit of
the container has to be 4,096 or more. The defaults of Docker and systemd are high enough. Otherwise
set `ulimits.nofile` in the Compose file or `LimitNOFILE` in the systemd unit. The event
`paykit_server_open_files` in the log says which limit holds. If that is too low, it is a warning, and
the server starts all the same.

One process may own multiple Creator accounts. Each Creator has independent:

- Paykit app on their Dispatch, with its keys and its state;
- one BIP84 account xpub and hardened account index;
- external-chain address derivation counter;
- encrypted invoices, requests, and payment observations.

Different Creators may use the same numeric child index because their xpubs and derivation sequences are isolated. There is no configured Creator-count limit, but an open app stays in memory; practical cardinality is therefore bounded by process and database capacity.

## Persistence, startup, and upgrades

PostgreSQL holds everything the server knows: the keys and the state of each Creator's app, receiving details, address counters, orders, requests, and payment observations. The [architecture contract](docs/architecture.md#state-ownership) says what else lives on the Creator's Dispatch.

Startup holds a session advisory lock while it applies the migrations that are missing. Before binding HTTP it verifies immutable deployment metadata and authenticates every persisted Creator, invoice payment record, and payment observation. Missing, corrupt, swapped, conflicting, or wrong-key database state aborts startup with a secret-free error.

Immutable deployment values are:

- Bitcoin network;
- Paykit Pubky client ID;
- Paykit app ID (`paykit-server`).

They can't be changed once the database exists; another value needs a deployment of its own.
Trusted service keys are credentials rather than immutable deployment identity.
Adding, removing, or replacing allowlisted keys does not alter persisted replay
identity. During rotation, deploy overlapping
old and new public keys before removing old key. The allowlist is read at startup,
so restart the server after each rotation step: add the new key, switch the signer,
then remove the old key.

A new version takes over the database of the version before it: its first start applies the migrations that are missing. Back up the database before every upgrade. An older version refuses a database that a newer one has migrated.

A new version of Paykit can store the state of the Creators' apps in another form, and then the server
can't go on with the apps that it finds. It starts all the same. Soon after the start the Creators of
these apps show as `reconnect_required`, and once a minute the log says how many there are
(`paykit_seller_apps_unusable`). Until they connect again they get no new orders. A payment in Bitcoin
still counts for the open ones, but no request, Receipt or cancellation goes out and no USDT payment is
credited. To connect again, a Creator first removes the shop's app in Bitkit and then approves a new
one, which goes on with the orders like [any new app](#setup-iframe).

The cryptographic envelope version, domain-separated KDF/AAD labels, and private payload format discriminators remain enforced. They detect unsupported or corrupt bytes; they are not compatibility readers.

### From Paykit v0.1 to v0.2

A server from before Paykit v0.2 has its database moved once, at the first start of this version.
That is one transaction: if anything goes wrong, the database is as before and the last version on
Paykit v0.1 can go on with it. An older one can't: the migrations that it lacks, up to `0030`, come
first and stay.

What becomes of the stored records:

| Before | After |
| --- | --- |
| A Creator | Keeps the Bitcoin account, its address counter and the USDT address, and has to connect again: `reconnect_required`. The secrets of the old connection are deleted. |
| A request that went out, or may have gone out | Stays payable in Bitcoin, and its address is watched as before. The buyer gets no Receipt, and it can't be withdrawn. |
| A request that never went out | Never does: `failed` and `canceled`. |
| A prepared order | Is voided. |
| A USDT transfer that the old version had found | Stays with its order, and is looked at until its block is final. |
| An order in USDT that isn't paid | Can't be paid in USDT any more, because only the old version receives the buyer's proof. |
| A request of a buyer whom the old version couldn't reach at the end | Is open until its order's deadline, because it isn't known whether they had accepted. A payment settles it. |
| What waits for a Creator who has an app of Paykit v0.2 already | Still goes out. Only a server that had both versions has such Creators. |

So let the USDT orders end first, and do the rest in this order:

1. **Have the last version on Paykit v0.1 running**, also without USDT. Its newest migration is
   `0030`, and `SELECT MAX(version) FROM _sqlx_migrations` tells which one the database has.
2. **Stop new USDT orders.** On the old server set `new_invoices = false` in `[usdt]` and restart it.
   Keep it running until the last USDT order can't be paid any more, as
   [Direct USDT0 invoices](#direct-usdt0-invoices) describes, and then for one more day, in which it
   still takes proofs that arrive late.
3. **Look for old USDT payments that the old server still has to judge.** On its database, this has
   to give `0`:

   ```sql
   SELECT count(*) FROM invoices
   WHERE usdt_credit_reconcile AND NOT EXISTS (
       SELECT 1 FROM payment_request_lifecycles request
       WHERE request.invoice_id = invoices.id AND request.proposal_recorded_at IS NOT NULL
   );
   ```

   These are Locks invoices from before migration `0023`. The old server judges them once it can read
   their Creator's requests, and the new one never can. If some are left, have their Creator connect
   again on the old server. Otherwise a drain of their lock may never end.
4. **Stop the old server** and wait until it has exited.
5. **Back up the database**, see [Backup and recovery](#backup-and-recovery). The master key stays
   the same.
6. **Start the new version** with the same database, master key and config file.
   If there are still open USDT orders, it stops with their number and hasn't moved the database:
   `4 open orders can no longer be paid in USDT after this upgrade`. Then either start the old
   version again and wait, or let them go: start the new one with `PAYKIT_OPEN_USDT_ORDERS` set to at
   least this number. A USDT payment for one of these orders then shows only in the Creator's wallet.
   To know the number in advance, start the new version on a copy of the database without network
   access.

   An order counts until one day after its deadline, unless it was paid in time, its buyer has
   declined, or it is resolved as `paid_manually` or `refunded`. A transfer that doesn't pay it
   changes nothing. However long ago its deadline was, an unpaid order also counts if its buyer has
   sent a proof, or may have sent one because the old server couldn't reach them at the end. Every
   open Locks invoice of a Creator with a USDT address counts, also when its Reader means to pay in
   Bitcoin, which stays possible.
7. **Check** that `GET /health/ready` answers `200`, and that signed `POST /setup/status` without an
   asset says `reconnect_required` for a Creator you know. Remove `PAYKIT_OPEN_USDT_ORDERS`: it has
   no effect any more.
8. **Have every Creator connect again**, with a Bitkit version that has Paykit v0.2. Until then their
   new orders are refused.
9. **Allow USDT again** by removing `new_invoices = false` and restarting. If you didn't wait as long
   as step 2 says, wait until two hours after the last USDT order, paid or not, could be paid. Until
   then a buyer could name a transfer for it in the proof for a new order.

Once the new version has started, the old one refuses the database with `postgres migration failed`.
Don't go back by restoring the backup: it knows nothing of the addresses given out and the payments
seen since.

### A database put back to an earlier copy

A copy of the database is older than what the Creators' apps have done since: requests went out,
addresses were given out, buyers paid. So the server has to be told that the database was put back.
It then restores each Creator's app before it goes on with it.

1. **Stop the old server** for good. Nothing else may go on with this database, or with another copy
   of it.
2. **Put the database back**, to the latest moment you can. The master key and the config file stay
   the same.
3. **Start the server with `PAYKIT_DATABASE_RESTORED_AT`** set to a time after step 2 and before this
   start, such as `2027-01-31T18:00:00Z`. Write the time down as it is: a command that gives another
   one at every start would restore everybody again. If the time is in the future or can't be read,
   the server doesn't start and changes nothing. If the server has already run on this copy without
   it, stop it and take a time after that.
4. **Wait until every Creator is restored.** The log says at the start how many there are
   (`paykit_database_restored`), then `paykit_seller_restored` for each of them, and once a minute
   how many still wait (`paykit_sellers_not_restored`). One who waits, because their Dispatch or the
   Electrum server doesn't answer, can't get new orders until then. They hold up nobody else, except
   the USDT payments of a Creator with the same address, see below. One whose app can't go on has to
   connect again.
5. **Remove `PAYKIT_DATABASE_RESTORED_AT`.** A further start with the same time restores nobody
   again. The next time that the database is put back needs a time of its own.

What becomes of the orders:

| In the copy | After |
| --- | --- |
| A request that went out | Goes on. The server reads again what the buyer has answered since. It finds a payment on the chain. For the Shop that counts as in time only if the server first sees it before the deadline, and for Locks also if its block is from before the deadline, as after any other downtime. |
| A request that hadn't gone out | Doesn't go out any more. If it did after the copy was made, the server finds it in the Creator's app and goes on with it, but its `proposal_delivery_state` stays `pending` until the buyer answers. Otherwise the order ends. |
| A prepared order | Is voided. |
| A USDT payment that isn't credited yet | Waits for every other Creator with the same USDT address to be restored: only their app knows whether the transfer has paid them since the copy. Until then the order stays `detected`, and can't expire or be canceled. If one of them still isn't restored one day after its payment deadline, the order stays unpaid and shows the transfer with `seller_disconnected`, so the seller decides. A Creator who has removed the shop's app, or took this address only after the copy, isn't waited for. If the copy is more than three weeks old, and such an order is paid after the restore, ask the other Creators with the address whether the transfer in `tx_hash` was for something of theirs, before the order is delivered: Paykit may have moved that payment to their Homeserver, where the server reads of it only later. |
| The next address of a Creator | Is 20 after the last one that the copy, a request in the Creator's app or a payment on the chain knows, so no two orders share one. |

What the copy doesn't have stays lost:

- **An order from after the copy.** The server answers `404` for it. If its request went out, the
  buyer can still pay it: the money reaches the Creator, but no order shows it and the buyer gets no
  Receipt. A reader who paid for a lock like this sees it as pending until the deadline. It never
  opens by itself, and to buy it again is to pay twice. So tell the Creators concerned: they can see
  the payment in their wallet, and refund it or send the content some other way. A USDT transfer
  that Paykit has credited to it pays no other order. `requests_without_order` in
  `paykit_seller_restored` says how many requests of a Creator have no order here, but the log names
  no Creator. Whose they are shows in the orders for which Locks or the shop now gets a `404`. A
  service that prepares and activates such an order again makes a new one, and its buyer gets a
  second request.
- **A Creator who connected after the copy** connects again. First they remove the shop's app in
  Bitkit. The server then looks on the chain which addresses of their account were paid, and their
  new orders go on 20 after the last one. It looks no further than 1,000 unpaid ones in a row. And
  it knows nothing of a lost request that nobody has paid: a payment for it that comes later can
  count for a new order with the same address.
- **A Creator who was connecting when the copy was made** is connected once the server runs again.
  If their app can't go on from the copy, no setup link can be made for them. They remove the shop's
  app in Bitkit and connect again.
- **Another account or USDT address** that a Creator has given since. New orders name the earlier
  one until they connect again.

So keep the copies young: archive the write-ahead log continuously, and the database can be put back
to minutes before the loss. A copy from before the move to Paykit v0.2 can't be restored like this.

## Configuration and secrets

Copy [`config/paykit-server.example.toml`](config/paykit-server.example.toml) to an operator-controlled path. The TOML schema is closed: unknown sections and keys are rejected. Durations are strings such as `"10s"` and `"5m"`.

A file from a server on Paykit v0.1 still loads: the keys that only that version used have no
effect, and the server names each of them in a warning when it starts.

Configuration rollout is explicit: replace legacy
`locks.trusted_public_key = "pubky..."` with non-empty
`signed_services.trusted_public_keys = ["pubky..."]`. Legacy key is rejected;
there is no compatibility alias that could create two authorities.

Required environment variables:

- `PAYKIT_CONFIG` — path to the TOML file;
- `PAYKIT_DATABASE_URL` — PostgreSQL connection URL;
- `PAYKIT_MASTER_KEY` — unpadded base64url encoding of exactly 32 bytes.

`PAYKIT_OPEN_USDT_ORDERS` counts only [when a database leaves Paykit v0.1](#from-paykit-v01-to-v02).

`PAYKIT_DATABASE_RESTORED_AT` is only for a start with
[a database put back to an earlier copy](#a-database-put-back-to-an-earlier-copy).

Do not put database credentials or the master key in TOML, logs, shell history, or source control. Effective-config debug output redacts secret values.

Production logging allowlists only the `paykit_server` target at INFO and above. Dependency targets are disabled because upstream diagnostics may contain identities, URLs, or response text.

`POST /invoices` and the Locks-facing `POST /payment-requests/status`,
`POST /connections/status`, and `POST /setup/status` polls emit one coarse
outcome event for each request reaching the application, including admission
rejections. Completed-event fields are HTTP status, elapsed milliseconds, a
closed failure class, and an opaque request ID. Status events also carry a closed
`payment_request_status`, `connection_status`, or `setup_status` operation
label. A request cancelled or unwound before producing a response emits the
same event with failure class `cancelled`, no fabricated HTTP status, and no
response header. Expected status-poll outcomes, including typed dependency
failures and ordinary cancellation, remain DEBUG-only; an unclassified server
error or handler panic is WARN to avoid outage-driven INFO/WARN log storms.
Failures inside these request flows also emit one WARN event at the narrowest
known source. Its closed fields are `operation`, `stage`, `category`, and the
same opaque request ID returned in `X-Request-ID`; raw errors, identities, keys,
signatures, bodies, and URLs are excluded. Outer error mappings are fallback
sites only, so one request emits at most one source-failure warning. When a
source warning was emitted, the coarse completion event remains DEBUG-only.
Locks may supply `X-Request-ID` only as a canonical UUIDv4; other values are ignored
without being echoed or logged, and Paykit Server generates a replacement UUIDv4.
Successful outcomes remain DEBUG-only. A `503` produced by a reverse proxy before the
request reaches Paykit Server cannot produce this application event and must be
diagnosed from proxy telemetry.

`setup.log_authorization_url` defaults to `false` and must remain false for
production. When explicitly enabled in a local test setup, each
new setup flow emits one labeled authorization URL log line for operator
retrieval. The URL is a bearer secret; the local operator owns access to and
retention of those logs.

`rate_limits.setup_per_ip_per_minute` applies to `GET /setup` and
`GET /setup/reconnect` per client IP. With the default `http.trusted_proxy_hops = 0`
that IP is the TCP peer and `X-Forwarded-For` is ignored. Behind a reverse proxy or
load balancer the TCP peer is the proxy, so every client shares one setup bucket.
Set `http.trusted_proxy_hops` to the exact number of proxies in front of the server
that each append one `X-Forwarded-For` entry; the server then uses the entry that
many positions from the right across all header lines, and falls back to the TCP
peer when that entry is missing or not an IP address. Entries further left are
client-supplied and are never used. A value larger than the real proxy count
selects a client-supplied entry, so any client can choose its own bucket and bypass
the limit; only set it when the listener is reachable exclusively through those
proxies. A smaller value keys clients by a proxy address. Values above 8 are rejected.

`rate_limits.creator_held_per_ip_per_minute` is a separate fixed-window budget
for `GET /setup/creator-held`; reads consume neither setup/reconnect starts nor
`max_pending_setup_flows`. Its default is 600/minute (10/second aggregate), sized
for many distinct Creators behind one App-server IP after the caching and
coalescing above. It uses the same trusted-proxy client-IP calculation, so all
requests resolved to one proxy or App-server IP share this read budget. Operators
must size it for aggregate traffic, not per Creator. A refusal returns `429` with
`Retry-After: 60`.

The parser rejects the retired `[inbox]` section. The executable exposes no payer
inbox API or worker, and the baseline schema contains no payer inbox tables.

`paykit.network = "testnet"` selects the pinned Pubky client's fixed **local** testnet configuration, including the AUTH relay at `http://127.0.0.1:15412/inbox`. It requires the Pubky static testnet on localhost; it is not a hosted public testnet. Native emulators must be able to reach that loopback relay (for example, with Android port reversal). `paykit.network = "mainnet"` uses normal Pkarr/homeserver resolution and the default Pubky AUTH relay. Bitcoin network and Electrum endpoint are configured separately and must agree.

`setup.auth_relay` optionally replaces that network's AUTH relay for setup and reconnect approvals. It must be an absolute `https` inbox URL, or `http` on `localhost`, `127.0.0.1` or `[::1]`, with no credentials, query or fragment. The setup URL carries the relay, and Bitkit posts the approval to whichever relay the URL names, so the relay must be reachable from the approving phone. Pkarr and homeserver resolution still follow `paykit.network`.

The executable consumes only keys shown in the example. Paykit relay/homeserver URL keys under `[paykit]` are not accepted.

`paykit.client_id` is required and must be exactly `"app.paykit.server"`. It is an
immutable deployment invariant, not an optional label. Missing configuration
fails with the direct error `paykit.client_id is required`.

## Running

With configuration and secrets supplied by an operator-controlled secret manager:

```bash
cargo run -p paykit-server -- --check-config
cargo run -p paykit-server
```

`--check-config` validates the complete TOML, required environment values,
SQLx-supported database URL options, HTTP bind-address syntax, and exact
Electrum endpoint shape including TLS server-name validity,
prints only `configuration valid`, then exits before PostgreSQL connection,
migration, network construction, or HTTP bind. Run it against the exact staged
config and environment before restarting a deployment.

For systemd deployments, gate startup and bound invalid-config restart storms:

```ini
[Unit]
StartLimitIntervalSec=60
StartLimitBurst=3

[Service]
ExecStartPre=/usr/local/bin/paykit-server --check-config
ExecStart=/usr/local/bin/paykit-server
Restart=on-failure
RestartSec=5s
```

Both commands must receive the same `PAYKIT_CONFIG`, `PAYKIT_DATABASE_URL`, and
`PAYKIT_MASTER_KEY` environment. Adjust executable path to deployment layout.

Startup fails before bind if configuration, secrets, PostgreSQL, migrations, authenticated persisted state, or immutable deployment values are invalid. Electrum need not be reachable at construction time; its worker reports degraded health and retries.

### Image for local Compose projects

`Dockerfile.local` builds the server alone, from the sources that `Cargo.lock` pins, as an
unprivileged image that listens on port 3001. It needs no named build contexts, and ignores them if
a project still passes some.

## Health, readiness, metrics, and shutdown

- `GET /health/live` returns `200` with `{ "status": "live" }` while the process serves; it performs no dependency check.
- `GET /health/ready` reports `postgres`, `electrum`, `paykit_delivery`, and `outbox` states. Overall `ready` and `degraded` return `200`; `not_ready` returns `503`.
- PostgreSQL loss is `not_ready`. Electrum trouble is `degraded`, and so is it if the orders that wait to go out can't be looked up, which both `paykit_delivery` and `outbox` show.
- Trouble with a single Creator, such as an unreachable Dispatch or a removed app, doesn't show here but in `POST /setup/status` and on their orders. The log says once when the feed of a Creator with open orders can't be read for some time (`paykit_seller_feed_unreadable`), and when it can again (`paykit_seller_feed_readable`), without naming them.
- A Dispatch keeps a limited number of payments for each Creator. Once theirs has no room for another record, they get no new orders (`paykit_seller_dispatch_full`), and `paykit_sellers_without_room` in the metrics counts them. Whoever runs that Dispatch can give the account more room. New orders are taken again as soon as an open one gets through or the Creator connects again, and otherwise ten minutes after the last refusal (`paykit_seller_dispatch_tried_again`). What the open orders wait for is tried again by itself.
- `GET /metrics` exports identifier-free Prometheus/OpenMetrics data.

Health and metrics do not expose Creator/reader identities, addresses, URLs,
payloads, signatures, credentials, or protocol correlations. Normal production
logs have the same boundary. The sole exception is the authorization-URL event described above,
which has to be enabled. Policy rate limiting returns
`429`; exhausted runtime admission returns `503` with `Retry-After: 1`.

Setup completion emits secret-free structured events with
`event="paykit_setup_completion"` and closed `stage`, `outcome`, and `class`
fields. The stages are `link_create` and `seller_connect`. These events intentionally omit flow IDs,
Creator identities, authorization and relay URLs, xpubs, payloads, and raw error text; correlate
them by timestamp and request access logs. Pubky's URL-bearing AUTH relay targets are disabled at
every log level.

On SIGTERM or SIGINT, readiness changes first, normal admission and new worker claims stop, and admitted work drains for at most `shutdown.drain_timeout` while the lock supervisor continues renewing the durable ownership lease (supporting `shutdown.drain_timeout` longer than the initial 40-second lease TTL). If process-lock ownership is already suspended when shutdown arrives or is lost at any point during graceful drain, the server immediately escalates to bounded lock-loss termination (`min(shutdown.drain_timeout, 5s)`) and leaves durable ownership quarantined until lease expiry. Remaining work is cancelled at the deadline, except what is under way on a Creator's app, because it can be a request going out: during clean shutdown (while this process still holds the database process lock) it is awaited past the deadline before ownership and the advisory lock are released. On database process-lock loss, active settling work gets up to `min(shutdown.drain_timeout, 5s)` to finish cleanly; if it outlives that deadline, its tasks are aborted and joined so termination stays bounded, and durable ownership is left quarantined until lease expiry. After a restart the server looks in the Creator's app whether a request that was just going out did; pending memory-only setup flows are lost.

## Invoice and delivery semantics

A successful new invoice transaction atomically allocates an address and persists the invoice with its complete Payment Request. The terms name that invoice's address in `payment_endpoints`. The request goes out right away. Exact replay preserves the address and complete terms; conflicting replay is rejected. Concurrent invoices for the same Reader receive distinct addresses.

A request goes out at most once. The server saves that it is sending it before it hands it to the
Creator's app, and after a crash it looks in the app for a request with the same payment reference
before it sends one. If a new app of the Creator can't tell whether the request of an order that can
be paid in USDT went out, it isn't sent again. Without a payment the order then ends like any other.
A Reader who hasn't allowed the Creator yet keeps the request waiting. The Creator's Bitkit adds the
Readers of their locks to the contacts, this server can't.

The invoice API returns after durable intent commit. It does not wait for the request to go out.

The rest of this section is about Locks invoices. For Marketplace orders see `prepare` above.

A Reader needs a wallet: an app in their signed identity document whose certificate gives it the
right to pay. The Creator's app on this server doesn't count as one. A Reader without a wallet gets
`503` `reader_setup_pending`, with the safe message `reader wallet setup needed` and no
`Retry-After` header. If none of their apps may pay, the answer is a terminal `409`
`reader_not_payable`. A Homeserver that can't be read returns `503` `reader_registry_unavailable`,
an identity document that isn't the Reader's own or can't be verified `502`
`reader_registry_malformed`, and a request that takes longer than 15 seconds `503`
`dependency_timeout`. Invalid Reader identifiers return `400` `invalid_request`.
These failures occur before an address is allocated or anything is stored. Exact
replay is checked first and returns its existing invoice without looking for a wallet.

Locks caller policy is code-specific, not status-class-wide. Its backend may
retry `reader_setup_pending` and `reader_registry_malformed` only within the
original fixed 10-minute invoice-admission deadline; retries must never extend
that deadline. `reader_not_payable` is terminal. For a Marketplace order the code is
`409` `buyer_wallet_required`: Marketplace UI must surface `Reader wallet setup needed`
immediately and provide an explicit wallet-setup or user retry action instead of
rendering generic `Paykit unavailable`. This UI mapping is a required
Marketplace-repository follow-up; it is not implemented here.
Each Payment Request names its own destination, and nothing else can replace it.

## Bitcoin settlement semantics

Each invoice accepting Bitcoin receives a unique BIP84 external-chain address. Observation uses the configured `bdk_electrum` adapter and persists complete validated batches atomically.

- Outputs are evaluated independently; split or multi-output payments are not aggregated.
- A single amount-matched output is sufficient for the factual amount match.
- An underpaying output remains a replaceable factual underpayment at every confirmation depth.
- A one-confirmation amount-matched output is frozen against replacement while monitoring continues.
- At six confirmations, an amount-matched output becomes final with stored/reported confirmation count exactly `6`, and Bitcoin monitoring for that invoice stops.
- Overpayment is factual but has no credit/refund workflow.
- Reorg handling is supported before finality; uncommon repair after six-confirmation finality is unsupported.

The server has no Bitcoin spending keys and cannot spend, refund, or create change.

`POST /transactions/status` exposes only the persisted Bitcoin observation without request lifecycle details. USDT payments do not populate this Bitcoin-only response. Its closed `status` vocabulary is `undetected`, `detected`, and
`confirmed`; Payment Request lifecycle never changes those labels.

`POST /payment-requests/status` is the canonical Locks lifecycle contract. It
exposes request lifecycle, payment state and invoice timestamps, with independent
`bitcoin` and `usdt_arbitrum` observations. Each is `null` when no current payment
is observed on that rail. An observation includes `confirmations`, `amount_matched`
and `paid_on_time`; the last requires a full payment within the inclusive invoice
payment window. Arbitrum additionally reports `finalized` from the verified
canonical receipt and the RPC finalized block. Amounts and confirmation counts
are never combined across rails.

A request is `accepted` once the Reader's proof of payment has arrived, or once a full payment
that came in time is in a block, with or without a proof. Until two minutes after the payment
deadline a request without either stays `proposed`, because a payment in time can still show up, also
after a drain has withdrawn the request. If one shows up only later, `proposal_expired` and `expired`
change to `accepted` and `confirmed`, so Locks can ask again. What the Reader declined stays `rejected`. What the Creator's side
withdrew for another reason, or before it went out, stays `canceled`.

In USDT, an invoice is paid once Paykit has credited the transfer to it. Until then
`usdt_arbitrum` shows `confirmations: 0`, and `payment_state` is `detected`. A transfer that is
too late, or that Paykit can't credit to this invoice, has `paid_on_time: false`: it may have paid
for something else. The payment doesn't become `expired` while a transfer in time waits for its
credit, which an outage of the Creator's Dispatch delays, or while the server can't find the transfer
that a proof names, for up to a day after the deadline. A drain waits as long.

`payment_state: confirmed` means a payment is included in a block, not that it
meets Locks' settlement policy. Locks must check the request lifecycle, then
choose a qualifying observation (`amount_matched` and `paid_on_time`) and apply
its Bitcoin confirmation or Arbitrum finality policy to that observation. A large
Arbitrum L2 block count does not substitute for Bitcoin confirmations or Arbitrum
finality. When both assets are paid, both observations remain available.

Deploy this contract together with the matching Locks consumer.

The answer comes from the server's own records, which its workers keep up to date from the Creator's
Dispatch feed and the chain. A Creator who has to connect again therefore still gets one. Exact
terminal response fixtures for Locks are published under `docs/fixtures/payment-request-status/`.

## Payer, proof, and receipt exclusions

The server receives and stores the Reader's answers, proofs and cancellations from the seller's Dispatch feed. It exposes no payer inbox or proof-submission API. Direct invoice-address observation remains the only Bitcoin payment-attribution input; Paykit Server never decides Locks access.

Paykit Server checks each
Bitcoin proof against its own record of the order, its buyer and its seller, and sends the
Receipt once the order is paid. An order that is paid before its request goes out isn't asked for,
unless the payment is undone. A request that is paid in time without a proof, as from another
wallet, is reported as `accepted`. The server takes it back at the payment's first
confirmation, so that nobody pays it again. It isn't reported as `canceled`, and a proof that
comes later still gets its Receipt.

## Retention and data lifecycle

There is no payload-retention or pruning contract and no retention worker. Operators must treat encrypted Creator, app, invoice, request, internal relay, and payment observation records as retained. Any deletion policy requires a separate product and migration decision.

### Seller app state

`seller_apps` and `seller_app_state` hold the state of each seller's Paykit v0.2
app. Every key and value is encrypted with the
deployment master key and bound to its row, app and Creator.

`seller_apps` also keeps, encrypted in the same way, the Pubky grant that Bitkit
sends after an approval and the secret key that it names. It takes only a grant
that the seller has signed. With both, the server moves the seller's finished
payments to their own Homeserver, into the folders that its setup link asks for. It
does so a step at a time, while nothing else needs the app. Without the grant, or
while the Homeserver is away, the payments stay in `seller_app_state`. Once five tries
in a row have failed for a seller, the log says so (`paykit_seller_history_failed`), and
again when one works (`paykit_seller_history_works`). Five tries take about five hours, or
a few minutes while an order waits for a payment that is in these folders. Neither line
names the seller, and neither needs anything from the operator.
The grant of a later approval replaces the one before, and both the grant and its key
are deleted when the seller removes the app.

This state contains private keys and messages, and Paykit deletes parts of it on
purpose. In PostgreSQL a deleted or replaced row stays on disk until vacuum removes
it, and longer in the write-ahead log and in backups. A deployment must therefore:

- keep `PAYKIT_MASTER_KEY` out of the database and out of every database backup;
- leave autovacuum on. The table's own settings make it run after about 100
  deleted or replaced rows;
- delete log archives and backups after a fixed, short time.

These rules limit the exposure, but they are not deletion in the strict sense of
the Pubky Dispatch specification: whoever gets both the database files and the
master key can still read old encrypted rows.

An open app keeps its whole state in memory, decrypted. Measured with up to 30 paid
requests, that is about 35 kB for each. Extrapolated, a Creator with 1,000 paid
requests takes about 35 MB. There is no upper limit: Paykit v0.2 keeps the record of
every request, so the memory and the time to open an app grow with the Creator's orders.

### Backup and recovery

Back up the whole PostgreSQL database as one consistent snapshot. It holds everything that the
server knows, also the keys and the state of the Creators' apps.

Keep the matching `PAYKIT_MASTER_KEY` recoverable in the deployment secret store,
separately from database dumps. The database alone cannot decrypt its records.
Also retain the deployment configuration and exact server release/commit and
`Cargo.lock`: reading the state of the apps depends on the pinned Paykit version. Restrict
access to backup files and never include credentials in logs or support bundles.

Test recovery into a separate database with the original release, key, and
deployment configuration. Block outbound network access and do not direct Locks
traffic to the test instance: a running server starts delivery workers. Startup
checks deployment invariants and authenticates the Creators' and the payments' encrypted
records before binding. `--check-config` alone does not read or
verify stored data. Confirm record counts and address counters as well;
successful startup does not prove the backup is complete.

For a live recovery, stop the old instance before starting its replacement.
Do not reset a database or generate a new master key to bypass a decode or
integrity failure; retain the original data and investigate with its matching
release. Never just start the server with an older snapshot: addresses were given out, orders
paid and requests sent since, and it would do some of that again. Follow
[A database put back to an earlier copy](#a-database-put-back-to-an-earlier-copy).

## Known limitations

- One process only; no replicas or active-active deployment. A second process on the same database exits at startup.
- One Electrum endpoint; no failover pool.
- `tcp://` Electrum has no transport authentication; use a CA-valid `ssl://` endpoint for production.
- No configured Creator-count bound.
- One xpub/account index per Creator at a time; no master-key or immutable-invariant rotation.
- BTC and optional direct USDT0 on Arbitrum One, with fixed denomination conversion; no bridging or asset swaps.
- No public payer inbox or proof-submission API.
- Only the apps that the seller has at that time can read a buyer's USDT proof. If the seller
  removes the server's app before it has read the proof, the order shows no payment until the
  seller's Bitkit has read it.
- A Reader who pays for a lock in USDT at the moment the Creator changes their payout gets no access
  by itself.
- If two sellers of a deployment have the same USDT address, a transfer that fits an open order of
  one of them never pays an order of the other.
- The rate of a converted order can be up to 15 minutes older than its payment window: it is
  fixed when the order is prepared, and the window opens with the activation.
- No spending custody, refunds, credits, or change.
- No output aggregation: only a single payment that reaches the amount pays an order. No
  deep-reorg repair after finality.
- Every prepared order that can be paid in Bitcoin uses up an address, paid or not. Bitkit
  looks for payments up to 1,000 addresses past the last one it knows, so after about 1,000
  unpaid orders in a row a seller's Bitkit no longer shows new payments. The server still
  observes them.
- No retention/pruning contract.
- End-to-end tests run against a local Pubky testnet and a scripted Dispatch, not a remote production homeserver or the complete Bitkit user-approval journey.
- Live Electrum evidence proves one exact mainnet Fulcrum snapshot over plaintext protocol; it is not a production TLS endorsement.

## Direct USDT0 invoices

Enable `[usdt]` with `rpc_url` in the operator config to request optional USDT
sharing and verify Arbitrum One receipts. Without it, the service requests only
Bitcoin receiving details and rejects new USDT invoices. RPC credentials stay on
the server. A standard Arbitrum JSON-RPC endpoint must support `eth_chainId`,
`eth_getTransactionReceipt`, `eth_getBlockByNumber` (including `finalized`) and
`eth_blockNumber`; archive history scanning is unnecessary.

Removing `[usdt]` also stops the observation of open USDT invoices. To stop only new
ones, for example before maintenance, set `new_invoices = false` in `[usdt]` and restart.
New invoices are then answered as without `[usdt]`: they offer only Bitcoin, a lock priced
in USDT is `400 invalid_request`, and a Marketplace request that accepts only USDT is
`409 asset_unsupported`. Open invoices, repeated calls for them, setup and setup status go
on as before.

Before work that ends the observation of USDT invoices, turn new ones off early enough for
the open ones to finish. How long one can still be paid depends on the call that made it:

- `POST /invoices`: at most `paykit.conversion_payment_window` after its creation if it
  converts to or from BTC, else at most `paykit.payment_window`.
- `POST /marketplace/payment-requests/prepare`: as long, but counted from the activation,
  which can come up to `paykit.marketplace_prepare_ttl` later.
- `POST /v2/invoices`: until the `deadline` in the call. Nothing limits how late that is.

So restart with `new_invoices = false` and keep `[usdt]` for at least `paykit.payment_window`
plus `paykit.marketplace_prepare_ttl`. Also keep it until the latest `POST /v2/invoices`
deadline has passed. After the restart that date no longer changes:

```sql
SELECT max(deadline) FROM invoice_provider_v2 WHERE asset = 'USDT';
```

Leave a week more for proofs that arrive late.

With `[usdt]`, every setup link also asks for the seller's USDT address, see
[Setup iframe](#setup-iframe).
Signed `POST /setup/status` accepts two optional fields that answer different
questions and return the same `{status}` response:

- `asset: "BTC"`, `"USD"`, or `"USDT"` is the price denomination. It is `ready`
  when the Creator has any usable receiving detail (a Bitcoin account, or a USDT
  address on a deployment with `[usdt]`), because Locks can convert the
  denomination to whatever rail the Creator approved. `asset: "USDT"` additionally
  requires `[usdt]` to be configured. Locks should check the selected asset
  before publishing a priced lock. `POST /v2/invoices` doesn't convert: for a price in
  `USDT` there, `accepted_asset: "USDT"` shows whether the Creator can be paid.
- `accepted_asset: "BTC"` or `"USDT"` is the payment asset. It is `ready` only when
  the Creator has approved receiving details for that asset: `BTC` needs the
  Bitcoin account and `USDT` needs the `usdt-address-v1` address, on a deployment
  with `[usdt]` configured. A Bitcoin-only Creator who left the USDT address out
  gets `setup_required` for `accepted_asset: "USDT"`, and a reconnect that adds
  the address makes it `ready`. `USD` is a denomination, not a payment asset, and
  any other value is `400 invalid_request`. An explicit `"accepted_asset": null`
  is not an omission: it is also `400 invalid_request`, answered before any
  authority or receiving check.

When both fields are sent, the answer is `ready` only if both checks pass, and
`setup_required` otherwise. A receiving-detail read that times out or fails is
`unavailable`. Omitting both checks Pubky/Paykit
authority only. Authority is always checked first, so a Creator whose authority is
`setup_required` or `unavailable` gets that answer whatever the assets.

Payment criteria use integer units: satoshis for `BTC`, cents for `USD`, and
millionths for `USDT`. For example, `asset: "USD", amount: "500"` requests $5.
Each request includes every enabled receiving option approved by the creator: a
unique Bitcoin address and/or the shared Arbitrum address, chain 42161, and token
`0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9`. A payer with both options can choose
either; this changes the payment asset, not the requested value. A request from
`POST /v2/invoices` includes only the option for the asset of its price.

BTC conversions use Bitkit's feed, `https://rates.bitkit.to/api/fx/rates/btc`,
unless `[exchange_rate]` names another source. Its `url` must be `https` without
credentials, query or fragment, and requests to it follow no redirects. `format`
selects the response shape:

- `"blocktank"` (the default) reads any source serving Blocktank's `tickers` JSON.
  The response must hold exactly one ticker with base `BTC` and quote `USD`.
- `"coinbase-exchange"` reads Coinbase Exchange's BTC-USD ticker, such as
  `https://api.exchange.coinbase.com/products/BTC-USD/ticker`, using its `price`
  and last-trade `time`. That body doesn't name its product, so the URL path must
  be exactly `/products/BTC-USD/ticker`; any other path is refused at startup. The
  host may differ, for example a proxy that serves the same ticker.

Either way, the price must be a positive decimal of at most 18 digits, timestamped
within the past ten minutes and at most five seconds ahead of this server's
clock, which allows for a slightly slow clock.
USD and USDT use fixed 1:1 parity. Published rates are payment-asset units per
requested unit; reciprocal BTC rates round half-even to 18 decimal places. The
required payment rounds up to whole satoshis or millionths of USDT. Fees are
additional. The exact published rates and both destinations are encrypted with
the invoice and reused for delivery, replay, restart, and settlement verification.
The server does not reprice a received payment at the current market rate.

`paykit.conversion_payment_window` defaults to `"1h"` for invoices offering BTC
conversion, capped by `paykit.payment_window`. Same-asset and USD/USDT-only
invoices retain the ordinary configured window, and those of `POST /v2/invoices` have the
deadline of their call. A payment for a lock can be started until the
deadline, at the published rates. One for an order of the Shop has to start a minute before it; a
window below two minutes keeps half of it. `paykit.proposal_acceptance_window` has no effect any more, and a
configuration that still sets it starts the server. Unavailable or stale market
rates prevent creation of a new BTC conversion quote, but do not block exact
invoice replay, settlement, or payments that need no BTC rate.

Either full, timely payment can satisfy the invoice. Partial payments are not
combined across assets. Reconciliation on one chain cannot erase a qualifying
payment on the other; reorgs recompute the result from both observations.

All invoices and orders of a Creator share one USDT address, so only the Reader's
`erc20-transfer-eip712` proof says which transfer paid which invoice. The account that made the
transfer signs it for this Reader and this Creator. The server reads the proof from the Creator's
Dispatch feed and checks the signature, the successful canonical receipt, the exact token, the
recipient and the receipt-relative Transfer event. A transfer that covers the full amount and
whose block came within the invoice window pays the invoice as soon as Paykit has credited it.
Paykit credits each transfer once, for all apps of the Creator, so one transfer pays one invoice
or one order. Split payments are not aggregated. Underpayments and late payments remain received
funds but do not satisfy the invoice.

A transfer that can't be looked up is tried again after 10 seconds, and then less and less often.
One that is found is looked at every minute until its block is final, for at most seven days after
the deadline, because a reorg can still take it back. Chain identity, head and finality reads share
a five-second snapshot across payments; receipts and their canonical blocks are read afresh.
Confirmations are Arbitrum L2 block counts; Locks must choose an asset-appropriate acceptance
policy, not assume Bitcoin timing.

A proof can also arrive after the deadline, for example if the Reader's Bitkit was offline. The time
of the transfer's block decides whether it came in time. For a week after the deadline the server
reads the Creator's feed often for that, for one day if the lock was drained while the request was
open, and once a day after that. An invoice that has expired by then becomes paid.

No public transaction-hash submission API is added. Proofs must arrive through
Paykit's authenticated request flow. Address sharing is not proof of a purchase.
The Locks creator/payment UI must offer the denominations and receiving-option
readiness check before an end-to-end Locks checkout can be enabled.

### Draining USDT-capable locks

A timely full payment in either asset advances the existing payment drain. This
means the invoice no longer requires waiting for a payment, not that Locks may
grant access. Drain cleanup retains invoices, lifecycle records and both chains'
observations. Locks must finish its per-bundle status verification using the
appropriate settlement policy, including reorg handling before finality. A late
payment in one asset cannot hide an on-time payment in the other when its proof
arrives later. No refunds or conflict-resolution workflow is introduced.
