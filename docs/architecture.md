# Shared Paykit integration

Paykit Server runs as one process with multiple isolated Creator accounts. It owns
Locks invoice workflows and direct Bitcoin/USDT observation, but delegates Paykit protocol
state, Encrypted Links, App Registry updates, and private message delivery to the
published Paykit SDK. Domain terminology follows the dependency's `THESAURUS.md`.

The server is moving from Paykit v0.1 to v0.2. Sellers connect with v0.2, and Marketplace
orders and Locks invoices run on it, as the next section says. The Creator of a lock is a seller
too. The sections after it describe v0.1, except where they name v0.2.

## Sellers on Paykit v0.2

Each seller has one Paykit app of their own on their Dispatch, held by the server. The
seller approves it once in Bitkit, together with a watch-only Bitcoin account. The app may
sell under one label, chosen at the first setup and never changed, and has only the two other
rights that Paykit requires for selling. See [the setup page](../README.md#setup-iframe).

PostgreSQL holds the app's keys and state, encrypted and bound to the seller. One task at a
time works with a seller's app. An app is `approved` until it has joined the seller's
Dispatch, then `ready`, and `ended` once the seller has removed it. The older v0.1 workers
leave a seller with an app alone.

A new app that a seller approves after they removed the last one is stored before their account is
there, and stays `ended` until it is. Their wallet lists the app from the approval on and takes no
second one under the same label, so if the setup comes to nothing, the next one renews this app.

A seller who connects again can bring another Bitcoin account or USDT address. The approval stores
it next to the app, and it takes effect when the app has the approved certificate and has read its
feed: only then does the server know what the buyers have answered and which unclear requests went
out. An approval that is older than the last one is refused. One transaction replaces
the seller's details, moves the address counter to that account, voids the prepared orders and
withdraws the open requests that name the old one. It takes the locks under which orders are
activated and payments recorded, so each order either ends or keeps its payment. A request that
stays for its payment, or because it may have gone out, is marked. If the buyer doesn't have it,
it never goes out, and ends once no payment stands. The canceled requests are then given to the
buyers like any other cancellation. A seller who gets a new app after removing the old one goes
through the same transaction, which withdraws the old app's unpaid requests.

An activated Marketplace order or a new Locks invoice goes out right away. The server saves that
it is sending the order before it hands the request to Paykit. After a crash in between, it looks
in the seller's app for a request with the order's payment reference, and sends one only if there
is none. The reference is a keyed hash of the invoice ID, so it tells the buyer nothing and no two
orders share one. A Locks invoice's is `locks-` and a keyed hash of the Creator and the bundle, so
Bitkit knows that the request is for a lock. A buyer who hasn't allowed the seller yet keeps the
order waiting.

The status routes answer from PostgreSQL, which the server keeps up to date from the seller's
Dispatch feed and the chain. Draining a lock withdraws the requests that are still open and waits
for those that the reader has accepted or begun to pay. A request that is just going out, that went
out through v0.1, or whose seller has no working app any more, can't be withdrawn, so the drain waits
for its payment or its deadline. A payment that came in time is watched until it has the
confirmations that Locks asks for, at least one, also after the deadline.

One seller's trouble, such as an unreachable Dispatch, delays only that seller's orders. It
shows in `POST /setup/status` and on the orders, not in `GET /health/ready`.

## Authority and setup

Bitkit grants Pubky access to `/pub/paykit/:rw` and delegates a generation-bound
Paykit Identity Secret. Initial setup also requests a BIP84 account xpub. Reconnect
preserves it when the companion response omits account material; an explicit changed
account is reconciled, generation-fenced, and rotated while historical accepted payments
remain monitored. When USDT is enabled, setup and reconnect also request an optional
Arbitrum receiving address; a reconnect with `asset=USDT` requests that address
without account material. The server never receives Bitcoin spending keys or the Pubky
identity secret. A reconnect can add a USDT address or bring another one; if it shares none, the
one from before stays.

The companion claim is bound to the AUTH identity, secret, and exact permission
list. Before delegation or private app publication, the identity owner uses
`PAYKIT_AUTHORIZER_SESSION_CAPABILITIES` and
`publish_paykit_noise_key_authorization()` to publish its signed current Noise key.
Only that owner session can write `/pub/paykit-authority/v0/current-key.json`;
Server's ordinary Paykit grant must not include that path.
Setup verifies the delegated key and generation against the identity-signed
Paykit Noise Key Authorization before
persisting credentials. Under the Creator setup lock, it persists credentials,
publishes the `paykit-server` app through SDK locks, reads that app back, and marks
setup complete. Publication failure leaves retryable credentials and never
rewrites another app's registry entry. See [the wire contract](bitkit-companion-claim.md).

Session readiness also verifies the signed authorization. Missing, tampered, or
mismatched records fail validation; the App Registry supplies discovery metadata
and app capabilities, not key authority.

Setup, status queries, and workers use one process-owned session cache. Independently
restoring a live grant can invalidate its bearer. A changed persisted session or
delegated key causes the cached provider to refresh its access; unchanged credentials
reuse the live handle. A PostgreSQL session advisory lock paired with a durable
monotonic generation lease and takeover quarantine in `process_ownership` keeps
two processes from admitting business work, running mutating startup steps, or
restoring Creator grants concurrently (assuming bounded scheduling pauses
shorter than the lease safety margin).

## State ownership

PostgreSQL owns encrypted Creator credentials, address allocation, reader
assignments, invoices, payment observations, and fenced delivery intents. AEAD
binds private payloads to their type, Creator, and row; keyed lookup hashes support
queries without plaintext identities or payment details.

The SDK owns encrypted identity-wide homeserver state under WebDAV locks. Apps
share Encrypted Links and history; app IDs attribute requests and outbound records.
The server does not maintain a PostgreSQL copy of SDK state. Its transport worker
receives private events and processes queued delivery without executing payments.

The server receives by polling. Transport maintenance, background lifecycle
refresh, and each status, drain, or rotation read use Paykit's polling receive
calls for the peers they need, and a status answer requires that receive to
succeed. The server does not start Paykit's SSE-assisted private intake
(`start_private_intake`). Its supervisor holds one lease over the whole
identity-wide state, not over one App's peers. While the lease is live, polling
any established Linked Peer of the identity fails with
`PrivateIntakeModeConflict` on every SDK handle that shares the state, and only
the supervisor's owner can drain the packets it buffers. Bitkit shares each
Creator's state and can only poll, because Paykit's Swift and Kotlin bindings do
not expose the supervisor, so a server supervisor would stop the Creator's
wallet from receiving. The supervisor's freshness evidence is also its stream
state and last audit, by default up to about a minute old, while a status answer
needs a receive made for it. If another runtime runs that intake over a
Creator's state, the server's receives from those peers fail, status reads report
unavailable, and a refused receive never counts as an empty inbox.
An Allowance intake worker can accept, as the Allowee, the Allowance proposals
a reader leaves on the server link, so the reader's wallet can pay later
requests without a prompt. It is off by default and turned on with
`paykit.allowance_intake = true`. Each read is one SDK call that accepts a
reader's oldest pending proposals in one transaction, with work bounded by a
per-link record cap rather than the reader's history; a link over the cap is
left for manual acceptance.
When enabled, the worker answers only readers the Creator has invoiced (a
Reader assignment exists); a peer another App on the shared identity linked is
left to that App. It never runs in an outbox handoff or the shared transport
loop: it runs at most one pass per Creator, and at most the outbox batch size of
passes at once. It reads a reader only after that reader's link received new
items, least recently read first, no sooner than 10 seconds or ten times the
time its last read took after that read began, accepts at most four
proposals per read, and holds the Creator mutation lock for that one call. A pass starts no new read 5 seconds after its first read, or 10 minutes after
it began. During clean shutdown a read already started is never cancelled, since
that strands the identity's shared-state lease; clean shutdown waits for it, and
a 30-second Pubky request timeout bounds it on a stalled homeserver. On
process-lock loss, complete termination is bounded to at most 5 seconds and
unclean termination keeps the replacement quarantined until lease expiry. Each read accepts no more
than the link's headroom under the SDK's record cap, counting each
Acceptance's Delivery Confirmation, and a link at the cap is not read.
The local reader demo likewise uses hosted SDK state; its encrypted local file
retains only the app/Creator binding and a process ownership lock.

Every serving Pubky Homeserver instance must run 0.16.2 or newer with the required
GCS behavior. Shared-state safety requires commit-time fencing of expired lock
holders and durable publication of complete files. The SDK reconciles uncertain
writes using exact ciphertext and per-attempt markers; older writes must be
drained and all writers coordinated before adoption. Recovery is not a substitute
for those storage guarantees.

## Invoice and settlement invariants

A database transaction allocates one fresh BIP84 address per invoice and persists
the complete Payment Request with that address in `payment_endpoints` and
`required_app_id = "paykit-server"`. Exact replay returns the same invoice,
assignment, terms, and outbox row. Invoices accepting Bitcoin cannot reuse its address. Invoices accepting USDT share the approved address and attribute individual transfers through verified request proofs. Both options may belong to one invoice; fixed conversion rates and per-option amounts are persisted with its immutable terms.
The Reader needs an app that may pay, other than the one with which this server sells
for them. Which of their apps pays is up to them.

SDK proposal handoff uses the durable outbox UUID as its Payment Request ID, so
retries recover one proposal and the same Event and outbound IDs. Transport
remains at least once. Reconciliation identifies the exact outbound ID and app;
only SDK `Sent` means delivered, not payer acknowledgement. See
[outbox recovery](outbox-recovery.md) for leases and retry behavior.

Bitcoin attribution uses direct observation of the invoice-specific address. USDT attribution combines an authenticated, request-bound ERC-20 account signature with independent Arbitrum receipt verification. Neither SDK lifecycle state nor a transaction hash alone proves settlement. One amount-matched output is required; split outputs are not aggregated.
A Bitcoin amount-matched output freezes at one confirmation and becomes final at six. USDT observations remain reorg-sensitive until the RPC finalized block covers the receipt; their unique transfer identity cannot settle another invoice.
For an order or an invoice of a seller on Paykit v0.2, the chain only shows that a transfer fits. The order is paid once Paykit has credited the transfer, which happens once for all apps of the seller. The proof and what the chain said are kept with the request, and `usdt_observations` only tells which transfers were used on Paykit v0.1.
USDT verification shares a bounded five-second chain-tip snapshot across Creator adapters. Each receipt and canonical block is read afresh. Persisted observation check times reserve background refreshes before RPC, limiting present transfers to one attempt per minute even during provider outages or after restart. Explicit invoice status reads bypass this delay; unchanged unmatched proof sets retry after 15 seconds. Verification accepts at most 128 proof records per request, checking this limit before parsing or signature recovery.

Larger histories skip new evidence, but still refresh up to eight owned, nonfinal receipts per pass. Explicit invoice status prioritizes the receipt selected for payment status, followed by other owned receipts and then new evidence, with no more than eight distinct candidates per pass. A nonfinal receipt may support the response only if it was successfully refreshed in that call. If a batch removes receipts but leaves an unrefreshed receipt selected, status returns retryable unavailable until the next pass refreshes it. Finalized receipts do not require RPC; provider and persistence failures remain unavailable. Encrypted receipt facts retain the originally attested sender so refreshes preserve account ownership checks without reparsing the proof history. Present receipts keep the one-minute background interval; removed receipts retry after 15 seconds, and explicit invoice status refreshes take priority even while new-proof discovery is deferred. Owned-only refreshes do not reset the discovery cooldown. Existing envelopes without a sender remain readable and gain that anchor on normal verification; if their history exceeds the supported limit, their nonfinal credit is withdrawn until it can be reattested. Finalized receipts are unchanged. Provider outages retain last-known facts; missing or invalid canonical receipts remove payment credit.

Within the proof-count bound, each pass checks at most eight distinct receipt events, rotating through larger candidate sets. Changed proof sets for retained contexts are eligible immediately; discovery of unchanged sets in cooldown skips signature recovery. Multiple account attestations for one event share a receipt read. A scan containing unmatched or unavailable evidence retains its retry delay even when other receipts are present; a truncated discovery batch cannot be marked fully observed.

Retry scheduling retains at most 1,024 request contexts and does not create database observations for missing transfers. Active retry delays are never evicted: new contexts wait when every slot is cooling down. Partially scanned contexts revisited within five minutes keep their cursor until a full proof sweep completes; inactive cursors may be reclaimed and restart on their next visit. The request currently being scanned keeps its slot. One additional deferred context is remembered in circular key order and reserves the next eligible slot so later requests can progress in a stable reconciliation order. Unused reservations expire after 15 seconds.
No spending, refunds, or horizontal replicas are supported. Receipts are sent only for the orders of sellers on Paykit v0.2.

### Buyer contacts

A verified, full payment received within the invoice's payment window queues a
private buyer-contact save. This uses Bitcoin output or USDT receipt verification,
not a submitted Payment Proof or an Encrypted Link. It does not change Locks'
confirmation/finality policy or grant access to content.

A separate worker resolves the buyer's Paykit profile first, then Pubky.app when
the Paykit profile is absent. If neither exists, it skips the contact. The worker
inserts into the Creator's encrypted shared SDK contacts, visible to Bitkit on its
next contact refresh. It never publishes a Public Contact Marker, edits an existing
contact, or unblocks a peer. The existing Encrypted Link is unchanged.

Contact work is recorded atomically with payment observation and retried after
transient failures or worker restart, independently of payment delivery and status
responses. Completed or skipped attempts are retained per Creator/buyer so later
purchases do not recreate a contact the Creator removed. Profile resolution runs
outside the shared-state lock. The worker rechecks completion under that lock and
holds it through the contact write and database completion, fencing expired
claims before they can modify shared contacts. These are two durable writes: a
crash after the contact write but before database completion leaves a retryable
attempt, not a completed one. Profile data stays in
encrypted shared state; the queue reuses the encrypted invoice and keyed lookups.

Upgrade policy and operational limits are in the [README](../README.md);
validation commands are in [CONTRIBUTING](../CONTRIBUTING.md).

Invoice pricing uses the same Blocktank BTC/USD feed as Bitkit unless the operator configures another source. Fixed Paykit rates determine exact amounts in either asset; verification never fetches another market price. Bitcoin and USDT observers update their own evidence under the invoice lock and rebuild the shared payment status from both. The published request is the authority for destinations and amounts, avoiding independently supplied settlement amounts.
