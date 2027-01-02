# Architecture

Paykit Server runs as one process with multiple isolated Creator accounts. It owns the
orders, the Locks invoices and the direct Bitcoin/USDT observation, and leaves the Paykit protocol
to the published Paykit SDK. Domain terminology follows the dependency's `THESAURUS.md`. The
Creator of a lock is a seller too.

## The sellers' apps

Each seller has one Paykit app of their own on their Dispatch, held by the server. The
seller approves it once in Bitkit, together with a watch-only Bitcoin account. The app may
sell under one label, chosen at the first setup and never changed, and has only the two other
rights that Paykit requires for selling. See [the setup page](../README.md#setup-iframe).

PostgreSQL holds the app's keys and state, encrypted and bound to the seller. One task at a
time works with a seller's app. An app is `approved` until it has joined the seller's
Dispatch, then `ready`, and `ended` once the seller has removed it.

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
Dispatch feed and the chain. Draining a lock takes one transaction and asks nobody else. It withdraws
the open requests, and those that haven't gone out never do. The order of one that may have gone out
isn't canceled, because its reader can have paid before they heard of it: the drain waits until it is
paid or declined, or until its deadline. A payment that came in time is watched until it has the
confirmations that Locks asks for, at least one, also after the deadline. An invoice that has expired
becomes paid if the server learns only later of a payment in time, and a drain that has counted it as
ended stays so.

One seller's trouble, such as an unreachable Dispatch, delays only that seller's orders. It
shows in `POST /setup/status` and on the orders, not in `GET /health/ready`.

## State ownership

PostgreSQL holds the state of the sellers' apps, address allocation, orders, invoices, payment
observations, and the requests with how far each has come. AEAD binds private payloads to their
type, Creator, and row; keyed lookup hashes support queries without plaintext identities or
payment details. Nothing of it can be read without the master key.

On the seller's Dispatch live the certificate of the server's app and the feed with the buyers'
answers, proofs and cancellations. The other apps of the seller read them too, and Paykit credits
each payment once for all of them. The server never receives the seller's identity key or Bitcoin
spending keys, and every app that the seller removes loses its access.

A PostgreSQL session advisory lock paired with a durable monotonic generation lease and takeover
quarantine in `process_ownership` keeps two processes from admitting business work, running
mutating startup steps, or opening the sellers' apps concurrently (assuming bounded scheduling
pauses shorter than the lease safety margin).

## Invoice and settlement invariants

A database transaction allocates one fresh BIP84 address per invoice and persists
the complete Payment Request with that address in `payment_endpoints`. Exact replay returns the
same invoice and terms. Invoices accepting Bitcoin cannot reuse its address. Invoices accepting USDT share the approved address and attribute individual transfers through verified request proofs. Both options may belong to one invoice; fixed conversion rates and per-option amounts are persisted with its immutable terms.
The Reader needs an app that may pay, other than the one with which this server sells
for them. Which of their apps pays is up to them.

Bitcoin attribution uses direct observation of the invoice-specific address. USDT attribution combines an authenticated, request-bound ERC-20 account signature with independent Arbitrum receipt verification. Neither the state of a request nor a transaction hash alone proves settlement. One amount-matched output is required; split outputs are not aggregated.
A Bitcoin amount-matched output freezes at one confirmation and becomes final at six. USDT observations remain reorg-sensitive until the RPC finalized block covers the receipt; their unique transfer identity cannot settle another invoice.
The chain only shows that a transfer fits. The order is paid once Paykit has credited the transfer, which happens once for all apps of the seller. The proof and what the chain said are kept with the request, and `usdt_observations` holds the transfers that were found on Paykit v0.1. Those stay with their orders and are looked at every minute until their blocks are final.
USDT verification shares a bounded five-second chain-tip snapshot across sellers. Each receipt and canonical block is read afresh. A provider outage keeps the last known facts; a missing or replaced receipt takes the payment's credit away.
No spending, refunds, or horizontal replicas are supported.

Upgrade policy and operational limits are in the [README](../README.md);
validation commands are in [CONTRIBUTING](../CONTRIBUTING.md).

Invoice pricing uses the same BTC/USD feed as Bitkit unless the operator configures another source. Fixed Paykit rates determine exact amounts in either asset; verification never fetches another market price. Bitcoin and USDT observers update their own evidence under the invoice lock and rebuild the shared payment status from both. The published request is the authority for destinations and amounts, avoiding independently supplied settlement amounts.
