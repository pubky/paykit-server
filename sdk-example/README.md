# Headless payment for a lock

From the repository root:

```bash
./sdk-example/run.sh
```

Requires Docker Compose v2, a running Docker daemon, and the repository's Rust
toolchain. The first build can take several minutes. No Bitkit, browser,
frontend, production account, or real Bitcoin is needed.

## Flow

1. Start isolated PostgreSQL, Bitcoin Core regtest, and electrs containers.
2. Create a Creator and a Reader. The Creator approves the server's setup link and
   shares a BIP84 watch-only account; the Reader allows the Creator to reach them.
3. Publish a Content Lock and call the real signed `POST /invoices` route.
4. Wait until the Reader has received the Payment Request, and pay 50,000 regtest
   sats to the address it names.
5. Mine six confirmations, and require the server's signed `POST /transactions/status`
   response to confirm the matching payment.
6. Wait until the Reader has the Creator's receipt.

The script exits successfully only after the final check. It removes its own
containers and volumes on exit, including failure. Each run uses a unique
Compose project and dynamically assigned loopback ports, so existing local
stacks are not reused or stopped. All identities, credentials, and funds are
disposable; do not use this Compose configuration outside local development.

## Code

[`sdk-payment.rs`](../paykit-server-e2e/examples/sdk-payment.rs) runs the whole server
with its workers against the regtest chain. The Paykit v0.2 SDK and the Dispatch
signer are the real ones. The example shares its Creator, Reader and Lock with the
database-backed tests in `paykit-server-e2e/tests/fixtures`: their Dispatch and
homeserver run in the same process, and the example pays what the Reader's app
approved from a Bitcoin Core wallet.

A temporary signing key stands for the Locks server. Payment confirmation comes from
Electrum, not from the Reader's proof.

This is a disposable happy-path example, not a wallet implementation: it does
not cover restarts, reconnects or automatic payment retries. For those, see the
tests in `paykit-server-e2e/tests`.
