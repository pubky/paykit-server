# Live Electrum smoke test

This test is ignored by default, because it needs a server that somebody else operates. A passing
deterministic suite does not establish external interoperability.

Supply a known existing output, not a new payment:

```bash
export PAYKIT_LIVE_ELECTRUM_ENDPOINT='ssl://<host>:<port>'
export PAYKIT_LIVE_BITCOIN_NETWORK='mainnet'
export PAYKIT_LIVE_BITCOIN_ADDRESS='<address>'
export PAYKIT_LIVE_BITCOIN_TXID='<transaction-id>'
export PAYKIT_LIVE_BITCOIN_VOUT='<output-index>'
export PAYKIT_LIVE_BITCOIN_SATS='<output-value>'
export PAYKIT_LIVE_MIN_CONFIRMATIONS='1'

cargo test --locked -p paykit-server-e2e --test live_adapters \
  live_electrum_observes_known_output_and_confirmations \
  -- --ignored --exact --nocapture
```

The production BDK Electrum adapter must return the exact outpoint and value as
present with at least the requested confirmation count. Other address history is
allowed. Use a TLS certificate valid for the configured hostname. Plaintext
`tcp://` provides neither endpoint authentication nor transport confidentiality;
there is no failover pool.

Record the server revision, dependency versions, environment, command, and outcome
outside the repository when running it. Historical runs against
older dependency versions are not evidence for this integration.
