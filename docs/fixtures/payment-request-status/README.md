# Payment Request status fixtures

These files are exact successful `POST /payment-requests/status` response bodies for Locks lifecycle decisions. Consumers must reject unknown fields and unknown enum values.

Closed `request_state` values:

- `proposed`
- `proposal_expired`
- `accepted`
- `rejected`
- `canceled`
- `proof_submitted`
- `active_recurring`

Closed `payment_state` values:

- `undetected`
- `detected`
- `confirmed`
- `expired`

A request whose records contradict each other is returned as HTTP `409` with code `conflict` and never appears in a successful status body. The server answers `accepted` for a request that the reader has accepted or paid, also once their proof has arrived.

The nullable `bitcoin` and `usdt_arbitrum` objects keep settlement evidence separate. Both contain `confirmations`, `amount_matched`, and `paid_on_time` (a full payment within the inclusive payment window). Only Arbitrum has `finalized`. `confirmed` is block inclusion, not an access or finality decision. Locks must choose a qualifying observation and apply the corresponding chain policy; never compare confirmation counts across chains. Missing/reorged observations are `null`.

Fixtures deliberately retain confirmations and amount matching for terminal request states. `proposal-expired.json` differs from `payment-deadline-expired.json`: first is request terminality; second is accepted request plus expired payment state.
