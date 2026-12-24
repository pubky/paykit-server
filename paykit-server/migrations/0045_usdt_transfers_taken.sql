-- The USDT transfers that Paykit has credited to a request of a seller, although no order here is paid
-- by them. None of them pays another order, also not one of another seller with the same address.
CREATE TABLE usdt_transfers_taken (
    transfer_lookup_hash BYTEA PRIMARY KEY CHECK (OCTET_LENGTH(transfer_lookup_hash) = 32),
    -- The order of the request: it was canceled before the server heard of the credit, and shows the
    -- transfer to its seller. NULL if there is none here: the seller asked for the payment with
    -- another app, or the database was put back to a copy from before.
    outbox_id UUID REFERENCES usdt_proofs (outbox_id) ON DELETE RESTRICT
);
