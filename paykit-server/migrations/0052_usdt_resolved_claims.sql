-- Deferred USDT transfer claims recorded when an active Marketplace order is resolved
-- (`paid_manually` or `refunded`) while another order of the same seller is actively crediting
-- the same transfer. Kept separately from `usdt_proofs` so replacing the resolved order's own
-- proof with a different credited transfer does not drop its deferred claim on the original one.
CREATE TABLE usdt_resolved_claims (
    transfer_lookup_hash BYTEA NOT NULL CHECK (OCTET_LENGTH(transfer_lookup_hash) = 32),
    outbox_id UUID NOT NULL REFERENCES usdt_proofs (outbox_id) ON DELETE RESTRICT,
    creator_id UUID NOT NULL REFERENCES creators (id) ON DELETE RESTRICT,
    resolved_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (transfer_lookup_hash, outbox_id)
);
