-- The seller whose request Paykit has credited the transfer to: another seller's order never gets it.
-- The sellers' apps tell of their credits again when the server opens them after this, so nothing is
-- kept that doesn't say whose it is.
DELETE FROM usdt_transfers_taken;
ALTER TABLE usdt_transfers_taken
    ADD COLUMN creator_id UUID NOT NULL REFERENCES creators (id) ON DELETE RESTRICT;
