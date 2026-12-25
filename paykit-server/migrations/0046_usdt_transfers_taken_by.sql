-- The seller whose request Paykit has credited the transfer to: another seller's order never gets it.
ALTER TABLE usdt_transfers_taken
    ADD COLUMN creator_id UUID REFERENCES creators (id) ON DELETE RESTRICT;
UPDATE usdt_transfers_taken SET creator_id = outbox.creator_id
    FROM outbox WHERE outbox.id = outbox_id;
-- The others don't say whose they are. The server records one again when it next reads the app of its
-- seller, which it does at least once a day, but not after that app has ended.
DELETE FROM usdt_transfers_taken WHERE creator_id IS NULL;
ALTER TABLE usdt_transfers_taken ALTER COLUMN creator_id SET NOT NULL;
