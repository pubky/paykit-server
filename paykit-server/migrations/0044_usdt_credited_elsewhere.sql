-- Whether Paykit says that it has credited the transfer to something else, in this server or in
-- another app of the seller. It never credits it to this order then, and nobody has to decide.
ALTER TABLE usdt_proofs ADD COLUMN credited_elsewhere BOOLEAN NOT NULL DEFAULT FALSE;
