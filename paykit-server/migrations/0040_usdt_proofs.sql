-- The buyers' USDT proofs on Paykit v0.2, one for each request. `usdt_observations` belongs to the
-- orders and invoices on Paykit v0.1.
CREATE TABLE usdt_proofs (
    outbox_id UUID PRIMARY KEY REFERENCES outbox (id) ON DELETE RESTRICT,
    -- The transfer that the proof names. Any buyer can name any transfer, and one can stand with
    -- several orders of a seller: Paykit credits it to one of them.
    transfer_lookup_hash BYTEA NOT NULL CHECK (OCTET_LENGTH(transfer_lookup_hash) = 32),
    -- The transfer, the account that signed the proof, and what the chain said last. Encrypted.
    proof_envelope BYTEA NOT NULL,
    -- Whether the transfer can pay the order: the account made it, it is large enough and came in
    -- time, the order wasn't canceled or declined, and it pays no other seller. Two sellers can have
    -- the same address.
    pays BOOLEAN NOT NULL DEFAULT FALSE,
    -- Whether Paykit has credited the transfer to the order. Only then is the order paid, because
    -- the seller's other apps can credit a transfer to the same address too.
    credited BOOLEAN NOT NULL DEFAULT FALSE,
    -- Whether Paykit has been asked for that, and nothing has shown yet how it ended. The seller can't
    -- cancel the order meanwhile.
    crediting BOOLEAN NOT NULL DEFAULT FALSE,
    -- How often Paykit has refused that while the seller's Dispatch could tell it all it asked. After
    -- the last time the seller decides.
    refusals INTEGER NOT NULL DEFAULT 0 CHECK (refusals >= 0),
    -- When to ask the chain next, NULL once its answer can't change any more.
    next_check_at TIMESTAMPTZ DEFAULT NOW(),
    failure_count INTEGER NOT NULL DEFAULT 0 CHECK (failure_count >= 0)
);
CREATE INDEX usdt_proofs_transfer_index ON usdt_proofs (transfer_lookup_hash);
-- Paykit asks the server about a transfer without naming the order that it credits it to.
CREATE UNIQUE INDEX usdt_proofs_crediting_index ON usdt_proofs (transfer_lookup_hash)
    WHERE crediting;
CREATE INDEX usdt_proofs_next_check_index ON usdt_proofs (next_check_at)
    WHERE next_check_at IS NOT NULL;

-- How long the buyer's proof is waited for, for an order that can be paid in USDT.
ALTER TABLE outbox ADD COLUMN usdt_proof_until TIMESTAMPTZ;
CREATE INDEX outbox_usdt_proof_index ON outbox (usdt_proof_until)
    WHERE usdt_proof_until IS NOT NULL;
