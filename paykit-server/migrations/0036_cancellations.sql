-- When the seller canceled an order after its activation. Its payments are still recorded, and
-- never complete it.
ALTER TABLE outbox
    ADD COLUMN canceled_at TIMESTAMPTZ,
    DROP CONSTRAINT outbox_owed,
    ADD CONSTRAINT outbox_owed CHECK (owed IN ('receipt', 'cancellation'));
