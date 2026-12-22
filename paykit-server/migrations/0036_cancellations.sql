-- `canceled_at`: when the seller canceled an order after its activation. Its payments are still
-- recorded, and never complete it.
-- `paid_unproven_at`: when an order was paid without a proof from its buyer, as from another
-- wallet. It counts as accepted from then on, and an hour later the server takes back the request.
ALTER TABLE outbox
    ADD COLUMN canceled_at TIMESTAMPTZ,
    ADD COLUMN paid_unproven_at TIMESTAMPTZ,
    DROP CONSTRAINT outbox_owed,
    ADD CONSTRAINT outbox_owed CHECK (owed IN ('receipt', 'cancellation', 'closing'));
