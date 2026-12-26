-- When a request was withdrawn because its lock was drained. Its Reader may have paid before they heard
-- that, so unlike one with `canceled_at` it stays payable in this database until its deadline.
ALTER TABLE outbox ADD COLUMN withdrawn_at TIMESTAMPTZ;
