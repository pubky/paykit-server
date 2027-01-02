-- What the server still has to send the buyer of a Paykit v0.2 request, if anything.
-- `next_attempt_at` and `failure_count` say when it tries, and how often it has failed.
ALTER TABLE outbox
    ADD COLUMN owed TEXT,
    ADD CONSTRAINT outbox_owed CHECK (owed IN ('receipt'));

CREATE INDEX outbox_owed_index ON outbox (creator_id) WHERE owed IS NOT NULL;
