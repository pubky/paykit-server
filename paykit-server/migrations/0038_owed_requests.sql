-- A buyer can only be owed something for a request that went out. Without its hash nothing could
-- be given to them, and the server would try for ever.
ALTER TABLE outbox
    ADD CONSTRAINT outbox_owed_request CHECK (owed IS NULL OR request_hash IS NOT NULL);
