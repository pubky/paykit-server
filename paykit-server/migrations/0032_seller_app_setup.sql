-- A seller has one Paykit app, which every reconnect renews. `approved`: the
-- seller approved it, and it still has to join. `ready`: it has joined. The
-- envelope holds the app's keys and, until it has joined, its approval.
ALTER TABLE seller_apps
    ADD COLUMN stage TEXT NOT NULL CHECK (stage IN ('approved', 'ready')),
    ADD COLUMN app_envelope BYTEA NOT NULL;

DROP INDEX seller_apps_creator_index;
CREATE UNIQUE INDEX seller_apps_creator_index ON seller_apps (creator_id);
