-- A seller's Paykit v0.2 app. `writer` names the one open store that may write
-- the app's state: opening a store puts a new value here, and every commit
-- checks it, so an earlier opening can write nothing more.
CREATE TABLE seller_apps (
    id UUID PRIMARY KEY,
    creator_id UUID NOT NULL REFERENCES creators (id) ON DELETE RESTRICT,
    writer UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT transaction_timestamp()
);

CREATE INDEX seller_apps_creator_index ON seller_apps (creator_id);

-- The key-value state the Paykit SDK keeps for one app. Keys and values are
-- sealed to their row, the app and its Creator; keys are separate so that a
-- store can read all of them without the values.
CREATE TABLE seller_app_state (
    id UUID PRIMARY KEY,
    seller_app_id UUID NOT NULL REFERENCES seller_apps (id) ON DELETE CASCADE,
    key_envelope BYTEA NOT NULL,
    value_envelope BYTEA NOT NULL
);

CREATE INDEX seller_app_state_app_index ON seller_app_state (seller_app_id);

-- The state holds keys and private messages, and the SDK expects a deleted
-- value to be gone. Vacuum removes replaced and deleted rows; run it after few
-- changes instead of after a share of the table.
ALTER TABLE seller_app_state SET (
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold = 100,
    toast.autovacuum_vacuum_scale_factor = 0,
    toast.autovacuum_vacuum_threshold = 100
);
