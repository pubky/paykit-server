-- `ended`: the app can't go on, and the seller has to connect again. `read_at`:
-- when the app's feed was last read to its end. An app that nobody needs is
-- read once a day, also across restarts.
ALTER TABLE seller_apps
    DROP CONSTRAINT seller_apps_stage_check,
    ADD CONSTRAINT seller_apps_stage_check CHECK (stage IN ('approved', 'ready', 'ended')),
    ADD COLUMN read_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();
