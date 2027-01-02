-- What the seller lets the server do on their Homeserver: the grant that came with their last
-- approval, sealed with the secret key that it names. NULL if none came, and once the app has ended.
ALTER TABLE seller_apps ADD COLUMN homeserver_grant_envelope BYTEA;
