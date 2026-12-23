-- A seller who connects again can bring another Bitcoin account or USDT address. Their next
-- details wait here, sealed as the seller's present ones, until the app has read its feed: only
-- then does the server know which requests the buyers have accepted.
--
-- `account_due`: the seller has approved this app in the place of one that they removed, and
-- hasn't shared an account in that setup yet. It isn't in use until they do, there or in a later
-- one.
--
-- `certified_at`: when the certificate was issued that the seller approved last, in Unix
-- milliseconds. The next details wait for it too, and an older approval doesn't replace them.
ALTER TABLE seller_apps
    ADD COLUMN next_credential_envelope BYTEA,
    ADD COLUMN account_due BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN certified_at BIGINT NOT NULL DEFAULT 0;

-- The seller left the account or address that this order names. Its payment had been seen then, or
-- it wasn't known whether its request had gone out. If the buyer doesn't have the request, it never
-- reaches them.
ALTER TABLE outbox ADD COLUMN outdated BOOLEAN NOT NULL DEFAULT FALSE;

-- The accounts that a seller has left. One that they come back to goes on with its own next
-- address.
CREATE TABLE left_bitcoin_accounts (
    creator_id UUID NOT NULL REFERENCES creators (id) ON DELETE RESTRICT,
    account_lookup_hash BYTEA NOT NULL CHECK (OCTET_LENGTH(account_lookup_hash) = 32),
    next_child_index BIGINT NOT NULL CHECK (next_child_index >= 0),
    PRIMARY KEY (creator_id, account_lookup_hash)
);

-- Two accounts of a seller have an address with the same index. The address itself stays unique.
ALTER TABLE invoices
    DROP CONSTRAINT invoices_creator_id_derivation_index_lookup_hash_key;
ALTER TABLE marketplace_settlements
    DROP CONSTRAINT marketplace_settlements_creator_id_derivation_index_lookup__key;
