-- The coins that each full payment in time for an invoice of Locks spends. One with a higher fee that
-- replaces it spends all of them again, and counts like it.
CREATE TABLE invoice_timely_spent_coins (
    invoice_id UUID NOT NULL,
    outpoint_lookup_hash BYTEA NOT NULL,
    coin_lookup_hash BYTEA NOT NULL CHECK (octet_length(coin_lookup_hash) = 32),
    PRIMARY KEY (invoice_id, outpoint_lookup_hash, coin_lookup_hash),
    FOREIGN KEY (invoice_id, outpoint_lookup_hash)
        REFERENCES invoice_timely_amount_matched_outpoints ON DELETE CASCADE
);
