-- The coins that a full payment in time for an invoice of Locks spends. One with a higher fee that
-- replaces it spends them again, and counts like it.
CREATE TABLE invoice_timely_spent_coins (
    invoice_id UUID NOT NULL REFERENCES invoices(id) ON DELETE CASCADE,
    coin_lookup_hash BYTEA NOT NULL CHECK (octet_length(coin_lookup_hash) = 32),
    PRIMARY KEY (invoice_id, coin_lookup_hash)
);
