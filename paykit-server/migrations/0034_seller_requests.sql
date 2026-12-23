-- The Paykit v0.2 request of an order. An order keeps its one outbox row and its one
-- lifecycle row, where every status is read from.
ALTER TABLE outbox
    ADD COLUMN message_id TEXT,
    -- The hash of the signed request, which names the request in every answer to it.
    ADD COLUMN request_hash BYTEA UNIQUE CHECK (octet_length(request_hash) = 32),
    ADD CONSTRAINT outbox_sent_request CHECK ((message_id IS NULL) = (request_hash IS NULL)),
    DROP CONSTRAINT outbox_attributable_terminal_state,
    ADD CONSTRAINT outbox_attributable_terminal_state CHECK (
        status NOT IN ('sent', 'waiting_for_buyer', 'handed_off', 'delivered')
        OR message_id IS NOT NULL
        OR (sdk_outbound_message_id IS NOT NULL
            AND sdk_outbound_message_id ~ '^(0|[1-9][0-9]*)$')
    );

ALTER TABLE payment_request_lifecycles
    ADD COLUMN proposal_expires_at TIMESTAMPTZ,
    DROP CONSTRAINT payment_request_lifecycle_has_source_cursor;

CREATE INDEX payment_request_lifecycles_open_proposals
    ON payment_request_lifecycles (proposal_expires_at)
    WHERE request_state = 'proposed' AND proposal_expires_at IS NOT NULL;
CREATE INDEX invoices_payment_deadline ON invoices (payment_deadline);
CREATE INDEX marketplace_preparations_payment_deadline
    ON marketplace_payment_preparations (payment_deadline)
    WHERE payment_deadline IS NOT NULL;
