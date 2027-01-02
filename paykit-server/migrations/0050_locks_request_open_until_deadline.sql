-- A reader can start to pay an invoice of Locks until its payment deadline, so its request can expire
-- at that time and no longer has to before it.
ALTER TABLE invoices
    DROP CONSTRAINT invoices_check,
    DROP CONSTRAINT invoice_proposal_expiry_before_payment_deadline,
    ADD CONSTRAINT invoice_payment_window_holds_acceptance CHECK (
        payment_window_seconds >= proposal_acceptance_seconds
    ),
    ADD CONSTRAINT invoice_proposal_expiry_by_payment_deadline CHECK (
        proposal_expires_at <= payment_deadline
    );
