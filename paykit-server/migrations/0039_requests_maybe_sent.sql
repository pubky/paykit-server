-- Whether the Paykit v0.1 sender may have sent the request of an order. A later try that fails
-- before it can send doesn't take that back.
ALTER TABLE outbox ADD COLUMN maybe_sent BOOLEAN NOT NULL DEFAULT FALSE;

-- So far only the end of the last try is known, and none for a try that stopped without a word.
UPDATE outbox SET maybe_sent = TRUE
WHERE intent_kind = 'payment_request_proposal'
  AND status IN ('leased', 'retryable')
  AND (attempt_count > 1
       OR COALESCE(error_class, 'payment_request_proposal') = 'payment_request_proposal');
