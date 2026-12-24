-- The server leaves Paykit v0.1. Together with this, `paykit_v01.rs` replaces what is stored about
-- each seller, and counts the open orders for USDT.
--
-- Everything that a payment needs stays as it is: the addresses, what was seen on the chains, and
-- the sellers' accounts with their counters. So does what waits for a seller who has an app of
-- Paykit v0.2 already, on a server that had both versions: it still goes out. Only the old sender
-- wrote `leased` and `retryable`, for them too.

-- A request that may have gone out has no message to show for it.
ALTER TABLE outbox
    DROP CONSTRAINT outbox_attributable_terminal_state,
    ADD CONSTRAINT outbox_attributable_terminal_state CHECK (
        status NOT IN ('sent', 'waiting_for_buyer', 'delivered')
        OR message_id IS NOT NULL
        OR sdk_outbound_message_id IS NOT NULL AND sdk_outbound_message_id ~ '^(0|[1-9][0-9]*)$'
    );

-- An unclear request counts as sent, and so does one whose address has got a payment. The buyer can
-- still pay it, and nobody asks them again.
UPDATE outbox SET status = 'handed_off', updated_at = NOW()
WHERE intent_kind = 'payment_request_proposal'
  AND (status = 'leased'
       OR status = 'retryable' AND maybe_sent
       OR status IN ('queued', 'retryable') AND EXISTS (
           SELECT 1 FROM bitcoin_observations payment
           WHERE payment.active AND payment.present
             AND (payment.marketplace_preparation_id = outbox.marketplace_preparation_id
                  OR payment.invoice_id = outbox.invoice_id)
       ))
  AND NOT (status = 'queued'
           AND EXISTS (SELECT 1 FROM seller_apps WHERE creator_id = outbox.creator_id));

-- Everything else that is still waiting never goes out. Its order has ended.
UPDATE outbox
SET status = 'permanently_failed',
    canceled_at = CASE WHEN intent_kind = 'payment_request_proposal' THEN NOW() END,
    updated_at = NOW()
WHERE status IN ('queued', 'retryable', 'leased')
  AND NOT (status = 'queued'
           AND EXISTS (SELECT 1 FROM seller_apps WHERE creator_id = outbox.creator_id));

UPDATE marketplace_payment_preparations preparation
SET state = 'voided', voided_at = NOW(), updated_at = NOW()
WHERE state = 'prepared'
  AND NOT EXISTS (SELECT 1 FROM seller_apps WHERE creator_id = preparation.creator_id);

-- While the server couldn't reach a buyer, it kept this instead of what they had answered, and
-- replaced it later. Nobody does that any more. A USDT transfer was only found with their proof.
UPDATE payment_request_lifecycles lifecycle
SET request_state = CASE WHEN EXISTS (
        SELECT 1 FROM usdt_observations transfer
        WHERE transfer.marketplace_preparation_id = lifecycle.marketplace_preparation_id
           OR transfer.invoice_id = lifecycle.invoice_id
    ) THEN 'proof_submitted' ELSE 'proposed' END,
    updated_at = NOW()
WHERE request_state = 'recovery_required';

-- Nobody reads the buyers' answers any more, so an open request ends with its order.
UPDATE payment_request_lifecycles lifecycle
SET proposal_expires_at = COALESCE(
        (SELECT payment_deadline FROM marketplace_payment_preparations
         WHERE id = lifecycle.marketplace_preparation_id),
        (SELECT payment_deadline FROM invoices WHERE id = lifecycle.invoice_id)
    ),
    updated_at = NOW()
WHERE request_state = 'proposed' AND proposal_expires_at IS NULL;

-- The seller's Bitkit adds the buyers to their contacts now.
DROP TABLE buyer_contacts;

-- What only the old sender and the old connection wrote.
ALTER TABLE outbox DROP COLUMN lease_owner, DROP COLUMN lease_expires_at, DROP COLUMN maybe_sent;
ALTER TABLE creators DROP COLUMN setup_complete;
