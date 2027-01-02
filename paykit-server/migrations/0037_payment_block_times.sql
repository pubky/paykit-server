-- `block_time`: the time in the header of the block that a payment is in now, NULL in no block.
-- Paykit v0.2 dates a payment by it. Whether an order was paid in time still depends on when the
-- server first saw the payment.
ALTER TABLE bitcoin_observations
    ADD COLUMN block_time TIMESTAMPTZ;
