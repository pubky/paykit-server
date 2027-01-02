-- When the buyer's receipt for an order was issued. It is set before the app makes the receipt, and
-- taken back if there is none after all. The buyer keeps a receipt whatever becomes of the payment,
-- so an order that has one can't be canceled.
ALTER TABLE outbox ADD COLUMN receipted_at TIMESTAMPTZ;
