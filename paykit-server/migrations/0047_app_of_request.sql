-- The seller's app that an order's request was made with, or may have been. Once the seller has removed
-- that app and connected another one, it isn't in `seller_apps` any more: nothing that waited in it can
-- go out, and only its records tell the new app of what it sent.
ALTER TABLE outbox ADD COLUMN seller_app_id UUID;

UPDATE outbox SET seller_app_id = seller_apps.id
FROM seller_apps
WHERE seller_apps.creator_id = outbox.creator_id AND outbox.status <> 'queued';
