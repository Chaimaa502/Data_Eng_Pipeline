-- AtlasFlow - repair shipments marked delivered before their promised date.
--
-- Older generator batches set actual_delivery_at = now even when the promise
-- was several days ahead, which destroys the late/on-time label.  The promise
-- is moved back to actual_delivery_at - offset, clamped to the order creation
-- time.  The offset is derived from the shipment id so the same value can be
-- applied to Silver and Gold without a database-specific hash function.
--
-- Idempotent: a repaired row no longer satisfies the selection predicate.
BEGIN;

CREATE TEMP TABLE premature_delivery_repair AS
SELECT
    s.shipment_id,
    s.order_id,
    GREATEST(
        o.order_created_at + INTERVAL '1 hour',
        s.actual_delivery_at
            - CASE (substring(s.shipment_id FROM 5)::int % 5)
                  WHEN 0 THEN INTERVAL '-120 minutes'
                  WHEN 1 THEN INTERVAL '0 minutes'
                  WHEN 2 THEN INTERVAL '45 minutes'
                  WHEN 3 THEN INTERVAL '180 minutes'
                  ELSE INTERVAL '480 minutes'
              END
    ) AS new_promised
FROM shipments AS s
JOIN orders AS o ON o.order_id = s.order_id
WHERE s.actual_delivery_at IS NOT NULL
  AND s.actual_delivery_at < s.promised_delivery_at - INTERVAL '2 hours';

UPDATE shipments AS s
   SET promised_delivery_at = r.new_promised,
       updated_at = now()
  FROM premature_delivery_repair AS r
 WHERE s.shipment_id = r.shipment_id;

UPDATE orders AS o
   SET promised_delivery_at = r.new_promised
  FROM premature_delivery_repair AS r
 WHERE o.order_id = r.order_id;

SELECT count(*) AS repaired_shipments FROM premature_delivery_repair;

COMMIT;
