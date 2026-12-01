-- AtlasFlow 2.0 - Gold shipment fact.
-- Batch Flink SQL over the Iceberg Silver current-state tables.
-- Runs after the streaming Silver jobs have written their snapshots.

SET 'execution.runtime-mode' = 'batch';

CREATE CATALOG atlasflow WITH (
  'type'                  = 'iceberg',
  'catalog-type'          = 'rest',
  'uri'                   = '${ICEBERG_REST_URI}',
  'warehouse'             = '${WAREHOUSE}',
  'io-impl'               = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint'           = '${RUSTFS_ENDPOINT}',
  's3.access-key-id'      = '${RUSTFS_ACCESS_KEY}',
  's3.secret-access-key'  = '${RUSTFS_SECRET_KEY}',
  's3.path-style-access'  = 'true',
  'client.region'         = 'us-east-1'
);

CREATE DATABASE IF NOT EXISTS atlasflow.gold;

CREATE TABLE IF NOT EXISTS atlasflow.gold.shipment_control_tower (
  shipment_id              STRING,
  order_id                 STRING,
  customer_id              STRING,
  customer_name            STRING,
  destination_country      STRING,
  carrier_name             STRING,
  warehouse_region         STRING,
  shipment_status          STRING,
  sku                      STRING,
  order_quantity           INT,
  available_to_promise     INT,
  inventory_shortage_flag  INT,
  tracking_delay_minutes   INT,
  active_disruption_count  INT,
  promised_delivery_at     STRING,
  actual_delivery_at       STRING,
  is_late                  BOOLEAN,
  risk_level               STRING,
  primary_risk_reason      STRING,
  refreshed_at             TIMESTAMP_LTZ(3),
  PRIMARY KEY (shipment_id) NOT ENFORCED
) WITH (
  'format-version'       = '2',
  'write.upsert.enabled' = 'true'
);

SET 'pipeline.name' = 'atlasflow-gold-fact-shipments';

INSERT INTO atlasflow.gold.shipment_control_tower
SELECT
  s.shipment_id,
  s.order_id,
  o.customer_id,
  c.customer_name,
  c.destination_country,
  ca.carrier_name,
  w.region AS warehouse_region,
  s.shipment_status,
  o.sku,
  o.quantity AS order_quantity,
  COALESCE(inv.available_to_promise, 0) AS available_to_promise,
  CASE WHEN COALESCE(inv.available_to_promise, 0) < COALESCE(o.quantity, 0) THEN 1 ELSE 0 END AS inventory_shortage_flag,
  COALESCE(t.tracking_delay_minutes, 0) AS tracking_delay_minutes,
  CAST(COALESCE(d.active_disruption_count, 0) AS INT) AS active_disruption_count,
  s.promised_delivery_at,
  s.actual_delivery_at,
  CASE
    WHEN s.actual_delivery_at IS NOT NULL
     AND s.promised_delivery_at IS NOT NULL
     AND s.actual_delivery_at > s.promised_delivery_at THEN TRUE
    ELSE FALSE
  END AS is_late,
  CASE
    WHEN COALESCE(inv.available_to_promise, 0) < COALESCE(o.quantity, 0) THEN 'HIGH'
    WHEN COALESCE(d.active_disruption_count, 0) > 0 THEN 'HIGH'
    WHEN COALESCE(t.tracking_delay_minutes, 0) >= 120 THEN 'HIGH'
    WHEN COALESCE(t.tracking_delay_minutes, 0) >= 30 THEN 'MEDIUM'
    WHEN s.shipment_status = 'delayed' THEN 'WATCH'
    ELSE 'LOW'
  END AS risk_level,
  CASE
    WHEN COALESCE(inv.available_to_promise, 0) < COALESCE(o.quantity, 0) THEN 'Inventory shortage'
    WHEN COALESCE(d.active_disruption_count, 0) > 0 THEN 'Active disruption'
    WHEN COALESCE(t.tracking_delay_minutes, 0) >= 120 THEN 'Tracking delay over 2 hours'
    WHEN COALESCE(t.tracking_delay_minutes, 0) >= 30 THEN 'Tracking delay over 30 minutes'
    WHEN s.shipment_status = 'delayed' THEN 'Shipment marked delayed'
    ELSE 'No active risk'
  END AS primary_risk_reason,
  CURRENT_TIMESTAMP AS refreshed_at
FROM atlasflow.silver.shipments_current AS s
LEFT JOIN atlasflow.silver.orders_current AS o
  ON s.order_id = o.order_id AND o.is_deleted = FALSE
LEFT JOIN atlasflow.silver.customers_current AS c
  ON o.customer_id = c.customer_id AND c.is_deleted = FALSE
LEFT JOIN atlasflow.silver.carriers_current AS ca
  ON s.carrier_id = ca.carrier_id AND ca.is_deleted = FALSE
LEFT JOIN atlasflow.silver.warehouses_current AS w
  ON s.warehouse_id = w.warehouse_id AND w.is_deleted = FALSE
LEFT JOIN atlasflow.silver.inventory_current AS inv
  ON o.sku = inv.sku AND inv.is_deleted = FALSE
LEFT JOIN (
  SELECT shipment_id, MAX(delay_minutes) AS tracking_delay_minutes
  FROM atlasflow.silver.tracking_events_current
  WHERE is_deleted = FALSE
  GROUP BY shipment_id
) AS t ON s.shipment_id = t.shipment_id
LEFT JOIN (
  SELECT shipment_id, COUNT(*) AS active_disruption_count
  FROM atlasflow.silver.disruptions_current
  WHERE is_deleted = FALSE AND active = TRUE
  GROUP BY shipment_id
) AS d ON s.shipment_id = d.shipment_id
WHERE s.is_deleted = FALSE;
