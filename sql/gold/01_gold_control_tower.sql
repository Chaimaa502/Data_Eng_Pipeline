-- AtlasFlow 2.0 - Gold layer (Flink SQL)
-- Rule-based control tower: one row per shipment, with explainable risk reasons.
-- ML predictions live in atlasflow.ml.delay_predictions and are joined in Trino
-- / Superset so an observed anomaly is never confused with a predicted delay.

CREATE DATABASE IF NOT EXISTS atlasflow.gold;

CREATE TABLE IF NOT EXISTS atlasflow.gold.shipment_control_tower (
  shipment_id             STRING,
  order_id                STRING,
  customer_name           STRING,
  carrier_name            STRING,
  warehouse_region        STRING,
  destination_country     STRING,
  shipment_status         STRING,
  tracking_delay_minutes  INT,
  order_quantity          INT,
  available_to_promise    INT,
  inventory_shortage_flag INT,
  active_disruption_count INT,
  risk_level              STRING,
  primary_risk_reason     STRING,
  refreshed_at            TIMESTAMP_LTZ(3),
  PRIMARY KEY (shipment_id) NOT ENFORCED
) WITH (
  'connector' = 'iceberg',
  'catalog-name' = 'atlasflow',
  'catalog-database' = 'gold',
  'catalog-table' = 'shipment_control_tower'
);

INSERT INTO atlasflow.gold.shipment_control_tower
SELECT
  s.shipment_id,
  s.order_id,
  c.customer_name,
  ca.carrier_name,
  w.region AS warehouse_region,
  c.destination_country,
  s.shipment_status,
  COALESCE(t.delay_minutes, 0) AS tracking_delay_minutes,
  o.quantity AS order_quantity,
  COALESCE(i.available_to_promise, 0) AS available_to_promise,
  CASE WHEN COALESCE(i.available_to_promise, 0) < o.quantity THEN 1 ELSE 0 END
      AS inventory_shortage_flag,
  COALESCE(d.active_count, 0) AS active_disruption_count,
  CASE
    WHEN s.shipment_status = 'delayed' THEN 'HIGH'
    WHEN COALESCE(i.available_to_promise, 0) < o.quantity THEN 'HIGH'
    WHEN COALESCE(d.active_count, 0) > 0 THEN 'MEDIUM'
    WHEN COALESCE(t.delay_minutes, 0) > 0 THEN 'WATCH'
    ELSE 'LOW'
  END AS risk_level,
  CASE
    WHEN s.shipment_status = 'delayed' THEN 'shipment_status_delayed'
    WHEN COALESCE(i.available_to_promise, 0) < o.quantity THEN 'inventory_shortage'
    WHEN COALESCE(d.active_count, 0) > 0 THEN 'active_disruption'
    WHEN COALESCE(t.delay_minutes, 0) > 0 THEN 'tracking_delay'
    ELSE 'none'
  END AS primary_risk_reason,
  PROCTIME() AS refreshed_at
FROM atlasflow.silver.shipments_current AS s
LEFT JOIN atlasflow.silver.orders_current AS o ON o.order_id = s.order_id
LEFT JOIN atlasflow.silver.customers_current AS c ON c.customer_id = o.customer_id
LEFT JOIN atlasflow.silver.carriers_current AS ca ON ca.carrier_id = s.carrier_id
LEFT JOIN atlasflow.silver.warehouses_current AS w ON w.warehouse_id = s.warehouse_id
LEFT JOIN (
  SELECT shipment_id, MAX(delay_minutes) AS delay_minutes
  FROM atlasflow.silver.tracking_events_current
  GROUP BY shipment_id
) AS t ON t.shipment_id = s.shipment_id
LEFT JOIN (
  SELECT shipment_id, COUNT(*) AS active_count
  FROM atlasflow.silver.disruptions_current
  WHERE active = TRUE
  GROUP BY shipment_id
) AS d ON d.shipment_id = s.shipment_id
LEFT JOIN atlasflow.silver.inventory_current AS i ON i.sku = o.sku;
