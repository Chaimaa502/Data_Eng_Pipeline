-- AtlasFlow 2.0 - Silver layer (Flink SQL)
-- Normalizes CDC events into queryable, deduplicated current-state tables.
-- Template variables: ${KAFKA_BOOTSTRAP}

CREATE DATABASE IF NOT EXISTS atlasflow.silver;

CREATE TABLE IF NOT EXISTS atlasflow.silver.shipments_current (
  shipment_id           STRING,
  order_id              STRING,
  carrier_id            STRING,
  warehouse_id          STRING,
  shipment_status       STRING,
  shipped_at            TIMESTAMP_LTZ(3),
  promised_delivery_at  TIMESTAMP_LTZ(3),
  actual_delivery_at    TIMESTAMP_LTZ(3),
  updated_at            TIMESTAMP_LTZ(3),
  PRIMARY KEY (shipment_id) NOT ENFORCED
) WITH (
  'connector' = 'iceberg',
  'catalog-name' = 'atlasflow',
  'catalog-database' = 'silver',
  'catalog-table' = 'shipments_current'
);

CREATE TABLE IF NOT EXISTS atlasflow.silver.tracking_events_current (
  event_id      STRING,
  shipment_id   STRING,
  event_type    STRING,
  event_time    TIMESTAMP_LTZ(3),
  delay_minutes INT,
  location      STRING,
  updated_at    TIMESTAMP_LTZ(3),
  PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
  'connector' = 'iceberg',
  'catalog-name' = 'atlasflow',
  'catalog-database' = 'silver',
  'catalog-table' = 'tracking_events_current'
);

CREATE TABLE IF NOT EXISTS atlasflow.silver.disruptions_current (
  disruption_id STRING,
  shipment_id   STRING,
  severity      STRING,
  active        BOOLEAN,
  description   STRING,
  updated_at    TIMESTAMP_LTZ(3),
  PRIMARY KEY (disruption_id) NOT ENFORCED
) WITH (
  'connector' = 'iceberg',
  'catalog-name' = 'atlasflow',
  'catalog-database' = 'silver',
  'catalog-table' = 'disruptions_current'
);

-- Upsert pattern: the latest CDC event per key wins.
INSERT INTO atlasflow.silver.shipments_current
SELECT shipment_id, order_id, carrier_id, warehouse_id, shipment_status,
       shipped_at, promised_delivery_at, actual_delivery_at, ingested_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY entity_id ORDER BY event_time DESC) AS rn
  FROM atlasflow.bronze.cdc_events
  WHERE source_table = 'shipments'
) WHERE rn = 1;
