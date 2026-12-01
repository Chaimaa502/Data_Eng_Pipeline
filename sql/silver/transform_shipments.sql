-- AtlasFlow 2.0 - Silver shipments.
-- Debezium shipment changes -> current-state Iceberg table (upsert by id).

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

CREATE DATABASE IF NOT EXISTS atlasflow.silver;

CREATE TABLE IF NOT EXISTS kafka_shipments (
  raw_value  STRING,
  kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
  kafka_partition INT METADATA FROM 'partition' VIRTUAL
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'atlasflow.public.shipments',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id'          = 'atlasflow-silver-shipments',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode'            = 'earliest-offset',
  'format'                       = 'raw',
  'raw.charset'                  = 'UTF-8'
);

CREATE TABLE IF NOT EXISTS atlasflow.silver.shipments_current (
  shipment_id          STRING,
  order_id             STRING,
  carrier_id           STRING,
  warehouse_id         STRING,
  shipment_status      STRING,
  shipped_at           STRING,
  promised_delivery_at STRING,
  actual_delivery_at   STRING,
  updated_at           STRING,
  operation            STRING,
  is_deleted           BOOLEAN,
  event_time           TIMESTAMP_LTZ(3),
  kafka_offset         BIGINT,
  PRIMARY KEY (shipment_id) NOT ENFORCED
) WITH (
  'format-version'       = '2',
  'write.upsert.enabled' = 'true'
);

SET 'pipeline.name' = 'atlasflow-silver-shipments';

INSERT INTO atlasflow.silver.shipments_current
SELECT
  COALESCE(JSON_VALUE(raw_value, '$.after.shipment_id'), JSON_VALUE(raw_value, '$.before.shipment_id')) AS shipment_id,
  COALESCE(JSON_VALUE(raw_value, '$.after.order_id'), JSON_VALUE(raw_value, '$.before.order_id')) AS order_id,
  COALESCE(JSON_VALUE(raw_value, '$.after.carrier_id'), JSON_VALUE(raw_value, '$.before.carrier_id')) AS carrier_id,
  COALESCE(JSON_VALUE(raw_value, '$.after.warehouse_id'), JSON_VALUE(raw_value, '$.before.warehouse_id')) AS warehouse_id,
  COALESCE(JSON_VALUE(raw_value, '$.after.shipment_status'), JSON_VALUE(raw_value, '$.before.shipment_status')) AS shipment_status,
  COALESCE(JSON_VALUE(raw_value, '$.after.shipped_at'), JSON_VALUE(raw_value, '$.before.shipped_at')) AS shipped_at,
  COALESCE(JSON_VALUE(raw_value, '$.after.promised_delivery_at'), JSON_VALUE(raw_value, '$.before.promised_delivery_at')) AS promised_delivery_at,
  COALESCE(JSON_VALUE(raw_value, '$.after.actual_delivery_at'), JSON_VALUE(raw_value, '$.before.actual_delivery_at')) AS actual_delivery_at,
  COALESCE(JSON_VALUE(raw_value, '$.after.updated_at'), JSON_VALUE(raw_value, '$.before.updated_at')) AS updated_at,
  JSON_VALUE(raw_value, '$.op') AS operation,
  CASE WHEN JSON_VALUE(raw_value, '$.op') = 'd' THEN TRUE ELSE FALSE END AS is_deleted,
  TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT), 3) AS event_time,
  kafka_offset
FROM kafka_shipments
WHERE COALESCE(JSON_VALUE(raw_value, '$.after.shipment_id'), JSON_VALUE(raw_value, '$.before.shipment_id')) IS NOT NULL;
