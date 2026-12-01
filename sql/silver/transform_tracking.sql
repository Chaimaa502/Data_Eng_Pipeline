-- AtlasFlow 2.0 - Silver tracking events.
-- Debezium tracking changes -> Iceberg current table (upsert by event_id).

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

CREATE TABLE IF NOT EXISTS kafka_tracking (
  raw_value  STRING,
  kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
  kafka_partition INT METADATA FROM 'partition' VIRTUAL
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'atlasflow.public.tracking_events',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id'          = 'atlasflow-silver-tracking',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode'            = 'earliest-offset',
  'format'                       = 'raw',
  'raw.charset'                  = 'UTF-8'
);

CREATE TABLE IF NOT EXISTS atlasflow.silver.tracking_events_current (
  event_id        STRING,
  shipment_id     STRING,
  event_type      STRING,
  event_time      STRING,
  delay_minutes   INT,
  location        STRING,
  operation       STRING,
  is_deleted      BOOLEAN,
  ingested_at     TIMESTAMP_LTZ(3),
  kafka_offset    BIGINT,
  PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
  'format-version'       = '2',
  'write.upsert.enabled' = 'true'
);

SET 'pipeline.name' = 'atlasflow-silver-tracking';

INSERT INTO atlasflow.silver.tracking_events_current
SELECT
  COALESCE(JSON_VALUE(raw_value, '$.after.event_id'), JSON_VALUE(raw_value, '$.before.event_id')) AS event_id,
  COALESCE(JSON_VALUE(raw_value, '$.after.shipment_id'), JSON_VALUE(raw_value, '$.before.shipment_id')) AS shipment_id,
  COALESCE(JSON_VALUE(raw_value, '$.after.event_type'), JSON_VALUE(raw_value, '$.before.event_type')) AS event_type,
  COALESCE(JSON_VALUE(raw_value, '$.after.event_time'), JSON_VALUE(raw_value, '$.before.event_time')) AS event_time,
  CAST(COALESCE(JSON_VALUE(raw_value, '$.after.delay_minutes'), JSON_VALUE(raw_value, '$.before.delay_minutes')) AS INT) AS delay_minutes,
  COALESCE(JSON_VALUE(raw_value, '$.after.location'), JSON_VALUE(raw_value, '$.before.location')) AS location,
  JSON_VALUE(raw_value, '$.op') AS operation,
  CASE WHEN JSON_VALUE(raw_value, '$.op') = 'd' THEN TRUE ELSE FALSE END AS is_deleted,
  TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT), 3) AS ingested_at,
  kafka_offset
FROM kafka_tracking
WHERE COALESCE(JSON_VALUE(raw_value, '$.after.event_id'), JSON_VALUE(raw_value, '$.before.event_id')) IS NOT NULL;
