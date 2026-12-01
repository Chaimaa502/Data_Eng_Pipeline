-- AtlasFlow 2.0 - Bronze Iceberg tables.
-- Append-only, replayable CDC envelopes. The primary key makes replays
-- idempotent through Iceberg upserts.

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

CREATE DATABASE IF NOT EXISTS atlasflow.bronze;

CREATE TABLE IF NOT EXISTS atlasflow.bronze.cdc_events (
  event_id         STRING,
  source_table     STRING,
  operation        STRING,
  entity_id        STRING,
  event_time       TIMESTAMP_LTZ(3),
  payload          STRING,
  kafka_topic      STRING,
  kafka_partition  INT,
  kafka_offset     BIGINT,
  ingested_at      TIMESTAMP_LTZ(3),
  PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
  'format-version'       = '2',
  'write.upsert.enabled' = 'true'
);
