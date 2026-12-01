-- AtlasFlow 2.0 - Bronze Kafka sources (real Flink SQL)
-- Executed by src/atlasflow/streaming/flink_submitter.py in the SQL Gateway.
-- Variables are rendered from src/atlasflow/streaming/flink_sql.py.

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
CREATE DATABASE IF NOT EXISTS atlasflow.silver;
CREATE DATABASE IF NOT EXISTS atlasflow.gold;

-- One raw Kafka stream for every Debezium topic. The value is the complete
-- Debezium envelope (before/after/source/op/ts_ms); no information is lost.
CREATE TABLE IF NOT EXISTS kafka_cdc_raw (
  raw_value        STRING,
  kafka_topic      STRING      METADATA FROM 'topic'     VIRTUAL,
  kafka_partition  INT         METADATA FROM 'partition' VIRTUAL,
  kafka_offset     BIGINT      METADATA FROM 'offset'    VIRTUAL,
  kafka_timestamp  TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
  'connector'                     = 'kafka',
  'topic-pattern'                 = 'atlasflow[.]public[.].*',
  'properties.bootstrap.servers'  = '${KAFKA_BOOTSTRAP}',
  'properties.group.id'           = 'atlasflow-bronze-cdc',
  'properties.auto.offset.reset'  = 'earliest',
  'scan.startup.mode'             = 'earliest-offset',
  'format'                        = 'raw',
  'raw.charset'                   = 'UTF-8'
);
