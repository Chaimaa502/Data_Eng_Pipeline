-- AtlasFlow 2.0 - Bronze layer (Flink SQL)
-- Raw Debezium envelopes from Kafka land in an Iceberg table without business
-- interpretation. Replayable, immutable, schema-on-read friendly.
--
-- Template variables: ${KAFKA_BOOTSTRAP}, ${WAREHOUSE}

CREATE CATALOG IF NOT EXISTS atlasflow WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://iceberg-rest:8181',
  'warehouse' = '${WAREHOUSE}'
);

CREATE DATABASE IF NOT EXISTS atlasflow.bronze;

CREATE TABLE IF NOT EXISTS atlasflow.bronze.cdc_events (
  event_id      STRING,
  source_table  STRING,
  operation     STRING,
  entity_id     STRING,
  event_time    TIMESTAMP_LTZ(3),
  payload       STRING,
  kafka_topic   STRING,
  kafka_partition INT,
  kafka_offset  BIGINT,
  ingested_at   TIMESTAMP_LTZ(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'atlasflow.public\..*',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'atlasflow-bronze',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.fail-on-missing-field' = 'false',
  'json.ignore-parse-errors' = 'true'
);

INSERT INTO atlasflow.bronze.cdc_events
SELECT
  UUID() AS event_id,
  REGEXP_EXTRACT(kafka_topic, 'atlasflow\.public\.(.*)', 1) AS source_table,
  COALESCE(`op`, 'r') AS operation,
  COALESCE(
    JSON_VALUE(payload, '$.shipment_id'),
    JSON_VALUE(payload, '$.order_id'),
    JSON_VALUE(payload, '$.customer_id'),
    JSON_VALUE(payload, '$.carrier_id')
  ) AS entity_id,
  PROCTIME() AS event_time,
  payload,
  kafka_topic,
  kafka_partition,
  kafka_offset,
  PROCTIME() AS ingested_at
FROM default_catalog.default_database.kafka_cdc_source;
