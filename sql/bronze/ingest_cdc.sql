-- AtlasFlow 2.0 - Bronze ingestion job.
-- Kafka (Debezium envelope JSON) -> Iceberg bronze.cdc_events.
-- Submitted as a long-running streaming job by flink_submitter.py.

SET 'pipeline.name' = 'atlasflow-bronze-cdc';

INSERT INTO atlasflow.bronze.cdc_events
SELECT
  CONCAT(kafka_topic, '-', CAST(kafka_partition AS STRING), '-', CAST(kafka_offset AS STRING)) AS event_id,
  JSON_VALUE(raw_value, '$.source.table') AS source_table,
  JSON_VALUE(raw_value, '$.op') AS operation,
  COALESCE(
    JSON_VALUE(raw_value, '$.after.customer_id'),
    JSON_VALUE(raw_value, '$.after.order_id'),
    JSON_VALUE(raw_value, '$.after.shipment_id'),
    JSON_VALUE(raw_value, '$.after.sku'),
    JSON_VALUE(raw_value, '$.after.carrier_id'),
    JSON_VALUE(raw_value, '$.after.warehouse_id'),
    JSON_VALUE(raw_value, '$.after.event_id'),
    JSON_VALUE(raw_value, '$.after.disruption_id'),
    JSON_VALUE(raw_value, '$.before.customer_id'),
    JSON_VALUE(raw_value, '$.before.order_id'),
    JSON_VALUE(raw_value, '$.before.shipment_id'),
    JSON_VALUE(raw_value, '$.before.sku'),
    JSON_VALUE(raw_value, '$.before.carrier_id'),
    JSON_VALUE(raw_value, '$.before.warehouse_id'),
    JSON_VALUE(raw_value, '$.before.event_id'),
    JSON_VALUE(raw_value, '$.before.disruption_id')
  ) AS entity_id,
  TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT), 3) AS event_time,
  raw_value AS payload,
  kafka_topic,
  kafka_partition,
  kafka_offset,
  PROCTIME() AS ingested_at
FROM kafka_cdc_raw
WHERE JSON_VALUE(raw_value, '$.op') IS NOT NULL;
