-- AtlasFlow 2.0 - Gold delivery performance aggregate.
-- Consumed by Trino and Superset (late rate by carrier and region).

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

CREATE TABLE IF NOT EXISTS atlasflow.gold.delivery_performance (
  carrier_name                 STRING,
  warehouse_region             STRING,
  shipments                    BIGINT,
  late_shipments               BIGINT,
  late_rate                    DOUBLE,
  avg_tracking_delay_minutes   DOUBLE,
  refreshed_at                 TIMESTAMP_LTZ(3),
  PRIMARY KEY (carrier_name, warehouse_region) NOT ENFORCED
) WITH (
  'format-version'       = '2',
  'write.upsert.enabled' = 'true'
);

SET 'pipeline.name' = 'atlasflow-gold-delivery-performance';

INSERT INTO atlasflow.gold.delivery_performance
SELECT
  COALESCE(carrier_name, 'UNKNOWN') AS carrier_name,
  COALESCE(warehouse_region, 'UNKNOWN') AS warehouse_region,
  CAST(COUNT(*) AS BIGINT) AS shipments,
  CAST(SUM(CASE WHEN is_late THEN 1 ELSE 0 END) AS BIGINT) AS late_shipments,
  CAST(SUM(CASE WHEN is_late THEN 1 ELSE 0 END) AS DOUBLE) / CAST(COUNT(*) AS DOUBLE) AS late_rate,
  CAST(AVG(COALESCE(tracking_delay_minutes, 0)) AS DOUBLE) AS avg_tracking_delay_minutes,
  CURRENT_TIMESTAMP AS refreshed_at
FROM atlasflow.gold.shipment_control_tower
GROUP BY carrier_name, warehouse_region;
