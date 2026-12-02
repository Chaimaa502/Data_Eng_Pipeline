-- AtlasFlow 2.0 - Silver dimensions.
-- Every operational table captured by Debezium becomes an Iceberg current table.
-- One Flink SQL file, several streaming INSERT jobs (names are set explicitly).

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

-- Dimensions are small and change slowly. Running them as bounded batch jobs
-- (replayed from the Kafka topics on each refresh) keeps the streaming cluster
-- small while still materialising every CDC table into Iceberg.
SET 'execution.runtime-mode' = 'batch';

CREATE TABLE IF NOT EXISTS kafka_customers (
  raw_value STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'atlasflow.public.customers',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'atlasflow-silver-customers',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset',
  'format' = 'raw', 'raw.charset' = 'UTF-8'
);

CREATE TABLE IF NOT EXISTS kafka_carriers (
  raw_value STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'atlasflow.public.carriers',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'atlasflow-silver-carriers',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset',
  'format' = 'raw', 'raw.charset' = 'UTF-8'
);

CREATE TABLE IF NOT EXISTS kafka_warehouses (
  raw_value STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'atlasflow.public.warehouses',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'atlasflow-silver-warehouses',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset',
  'format' = 'raw', 'raw.charset' = 'UTF-8'
);

CREATE TABLE IF NOT EXISTS kafka_orders (
  raw_value STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'atlasflow.public.orders',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'atlasflow-silver-orders',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset',
  'format' = 'raw', 'raw.charset' = 'UTF-8'
);

CREATE TABLE IF NOT EXISTS kafka_inventory (
  raw_value STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'atlasflow.public.inventory',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'atlasflow-silver-inventory',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset',
  'format' = 'raw', 'raw.charset' = 'UTF-8'
);

CREATE TABLE IF NOT EXISTS kafka_disruptions (
  raw_value STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'atlasflow.public.disruptions',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'atlasflow-silver-disruptions',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'earliest-offset', 'scan.bounded.mode' = 'latest-offset',
  'format' = 'raw', 'raw.charset' = 'UTF-8'
);

CREATE TABLE IF NOT EXISTS atlasflow.silver.customers_current (
  customer_id STRING, customer_name STRING, destination_country STRING,
  operation STRING, is_deleted BOOLEAN, event_time TIMESTAMP_LTZ(3),
  PRIMARY KEY (customer_id) NOT ENFORCED
) WITH ('format-version' = '2', 'write.upsert.enabled' = 'true');

CREATE TABLE IF NOT EXISTS atlasflow.silver.carriers_current (
  carrier_id STRING, carrier_name STRING, service_level STRING,
  operation STRING, is_deleted BOOLEAN, event_time TIMESTAMP_LTZ(3),
  PRIMARY KEY (carrier_id) NOT ENFORCED
) WITH ('format-version' = '2', 'write.upsert.enabled' = 'true');

CREATE TABLE IF NOT EXISTS atlasflow.silver.warehouses_current (
  warehouse_id STRING, warehouse_name STRING, region STRING,
  operation STRING, is_deleted BOOLEAN, event_time TIMESTAMP_LTZ(3),
  PRIMARY KEY (warehouse_id) NOT ENFORCED
) WITH ('format-version' = '2', 'write.upsert.enabled' = 'true');

CREATE TABLE IF NOT EXISTS atlasflow.silver.orders_current (
  order_id STRING, external_order_id STRING, customer_id STRING, status STRING,
  sku STRING, quantity INT, order_created_at STRING, promised_delivery_at STRING,
  operation STRING, is_deleted BOOLEAN, event_time TIMESTAMP_LTZ(3),
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH ('format-version' = '2', 'write.upsert.enabled' = 'true');

CREATE TABLE IF NOT EXISTS atlasflow.silver.inventory_current (
  sku STRING, warehouse_id STRING, available_to_promise INT, updated_at STRING,
  operation STRING, is_deleted BOOLEAN, event_time TIMESTAMP_LTZ(3),
  PRIMARY KEY (sku) NOT ENFORCED
) WITH ('format-version' = '2', 'write.upsert.enabled' = 'true');

CREATE TABLE IF NOT EXISTS atlasflow.silver.disruptions_current (
  disruption_id STRING, shipment_id STRING, severity STRING, active BOOLEAN,
  description STRING, created_at STRING,
  operation STRING, is_deleted BOOLEAN, event_time TIMESTAMP_LTZ(3),
  PRIMARY KEY (disruption_id) NOT ENFORCED
) WITH ('format-version' = '2', 'write.upsert.enabled' = 'true');

SET 'pipeline.name' = 'atlasflow-silver-customers';
INSERT INTO atlasflow.silver.customers_current
SELECT customer_id, customer_name, destination_country, operation, is_deleted, event_time
FROM (
  SELECT
    COALESCE(JSON_VALUE(raw_value, '$.after.customer_id'), JSON_VALUE(raw_value, '$.before.customer_id')) AS customer_id,
    COALESCE(JSON_VALUE(raw_value, '$.after.customer_name'), JSON_VALUE(raw_value, '$.before.customer_name')) AS customer_name,
    COALESCE(JSON_VALUE(raw_value, '$.after.destination_country'), JSON_VALUE(raw_value, '$.before.destination_country')) AS destination_country,
    JSON_VALUE(raw_value, '$.op') AS operation,
    CASE WHEN JSON_VALUE(raw_value, '$.op') = 'd' THEN TRUE ELSE FALSE END AS is_deleted,
    TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT), 3) AS event_time,
    ROW_NUMBER() OVER (
      PARTITION BY COALESCE(JSON_VALUE(raw_value, '$.after.customer_id'), JSON_VALUE(raw_value, '$.before.customer_id'))
      ORDER BY CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT) DESC
    ) AS rn
  FROM kafka_customers
  WHERE COALESCE(JSON_VALUE(raw_value, '$.after.customer_id'), JSON_VALUE(raw_value, '$.before.customer_id')) IS NOT NULL
) AS latest
WHERE rn = 1;

SET 'pipeline.name' = 'atlasflow-silver-carriers';
INSERT INTO atlasflow.silver.carriers_current
SELECT carrier_id, carrier_name, service_level, operation, is_deleted, event_time
FROM (
  SELECT
    COALESCE(JSON_VALUE(raw_value, '$.after.carrier_id'), JSON_VALUE(raw_value, '$.before.carrier_id')) AS carrier_id,
    COALESCE(JSON_VALUE(raw_value, '$.after.carrier_name'), JSON_VALUE(raw_value, '$.before.carrier_name')) AS carrier_name,
    COALESCE(JSON_VALUE(raw_value, '$.after.service_level'), JSON_VALUE(raw_value, '$.before.service_level')) AS service_level,
    JSON_VALUE(raw_value, '$.op') AS operation,
    CASE WHEN JSON_VALUE(raw_value, '$.op') = 'd' THEN TRUE ELSE FALSE END AS is_deleted,
    TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT), 3) AS event_time,
    ROW_NUMBER() OVER (
      PARTITION BY COALESCE(JSON_VALUE(raw_value, '$.after.carrier_id'), JSON_VALUE(raw_value, '$.before.carrier_id'))
      ORDER BY CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT) DESC
    ) AS rn
  FROM kafka_carriers
  WHERE COALESCE(JSON_VALUE(raw_value, '$.after.carrier_id'), JSON_VALUE(raw_value, '$.before.carrier_id')) IS NOT NULL
) AS latest
WHERE rn = 1;

SET 'pipeline.name' = 'atlasflow-silver-warehouses';
INSERT INTO atlasflow.silver.warehouses_current
SELECT warehouse_id, warehouse_name, region, operation, is_deleted, event_time
FROM (
  SELECT
    COALESCE(JSON_VALUE(raw_value, '$.after.warehouse_id'), JSON_VALUE(raw_value, '$.before.warehouse_id')) AS warehouse_id,
    COALESCE(JSON_VALUE(raw_value, '$.after.warehouse_name'), JSON_VALUE(raw_value, '$.before.warehouse_name')) AS warehouse_name,
    COALESCE(JSON_VALUE(raw_value, '$.after.region'), JSON_VALUE(raw_value, '$.before.region')) AS region,
    JSON_VALUE(raw_value, '$.op') AS operation,
    CASE WHEN JSON_VALUE(raw_value, '$.op') = 'd' THEN TRUE ELSE FALSE END AS is_deleted,
    TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT), 3) AS event_time,
    ROW_NUMBER() OVER (
      PARTITION BY COALESCE(JSON_VALUE(raw_value, '$.after.warehouse_id'), JSON_VALUE(raw_value, '$.before.warehouse_id'))
      ORDER BY CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT) DESC
    ) AS rn
  FROM kafka_warehouses
  WHERE COALESCE(JSON_VALUE(raw_value, '$.after.warehouse_id'), JSON_VALUE(raw_value, '$.before.warehouse_id')) IS NOT NULL
) AS latest
WHERE rn = 1;

SET 'pipeline.name' = 'atlasflow-silver-orders';
INSERT INTO atlasflow.silver.orders_current
SELECT order_id, external_order_id, customer_id, status, sku, quantity,
       order_created_at, promised_delivery_at, operation, is_deleted, event_time
FROM (
  SELECT
    COALESCE(JSON_VALUE(raw_value, '$.after.order_id'), JSON_VALUE(raw_value, '$.before.order_id')) AS order_id,
    COALESCE(JSON_VALUE(raw_value, '$.after.external_order_id'), JSON_VALUE(raw_value, '$.before.external_order_id')) AS external_order_id,
    COALESCE(JSON_VALUE(raw_value, '$.after.customer_id'), JSON_VALUE(raw_value, '$.before.customer_id')) AS customer_id,
    COALESCE(JSON_VALUE(raw_value, '$.after.status'), JSON_VALUE(raw_value, '$.before.status')) AS status,
    COALESCE(JSON_VALUE(raw_value, '$.after.sku'), JSON_VALUE(raw_value, '$.before.sku')) AS sku,
    CAST(COALESCE(JSON_VALUE(raw_value, '$.after.quantity'), JSON_VALUE(raw_value, '$.before.quantity')) AS INT) AS quantity,
    COALESCE(JSON_VALUE(raw_value, '$.after.order_created_at'), JSON_VALUE(raw_value, '$.before.order_created_at')) AS order_created_at,
    COALESCE(JSON_VALUE(raw_value, '$.after.promised_delivery_at'), JSON_VALUE(raw_value, '$.before.promised_delivery_at')) AS promised_delivery_at,
    JSON_VALUE(raw_value, '$.op') AS operation,
    CASE WHEN JSON_VALUE(raw_value, '$.op') = 'd' THEN TRUE ELSE FALSE END AS is_deleted,
    TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT), 3) AS event_time,
    ROW_NUMBER() OVER (
      PARTITION BY COALESCE(JSON_VALUE(raw_value, '$.after.order_id'), JSON_VALUE(raw_value, '$.before.order_id'))
      ORDER BY CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT) DESC
    ) AS rn
  FROM kafka_orders
  WHERE COALESCE(JSON_VALUE(raw_value, '$.after.order_id'), JSON_VALUE(raw_value, '$.before.order_id')) IS NOT NULL
) AS latest
WHERE rn = 1;

SET 'pipeline.name' = 'atlasflow-silver-inventory';
INSERT INTO atlasflow.silver.inventory_current
SELECT sku, warehouse_id, available_to_promise, updated_at, operation, is_deleted, event_time
FROM (
  SELECT
    COALESCE(JSON_VALUE(raw_value, '$.after.sku'), JSON_VALUE(raw_value, '$.before.sku')) AS sku,
    COALESCE(JSON_VALUE(raw_value, '$.after.warehouse_id'), JSON_VALUE(raw_value, '$.before.warehouse_id')) AS warehouse_id,
    CAST(COALESCE(JSON_VALUE(raw_value, '$.after.available_to_promise'), JSON_VALUE(raw_value, '$.before.available_to_promise')) AS INT) AS available_to_promise,
    COALESCE(JSON_VALUE(raw_value, '$.after.updated_at'), JSON_VALUE(raw_value, '$.before.updated_at')) AS updated_at,
    JSON_VALUE(raw_value, '$.op') AS operation,
    CASE WHEN JSON_VALUE(raw_value, '$.op') = 'd' THEN TRUE ELSE FALSE END AS is_deleted,
    TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT), 3) AS event_time,
    ROW_NUMBER() OVER (
      PARTITION BY COALESCE(JSON_VALUE(raw_value, '$.after.sku'), JSON_VALUE(raw_value, '$.before.sku'))
      ORDER BY CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT) DESC
    ) AS rn
  FROM kafka_inventory
  WHERE COALESCE(JSON_VALUE(raw_value, '$.after.sku'), JSON_VALUE(raw_value, '$.before.sku')) IS NOT NULL
) AS latest
WHERE rn = 1;

SET 'pipeline.name' = 'atlasflow-silver-disruptions';
INSERT INTO atlasflow.silver.disruptions_current
SELECT disruption_id, shipment_id, severity, active, description, created_at,
       operation, is_deleted, event_time
FROM (
  SELECT
    COALESCE(JSON_VALUE(raw_value, '$.after.disruption_id'), JSON_VALUE(raw_value, '$.before.disruption_id')) AS disruption_id,
    COALESCE(JSON_VALUE(raw_value, '$.after.shipment_id'), JSON_VALUE(raw_value, '$.before.shipment_id')) AS shipment_id,
    COALESCE(JSON_VALUE(raw_value, '$.after.severity'), JSON_VALUE(raw_value, '$.before.severity')) AS severity,
    CAST(COALESCE(JSON_VALUE(raw_value, '$.after.active'), JSON_VALUE(raw_value, '$.before.active')) AS BOOLEAN) AS active,
    COALESCE(JSON_VALUE(raw_value, '$.after.description'), JSON_VALUE(raw_value, '$.before.description')) AS description,
    COALESCE(JSON_VALUE(raw_value, '$.after.created_at'), JSON_VALUE(raw_value, '$.before.created_at')) AS created_at,
    JSON_VALUE(raw_value, '$.op') AS operation,
    CASE WHEN JSON_VALUE(raw_value, '$.op') = 'd' THEN TRUE ELSE FALSE END AS is_deleted,
    TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT), 3) AS event_time,
    ROW_NUMBER() OVER (
      PARTITION BY COALESCE(JSON_VALUE(raw_value, '$.after.disruption_id'), JSON_VALUE(raw_value, '$.before.disruption_id'))
      ORDER BY CAST(JSON_VALUE(raw_value, '$.ts_ms') AS BIGINT) DESC
    ) AS rn
  FROM kafka_disruptions
  WHERE COALESCE(JSON_VALUE(raw_value, '$.after.disruption_id'), JSON_VALUE(raw_value, '$.before.disruption_id')) IS NOT NULL
) AS latest
WHERE rn = 1;
