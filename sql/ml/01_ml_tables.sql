-- AtlasFlow 2.0 - ML serving tables (Flink SQL / Iceberg)
-- Historical labels are produced by the Python generator; predictions are
-- written by the FastAPI service and by the Airflow scoring task.
--
-- The label is is_late = actual_delivery_at > promised_delivery_at.
-- actual_delivery_at is never exposed as a model feature.

CREATE DATABASE IF NOT EXISTS atlasflow.ml;

CREATE TABLE IF NOT EXISTS atlasflow.ml.delivery_history (
  shipment_id           STRING,
  order_id              STRING,
  carrier_id            STRING,
  carrier_name          STRING,
  service_level         STRING,
  destination_country   STRING,
  order_quantity        INT,
  available_inventory   INT,
  current_delay_minutes INT,
  active_disruption     INT,
  disruption_severity   STRING,
  shipment_status       STRING,
  order_created_at      TIMESTAMP_LTZ(3),
  promised_delivery_at  TIMESTAMP_LTZ(3),
  actual_delivery_at    TIMESTAMP_LTZ(3),
  is_late               INT,
  data_split            STRING,
  generated_at          TIMESTAMP_LTZ(3)
) WITH (
  'connector' = 'iceberg',
  'catalog-name' = 'atlasflow',
  'catalog-database' = 'ml',
  'catalog-table' = 'delivery_history'
);

CREATE TABLE IF NOT EXISTS atlasflow.ml.delay_predictions (
  prediction_id     BIGINT,
  shipment_id       STRING,
  delay_probability DOUBLE,
  predicted_late    INT,
  threshold         DOUBLE,
  model_name        STRING,
  model_version     STRING,
  run_id            STRING,
  predicted_at      TIMESTAMP_LTZ(3),
  PRIMARY KEY (prediction_id) NOT ENFORCED
) WITH (
  'connector' = 'iceberg',
  'catalog-name' = 'atlasflow',
  'catalog-database' = 'ml',
  'catalog-table' = 'delay_predictions'
);
