-- AtlasFlow Python Edition - SQLite schema
-- Seven operational tables, one CDC outbox, and the Bronze/Silver/Gold layers.

PRAGMA foreign_keys = ON;

-- ---------------------------------------------------------------------------
-- Operational source tables (replacement for PostgreSQL atlasflow_ops)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS customers (
    customer_id       TEXT PRIMARY KEY,
    customer_name     TEXT NOT NULL,
    customer_segment  TEXT NOT NULL,
    country_code      TEXT NOT NULL,
    created_at        TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    updated_at        TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE TABLE IF NOT EXISTS orders (
    order_id              TEXT PRIMARY KEY,
    external_order_ref    TEXT NOT NULL UNIQUE,
    customer_id           TEXT NOT NULL REFERENCES customers(customer_id),
    status                TEXT NOT NULL,
    product_sku           TEXT NOT NULL,
    quantity              INTEGER NOT NULL CHECK (quantity > 0),
    order_value           REAL NOT NULL CHECK (order_value >= 0),
    currency              TEXT NOT NULL,
    order_created_at      TEXT NOT NULL,
    promised_delivery_at  TEXT NOT NULL,
    destination_country   TEXT NOT NULL,
    updated_at            TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders(customer_id);

CREATE TABLE IF NOT EXISTS inventory_balances (
    warehouse_id       TEXT NOT NULL,
    warehouse_name     TEXT NOT NULL,
    region             TEXT NOT NULL,
    product_sku        TEXT NOT NULL,
    on_hand_quantity   INTEGER NOT NULL CHECK (on_hand_quantity >= 0),
    reserved_quantity  INTEGER NOT NULL CHECK (reserved_quantity >= 0),
    damaged_quantity   INTEGER NOT NULL DEFAULT 0 CHECK (damaged_quantity >= 0),
    updated_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (warehouse_id, product_sku),
    CHECK (reserved_quantity + damaged_quantity <= on_hand_quantity)
);

CREATE TABLE IF NOT EXISTS carriers (
    carrier_id    TEXT PRIMARY KEY,
    carrier_name  TEXT NOT NULL,
    service_level TEXT NOT NULL,
    home_region   TEXT NOT NULL,
    active        INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    updated_at    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE TABLE IF NOT EXISTS shipments (
    shipment_id          TEXT PRIMARY KEY,
    order_id             TEXT NOT NULL REFERENCES orders(order_id),
    carrier_id           TEXT NOT NULL REFERENCES carriers(carrier_id),
    origin_warehouse_id  TEXT NOT NULL,
    status               TEXT NOT NULL,
    planned_arrival_at   TEXT,
    actual_delivery_at   TEXT,
    source_version       INTEGER NOT NULL DEFAULT 1 CHECK (source_version > 0),
    updated_at           TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE INDEX IF NOT EXISTS idx_shipments_order ON shipments(order_id);

CREATE TABLE IF NOT EXISTS tracking_events (
    event_id       TEXT PRIMARY KEY,
    shipment_id    TEXT NOT NULL REFERENCES shipments(shipment_id),
    event_type     TEXT NOT NULL,
    event_time     TEXT NOT NULL,
    location       TEXT NOT NULL,
    delay_minutes  INTEGER NOT NULL DEFAULT 0,
    source         TEXT NOT NULL DEFAULT 'synthetic-generator'
);
CREATE INDEX IF NOT EXISTS idx_tracking_shipment_time
    ON tracking_events(shipment_id, event_time);

CREATE TABLE IF NOT EXISTS disruptions (
    disruption_id          TEXT PRIMARY KEY,
    shipment_id            TEXT REFERENCES shipments(shipment_id),
    disruption_type        TEXT NOT NULL,
    severity               TEXT NOT NULL,
    location               TEXT NOT NULL,
    started_at             TEXT NOT NULL,
    expected_delay_minutes INTEGER NOT NULL DEFAULT 0,
    active                 INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    description            TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_disruptions_shipment_active
    ON disruptions(shipment_id, active);

-- ---------------------------------------------------------------------------
-- CDC outbox: written atomically by SQLite triggers, published by cdc.py
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cdc_outbox (
    outbox_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name   TEXT NOT NULL,
    operation    TEXT NOT NULL CHECK (operation IN ('c', 'u', 'd')),
    row_key      TEXT,
    before_json  TEXT,
    after_json   TEXT,
    captured_at  TEXT NOT NULL,
    topic        TEXT NOT NULL,
    published_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_cdc_outbox_pending
    ON cdc_outbox(published_at, outbox_id);

-- ---------------------------------------------------------------------------
-- Bronze: raw Debezium-shaped envelopes
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze_cdc_events (
    bronze_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    outbox_id       INTEGER NOT NULL UNIQUE,
    kafka_key       TEXT,
    raw_payload     TEXT NOT NULL,
    topic_name      TEXT NOT NULL,
    partition_id    INTEGER NOT NULL,
    offset_value    INTEGER NOT NULL,
    kafka_timestamp TEXT,
    ingested_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_bronze_topic_offset
    ON bronze_cdc_events(topic_name, partition_id, offset_value);

-- ---------------------------------------------------------------------------
-- Silver: normalized append-only CDC history
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver_cdc_changes (
    silver_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    bronze_id        INTEGER NOT NULL UNIQUE,
    source_table     TEXT,
    operation        TEXT,
    entity_id        TEXT,
    event_time       TEXT,

    customer_id      TEXT,
    customer_name    TEXT,
    customer_segment TEXT,
    customer_country TEXT,

    order_id         TEXT,
    external_order_ref TEXT,
    order_customer_id  TEXT,
    order_status       TEXT,
    product_sku        TEXT,
    order_quantity     INTEGER,
    order_value        TEXT,
    currency           TEXT,
    order_created_at   TEXT,
    promised_delivery_at TEXT,
    destination_country  TEXT,

    warehouse_id      TEXT,
    warehouse_name    TEXT,
    region            TEXT,
    on_hand_quantity  INTEGER,
    reserved_quantity INTEGER,
    damaged_quantity  INTEGER,

    carrier_id    TEXT,
    carrier_name  TEXT,
    service_level TEXT,
    home_region   TEXT,

    shipment_id          TEXT,
    shipment_order_id    TEXT,
    shipment_carrier_id  TEXT,
    origin_warehouse_id  TEXT,
    shipment_status      TEXT,
    planned_arrival_at   TEXT,
    actual_delivery_at   TEXT,

    tracking_event_id       TEXT,
    tracking_shipment_id    TEXT,
    tracking_event_type     TEXT,
    tracking_event_time     TEXT,
    tracking_location       TEXT,
    tracking_delay_minutes  INTEGER,

    disruption_id                   TEXT,
    disruption_shipment_id          TEXT,
    disruption_type                 TEXT,
    disruption_severity             TEXT,
    disruption_location             TEXT,
    disruption_started_at           TEXT,
    disruption_expected_delay_minutes INTEGER,
    disruption_active               TEXT,

    quality_status TEXT,
    kafka_topic    TEXT,
    kafka_partition INTEGER,
    kafka_offset   INTEGER,
    raw_payload    TEXT,
    ingested_at    TEXT
);
CREATE INDEX IF NOT EXISTS idx_silver_entity
    ON silver_cdc_changes(source_table, entity_id, event_time);
CREATE INDEX IF NOT EXISTS idx_silver_tracking
    ON silver_cdc_changes(tracking_shipment_id, event_time);

-- ---------------------------------------------------------------------------
-- Gold: one keyed row per shipment (replacement for the Flink upsert sink)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold_shipment_control_tower (
    shipment_id       TEXT PRIMARY KEY,
    order_id          TEXT,
    external_order_ref TEXT,
    customer_id       TEXT,
    customer_name     TEXT,
    customer_segment  TEXT,
    shipment_status   TEXT,
    carrier_id        TEXT,
    carrier_name      TEXT,
    origin_warehouse_id TEXT,
    warehouse_region  TEXT,
    destination_country TEXT,
    product_sku       TEXT,
    order_quantity    INTEGER,
    available_to_promise INTEGER,
    latest_tracking_event_type TEXT,
    latest_tracking_event_time TEXT,
    latest_tracking_location   TEXT,
    tracking_delay_minutes     INTEGER,
    active_disruption_count    INTEGER NOT NULL DEFAULT 0,
    expected_disruption_delay_minutes INTEGER NOT NULL DEFAULT 0,
    inventory_shortage_flag    INTEGER NOT NULL DEFAULT 0,
    risk_level        TEXT NOT NULL,
    primary_risk_reason TEXT,
    refreshed_at      TEXT NOT NULL,
    refresh_id        TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_gold_risk ON gold_shipment_control_tower(risk_level);
CREATE INDEX IF NOT EXISTS idx_gold_carrier ON gold_shipment_control_tower(carrier_name);
CREATE INDEX IF NOT EXISTS idx_gold_region ON gold_shipment_control_tower(warehouse_region);

-- ---------------------------------------------------------------------------
-- Pipeline metadata and run history (replacement for logs and metrics)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS pipeline_state (
    key        TEXT PRIMARY KEY,
    value      TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    stage      TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    rows_in    INTEGER NOT NULL DEFAULT 0,
    rows_out   INTEGER NOT NULL DEFAULT 0,
    status     TEXT NOT NULL,
    message    TEXT
);
CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started
    ON pipeline_runs(started_at DESC);

-- ---------------------------------------------------------------------------
-- ML: synthetic delivery history and served delay predictions
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ml_delivery_history (
    shipment_id           TEXT PRIMARY KEY,
    order_id              TEXT NOT NULL,
    carrier_id            TEXT NOT NULL,
    carrier_name          TEXT NOT NULL,
    service_level         TEXT NOT NULL,
    destination_country   TEXT NOT NULL,
    order_quantity        INTEGER NOT NULL CHECK (order_quantity > 0),
    available_inventory   INTEGER NOT NULL CHECK (available_inventory >= 0),
    current_delay_minutes INTEGER NOT NULL CHECK (current_delay_minutes >= 0),
    active_disruption     INTEGER NOT NULL CHECK (active_disruption IN (0, 1)),
    disruption_severity   TEXT NOT NULL,
    shipment_status       TEXT NOT NULL,
    order_created_at      TEXT NOT NULL,
    promised_delivery_at  TEXT NOT NULL,
    actual_delivery_at    TEXT NOT NULL,
    is_late               INTEGER NOT NULL CHECK (is_late IN (0, 1)),
    data_split            TEXT NOT NULL,
    generated_at          TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ml_history_split
    ON ml_delivery_history(data_split, promised_delivery_at);

CREATE TABLE IF NOT EXISTS ml_delay_predictions (
    prediction_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    shipment_id       TEXT NOT NULL,
    delay_probability REAL NOT NULL CHECK (delay_probability >= 0 AND delay_probability <= 1),
    predicted_late    INTEGER NOT NULL CHECK (predicted_late IN (0, 1)),
    threshold         REAL NOT NULL,
    model_name        TEXT,
    model_version     TEXT,
    run_id            TEXT,
    features_json     TEXT,
    predicted_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ml_predictions_shipment
    ON ml_delay_predictions(shipment_id, predicted_at DESC);
