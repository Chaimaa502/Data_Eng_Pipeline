-- AtlasFlow 2.0 - operational source database (PostgreSQL)
-- Debezium captures these tables through the atlasflow_publication.

CREATE TABLE IF NOT EXISTS customers (
    customer_id        TEXT PRIMARY KEY,
    customer_name      TEXT NOT NULL,
    destination_country TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS carriers (
    carrier_id    TEXT PRIMARY KEY,
    carrier_name  TEXT NOT NULL,
    service_level TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouses (
    warehouse_id TEXT PRIMARY KEY,
    warehouse_name TEXT NOT NULL,
    region       TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    order_id           TEXT PRIMARY KEY,
    external_order_id  TEXT,
    customer_id        TEXT NOT NULL REFERENCES customers(customer_id),
    status             TEXT NOT NULL,
    sku                TEXT NOT NULL,
    quantity           INTEGER NOT NULL CHECK (quantity > 0),
    order_created_at   TIMESTAMPTZ NOT NULL,
    promised_delivery_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS shipments (
    shipment_id          TEXT PRIMARY KEY,
    order_id             TEXT NOT NULL REFERENCES orders(order_id),
    carrier_id           TEXT NOT NULL REFERENCES carriers(carrier_id),
    warehouse_id         TEXT NOT NULL REFERENCES warehouses(warehouse_id),
    shipment_status      TEXT NOT NULL,
    shipped_at           TIMESTAMPTZ,
    promised_delivery_at TIMESTAMPTZ NOT NULL,
    actual_delivery_at   TIMESTAMPTZ,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS inventory (
    sku                  TEXT PRIMARY KEY,
    warehouse_id         TEXT NOT NULL REFERENCES warehouses(warehouse_id),
    available_to_promise INTEGER NOT NULL CHECK (available_to_promise >= 0),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS tracking_events (
    event_id      TEXT PRIMARY KEY,
    shipment_id   TEXT NOT NULL REFERENCES shipments(shipment_id),
    event_type    TEXT NOT NULL,
    event_time    TIMESTAMPTZ NOT NULL,
    delay_minutes INTEGER NOT NULL DEFAULT 0 CHECK (delay_minutes >= 0),
    location      TEXT
);

CREATE TABLE IF NOT EXISTS disruptions (
    disruption_id TEXT PRIMARY KEY,
    shipment_id   TEXT REFERENCES shipments(shipment_id),
    severity      TEXT NOT NULL,
    active        BOOLEAN NOT NULL DEFAULT TRUE,
    description   TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO customers (customer_id, customer_name, destination_country) VALUES
    ('CUST-001', 'Northwind Retail', 'US'),
    ('CUST-002', 'Rhein Logistik', 'DE'),
    ('CUST-003', 'Pacific Traders', 'SG'),
    ('CUST-004', 'Lumen Electronics', 'NL')
ON CONFLICT DO NOTHING;

INSERT INTO carriers (carrier_id, carrier_name, service_level) VALUES
    ('CARR-001', 'Carrier Alpha', 'express'),
    ('CARR-002', 'Carrier Beta', 'standard'),
    ('CARR-003', 'Carrier Gamma', 'premium'),
    ('CARR-004', 'Carrier Delta', 'economy')
ON CONFLICT DO NOTHING;

INSERT INTO warehouses (warehouse_id, warehouse_name, region) VALUES
    ('WH-US-EAST', 'East Coast Hub', 'AMER'),
    ('WH-EU-WEST', 'Rotterdam Gateway', 'EMEA'),
    ('WH-APAC-SG', 'Singapore Gateway', 'APAC')
ON CONFLICT DO NOTHING;

INSERT INTO inventory (sku, warehouse_id, available_to_promise) VALUES
    ('SKU-LAPTOP-A', 'WH-US-EAST', 120),
    ('SKU-PHONE-B', 'WH-EU-WEST', 60),
    ('SKU-TABLET-C', 'WH-APAC-SG', 15)
ON CONFLICT DO NOTHING;

INSERT INTO orders (order_id, external_order_id, customer_id, status, sku, quantity,
                    order_created_at, promised_delivery_at) VALUES
    ('ORD-001', 'EXT-10001', 'CUST-001', 'in_transit', 'SKU-LAPTOP-A', 40,
     now() - interval '3 days', now() + interval '2 days'),
    ('ORD-002', 'EXT-10002', 'CUST-002', 'delayed', 'SKU-PHONE-B', 25,
     now() - interval '6 days', now() - interval '1 day'),
    ('ORD-003', 'EXT-10003', 'CUST-003', 'in_transit', 'SKU-TABLET-C', 30,
     now() - interval '2 days', now() + interval '4 days')
ON CONFLICT DO NOTHING;

INSERT INTO shipments (shipment_id, order_id, carrier_id, warehouse_id,
                       shipment_status, shipped_at, promised_delivery_at) VALUES
    ('SHP-001', 'ORD-001', 'CARR-002', 'WH-US-EAST', 'in_transit',
     now() - interval '2 days', now() + interval '2 days'),
    ('SHP-002', 'ORD-002', 'CARR-001', 'WH-EU-WEST', 'delayed',
     now() - interval '5 days', now() - interval '1 day'),
    ('SHP-003', 'ORD-003', 'CARR-003', 'WH-APAC-SG', 'in_transit',
     now() - interval '1 day', now() + interval '4 days')
ON CONFLICT DO NOTHING;

INSERT INTO tracking_events (event_id, shipment_id, event_type, event_time,
                             delay_minutes, location) VALUES
    ('EVT-001', 'SHP-001', 'in_transit', now() - interval '1 day', 0, 'East Coast Hub'),
    ('EVT-002', 'SHP-002', 'delayed', now() - interval '2 hours', 180, 'Rotterdam Gateway'),
    ('EVT-003', 'SHP-003', 'in_transit', now() - interval '6 hours', 0, 'Singapore Gateway')
ON CONFLICT DO NOTHING;

-- Replication role used by Debezium.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'atlasflow_publication') THEN
        CREATE PUBLICATION atlasflow_publication FOR ALL TABLES;
    END IF;
END $$;
