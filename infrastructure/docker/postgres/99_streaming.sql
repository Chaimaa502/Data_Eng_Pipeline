-- AtlasFlow 2.0 - streaming prerequisites.
-- Applied after init.sql on a fresh database and re-applied by the
-- `postgres-init` Compose service on every `docker compose up`.
--
-- Debezium needs:
--   * REPLICA IDENTITY FULL so UPDATE/DELETE envelopes contain the old row;
--   * a publication that lists the seven operational tables;
--   * monotonic sequences so the generator never collides with seed rows.

ALTER TABLE customers       REPLICA IDENTITY FULL;
ALTER TABLE carriers        REPLICA IDENTITY FULL;
ALTER TABLE warehouses      REPLICA IDENTITY FULL;
ALTER TABLE orders          REPLICA IDENTITY FULL;
ALTER TABLE shipments       REPLICA IDENTITY FULL;
ALTER TABLE inventory       REPLICA IDENTITY FULL;
ALTER TABLE tracking_events REPLICA IDENTITY FULL;
ALTER TABLE disruptions     REPLICA IDENTITY FULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'atlasflow_publication') THEN
        EXECUTE 'CREATE PUBLICATION atlasflow_publication FOR TABLE '
             || 'customers, carriers, warehouses, orders, shipments, inventory, '
             || 'tracking_events, disruptions';
    END IF;
END
$$;

CREATE SEQUENCE IF NOT EXISTS atlasflow_order_seq       START 100000;
CREATE SEQUENCE IF NOT EXISTS atlasflow_shipment_seq    START 100000;
CREATE SEQUENCE IF NOT EXISTS atlasflow_tracking_seq    START 100000;
CREATE SEQUENCE IF NOT EXISTS atlasflow_disruption_seq  START 100000;
