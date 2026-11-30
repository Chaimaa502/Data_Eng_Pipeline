"""SQLite change-data-capture, inspired by Debezium's PostgreSQL connector.

Every write to one of the seven operational tables is captured by a SQLite
trigger into ``cdc_outbox`` in the *same transaction* as the business change.
``relay()`` then converts pending outbox rows into Debezium-shaped JSON
envelopes and appends them to the Bronze layer.

This is the Python replacement for:
  * PostgreSQL logical replication
  * Debezium ``postgres-cdc-connector.json``
  * Apache Kafka
"""
from __future__ import annotations

import json
import zlib
import sqlite3
from typing import Any

from .. import config, db

TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    "customers": (
        "customer_id", "customer_name", "customer_segment", "country_code",
        "created_at", "updated_at",
    ),
    "orders": (
        "order_id", "external_order_ref", "customer_id", "status", "product_sku",
        "quantity", "order_value", "currency", "order_created_at",
        "promised_delivery_at", "destination_country", "updated_at",
    ),
    "inventory_balances": (
        "warehouse_id", "warehouse_name", "region", "product_sku",
        "on_hand_quantity", "reserved_quantity", "damaged_quantity", "updated_at",
    ),
    "carriers": (
        "carrier_id", "carrier_name", "service_level", "home_region", "active",
        "updated_at",
    ),
    "shipments": (
        "shipment_id", "order_id", "carrier_id", "origin_warehouse_id", "status",
        "planned_arrival_at", "actual_delivery_at", "source_version", "updated_at",
    ),
    "tracking_events": (
        "event_id", "shipment_id", "event_type", "event_time", "location",
        "delay_minutes", "source",
    ),
    "disruptions": (
        "disruption_id", "shipment_id", "disruption_type", "severity", "location",
        "started_at", "expected_delay_minutes", "active", "description",
    ),
}


def _row_key(table: str, prefix: str) -> str:
    if table == "inventory_balances":
        return f"{prefix}.warehouse_id || '|' || {prefix}.product_sku"
    return f"{prefix}.{TABLE_COLUMNS[table][0]}"


def _json_object(prefix: str, columns: tuple[str, ...]) -> str:
    pairs: list[str] = []
    for column in columns:
        pairs.extend((f"'{column}'", f"{prefix}.{column}"))
    return f"json_object({', '.join(pairs)})"


def connector_config() -> dict[str, Any]:
    """Return the Python equivalent of the original Debezium connector JSON."""
    return {
        "name": config.CONNECTOR_NAME,
        "config": {
            "connector.class": "io.atlasflow.python.SqliteCdcConnector",
            "database.dbname": "atlasflow_ops",
            "table.include.list": ",".join(f"public.{table}" for table in config.SOURCE_TABLES),
            "topic.prefix": "atlasflow",
            "transforms": "route",
            "transforms.route.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
            "transforms.route.replacement": config.TOPIC,
            "snapshot.mode": "initial",
            "publication.name": "atlasflow_publication",
            "slot.name": "atlasflow_python_cdc",
        },
    }


def register_connector(connection: sqlite3.Connection) -> None:
    """(Re)create the seven-table trigger set and persist connector metadata."""
    statements: list[str] = []
    for table, columns in TABLE_COLUMNS.items():
        after = _json_object("NEW", columns)
        before = _json_object("OLD", columns)
        key_new = _row_key(table, "NEW")
        key_old = _row_key(table, "OLD")

        statements.extend(
            [
                f"DROP TRIGGER IF EXISTS trg_{table}_insert",
                f"""CREATE TRIGGER trg_{table}_insert AFTER INSERT ON {table}
                BEGIN
                  INSERT INTO cdc_outbox
                    (table_name, operation, row_key, before_json, after_json, captured_at, topic)
                  VALUES
                    ('{table}', 'c', {key_new}, NULL, {after},
                     strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), '{config.TOPIC}');
                END""",
                f"DROP TRIGGER IF EXISTS trg_{table}_update",
                f"""CREATE TRIGGER trg_{table}_update AFTER UPDATE ON {table}
                BEGIN
                  INSERT INTO cdc_outbox
                    (table_name, operation, row_key, before_json, after_json, captured_at, topic)
                  VALUES
                    ('{table}', 'u', {key_new}, {before}, {after},
                     strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), '{config.TOPIC}');
                END""",
                f"DROP TRIGGER IF EXISTS trg_{table}_delete",
                f"""CREATE TRIGGER trg_{table}_delete AFTER DELETE ON {table}
                BEGIN
                  INSERT INTO cdc_outbox
                    (table_name, operation, row_key, before_json, after_json, captured_at, topic)
                  VALUES
                    ('{table}', 'd', {key_old}, {before}, NULL,
                     strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), '{config.TOPIC}');
                END""",
            ]
        )

    with db.transaction(connection):
        for statement in statements:
            connection.execute(statement)
        connection.execute(
            """INSERT INTO pipeline_state (key, value, updated_at)
               VALUES ('connector_config', ?, ?)
               ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at""",
            (json.dumps(connector_config(), indent=2), db.utc_now()),
        )
        connection.execute(
            """INSERT INTO pipeline_state (key, value, updated_at)
               VALUES ('connector_status', 'RUNNING', ?)
               ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at""",
            (db.utc_now(),),
        )
        connection.execute(
            """INSERT INTO pipeline_state (key, value, updated_at)
               VALUES ('topic', ?, ?)
               ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at""",
            (config.TOPIC, db.utc_now()),
        )
        connection.execute(
            """INSERT INTO pipeline_state (key, value, updated_at)
               VALUES ('topic_partitions', ?, ?)
               ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at""",
            (str(config.PARTITIONS), db.utc_now()),
        )


def trigger_count(connection: sqlite3.Connection) -> int:
    value = db.scalar(
        connection,
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'trg_%'",
    )
    return int(value or 0)


def pending_count(connection: sqlite3.Connection) -> int:
    return int(
        db.scalar(connection, "SELECT COUNT(*) FROM cdc_outbox WHERE published_at IS NULL")
        or 0
    )


def count(connection: sqlite3.Connection) -> int:
    """Number of raw envelopes already published to Bronze."""
    return int(db.scalar(connection, "SELECT COUNT(*) FROM bronze_cdc_events") or 0)


def _envelope(row: sqlite3.Row) -> str:
    """Build a compact Debezium-like envelope from one outbox row."""
    table = row["table_name"]
    before = json.loads(row["before_json"]) if row["before_json"] else None
    after = json.loads(row["after_json"]) if row["after_json"] else None
    timestamp_ms = db.ms_from_iso(row["captured_at"])
    payload = {
        "before": before,
        "after": after,
        "source": {
            "version": "2.7.0.Final",
            "connector": "sqlite",
            "name": "atlasflow",
            "db": "atlasflow_ops",
            "schema": "public",
            "table": table,
            "ts_ms": timestamp_ms,
        },
        "op": row["operation"],
        "ts_ms": timestamp_ms,
    }
    envelope = {
        "schema": {
            "type": "struct",
            "name": f"atlasflow.public.{table}.Envelope",
            "optional": False,
        },
        "payload": payload,
    }
    return json.dumps(envelope, ensure_ascii=False, separators=(",", ":"))


def relay(connection: sqlite3.Connection, limit: int = 5000) -> int:
    """Publish pending outbox rows to Bronze. Idempotent by outbox id."""
    rows = connection.execute(
        """SELECT * FROM cdc_outbox
           WHERE published_at IS NULL
           ORDER BY outbox_id
           LIMIT ?""",
        (limit,),
    ).fetchall()
    if not rows:
        return 0

    ingested_at = db.utc_now()
    published = 0
    with db.transaction(connection):
        for row in rows:
            partition = zlib.crc32(str(row["table_name"]).encode("utf-8")) % config.PARTITIONS
            connection.execute(
                """INSERT OR IGNORE INTO bronze_cdc_events
                   (outbox_id, kafka_key, raw_payload, topic_name, partition_id,
                    offset_value, kafka_timestamp, ingested_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    row["outbox_id"],
                    row["row_key"],
                    _envelope(row),
                    row["topic"] or config.TOPIC,
                    partition,
                    row["outbox_id"],
                    row["captured_at"],
                    ingested_at,
                ),
            )
            connection.execute(
                "UPDATE cdc_outbox SET published_at = ? WHERE outbox_id = ?",
                (ingested_at, row["outbox_id"]),
            )
            published += 1
    return published


def topic_summary(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = db.rows(
        connection,
        """SELECT topic_name, partition_id, COUNT(*) AS events,
                  MIN(offset_value) AS first_offset, MAX(offset_value) AS last_offset
           FROM bronze_cdc_events
           GROUP BY topic_name, partition_id
           ORDER BY partition_id""",
    )
    return rows
