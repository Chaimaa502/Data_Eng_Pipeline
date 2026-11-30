"""Normalize raw Bronze CDC envelopes into append-only Silver history."""
from __future__ import annotations

import json
import sqlite3
from typing import Any

from .. import config, db

SOURCE_TABLES = set(config.SOURCE_TABLES)
OPERATIONS = {"c", "r", "u", "d"}

# Keep this list aligned with schema.sql.
SILVER_COLUMNS: tuple[str, ...] = (
    "bronze_id",
    "source_table", "operation", "entity_id", "event_time",
    "customer_id", "customer_name", "customer_segment", "customer_country",
    "order_id", "external_order_ref", "order_customer_id", "order_status",
    "product_sku", "order_quantity", "order_value", "currency",
    "order_created_at", "promised_delivery_at", "destination_country",
    "warehouse_id", "warehouse_name", "region",
    "on_hand_quantity", "reserved_quantity", "damaged_quantity",
    "carrier_id", "carrier_name", "service_level", "home_region",
    "shipment_id", "shipment_order_id", "shipment_carrier_id",
    "origin_warehouse_id", "shipment_status", "planned_arrival_at",
    "actual_delivery_at",
    "tracking_event_id", "tracking_shipment_id", "tracking_event_type",
    "tracking_event_time", "tracking_location", "tracking_delay_minutes",
    "disruption_id", "disruption_shipment_id", "disruption_type",
    "disruption_severity", "disruption_location", "disruption_started_at",
    "disruption_expected_delay_minutes", "disruption_active",
    "quality_status", "kafka_topic", "kafka_partition", "kafka_offset",
    "raw_payload", "ingested_at",
)

ENTITY_KEYS = {
    "customers": "customer_id",
    "orders": "order_id",
    "carriers": "carrier_id",
    "shipments": "shipment_id",
    "tracking_events": "event_id",
    "disruptions": "disruption_id",
}


def _int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _text(value: Any) -> str | None:
    if value is None:
        return None
    return str(value)


def _entity_id(table: str, after: dict, before: dict) -> str | None:
    if table == "inventory_balances":
        warehouse = after.get("warehouse_id") or before.get("warehouse_id")
        sku = after.get("product_sku") or before.get("product_sku")
        if warehouse and sku:
            return f"{warehouse}|{sku}"
        return None
    key = ENTITY_KEYS.get(table)
    if not key:
        return None
    return after.get(key) or before.get(key)


def normalize_event(raw_payload: str, bronze_id: int, kafka_topic: str,
                    kafka_partition: int, kafka_offset: int,
                    ingested_at: str) -> dict[str, Any]:
    """Convert one Bronze envelope into a Silver record (all columns present)."""
    record: dict[str, Any] = {column: None for column in SILVER_COLUMNS}
    record.update(
        bronze_id=bronze_id,
        kafka_topic=kafka_topic,
        kafka_partition=kafka_partition,
        kafka_offset=kafka_offset,
        raw_payload=raw_payload,
        ingested_at=ingested_at,
    )

    try:
        envelope = json.loads(raw_payload)
    except (TypeError, json.JSONDecodeError):
        record["quality_status"] = "INVALID"
        return record

    if not isinstance(envelope, dict):
        record["quality_status"] = "INVALID"
        return record

    payload = envelope.get("payload", envelope)
    if not isinstance(payload, dict):
        record["quality_status"] = "INVALID"
        return record

    source = payload.get("source") or {}
    source_table = source.get("table") if isinstance(source, dict) else None
    operation = payload.get("op")
    after = payload.get("after") if isinstance(payload.get("after"), dict) else {}
    before = payload.get("before") if isinstance(payload.get("before"), dict) else {}

    record["source_table"] = source_table
    record["operation"] = operation
    record["event_time"] = db.iso_from_ms(payload.get("ts_ms")) or ingested_at
    record["entity_id"] = _entity_id(source_table, after, before) if source_table else None

    if source_table == "customers":
        record.update(
            customer_id=after.get("customer_id"),
            customer_name=after.get("customer_name"),
            customer_segment=after.get("customer_segment"),
            customer_country=after.get("country_code"),
        )
    elif source_table == "orders":
        record.update(
            customer_id=after.get("customer_id"),
            order_id=after.get("order_id"),
            external_order_ref=after.get("external_order_ref"),
            order_customer_id=after.get("customer_id"),
            order_status=after.get("status"),
            product_sku=after.get("product_sku"),
            order_quantity=_int(after.get("quantity")),
            order_value=_text(after.get("order_value")),
            currency=after.get("currency"),
            order_created_at=after.get("order_created_at"),
            promised_delivery_at=after.get("promised_delivery_at"),
            destination_country=after.get("destination_country"),
        )
    elif source_table == "inventory_balances":
        record.update(
            warehouse_id=after.get("warehouse_id"),
            warehouse_name=after.get("warehouse_name"),
            region=after.get("region"),
            product_sku=after.get("product_sku"),
            on_hand_quantity=_int(after.get("on_hand_quantity")),
            reserved_quantity=_int(after.get("reserved_quantity")),
            damaged_quantity=_int(after.get("damaged_quantity")),
        )
    elif source_table == "carriers":
        record.update(
            carrier_id=after.get("carrier_id"),
            carrier_name=after.get("carrier_name"),
            service_level=after.get("service_level"),
            home_region=after.get("home_region"),
        )
    elif source_table == "shipments":
        record.update(
            order_id=after.get("order_id"),
            carrier_id=after.get("carrier_id"),
            shipment_id=after.get("shipment_id"),
            shipment_order_id=after.get("order_id"),
            shipment_carrier_id=after.get("carrier_id"),
            origin_warehouse_id=after.get("origin_warehouse_id"),
            shipment_status=after.get("status"),
            planned_arrival_at=after.get("planned_arrival_at"),
            actual_delivery_at=after.get("actual_delivery_at"),
        )
    elif source_table == "tracking_events":
        record.update(
            shipment_id=after.get("shipment_id"),
            tracking_event_id=after.get("event_id"),
            tracking_shipment_id=after.get("shipment_id"),
            tracking_event_type=after.get("event_type"),
            tracking_event_time=after.get("event_time"),
            tracking_location=after.get("location"),
            tracking_delay_minutes=_int(after.get("delay_minutes")),
        )
    elif source_table == "disruptions":
        active = after.get("active")
        record.update(
            shipment_id=after.get("shipment_id"),
            disruption_id=after.get("disruption_id"),
            disruption_shipment_id=after.get("shipment_id"),
            disruption_type=after.get("disruption_type"),
            disruption_severity=after.get("severity"),
            disruption_location=after.get("location"),
            disruption_started_at=after.get("started_at"),
            disruption_expected_delay_minutes=_int(after.get("expected_delay_minutes")),
            disruption_active=("true" if active in (True, 1, "1", "true") else "false")
            if active is not None else None,
        )

    if (
        isinstance(envelope, dict)
        and source_table in SOURCE_TABLES
        and operation in OPERATIONS
    ):
        record["quality_status"] = "VALID"
    else:
        record["quality_status"] = "INVALID"

    return record


def normalize(connection: sqlite3.Connection, limit: int | None = None) -> int:
    """Normalize all Bronze rows that are not yet present in Silver."""
    sql = """
        SELECT b.*
        FROM bronze_cdc_events AS b
        LEFT JOIN silver_cdc_changes AS s ON s.bronze_id = b.bronze_id
        WHERE s.silver_id IS NULL
        ORDER BY b.bronze_id
    """
    params: tuple = ()
    if limit is not None:
        sql += " LIMIT ?"
        params = (limit,)
    pending = connection.execute(sql, params).fetchall()
    if not pending:
        return 0

    columns = ", ".join(SILVER_COLUMNS)
    placeholders = ", ".join(f":{column}" for column in SILVER_COLUMNS)
    statement = (
        f"INSERT OR IGNORE INTO silver_cdc_changes ({columns}) VALUES ({placeholders})"
    )
    with db.transaction(connection):
        for bronze in pending:
            record = normalize_event(
                bronze["raw_payload"],
                bronze["bronze_id"],
                bronze["topic_name"],
                bronze["partition_id"],
                bronze["offset_value"],
                bronze["ingested_at"],
            )
            connection.execute(statement, record)
    return len(pending)


def count(connection: sqlite3.Connection) -> int:
    return int(db.scalar(connection, "SELECT COUNT(*) FROM silver_cdc_changes") or 0)


def recent_changes(connection: sqlite3.Connection, limit: int = 12) -> list[dict]:
    return db.rows(
        connection,
        """SELECT silver_id, source_table, operation, entity_id, event_time,
                  quality_status, kafka_partition, kafka_offset
           FROM silver_cdc_changes
           ORDER BY silver_id DESC
           LIMIT ?""",
        (limit,),
    )


def latest_current_status(connection: sqlite3.Connection, shipment_id: str) -> str | None:
    row = connection.execute(
        """SELECT shipment_status
           FROM silver_cdc_changes
           WHERE quality_status = 'VALID'
             AND source_table = 'shipments'
             AND shipment_id = ?
             AND operation <> 'd'
           ORDER BY event_time DESC, silver_id DESC
           LIMIT 1""",
        (shipment_id,),
    ).fetchone()
    return row["shipment_status"] if row else None
