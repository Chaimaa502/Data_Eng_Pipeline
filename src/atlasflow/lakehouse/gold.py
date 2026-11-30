"""Build the Gold shipment control tower from append-only Silver history.

This module is the Python replacement for the Flink SQL streaming job
``stream_shipment_control_tower.sql.template``.  It keeps the same risk
priority, the same keyed upsert semantics, and the same one-row-per-shipment
contract.
"""
from __future__ import annotations

import sqlite3
import uuid
from typing import Any

from .. import db

GOLD_COLUMNS: tuple[str, ...] = (
    "shipment_id", "order_id", "external_order_ref",
    "customer_id", "customer_name", "customer_segment",
    "shipment_status", "carrier_id", "carrier_name",
    "origin_warehouse_id", "warehouse_region", "destination_country",
    "product_sku", "order_quantity", "available_to_promise",
    "latest_tracking_event_type", "latest_tracking_event_time",
    "latest_tracking_location", "tracking_delay_minutes",
    "active_disruption_count", "expected_disruption_delay_minutes",
    "inventory_shortage_flag", "risk_level", "primary_risk_reason",
    "refreshed_at", "refresh_id",
)

UPSERT_SQL = f"""
INSERT INTO gold_shipment_control_tower ({", ".join(GOLD_COLUMNS)})
VALUES ({", ".join(f":{column}" for column in GOLD_COLUMNS)})
ON CONFLICT(shipment_id) DO UPDATE SET
{", ".join(f"{column} = excluded.{column}" for column in GOLD_COLUMNS if column != "shipment_id")}
"""


def classify(
    shipment_status: str | None,
    tracking_event_type: str | None,
    active_disruption_count: int | None,
    available_to_promise: int | None,
    order_quantity: int | None,
) -> tuple[str, str]:
    """Apply the exact risk priority from the original Gold Flink SQL."""
    status = (shipment_status or "").strip().lower()
    tracking = (tracking_event_type or "").strip().lower()
    disruptions = int(active_disruption_count or 0)
    has_inventory_shortage = (
        available_to_promise is not None
        and available_to_promise < int(order_quantity or 0)
    )

    if status in {"delayed", "exception"}:
        return "HIGH", "Shipment status indicates a delay or exception"
    if tracking in {"exception", "customs_hold", "delivery_attempt_failed"}:
        return "HIGH", "Latest tracking event indicates an exception"
    if disruptions > 0:
        return "HIGH", "An active logistics disruption is linked to this shipment"
    if has_inventory_shortage:
        return "HIGH", "Available inventory is below the order quantity"
    if status == "delivered":
        return "LOW", "Shipment is delivered"
    if tracking in {"delay", "delayed"}:
        return "MEDIUM", "Latest tracking event reports a delay"
    return "WATCH", "No high-risk signal detected"


def _current_rows(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    """Latest valid change per source table + entity (the Flink current_rows view)."""
    return db.rows(
        connection,
        """
        SELECT *
        FROM (
            SELECT s.*,
                   ROW_NUMBER() OVER (
                       PARTITION BY source_table, entity_id
                       ORDER BY event_time DESC, silver_id DESC
                   ) AS row_rank
            FROM silver_cdc_changes AS s
            WHERE quality_status = 'VALID' AND entity_id IS NOT NULL
        )
        WHERE row_rank = 1 AND operation <> 'd'
        """,
    )


def _latest_tracking(
    tracking_rows: list[dict[str, Any]]
) -> dict[str, dict[str, Any]]:
    """Pick the newest current tracking row per shipment.

    ``tracking_rows`` already comes from the ``current_rows`` selection, so a
    deleted event is correctly excluded before this ranking happens.
    """
    ranked = sorted(
        (row for row in tracking_rows if row["tracking_shipment_id"]),
        key=lambda row: (
            row["event_time"] or "",
            row["kafka_partition"] or 0,
            row["kafka_offset"] or 0,
            row["silver_id"] or 0,
        ),
        reverse=True,
    )
    latest: dict[str, dict[str, Any]] = {}
    for row in ranked:
        latest.setdefault(row["tracking_shipment_id"], row)
    return latest


def project(connection: sqlite3.Connection) -> int:
    """Rebuild and upsert the current Gold control-tower rows."""
    current = _current_rows(connection)
    by_table: dict[str, list[dict[str, Any]]] = {}
    for row in current:
        by_table.setdefault(row["source_table"], []).append(row)

    customers = {
        row["customer_id"]: row
        for row in by_table.get("customers", [])
        if row["customer_id"]
    }
    orders = {
        row["order_id"]: row
        for row in by_table.get("orders", [])
        if row["order_id"]
    }
    carriers = {
        row["carrier_id"]: row
        for row in by_table.get("carriers", [])
        if row["carrier_id"]
    }
    shipments = {
        row["shipment_id"]: row
        for row in by_table.get("shipments", [])
        if row["shipment_id"]
    }

    inventory: dict[tuple[str, str], dict[str, Any]] = {}
    for row in by_table.get("inventory_balances", []):
        warehouse = row["warehouse_id"]
        sku = row["product_sku"]
        if not warehouse or not sku:
            continue
        key = (warehouse, sku)
        available = (
            int(row["on_hand_quantity"] or 0)
            - int(row["reserved_quantity"] or 0)
            - int(row["damaged_quantity"] or 0)
        )
        if key in inventory:
            inventory[key]["available_to_promise"] += available
        else:
            inventory[key] = {
                "region": row["region"],
                "available_to_promise": available,
            }

    disruptions: dict[str, dict[str, int]] = {}
    for row in by_table.get("disruptions", []):
        if str(row["disruption_active"] or "").lower() not in {"true", "1"}:
            continue
        shipment_id = row["disruption_shipment_id"]
        if not shipment_id:
            continue
        summary = disruptions.setdefault(
            shipment_id, {"count": 0, "expected_delay": 0}
        )
        summary["count"] += 1
        summary["expected_delay"] = max(
            summary["expected_delay"],
            int(row["disruption_expected_delay_minutes"] or 0),
        )

    tracking = _latest_tracking(by_table.get("tracking_events", []))

    refreshed_at = db.utc_now()
    refresh_id = uuid.uuid4().hex
    output: list[dict[str, Any]] = []

    for shipment_id, shipment in sorted(shipments.items()):
        order = orders.get(shipment["shipment_order_id"])
        if not order:
            # The original Flink job uses an INNER JOIN on orders.
            continue

        customer = customers.get(order["order_customer_id"])
        carrier = carriers.get(shipment["shipment_carrier_id"])
        inventory_row = inventory.get(
            (shipment["origin_warehouse_id"], order["product_sku"])
        )
        available = (
            inventory_row["available_to_promise"] if inventory_row else None
        )
        disruption = disruptions.get(shipment_id)
        disruption_count = disruption["count"] if disruption else 0
        expected_delay = disruption["expected_delay"] if disruption else 0
        latest_tracking = tracking.get(shipment_id)
        tracking_type = (
            latest_tracking["tracking_event_type"] if latest_tracking else None
        )
        order_quantity = order["order_quantity"]
        inventory_shortage = (
            available is not None and available < int(order_quantity or 0)
        )
        risk_level, risk_reason = classify(
            shipment["shipment_status"],
            tracking_type,
            disruption_count,
            available,
            order_quantity,
        )

        output.append(
            {
                "shipment_id": shipment_id,
                "order_id": order["order_id"],
                "external_order_ref": order["external_order_ref"],
                "customer_id": customer["customer_id"] if customer else None,
                "customer_name": customer["customer_name"] if customer else None,
                "customer_segment": customer["customer_segment"] if customer else None,
                "shipment_status": shipment["shipment_status"],
                "carrier_id": shipment["shipment_carrier_id"],
                "carrier_name": carrier["carrier_name"] if carrier else None,
                "origin_warehouse_id": shipment["origin_warehouse_id"],
                "warehouse_region": inventory_row["region"] if inventory_row else None,
                "destination_country": order["destination_country"],
                "product_sku": order["product_sku"],
                "order_quantity": order_quantity,
                "available_to_promise": available,
                "latest_tracking_event_type": tracking_type,
                "latest_tracking_event_time": (
                    latest_tracking["tracking_event_time"] if latest_tracking else None
                ),
                "latest_tracking_location": (
                    latest_tracking["tracking_location"] if latest_tracking else None
                ),
                "tracking_delay_minutes": (
                    latest_tracking["tracking_delay_minutes"] if latest_tracking else None
                ),
                "active_disruption_count": disruption_count,
                "expected_disruption_delay_minutes": expected_delay,
                "inventory_shortage_flag": 1 if inventory_shortage else 0,
                "risk_level": risk_level,
                "primary_risk_reason": risk_reason,
                "refreshed_at": refreshed_at,
                "refresh_id": refresh_id,
            }
        )

    with db.transaction(connection):
        for row in output:
            connection.execute(UPSERT_SQL, row)
        # Streaming upserts leave rows for deleted shipments behind; prune them.
        connection.execute(
            "DELETE FROM gold_shipment_control_tower WHERE refresh_id <> ?",
            (refresh_id,),
        )
    return len(output)


def all_rows(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    return db.rows(
        connection,
        """
        SELECT *
        FROM gold_shipment_control_tower
        ORDER BY
            CASE risk_level
                WHEN 'HIGH' THEN 1
                WHEN 'MEDIUM' THEN 2
                WHEN 'WATCH' THEN 3
                ELSE 4
            END,
            COALESCE(tracking_delay_minutes, 0) DESC,
            shipment_id
        """,
    )


def count(connection: sqlite3.Connection) -> int:
    return int(db.scalar(connection, "SELECT COUNT(*) FROM gold_shipment_control_tower") or 0)


def summary(connection: sqlite3.Connection) -> dict[str, Any]:
    rows = all_rows(connection)
    total = len(rows)
    by_risk = {level: 0 for level in ("HIGH", "MEDIUM", "WATCH", "LOW")}
    for row in rows:
        by_risk[row["risk_level"]] = by_risk.get(row["risk_level"], 0) + 1
    return {
        "total_shipments": total,
        "by_risk": by_risk,
        "high_risk": by_risk.get("HIGH", 0),
        "inventory_shortages": sum(
            1 for row in rows if row["inventory_shortage_flag"]
        ),
        "active_disruption_links": sum(
            int(row["active_disruption_count"] or 0) for row in rows
        ),
        "attention": sum(
            1 for row in rows if row["risk_level"] in {"HIGH", "MEDIUM"}
        ),
    }
