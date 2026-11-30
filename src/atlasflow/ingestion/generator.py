"""Synthetic logistics event generator (Python replacement for the original script).

The generator writes to the operational SQLite tables only.  CDC triggers then
capture those writes, and the Bronze/Silver/Gold pipeline processes them.  This
preserves the original design rule: the generator never publishes directly to
the streaming topic.
"""
from __future__ import annotations

import random
import sqlite3
import time
import uuid
from typing import Any, Callable

from .. import config, db
from ..lakehouse import pipeline
from . import cdc, seed

FAULT_SHIPMENT = "SHP-008"
DEMO_DISRUPTION_ID = "DSP-DEMO-SHP-008"
DEMO_DISRUPTION_DESCRIPTION = "Synthetic port congestion scenario for the control-tower demo"

LOCATIONS_BY_WAREHOUSE = {
    "WH-US-EAST": ["East Coast Hub", "Regional Delivery Center"],
    "WH-EU-WEST": ["Port of Rotterdam", "Regional Delivery Center"],
    "WH-APAC-SG": ["Singapore Gateway", "Regional Delivery Center"],
}
FALLBACK_LOCATIONS = [
    "East Coast Hub",
    "Port of Rotterdam",
    "Singapore Gateway",
    "Regional Delivery Center",
]

# Mirrors the original demo inventory. Each row intentionally creates a stock
# shortfall in at least one warehouse region.
INVENTORY_TARGETS = (
    ("WH-US-EAST", "SKU-LAPTOP-A", 120, 85, 2),
    ("WH-US-EAST", "SKU-KEYBOARD-A", 200, 145, 1),
    ("WH-EU-WEST", "SKU-LAPTOP-A", 100, 20, 5),
    ("WH-EU-WEST", "SKU-DOCK-A", 160, 90, 4),
    ("WH-EU-WEST", "SKU-HEADSET-A", 90, 35, 10),
    ("WH-APAC-SG", "SKU-MONITOR-A", 70, 42, 3),
)


def event_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:16].upper()}"


def ensure_demo_inventory(connection: sqlite3.Connection) -> int:
    """Align demo inventory rows when an existing database is reused."""
    updated = 0
    with db.transaction(connection):
        for warehouse_id, sku, on_hand, reserved, damaged in INVENTORY_TARGETS:
            row = connection.execute(
                """SELECT 1 FROM inventory_balances
                   WHERE warehouse_id = ? AND product_sku = ?""",
                (warehouse_id, sku),
            ).fetchone()
            if row is None:
                raise RuntimeError(
                    f"Expected inventory seed row not found: {warehouse_id}/{sku}. "
                    "Initialize the seven-table demo data first."
                )
            cursor = connection.execute(
                """UPDATE inventory_balances
                   SET on_hand_quantity = ?, reserved_quantity = ?,
                       damaged_quantity = ?, updated_at = ?
                   WHERE warehouse_id = ? AND product_sku = ?
                     AND (on_hand_quantity IS NOT ?
                       OR reserved_quantity IS NOT ?
                       OR damaged_quantity IS NOT ?)""",
                (
                    on_hand, reserved, damaged, db.utc_now(),
                    warehouse_id, sku,
                    on_hand, reserved, damaged,
                ),
            )
            updated += cursor.rowcount
    return updated


def load_shipments(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = connection.execute(
        """SELECT s.shipment_id, s.status, s.origin_warehouse_id,
                  CASE
                    WHEN inv.warehouse_id IS NOT NULL
                     AND (inv.on_hand_quantity - inv.reserved_quantity
                          - inv.damaged_quantity) < o.quantity
                    THEN 1 ELSE 0
                  END AS has_inventory_shortage
           FROM shipments AS s
           JOIN orders AS o ON o.order_id = s.order_id
           LEFT JOIN inventory_balances AS inv
             ON inv.warehouse_id = s.origin_warehouse_id
            AND inv.product_sku = o.product_sku
           ORDER BY s.shipment_id"""
    ).fetchall()
    if not rows:
        raise RuntimeError("No seeded shipments were found in shipments.")
    return [
        {
            "shipment_id": row["shipment_id"],
            "status": row["status"],
            "origin_warehouse_id": row["origin_warehouse_id"],
            "has_inventory_shortage": bool(row["has_inventory_shortage"]),
        }
        for row in rows
    ]


def choose_event_type(
    shipment_id: str,
    status: str,
    has_inventory_shortage: bool,
    rng: random.Random,
) -> str:
    """Choose an event compatible with the shipment's current state."""
    current = (status or "").strip().lower()
    if current == "delivered":
        return "delivered"
    if current in {"delayed", "exception"}:
        return "delay"
    if shipment_id == FAULT_SHIPMENT:
        return rng.choices(
            ["in_transit", "arrived_facility", "delay"], weights=[5, 3, 2]
        )[0]
    if has_inventory_shortage:
        if current in {"planned", "booked", "confirmed"}:
            return rng.choices(
                ["picked_up", "in_transit", "arrived_facility", "delay"],
                weights=[3, 3, 2, 2],
            )[0]
        return rng.choices(
            ["in_transit", "arrived_facility", "delay"], weights=[4, 3, 2]
        )[0]
    if current in {"planned", "booked", "confirmed"}:
        return rng.choices(
            ["picked_up", "in_transit", "arrived_facility", "delay", "delivered"],
            weights=[3, 3, 2, 2, 1],
        )[0]
    return rng.choices(
        ["in_transit", "arrived_facility", "delay", "delivered"],
        weights=[4, 3, 2, 1],
    )[0]


def status_for_event(event_type: str) -> str:
    if event_type == "delay":
        return "delayed"
    if event_type == "delivered":
        return "delivered"
    return "in_transit"


def _synchronize_shipment_status(
    connection: sqlite3.Connection, shipment_id: str, event_type: str
) -> str:
    """Apply a status change without opening a nested transaction."""
    new_status = status_for_event(event_type)
    row = connection.execute(
        "SELECT status, actual_delivery_at FROM shipments WHERE shipment_id = ?",
        (shipment_id,),
    ).fetchone()
    if row is None:
        raise RuntimeError(f"Shipment not found: {shipment_id}")

    current_status = row["status"]
    actual = row["actual_delivery_at"]
    needs_update = (
        current_status != new_status
        or (new_status == "delivered" and actual is None)
        or (new_status != "delivered" and actual is not None)
    )
    if needs_update:
        new_actual = None
        if new_status == "delivered":
            new_actual = actual or db.utc_now()
        connection.execute(
            """UPDATE shipments
               SET status = ?, actual_delivery_at = ?,
                   source_version = source_version + 1, updated_at = ?
               WHERE shipment_id = ?""",
            (new_status, new_actual, db.utc_now(), shipment_id),
        )
    return new_status


def synchronize_shipment_status(
    connection: sqlite3.Connection, shipment_id: str, event_type: str
) -> str:
    """Keep shipment state coherent with the newest generated tracking event."""
    with db.transaction(connection):
        return _synchronize_shipment_status(connection, shipment_id, event_type)


def insert_tracking(
    connection: sqlite3.Connection,
    shipment_id: str,
    event_type: str,
    location: str,
    delay_minutes: int = 0,
) -> None:
    connection.execute(
        """INSERT INTO tracking_events
           (event_id, shipment_id, event_type, event_time, location, delay_minutes)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (
            event_id("TRK"),
            shipment_id,
            event_type,
            db.utc_now(),
            location,
            delay_minutes,
        ),
    )


def run_baseline(
    connection: sqlite3.Connection, count: int, rng: random.Random
) -> int:
    """Create ordinary tracking updates spread across all shipments."""
    shipments = load_shipments(connection)
    with db.transaction(connection):
        for index in range(count):
            shipment = shipments[index % len(shipments)]
            shipment_id = shipment["shipment_id"]
            event_type = choose_event_type(
                shipment_id,
                shipment["status"],
                shipment["has_inventory_shortage"],
                rng,
            )
            delay = rng.choice([15, 30, 45, 90]) if event_type == "delay" else 0
            locations = LOCATIONS_BY_WAREHOUSE.get(
                shipment["origin_warehouse_id"], FALLBACK_LOCATIONS
            )
            location = rng.choice(locations)

            # Both writes are captured by CDC in the same transaction.
            new_status = _synchronize_shipment_status(
                connection, shipment_id, event_type
            )
            shipment["status"] = new_status
            insert_tracking(connection, shipment_id, event_type, location, delay)
    return count


def run_fault_bundle(connection: sqlite3.Connection) -> tuple[int, int]:
    """Produce the repeatable SHP-008 delay, exception, and port disruption."""
    shipment = FAULT_SHIPMENT
    now = db.utc_now()
    with db.transaction(connection):
        cursor = connection.execute(
            """UPDATE shipments
               SET status = 'delayed', actual_delivery_at = NULL,
                   source_version = source_version + 1, updated_at = ?
               WHERE shipment_id = ?""",
            (now, shipment),
        )
        if cursor.rowcount != 1:
            raise RuntimeError(
                f"Expected one row for {shipment}; found {cursor.rowcount}."
            )

        insert_tracking(connection, shipment, "exception", "Port of Rotterdam", 180)

        # Deactivate duplicates created by earlier demo runs.
        connection.execute(
            """UPDATE disruptions
               SET active = 0
               WHERE shipment_id = ? AND disruption_type = 'port_congestion'
                 AND description = ? AND active = 1 AND disruption_id <> ?""",
            (shipment, DEMO_DISRUPTION_DESCRIPTION, DEMO_DISRUPTION_ID),
        )
        connection.execute(
            """INSERT INTO disruptions
               (disruption_id, shipment_id, disruption_type, severity, location,
                started_at, expected_delay_minutes, active, description)
               VALUES (?, ?, 'port_congestion', 'high', 'Port of Rotterdam', ?, 180, 1, ?)
               ON CONFLICT(disruption_id) DO UPDATE SET
                 shipment_id = excluded.shipment_id,
                 disruption_type = excluded.disruption_type,
                 severity = excluded.severity,
                 location = excluded.location,
                 started_at = excluded.started_at,
                 expected_delay_minutes = excluded.expected_delay_minutes,
                 active = 1,
                 description = excluded.description""",
            (DEMO_DISRUPTION_ID, shipment, now, DEMO_DISRUPTION_DESCRIPTION),
        )
    return 1, 1


def execute_once(
    connection: sqlite3.Connection,
    scenario: str,
    count: int,
    rng: random.Random,
) -> tuple[int, int, int]:
    """Run one committed batch and return tracking, disruption, inventory counts."""
    if scenario not in {"baseline", "fault-bundle"}:
        raise ValueError(f"Unknown scenario: {scenario}")
    inventory_updates = ensure_demo_inventory(connection)
    if scenario == "baseline":
        tracking_count = run_baseline(connection, count, rng)
        disruption_count = 0
    else:
        tracking_count, disruption_count = run_fault_bundle(connection)
    return tracking_count, disruption_count, inventory_updates


def prepare_database(connection: sqlite3.Connection) -> None:
    if not db.table_exists(connection, "customers"):
        db.init_db(connection)
        return
    seed.seed_if_empty(connection)
    cdc.register_connector(connection)


def generate(
    scenario: str = "baseline",
    count: int = 12,
    seed_value: int = 7,
    continuous: bool = False,
    interval_seconds: float = 30.0,
    run_pipeline: bool = True,
    db_path: str | None = None,
    log: Callable[[str], None] = print,
) -> list[dict[str, Any]]:
    """Generate one or more batches, optionally processing them immediately."""
    if count < 1 or count > 500:
        raise ValueError("count must be between 1 and 500")
    if interval_seconds < 1:
        raise ValueError("interval_seconds must be at least 1")
    if continuous and scenario != "baseline":
        raise ValueError("continuous mode is only available for the baseline scenario")

    config.ensure_directories()
    rng = random.Random(seed_value)
    batches: list[dict[str, Any]] = []
    connection = db.connect(db_path)
    try:
        prepare_database(connection)
        batch_number = 0
        while True:
            batch_number += 1
            tracking, disruptions, inventory_updates = execute_once(
                connection, scenario, count, rng
            )
            pipeline_result = pipeline.run_all(connection) if run_pipeline else None
            batch = {
                "batch": batch_number,
                "scenario": scenario,
                "tracking_events": tracking,
                "disruptions": disruptions,
                "inventory_updates": inventory_updates,
                "pipeline": pipeline_result,
            }
            batches.append(batch)
            log(
                f"Scenario: {scenario}"
                + (f" (batch {batch_number})" if continuous else "")
            )
            log(f"Inserted tracking events: {tracking}")
            log(f"Inserted disruption events: {disruptions}")
            if inventory_updates:
                log(f"Aligned existing inventory rows for the demo: {inventory_updates}")
            log("All generated data was committed to SQLite through CDC triggers.")
            if pipeline_result:
                log(
                    "Pipeline: "
                    + ", ".join(
                        f"{item['stage']} +{item['rows_out']}"
                        for item in pipeline_result["stages"]
                    )
                )
            if not continuous:
                break
            log(
                f"Next batch in {interval_seconds:g} seconds. Press Ctrl+C to stop."
            )
            time.sleep(interval_seconds)
    finally:
        connection.close()
    return batches
