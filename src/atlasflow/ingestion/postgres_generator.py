"""Write realistic logistics data to PostgreSQL (the real operational source).

The local SQLite demo in :mod:`atlasflow.ingestion.generator` stays available
for tests and offline demos.  This module is the Docker/streaming generator:
PostgreSQL is the source of truth, Debezium captures its WAL, and Flink builds
the Iceberg lakehouse from the resulting Kafka topics.

The generator is deliberately idempotent:

* the initial seed uses stable identifiers and ``ON CONFLICT DO NOTHING``;
* live batches draw identifiers from PostgreSQL sequences, so restarting the
  container never reuses or duplicates an order/shipment/event id.

Run it with::

    python atlasflow.py postgres init --orders 500
    python atlasflow.py postgres stream --interval 5
"""
from __future__ import annotations

import os
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

DEFAULT_DSN = os.environ.get(
    "ATLASFLOW_POSTGRES_DSN",
    "postgresql://atlasflow:atlasflow@localhost:5432/atlasflow",
)

# A shipment may only be marked delivered once its promise is safely in the
# past.  Marking a future-promised shipment as delivered at "now" produces
# "delivered 10 days early" rows and destroys the late/on-time label used by
# the ML pipeline.
DELIVERY_SETTLE_WINDOW = timedelta(hours=8)
# Delivery offset (minutes) relative to the promised date.  Positive values
# are late deliveries, negative/zero are early or on-time.
DELIVERY_OFFSETS_MINUTES = (-120, 0, 45, 180, 480)

CUSTOMERS = (
    ("CUST-001", "Northwind Retail", "US"),
    ("CUST-002", "Rhein Logistik", "DE"),
    ("CUST-003", "Pacific Traders", "SG"),
    ("CUST-004", "Lumen Electronics", "NL"),
    ("CUST-005", "Southern Cross Retail", "AU"),
    ("CUST-006", "Maple Distribution", "CA"),
    ("CUST-007", "Atlas Iberia", "ES"),
    ("CUST-008", "Nordic Freight", "SE"),
    ("CUST-009", "Sakura Commerce", "JP"),
    ("CUST-010", "Carioca Supply", "BR"),
)

CARRIERS = (
    ("CARR-001", "Carrier Alpha", "express"),
    ("CARR-002", "Carrier Beta", "standard"),
    ("CARR-003", "Carrier Gamma", "premium"),
    ("CARR-004", "Carrier Delta", "economy"),
    ("CARR-005", "Carrier Epsilon", "express"),
    ("CARR-006", "Carrier Zeta", "standard"),
)

WAREHOUSES = (
    ("WH-US-EAST", "East Coast Hub", "AMER"),
    ("WH-EU-WEST", "Rotterdam Gateway", "EMEA"),
    ("WH-APAC-SG", "Singapore Gateway", "APAC"),
)

SKUS = (
    ("SKU-LAPTOP-A", "WH-US-EAST"),
    ("SKU-LAPTOP-B", "WH-EU-WEST"),
    ("SKU-PHONE-B", "WH-EU-WEST"),
    ("SKU-TABLET-C", "WH-APAC-SG"),
    ("SKU-MONITOR-A", "WH-APAC-SG"),
    ("SKU-KEYBOARD-A", "WH-US-EAST"),
    ("SKU-DOCK-A", "WH-EU-WEST"),
    ("SKU-HEADSET-A", "WH-EU-WEST"),
    ("SKU-CAMERA-A", "WH-APAC-SG"),
    ("SKU-ROUTER-A", "WH-US-EAST"),
)

LOCATIONS = {
    "WH-US-EAST": ("East Coast Hub", "Regional Delivery Center"),
    "WH-EU-WEST": ("Port of Rotterdam", "Regional Delivery Center"),
    "WH-APAC-SG": ("Singapore Gateway", "Regional Delivery Center"),
}

ORDER_STATUSES = ("created", "confirmed", "shipped", "delivered", "delayed")
TRACKING_TYPES = ("in_transit", "arrived_facility", "delay", "delivered", "exception")
SEVERITIES = ("low", "medium", "high", "critical")


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def connect(dsn: str | None = None):
    """Open a psycopg2 connection, with an explicit dependency error."""
    try:
        import psycopg2
        import psycopg2.extras  # noqa: F401
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise RuntimeError(
            "PostgreSQL generation requires psycopg2. "
            "Install it with: pip install '.[postgres]' or use the Docker service."
        ) from exc
    return psycopg2.connect(dsn or DEFAULT_DSN, connect_timeout=10)


def _execute_values(cursor, sql: str, rows: list[tuple[Any, ...]]) -> None:
    if not rows:
        return
    from psycopg2.extras import execute_values

    execute_values(cursor, sql, rows, page_size=500)


def ensure_reference_data(connection) -> None:
    """Insert the stable customers/carriers/warehouses/inventory reference set."""
    with connection, connection.cursor() as cursor:
        _execute_values(
            cursor,
            """
            INSERT INTO customers (customer_id, customer_name, destination_country)
            VALUES %s
            ON CONFLICT (customer_id) DO NOTHING
            """,
            list(CUSTOMERS),
        )
        _execute_values(
            cursor,
            """
            INSERT INTO carriers (carrier_id, carrier_name, service_level)
            VALUES %s
            ON CONFLICT (carrier_id) DO NOTHING
            """,
            list(CARRIERS),
        )
        _execute_values(
            cursor,
            """
            INSERT INTO warehouses (warehouse_id, warehouse_name, region)
            VALUES %s
            ON CONFLICT (warehouse_id) DO NOTHING
            """,
            list(WAREHOUSES),
        )

        rng = random.Random(11)
        inventory = [
            (
                sku,
                warehouse_id,
                rng.randint(5, 400),
                _utcnow(),
            )
            for sku, warehouse_id in SKUS
        ]
        _execute_values(
            cursor,
            """
            INSERT INTO inventory (sku, warehouse_id, available_to_promise, updated_at)
            VALUES %s
            ON CONFLICT (sku) DO NOTHING
            """,
            inventory,
        )


def seed_initial(connection, orders: int = 500, seed: int = 7) -> dict[str, int]:
    """Idempotently create the historical operational dataset.

    Returns the number of rows actually inserted (0 on a second run).
    """
    if orders < 1 or orders > 20000:
        raise ValueError("orders must be between 1 and 20000")

    rng = random.Random(seed)
    now = _utcnow()
    ensure_reference_data(connection)

    order_rows: list[tuple[Any, ...]] = []
    shipment_rows: list[tuple[Any, ...]] = []
    tracking_rows: list[tuple[Any, ...]] = []
    disruption_rows: list[tuple[Any, ...]] = []

    for index in range(1, orders + 1):
        customer = CUSTOMERS[index % len(CUSTOMERS)]
        sku, warehouse_id = SKUS[index % len(SKUS)]
        carrier = CARRIERS[index % len(CARRIERS)]
        status = ORDER_STATUSES[(index * 3) % len(ORDER_STATUSES)]
        quantity = rng.randint(1, 150)
        created_at = now - timedelta(days=rng.randint(1, 90), hours=rng.randint(0, 23))
        promised_at = created_at + timedelta(days=rng.randint(2, 14), hours=rng.randint(0, 12))

        order_id = f"ORD-{index:06d}"
        order_rows.append(
            (
                order_id,
                f"EXT-{100000 + index}",
                customer[0],
                status,
                sku,
                quantity,
                created_at,
                promised_at,
            )
        )

        # About 80% of orders have a shipment.
        if index % 5 == 0:
            continue

        shipment_id = f"SHP-{index:06d}"
        if status == "delivered" and promised_at <= now - DELIVERY_SETTLE_WINDOW:
            shipment_status = "delivered"
            shipped_at = created_at + timedelta(hours=8)
            actual_delivery_at = promised_at + timedelta(
                minutes=rng.choice(DELIVERY_OFFSETS_MINUTES)
            )
        elif status == "delivered":
            # The promise is still in the future: the shipment cannot be
            # delivered yet, keep it in transit so the label stays meaningful.
            shipment_status = "in_transit"
            shipped_at = created_at + timedelta(hours=8)
            actual_delivery_at = None
        elif status == "delayed":
            shipment_status = "delayed"
            shipped_at = created_at + timedelta(hours=12)
            actual_delivery_at = None
            promised_at = now - timedelta(days=1)
        elif status == "shipped":
            shipment_status = "in_transit"
            shipped_at = created_at + timedelta(hours=6)
            actual_delivery_at = None
        else:
            shipment_status = "booked"
            shipped_at = None
            actual_delivery_at = None

        shipment_rows.append(
            (
                shipment_id,
                order_id,
                carrier[0],
                warehouse_id,
                shipment_status,
                shipped_at,
                promised_at,
                actual_delivery_at,
                now,
            )
        )

        location = rng.choice(LOCATIONS[warehouse_id])
        base_time = shipped_at or (created_at + timedelta(hours=2))
        tracking_rows.append(
            (
                f"TRK-{index:06d}-1",
                shipment_id,
                "picked_up" if shipment_status != "booked" else "planned",
                base_time,
                0,
                location,
            )
        )
        if shipment_status in {"in_transit", "delayed", "delivered"}:
            event_type = "delivered" if shipment_status == "delivered" else (
                "delay" if shipment_status == "delayed" else "in_transit"
            )
            tracking_rows.append(
                (
                    f"TRK-{index:06d}-2",
                    shipment_id,
                    event_type,
                    base_time + timedelta(hours=rng.randint(2, 20)),
                    rng.choice([0, 0, 30, 90, 180]) if event_type == "delay" else 0,
                    rng.choice(LOCATIONS[warehouse_id]),
                )
            )

        if index % 17 == 0:
            disruption_rows.append(
                (
                    f"DSP-{index:06d}",
                    shipment_id,
                    rng.choice(SEVERITIES),
                    True,
                    "Synthetic port congestion or weather disruption",
                    now - timedelta(hours=rng.randint(1, 48)),
                )
            )

    inserted = {"orders": 0, "shipments": 0, "tracking_events": 0, "disruptions": 0}
    with connection, connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM orders")
        before_orders = cursor.fetchone()[0]

        _execute_values(
            cursor,
            """
            INSERT INTO orders
              (order_id, external_order_id, customer_id, status, sku, quantity,
               order_created_at, promised_delivery_at)
            VALUES %s
            ON CONFLICT (order_id) DO NOTHING
            """,
            order_rows,
        )
        _execute_values(
            cursor,
            """
            INSERT INTO shipments
              (shipment_id, order_id, carrier_id, warehouse_id, shipment_status,
               shipped_at, promised_delivery_at, actual_delivery_at, updated_at)
            VALUES %s
            ON CONFLICT (shipment_id) DO NOTHING
            """,
            shipment_rows,
        )
        _execute_values(
            cursor,
            """
            INSERT INTO tracking_events
              (event_id, shipment_id, event_type, event_time, delay_minutes, location)
            VALUES %s
            ON CONFLICT (event_id) DO NOTHING
            """,
            tracking_rows,
        )
        _execute_values(
            cursor,
            """
            INSERT INTO disruptions
              (disruption_id, shipment_id, severity, active, description, created_at)
            VALUES %s
            ON CONFLICT (disruption_id) DO NOTHING
            """,
            disruption_rows,
        )

        cursor.execute("SELECT count(*) FROM orders")
        inserted["orders"] = cursor.fetchone()[0] - before_orders
        cursor.execute("SELECT count(*) FROM shipments")
        inserted["shipments"] = cursor.fetchone()[0]
        cursor.execute("SELECT count(*) FROM tracking_events")
        inserted["tracking_events"] = cursor.fetchone()[0]
        cursor.execute("SELECT count(*) FROM disruptions")
        inserted["disruptions"] = cursor.fetchone()[0]

    return inserted


def _next_id(cursor, sequence: str, prefix: str, width: int = 6) -> str:
    cursor.execute(f"SELECT nextval('{sequence}')")
    return f"{prefix}-{int(cursor.fetchone()[0]):0{width}d}"


def delivery_offset(shipment_id: str) -> int:
    """Return the deterministic delivery offset (minutes) for a shipment.

    The numeric suffix of ``SHP-000123`` is stable across PostgreSQL, Debezium,
    Silver and Gold, so the same offset can be applied everywhere without
    depending on a database-specific hash function.
    """
    try:
        index = int(shipment_id.rsplit("-", 1)[-1])
    except (TypeError, ValueError):
        index = sum(ord(character) for character in str(shipment_id))
    return DELIVERY_OFFSETS_MINUTES[index % len(DELIVERY_OFFSETS_MINUTES)]


def repair_premature_deliveries(connection) -> dict[str, int]:
    """Fix shipments that were marked delivered before their promised date.

    Older generator batches delivered shipments at ``now`` even when the
    promise was days ahead, producing ``actual_delivery_at`` far before
    ``promised_delivery_at``.  Such rows make the late/on-time label
    meaningless.  The promise is moved back to ``actual - offset`` (clamped to
    the order creation time), with the same deterministic offsets as the seed.

    The operation is idempotent: a repaired row no longer satisfies the
    selection predicate.
    """
    now = _utcnow()
    with connection, connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT s.shipment_id, s.order_id, s.actual_delivery_at,
                   o.order_created_at
              FROM shipments AS s
              JOIN orders AS o ON o.order_id = s.order_id
             WHERE s.actual_delivery_at IS NOT NULL
               AND s.actual_delivery_at < s.promised_delivery_at - interval '2 hours'
            """
        )
        rows = cursor.fetchall()
        if not rows:
            return {"repaired": 0, "shipments_updated": 0, "orders_updated": 0}

        shipments: list[tuple[datetime, datetime, str]] = []
        orders: list[tuple[datetime, str]] = []
        for shipment_id, order_id, actual, created in rows:
            offset = timedelta(minutes=delivery_offset(shipment_id))
            new_promised = max(created + timedelta(hours=1), actual - offset)
            shipments.append((new_promised, now, shipment_id))
            orders.append((new_promised, order_id))

        cursor.executemany(
            """
            UPDATE shipments
               SET promised_delivery_at = %s, updated_at = %s
             WHERE shipment_id = %s
            """,
            shipments,
        )
        shipments_updated = cursor.rowcount
        cursor.executemany(
            "UPDATE orders SET promised_delivery_at = %s WHERE order_id = %s",
            orders,
        )
        orders_updated = cursor.rowcount

    return {
        "repaired": len(rows),
        "shipments_updated": int(shipments_updated),
        "orders_updated": int(orders_updated),
    }


def run_batch(connection, batch_number: int = 1, rng: random.Random | None = None) -> dict[str, int]:
    """Create one committed micro-batch of business changes.

    The batch inserts orders/shipments, moves shipments, changes inventory,
    creates/deactivates disruptions and occasionally deletes a tracking event
    so that all four CDC operations (c/u/d/r) are exercised.
    """
    rng = rng or random.Random()
    now = _utcnow()
    counts = {"orders": 0, "shipments": 0, "tracking_events": 0, "shipment_updates": 0,
              "inventory_updates": 0, "disruptions": 0, "deletes": 0}

    with connection, connection.cursor() as cursor:
        # New orders and shipments.
        for _ in range(rng.randint(1, 4)):
            order_id = _next_id(cursor, "atlasflow_order_seq", "ORD")
            shipment_id = f"SHP-{order_id.split('-')[1]}"
            customer = rng.choice(CUSTOMERS)
            sku, warehouse_id = rng.choice(SKUS)
            carrier = rng.choice(CARRIERS)
            quantity = rng.randint(1, 80)
            created_at = now - timedelta(minutes=rng.randint(0, 240))
            promised_at = created_at + timedelta(days=rng.randint(2, 10))

            cursor.execute(
                """
                INSERT INTO orders
                  (order_id, external_order_id, customer_id, status, sku, quantity,
                   order_created_at, promised_delivery_at)
                VALUES (%s, %s, %s, 'confirmed', %s, %s, %s, %s)
                ON CONFLICT (order_id) DO NOTHING
                """,
                (order_id, f"EXT-{order_id[4:]}", customer[0], sku, quantity,
                 created_at, promised_at),
            )
            counts["orders"] += 1

            shipment_status = rng.choice(["booked", "in_transit", "in_transit"])
            shipped_at = created_at + timedelta(hours=2) if shipment_status != "booked" else None
            cursor.execute(
                """
                INSERT INTO shipments
                  (shipment_id, order_id, carrier_id, warehouse_id, shipment_status,
                   shipped_at, promised_delivery_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (shipment_id) DO NOTHING
                """,
                (shipment_id, order_id, carrier[0], warehouse_id, shipment_status,
                 shipped_at, promised_at, now),
            )
            counts["shipments"] += 1

            event_id = _next_id(cursor, "atlasflow_tracking_seq", "TRK-STREAM")
            cursor.execute(
                """
                INSERT INTO tracking_events
                  (event_id, shipment_id, event_type, event_time, delay_minutes, location)
                VALUES (%s, %s, %s, %s, 0, %s)
                ON CONFLICT (event_id) DO NOTHING
                """,
                (event_id, shipment_id, "picked_up" if shipped_at else "planned",
                 now, rng.choice(LOCATIONS[warehouse_id])),
            )
            counts["tracking_events"] += 1

            cursor.execute(
                """
                UPDATE inventory
                   SET available_to_promise = GREATEST(0, available_to_promise - %s),
                       updated_at = %s
                 WHERE sku = %s
                """,
                (quantity, now, sku),
            )
            counts["inventory_updates"] += cursor.rowcount

        # Reorder point: restock every SKU that fell below its safety stock.
        # Without this the generator drains all SKUs to zero and the Gold risk
        # model reports "inventory shortage" for almost every shipment.
        cursor.execute(
            "SELECT sku FROM inventory WHERE available_to_promise < %s", (60,)
        )
        for (sku,) in cursor.fetchall():
            cursor.execute(
                """
                UPDATE inventory
                   SET available_to_promise = %s,
                       updated_at = %s
                 WHERE sku = %s
                """,
                (rng.randint(120, 400), now, sku),
            )
            counts["inventory_updates"] += cursor.rowcount

        # Move existing shipments and emit tracking events.
        cursor.execute(
            """
            SELECT shipment_id, warehouse_id, promised_delivery_at
              FROM shipments
             WHERE shipment_status IN ('booked', 'in_transit', 'delayed')
             ORDER BY random()
             LIMIT %s
            """,
            (rng.randint(2, 6),),
        )
        for shipment_id, warehouse_id, promised_at in cursor.fetchall():
            new_status = rng.choice(["in_transit", "in_transit", "delayed", "delivered"])
            if new_status == "delivered" and promised_at > now - DELIVERY_SETTLE_WINDOW:
                # Never deliver before the promised date: keep the shipment in
                # transit until the promise is in the past.
                new_status = "in_transit"
            delay = rng.choice([0, 30, 90, 180, 360]) if new_status == "delayed" else 0
            if new_status == "delivered":
                actual = promised_at + timedelta(
                    minutes=rng.choice(DELIVERY_OFFSETS_MINUTES)
                )
                actual = min(actual, now)
            else:
                actual = None
            cursor.execute(
                """
                UPDATE shipments
                   SET shipment_status = %s,
                       actual_delivery_at = %s,
                       updated_at = %s
                 WHERE shipment_id = %s
                """,
                (new_status, actual, now, shipment_id),
            )
            counts["shipment_updates"] += cursor.rowcount

            event_id = _next_id(cursor, "atlasflow_tracking_seq", "TRK-STREAM")
            cursor.execute(
                """
                INSERT INTO tracking_events
                  (event_id, shipment_id, event_type, event_time, delay_minutes, location)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                """,
                (event_id, shipment_id,
                 "delivered" if new_status == "delivered" else (
                     "delay" if new_status == "delayed" else "in_transit"),
                 now, delay, rng.choice(LOCATIONS[warehouse_id])),
            )
            counts["tracking_events"] += 1

        # Port/weather disruptions: create one, sometimes resolve one.
        if batch_number % 2 == 1:
            disruption_id = _next_id(cursor, "atlasflow_disruption_seq", "DSP-STREAM")
            cursor.execute(
                """
                INSERT INTO disruptions
                  (disruption_id, shipment_id, severity, active, description, created_at)
                VALUES (%s, (SELECT shipment_id FROM shipments ORDER BY random() LIMIT 1),
                        %s, TRUE, %s, %s)
                ON CONFLICT (disruption_id) DO NOTHING
                """,
                (disruption_id, rng.choice(SEVERITIES),
                 "Synthetic weather or port congestion event", now),
            )
            counts["disruptions"] += 1
        else:
            cursor.execute(
                """
                UPDATE disruptions
                   SET active = FALSE
                 WHERE disruption_id = (
                     SELECT disruption_id FROM disruptions
                      WHERE active = TRUE ORDER BY random() LIMIT 1
                 )
                """
            )
            counts["disruptions"] += cursor.rowcount

        # Controlled DELETE to exercise Debezium delete events.
        if batch_number % 5 == 0:
            cursor.execute(
                """
                DELETE FROM tracking_events
                 WHERE event_id = (
                     SELECT event_id FROM tracking_events
                      WHERE event_id LIKE 'TRK-STREAM-%'
                      ORDER BY random() LIMIT 1
                 )
                """
            )
            counts["deletes"] += cursor.rowcount

    return counts


def status(connection) -> dict[str, int]:
    with connection.cursor() as cursor:
        result: dict[str, int] = {}
        for table in (
            "customers", "carriers", "warehouses", "orders", "shipments",
            "inventory", "tracking_events", "disruptions",
        ):
            cursor.execute(f"SELECT count(*) FROM {table}")
            result[table] = int(cursor.fetchone()[0])
        return result


def stream(
    interval_seconds: float = 5.0,
    orders_per_batch: int = 0,
    once: bool = False,
    log: Callable[[str], None] = print,
) -> None:
    """Run the live generator until interrupted."""
    if interval_seconds < 1 and not once:
        raise ValueError("interval_seconds must be at least 1")
    rng = random.Random()
    connection = connect()
    try:
        seed_initial(connection, orders=500)
        batch = 0
        while True:
            batch += 1
            counts = run_batch(connection, batch_number=batch, rng=rng)
            log(f"batch {batch}: {counts}")
            if once:
                return
            time.sleep(interval_seconds)
    finally:
        connection.close()
