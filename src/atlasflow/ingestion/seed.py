"""Seed the seven operational tables with the original AtlasFlow demo data.

The seed runs *after* the CDC triggers are registered, exactly like loading a
PostgreSQL database that Debezium is already watching.  This produces the
initial snapshot of 34 change events.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def seed_if_empty(connection: sqlite3.Connection) -> bool:
    existing = connection.execute("SELECT COUNT(*) FROM customers").fetchone()[0]
    if existing:
        return False

    now = datetime.now(timezone.utc)

    def day(offset: float) -> str:
        return _iso(now + timedelta(days=offset))

    customers = [
        ("CUST-001", "Northstar Retail Group", "enterprise", "US"),
        ("CUST-002", "Rhine Valley Stores", "enterprise", "DE"),
        ("CUST-003", "Merlion Supply Co", "mid_market", "SG"),
        ("CUST-004", "Lowlands Market", "mid_market", "NL"),
        ("CUST-005", "Southern Cross Retail", "small_business", "AU"),
        ("CUST-006", "Maple Distribution", "mid_market", "CA"),
    ]

    orders = [
        ("ORD-001", "EXT-10001", "CUST-001", "shipped", "SKU-LAPTOP-A", 40, 35960.00, "USD", day(-4), day(2), "US"),
        ("ORD-002", "EXT-10002", "CUST-002", "shipped", "SKU-DOCK-A", 80, 10320.00, "EUR", day(-6), day(1), "DE"),
        ("ORD-003", "EXT-10003", "CUST-003", "processing", "SKU-MONITOR-A", 30, 7470.00, "SGD", day(-2), day(4), "SG"),
        ("ORD-004", "EXT-10004", "CUST-004", "delivered", "SKU-LAPTOP-A", 25, 22475.00, "EUR", day(-9), day(-2), "NL"),
        ("ORD-005", "EXT-10005", "CUST-005", "shipped", "SKU-HEADSET-A", 50, 3950.00, "AUD", day(-5), day(-1), "AU"),
        ("ORD-006", "EXT-10006", "CUST-001", "confirmed", "SKU-KEYBOARD-A", 60, 3540.00, "USD", day(-1), day(5), "US"),
        ("ORD-007", "EXT-10007", "CUST-006", "processing", "SKU-DOCK-A", 35, 4515.00, "CAD", day(-3), day(3), "CA"),
        ("ORD-008", "EXT-10008", "CUST-002", "shipped", "SKU-LAPTOP-A", 35, 31465.00, "EUR", day(-3), day(1), "DE"),
    ]

    inventory = [
        ("WH-US-EAST", "East Coast Distribution Center", "NA-EAST", "SKU-LAPTOP-A", 120, 85, 2),
        ("WH-US-EAST", "East Coast Distribution Center", "NA-EAST", "SKU-KEYBOARD-A", 200, 145, 1),
        ("WH-US-EAST", "East Coast Distribution Center", "NA-EAST", "SKU-DOCK-A", 150, 50, 0),
        ("WH-EU-WEST", "Western Europe Distribution Center", "EU-WEST", "SKU-LAPTOP-A", 100, 20, 5),
        ("WH-EU-WEST", "Western Europe Distribution Center", "EU-WEST", "SKU-DOCK-A", 160, 90, 4),
        ("WH-EU-WEST", "Western Europe Distribution Center", "EU-WEST", "SKU-HEADSET-A", 90, 35, 10),
        ("WH-APAC-SG", "Singapore Regional Distribution Center", "APAC", "SKU-MONITOR-A", 70, 42, 3),
        ("WH-APAC-SG", "Singapore Regional Distribution Center", "APAC", "SKU-LAPTOP-A", 45, 20, 0),
    ]

    carriers = [
        ("CARR-001", "Carrier Alpha", "express", "NA"),
        ("CARR-002", "Carrier Beta", "standard", "EU"),
        ("CARR-003", "Carrier Gamma", "premium", "GLOBAL"),
        ("CARR-004", "Carrier Delta", "economy", "APAC"),
    ]

    shipments = [
        ("SHP-001", "ORD-001", "CARR-003", "WH-US-EAST", "in_transit", day(2), None, 1),
        ("SHP-002", "ORD-002", "CARR-002", "WH-EU-WEST", "delayed", day(-1), None, 2),
        ("SHP-003", "ORD-003", "CARR-004", "WH-APAC-SG", "booked", day(4), None, 1),
        ("SHP-004", "ORD-004", "CARR-002", "WH-EU-WEST", "delivered", day(-2), day(-2), 2),
        ("SHP-005", "ORD-005", "CARR-001", "WH-EU-WEST", "in_transit", day(-1), None, 1),
        ("SHP-006", "ORD-006", "CARR-003", "WH-US-EAST", "planned", day(5), None, 1),
        ("SHP-007", "ORD-007", "CARR-004", "WH-EU-WEST", "in_transit", day(3), None, 1),
        ("SHP-008", "ORD-008", "CARR-002", "WH-EU-WEST", "in_transit", day(1), None, 1),
    ]

    with connection:
        connection.executemany(
            """INSERT INTO customers
               (customer_id, customer_name, customer_segment, country_code)
               VALUES (?, ?, ?, ?)""",
            customers,
        )
        connection.executemany(
            """INSERT INTO orders
               (order_id, external_order_ref, customer_id, status, product_sku,
                quantity, order_value, currency, order_created_at,
                promised_delivery_at, destination_country)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            orders,
        )
        connection.executemany(
            """INSERT INTO inventory_balances
               (warehouse_id, warehouse_name, region, product_sku,
                on_hand_quantity, reserved_quantity, damaged_quantity)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            inventory,
        )
        connection.executemany(
            """INSERT INTO carriers
               (carrier_id, carrier_name, service_level, home_region)
               VALUES (?, ?, ?, ?)""",
            carriers,
        )
        connection.executemany(
            """INSERT INTO shipments
               (shipment_id, order_id, carrier_id, origin_warehouse_id, status,
                planned_arrival_at, actual_delivery_at, source_version)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            shipments,
        )
    return True
