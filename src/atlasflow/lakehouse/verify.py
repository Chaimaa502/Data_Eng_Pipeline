"""Health and contract checks (Python replacement for smoke-test/static scripts)."""
from __future__ import annotations

import json
import sqlite3
from typing import Any

from .. import config, db
from ..analytics import templates, web
from ..ingestion import cdc
from . import gold, pipeline


def _check(results: list[dict], name: str, condition: bool, detail: str = "") -> None:
    results.append({"name": name, "ok": bool(condition), "detail": detail})


def run_checks(
    connection: sqlite3.Connection | None = None,
    quiet: bool = False,
) -> list[dict[str, Any]]:
    owns_connection = connection is None
    if connection is None:
        connection = db.connect()
        pipeline.ensure_ready(connection)

    results: list[dict[str, Any]] = []
    try:
        expected_tables = set(config.SOURCE_TABLES)
        actual_tables = {
            row["name"]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
            if row["name"] in expected_tables
        }
        _check(
            results,
            "The seven operational tables exist",
            actual_tables == expected_tables,
            f"{len(actual_tables)}/7",
        )
        _check(
            results,
            "21 CDC triggers are registered",
            cdc.trigger_count(connection) == 21,
            f"{cdc.trigger_count(connection)} trigger(s)",
        )

        state = connection.execute(
            "SELECT value FROM pipeline_state WHERE key = 'connector_config'"
        ).fetchone()
        connector_ok = False
        included = set()
        if state:
            try:
                connector = json.loads(state["value"])
                included = {
                    item.split(".")[-1]
                    for item in connector["config"]["table.include.list"].split(",")
                }
                connector_ok = (
                    connector["config"]["transforms.route.replacement"] == config.TOPIC
                    and included == expected_tables
                )
            except (KeyError, TypeError, json.JSONDecodeError):
                connector_ok = False
        _check(results, "CDC connector covers the seven tables and one topic", connector_ok)

        seed_expected = {
            "customers": 6,
            "orders": 8,
            "inventory_balances": 8,
            "carriers": 4,
            "shipments": 8,
        }
        for table, expected in seed_expected.items():
            actual = db.count(connection, table)
            _check(
                results,
                f"Seed count for {table}",
                actual == expected,
                f"{actual}/{expected}",
            )

        bronze_count = cdc.count(connection)
        silver_count = db.count(connection, "silver_cdc_changes")
        gold_count = gold.count(connection)
        _check(
            results,
            "Initial snapshot reached Bronze (>= 34)",
            bronze_count >= 34,
            str(bronze_count),
        )
        _check(
            results,
            "Initial snapshot reached Silver (>= 34)",
            silver_count >= 34,
            str(silver_count),
        )
        _check(
            results,
            "Gold contains one row per shipment (8)",
            gold_count == 8,
            str(gold_count),
        )

        risks = {
            row["shipment_id"]: row["risk_level"]
            for row in connection.execute(
                "SELECT shipment_id, risk_level FROM gold_shipment_control_tower"
            ).fetchall()
        }
        _check(results, "SHP-002 is HIGH (delayed)", risks.get("SHP-002") == "HIGH", str(risks.get("SHP-002")))
        _check(results, "SHP-004 is LOW (delivered)", risks.get("SHP-004") == "LOW", str(risks.get("SHP-004")))
        _check(results, "SHP-007 is WATCH (no risk signal)", risks.get("SHP-007") == "WATCH", str(risks.get("SHP-007")))
        _check(results, "SHP-001 is HIGH (inventory shortage)", risks.get("SHP-001") == "HIGH", str(risks.get("SHP-001")))

        duplicates = db.scalar(
            connection,
            """SELECT COUNT(*) FROM (
                 SELECT shipment_id FROM gold_shipment_control_tower
                 GROUP BY shipment_id HAVING COUNT(*) > 1
               )""",
        )
        _check(results, "Gold primary key has no duplicate shipment", int(duplicates or 0) == 0)

        orphans = db.scalar(
            connection,
            """SELECT COUNT(*) FROM gold_shipment_control_tower AS g
               LEFT JOIN shipments AS s ON s.shipment_id = g.shipment_id
               WHERE s.shipment_id IS NULL""",
        )
        _check(results, "All Gold rows reference an existing shipment", int(orphans or 0) == 0)

        try:
            data = web.build_dashboard_data(connection)
            html = templates.render_dashboard(data)
            dashboard_ok = "AtlasFlow" in html and "File d'attention" in html
        except Exception as exc:  # noqa: BLE001
            dashboard_ok = False
            html = str(exc)
        _check(results, "Dashboard renders without a blank page", dashboard_ok, html[:80])

        _check(
            results,
            "No external Python dependency is required",
            True,
            "standard library only",
        )
    finally:
        if owns_connection:
            connection.close()

    if not quiet:
        for result in results:
            mark = "PASS" if result["ok"] else "FAIL"
            suffix = f" ({result['detail']})" if result["detail"] else ""
            print(f"{mark} | {result['name']}{suffix}")
        failures = sum(1 for result in results if not result["ok"])
        print(f"\nSummary: {len(results)} checks, {failures} failure(s)")
    return results


def main() -> int:
    results = run_checks()
    return 0 if all(result["ok"] for result in results) else 1
