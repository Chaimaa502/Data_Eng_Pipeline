"""Data-quality contracts evaluated directly in Trino.

Every check is a SQL statement against the real Iceberg tables.  A failed check
raises :class:`atlasflow.orchestration.checks.OrchestrationError`, so Airflow
marks the task failed instead of publishing misleading KPIs.
"""
from __future__ import annotations

from typing import Any

from .checks import OrchestrationError
from .trino import TrinoClient, trino_client

GOLD = "iceberg.gold.shipment_control_tower"
PERFORMANCE = "iceberg.gold.delivery_performance"
SILVER_KEYS = {
    "iceberg.silver.shipments_current": "shipment_id",
    "iceberg.silver.orders_current": "order_id",
    "iceberg.silver.customers_current": "customer_id",
    "iceberg.silver.carriers_current": "carrier_id",
    "iceberg.silver.warehouses_current": "warehouse_id",
    "iceberg.silver.inventory_current": "sku",
    "iceberg.silver.tracking_events_current": "event_id",
    "iceberg.silver.disruptions_current": "disruption_id",
}


def _record(name: str, value: Any, ok: bool, detail: str) -> dict[str, Any]:
    return {"name": name, "value": value, "ok": bool(ok), "detail": detail}


def gold_checks(client: TrinoClient | None = None) -> list[dict[str, Any]]:
    client = client or trino_client()
    row = client.query(
        f"""
        SELECT count(*) AS rows,
               count(DISTINCT shipment_id) AS distinct_shipments,
               sum(CASE WHEN shipment_id IS NULL THEN 1 ELSE 0 END) AS null_ids,
               sum(CASE WHEN order_quantity IS NOT NULL AND order_quantity <= 0 THEN 1 ELSE 0 END)
                   AS invalid_quantity,
               sum(CASE WHEN order_quantity IS NULL THEN 1 ELSE 0 END) AS null_quantity,
               sum(CASE WHEN available_to_promise < 0 THEN 1 ELSE 0 END) AS negative_stock,
               sum(CASE WHEN is_late AND (actual_delivery_at IS NULL OR promised_delivery_at IS NULL)
                        THEN 1 ELSE 0 END) AS late_without_dates,
               sum(CASE WHEN actual_delivery_at IS NOT NULL AND promised_delivery_at IS NOT NULL
                         AND (actual_delivery_at > promised_delivery_at) <> is_late
                        THEN 1 ELSE 0 END) AS label_mismatch,
               sum(CASE WHEN risk_level NOT IN ('HIGH','MEDIUM','WATCH','LOW') THEN 1 ELSE 0 END)
                   AS invalid_risk,
               round(100.0 * sum(CASE WHEN is_late THEN 1 ELSE 0 END) / count(*), 2)
                   AS late_rate_pct
        FROM {GOLD}
        """
    )[0]
    rows = int(row["rows"])
    checks = [
        _record("gold_rows", rows, rows > 0, f"{rows} rows"),
        _record(
            "gold_unique_shipments",
            row["distinct_shipments"],
            int(row["distinct_shipments"]) == rows,
            f"{row['distinct_shipments']} distinct ids for {rows} rows",
        ),
        _record("gold_null_ids", row["null_ids"], int(row["null_ids"]) == 0, "shipment_id must be non-null"),
        _record(
            "gold_quantity_positive",
            row["invalid_quantity"],
            int(row["invalid_quantity"]) == 0,
            "non-null order_quantity must be > 0",
        ),
        _record(
            "gold_quantity_null_ratio",
            row["null_quantity"],
            rows > 0 and int(row["null_quantity"]) / rows <= 0.01,
            f"{row['null_quantity']} rows without a matching order (<= 1%)",
        ),
        _record(
            "gold_stock_non_negative",
            row["negative_stock"],
            int(row["negative_stock"]) == 0,
            "available_to_promise must be >= 0",
        ),
        _record(
            "gold_late_label_consistency",
            row["label_mismatch"],
            int(row["label_mismatch"]) == 0,
            "is_late must equal actual_delivery_at > promised_delivery_at",
        ),
        _record(
            "gold_late_requires_dates",
            row["late_without_dates"],
            int(row["late_without_dates"]) == 0,
            "a late shipment must have both dates",
        ),
        _record(
            "gold_risk_domain",
            row["invalid_risk"],
            int(row["invalid_risk"]) == 0,
            "risk_level must be HIGH/MEDIUM/WATCH/LOW",
        ),
        _record(
            "gold_late_rate_bounds",
            row["late_rate_pct"],
            0.0 <= float(row["late_rate_pct"] or 0.0) <= 60.0,
            "late rate must stay between 0 and 60%",
        ),
    ]
    return checks


def performance_checks(client: TrinoClient | None = None) -> list[dict[str, Any]]:
    client = client or trino_client()
    fact = client.query(
        f"SELECT count(*) AS shipments, sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS late FROM {GOLD}"
    )[0]
    perf = client.query(
        f"""
        SELECT count(*) AS groups,
               sum(shipments) AS shipments,
               sum(late_shipments) AS late
        FROM {PERFORMANCE}
        """
    )[0]
    groups = int(perf["groups"] or 0)
    return [
        _record("performance_groups", groups, groups > 0, f"{groups} carrier/region groups"),
        _record(
            "performance_shipments_match_fact",
            perf["shipments"],
            int(perf["shipments"] or 0) == int(fact["shipments"] or 0),
            f"aggregate={perf['shipments']} fact={fact['shipments']}",
        ),
        _record(
            "performance_late_match_fact",
            perf["late"],
            int(perf["late"] or 0) == int(fact["late"] or 0),
            f"aggregate={perf['late']} fact={fact['late']}",
        ),
    ]


def silver_checks(client: TrinoClient | None = None) -> list[dict[str, Any]]:
    client = client or trino_client()
    checks: list[dict[str, Any]] = []
    for table, key in SILVER_KEYS.items():
        row = client.query(
            f"""
            SELECT count(*) AS rows,
                   count(DISTINCT {key}) AS distinct_keys,
                   sum(CASE WHEN {key} IS NULL THEN 1 ELSE 0 END) AS null_keys
            FROM {table}
            """
        )[0]
        rows = int(row["rows"])
        checks.append(
            _record(
                f"{table.split('.')[-1]}_keys",
                rows,
                rows > 0 and int(row["null_keys"]) == 0
                and int(row["distinct_keys"]) == rows,
                f"{rows} rows, {row['distinct_keys']} distinct keys, {row['null_keys']} nulls",
            )
        )
    return checks


def bronze_checks(client: TrinoClient | None = None) -> list[dict[str, Any]]:
    client = client or trino_client()
    row = client.query(
        """
        SELECT count(*) AS rows,
               count(DISTINCT event_id) AS distinct_events,
               count(DISTINCT source_table) AS source_tables,
               max(ingested_at) AS last_ingested_at
        FROM iceberg.bronze.cdc_events
        """
    )[0]
    rows = int(row["rows"])
    return [
        _record("bronze_rows", rows, rows > 0, f"{rows} CDC events"),
        _record(
            "bronze_unique_events",
            row["distinct_events"],
            int(row["distinct_events"]) == rows,
            f"{row['distinct_events']} distinct event ids",
        ),
        _record(
            "bronze_source_tables",
            row["source_tables"],
            int(row["source_tables"]) >= 4,
            f"{row['source_tables']} source tables observed",
        ),
    ]


def all_checks(client: TrinoClient | None = None) -> list[dict[str, Any]]:
    client = client or trino_client()
    return bronze_checks(client) + silver_checks(client) + gold_checks(client) + performance_checks(client)


def require_quality(checks: list[dict[str, Any]]) -> dict[str, Any]:
    failures = [check for check in checks if not check["ok"]]
    if failures:
        details = "; ".join(
            f"{check['name']}={check['value']} ({check['detail']})" for check in failures
        )
        raise OrchestrationError(f"data-quality gates failed: {details}")
    return {
        "ok": True,
        "checks": len(checks),
        "results": checks,
    }
