"""Lakehouse operations used by Airflow: Flink jobs and Iceberg verification.

The DAGs must never claim a job ran just because a container is up.  These
helpers submit work through the Flink SQL Gateway, then verify the resulting
Iceberg tables through Trino (which itself reads the Parquet files in RustFS).
"""
from __future__ import annotations

from typing import Any

from .trino import TrinoClient, trino_client

BRONZE_TABLE = "iceberg.bronze.cdc_events"
SILVER_TABLES = (
    "iceberg.silver.shipments_current",
    "iceberg.silver.tracking_events_current",
    "iceberg.silver.orders_current",
    "iceberg.silver.inventory_current",
    "iceberg.silver.customers_current",
    "iceberg.silver.carriers_current",
    "iceberg.silver.warehouses_current",
    "iceberg.silver.disruptions_current",
)
GOLD_TABLES = (
    "iceberg.gold.shipment_control_tower",
    "iceberg.gold.delivery_performance",
)
PREDICTIONS_TABLE = "iceberg.gold.ml_predictions"


def flink_jobs() -> list[dict[str, Any]]:
    from ..streaming.flink_client import FlinkRestClient

    return FlinkRestClient().jobs()


def streaming_states() -> dict[str, str]:
    from ..streaming import job_manager

    return job_manager.streaming_state()


def ensure_streaming() -> dict[str, Any]:
    """Submit any missing streaming job (idempotent)."""
    from ..streaming import job_manager

    return job_manager.ensure_streaming()


def run_batch() -> dict[str, Any]:
    """Run every batch definition (dimensions + Gold) and wait for completion."""
    from ..streaming import job_manager

    return job_manager.run_batch()


def table_count(table: str, client: TrinoClient | None = None) -> int:
    client = client or trino_client()
    return int(client.scalar(f"SELECT count(*) FROM {table}") or 0)


def table_exists(table: str, client: TrinoClient | None = None) -> bool:
    """Check existence through ``information_schema`` (never swallow errors)."""
    client = client or trino_client()
    catalog, schema, name = table.split(".")
    rows = client.query(
        f"""
        SELECT table_name
        FROM {catalog}.information_schema.tables
        WHERE table_schema = '{schema}' AND table_name = '{name}'
        """
    )
    return bool(rows)


def layer_counts(client: TrinoClient | None = None) -> dict[str, int]:
    client = client or trino_client()
    counts = {BRONZE_TABLE: table_count(BRONZE_TABLE, client)}
    for table in SILVER_TABLES + GOLD_TABLES:
        counts[table] = table_count(table, client)
    return counts


def verify_layers(client: TrinoClient | None = None) -> dict[str, Any]:
    """Fail when any layer is empty, proving the data actually flowed."""
    client = client or trino_client()
    counts = layer_counts(client)
    bronze = counts[BRONZE_TABLE]
    silver = sum(counts[table] for table in SILVER_TABLES)
    gold = sum(counts[table] for table in GOLD_TABLES)
    ok = bronze > 0 and silver > 0 and gold > 0
    detail = f"bronze={bronze} silver_rows={silver} gold_rows={gold}"
    if not ok:
        raise RuntimeError(f"lakehouse layers are empty: {detail}")
    return {
        "ok": ok,
        "detail": detail,
        "counts": counts,
    }


def gold_kpis(client: TrinoClient | None = None) -> dict[str, Any]:
    client = client or trino_client()
    fact = client.query(
        f"""
        SELECT
            count(*) AS shipments,
            sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_shipments,
            round(100.0 * sum(CASE WHEN is_late THEN 1 ELSE 0 END) / count(*), 2)
                AS late_rate_pct,
            sum(CASE WHEN risk_level = 'HIGH' THEN 1 ELSE 0 END) AS high_risk,
            sum(CASE WHEN risk_level = 'MEDIUM' THEN 1 ELSE 0 END) AS medium_risk,
            sum(CASE WHEN risk_level = 'WATCH' THEN 1 ELSE 0 END) AS watch_risk,
            sum(CASE WHEN risk_level = 'LOW' THEN 1 ELSE 0 END) AS low_risk,
            sum(inventory_shortage_flag) AS inventory_shortages,
            sum(active_disruption_count) AS active_disruptions
        FROM {GOLD_TABLES[0]}
        """
    )
    performance = client.query(
        f"""
        SELECT count(*) AS groups,
               sum(shipments) AS shipments,
               sum(late_shipments) AS late_shipments,
               round(avg(late_rate), 4) AS average_late_rate
        FROM {GOLD_TABLES[1]}
        """
    )
    return {
        "fact": fact[0] if fact else {},
        "performance": performance[0] if performance else {},
    }
