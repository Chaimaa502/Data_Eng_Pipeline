"""Pipeline orchestration: Bronze -> Silver -> Gold, status, waits, and logs."""
from __future__ import annotations

import sqlite3
import time
from typing import Any, Callable

from .. import config, db
from ..ingestion import cdc
from . import gold, silver

STAGE_TABLES = {
    "atlasflow.bronze.cdc_events": "bronze_cdc_events",
    "atlasflow.silver.cdc_changes": "silver_cdc_changes",
    "atlasflow.gold.shipment_control_tower": "gold_shipment_control_tower",
}


def _log_run(
    connection: sqlite3.Connection,
    stage: str,
    started_at: str,
    rows_in: int,
    rows_out: int,
    status: str,
    message: str | None = None,
) -> None:
    with db.transaction(connection):
        connection.execute(
            """INSERT INTO pipeline_runs
               (stage, started_at, finished_at, rows_in, rows_out, status, message)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (stage, started_at, db.utc_now(), rows_in, rows_out, status, message),
        )


def run_stage(connection: sqlite3.Connection, stage: str) -> dict[str, Any]:
    started_at = db.utc_now()
    rows_in = 0
    try:
        if stage == "bronze":
            rows_in = cdc.pending_count(connection)
            rows_out = cdc.relay(connection)
        elif stage == "silver":
            rows_in = cdc.count(connection) - silver.count(connection)
            rows_out = silver.normalize(connection)
        elif stage == "gold":
            rows_in = silver.count(connection)
            rows_out = gold.project(connection)
        else:
            raise ValueError(f"Unknown stage: {stage}")
    except Exception as exc:
        _log_run(connection, stage, started_at, rows_in, 0, "FAILED", str(exc))
        raise

    _log_run(connection, stage, started_at, rows_in, rows_out, "SUCCESS")
    return {
        "stage": stage,
        "rows_in": rows_in,
        "rows_out": rows_out,
        "status": "SUCCESS",
    }


def run_all(connection: sqlite3.Connection) -> dict[str, Any]:
    started_at = db.utc_now()
    results = [
        run_stage(connection, "bronze"),
        run_stage(connection, "silver"),
        run_stage(connection, "gold"),
    ]
    total_in = sum(item["rows_in"] for item in results)
    total_out = sum(item["rows_out"] for item in results)
    _log_run(connection, "full", started_at, total_in, total_out, "SUCCESS")
    return {
        "stages": results,
        "rows_in": total_in,
        "rows_out": total_out,
        "status": "SUCCESS",
    }


def ensure_ready(connection: sqlite3.Connection) -> None:
    """Create/seed the database and catch up all pending CDC records."""
    if not db.table_exists(connection, "customers"):
        db.init_db(connection)
    else:
        from ..ingestion import seed

        seed.seed_if_empty(connection)
        cdc.register_connector(connection)
    if gold.count(connection) == 0 or cdc.pending_count(connection) or (
        cdc.count(connection) > silver.count(connection)
    ):
        run_all(connection)


def status(connection: sqlite3.Connection) -> dict[str, Any]:
    connector_status = "NOT_REGISTERED"
    topic = config.TOPIC
    partitions = config.PARTITIONS
    try:
        rows = connection.execute(
            "SELECT key, value FROM pipeline_state"
        ).fetchall()
        state = {row["key"]: row["value"] for row in rows}
        connector_status = state.get("connector_status", connector_status)
        topic = state.get("topic", topic)
        partitions = int(state.get("topic_partitions", partitions))
    except sqlite3.Error:
        state = {}

    last_runs = db.rows(
        connection,
        """SELECT run_id, stage, started_at, finished_at, rows_in, rows_out,
                  status, message
           FROM pipeline_runs
           ORDER BY run_id DESC
           LIMIT 12""",
    )
    last_gold = db.scalar(
        connection,
        "SELECT MAX(refreshed_at) FROM gold_shipment_control_tower",
    )
    return {
        "connector_status": connector_status,
        "topic": topic,
        "partitions": partitions,
        "pending_outbox": cdc.pending_count(connection),
        "bronze_rows": cdc.count(connection),
        "silver_rows": silver.count(connection),
        "gold_rows": gold.count(connection),
        "trigger_count": cdc.trigger_count(connection),
        "last_gold_refresh": last_gold,
        "last_runs": last_runs,
    }


def wait_for_table(
    connection: sqlite3.Connection,
    table: str,
    minimum_rows: int,
    timeout: float = 120.0,
    interval: float = 0.25,
    log: Callable[[str], None] | None = None,
) -> bool:
    physical = STAGE_TABLES.get(table, table)
    deadline = time.monotonic() + timeout
    last_count = -1
    while time.monotonic() <= deadline:
        current = db.count(connection, physical)
        if current != last_count and log:
            log(f"  {physical}: {current} row(s)")
            last_count = current
        if current >= minimum_rows:
            return True
        time.sleep(interval)
    return False


def wait_for_demo_events(
    connection: sqlite3.Connection,
    timeout: float = 60.0,
    interval: float = 0.25,
    log: Callable[[str], None] | None = None,
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() <= deadline:
        tracking = db.scalar(
            connection,
            """SELECT COUNT(*) FROM silver_cdc_changes
               WHERE source_table = 'tracking_events' AND quality_status = 'VALID'""",
        )
        disruptions = db.scalar(
            connection,
            """SELECT COUNT(*) FROM silver_cdc_changes
               WHERE source_table = 'disruptions' AND quality_status = 'VALID'""",
        )
        status = silver.latest_current_status(connection, "SHP-008")
        if tracking and disruptions and (status or "").lower() == "delayed":
            return True
        if log:
            log(
                f"  tracking={tracking or 0} disruptions={disruptions or 0} "
                f"SHP-008={status or '—'}"
            )
        time.sleep(interval)
    return False


def counts(connection: sqlite3.Connection) -> dict[str, int]:
    return {
        "outbox": db.count(connection, "cdc_outbox"),
        "pending_outbox": cdc.pending_count(connection),
        "bronze": cdc.count(connection),
        "silver": silver.count(connection),
        "gold": gold.count(connection),
        "tracking_events": db.count(connection, "tracking_events"),
        "disruptions": db.count(connection, "disruptions"),
    }
