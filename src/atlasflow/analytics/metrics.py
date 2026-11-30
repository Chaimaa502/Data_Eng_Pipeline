"""Prometheus-compatible metrics generated in pure Python.

Replaces the Prometheus/Grafana/kafka-exporter/cAdvisor combination for the
local demo.  The same numbers are also displayed on /observability.
"""
from __future__ import annotations

import sqlite3

from .. import config, db
from ..ingestion import cdc
from ..lakehouse import gold, pipeline


def snapshot(connection: sqlite3.Connection) -> dict:
    summary = gold.summary(connection)
    status = pipeline.status(connection)
    return {
        **summary,
        "pending_outbox": status["pending_outbox"],
        "bronze_rows": status["bronze_rows"],
        "silver_rows": status["silver_rows"],
        "gold_rows": status["gold_rows"],
        "trigger_count": status["trigger_count"],
        "connector_status": status["connector_status"],
        "topic": status["topic"],
        "partitions": status["partitions"],
    }


def prometheus_text(connection: sqlite3.Connection) -> str:
    data = snapshot(connection)
    by_risk = data["by_risk"]
    total_runs = int(db.scalar(connection, "SELECT COUNT(*) FROM pipeline_runs") or 0)
    failures = int(
        db.scalar(
            connection,
            "SELECT COUNT(*) FROM pipeline_runs WHERE status = 'FAILED'",
        )
        or 0
    )
    last_refresh = db.scalar(
        connection, "SELECT MAX(refreshed_at) FROM gold_shipment_control_tower"
    )
    last_refresh_ms = db.ms_from_iso(last_refresh) if last_refresh else 0

    lines = [
        "# HELP atlasflow_shipments_total Current shipments in Gold.",
        "# TYPE atlasflow_shipments_total gauge",
        f"atlasflow_shipments_total {data['total_shipments']}",
        "# HELP atlasflow_shipments_by_risk Current shipments grouped by risk level.",
        "# TYPE atlasflow_shipments_by_risk gauge",
    ]
    for level in config.RISK_LEVELS:
        lines.append(
            f'atlasflow_shipments_by_risk{{risk_level="{level}"}} {by_risk.get(level, 0)}'
        )
    lines.extend(
        [
            "# HELP atlasflow_inventory_shortage_shipments Shipments with inventory below order quantity.",
            "# TYPE atlasflow_inventory_shortage_shipments gauge",
            f"atlasflow_inventory_shortage_shipments {data['inventory_shortages']}",
            "# HELP atlasflow_active_disruption_links Sum of active disruption counts per shipment.",
            "# TYPE atlasflow_active_disruption_links gauge",
            f"atlasflow_active_disruption_links {data['active_disruption_links']}",
            "# HELP atlasflow_cdc_pending_events Outbox rows not yet published to Bronze.",
            "# TYPE atlasflow_cdc_pending_events gauge",
            f"atlasflow_cdc_pending_events {data['pending_outbox']}",
            "# HELP atlasflow_bronze_events_total Raw CDC envelopes stored in Bronze.",
            "# TYPE atlasflow_bronze_events_total gauge",
            f"atlasflow_bronze_events_total {data['bronze_rows']}",
            "# HELP atlasflow_silver_changes_total Normalized CDC history rows.",
            "# TYPE atlasflow_silver_changes_total gauge",
            f"atlasflow_silver_changes_total {data['silver_rows']}",
            "# HELP atlasflow_gold_rows_total Current Gold rows.",
            "# TYPE atlasflow_gold_rows_total gauge",
            f"atlasflow_gold_rows_total {data['gold_rows']}",
            "# HELP atlasflow_cdc_triggers Registered SQLite CDC triggers.",
            "# TYPE atlasflow_cdc_triggers gauge",
            f"atlasflow_cdc_triggers {data['trigger_count']}",
            "# HELP atlasflow_pipeline_runs_total Pipeline stage runs.",
            "# TYPE atlasflow_pipeline_runs_total counter",
            f"atlasflow_pipeline_runs_total {total_runs}",
            "# HELP atlasflow_pipeline_failures_total Failed pipeline stage runs.",
            "# TYPE atlasflow_pipeline_failures_total counter",
            f"atlasflow_pipeline_failures_total {failures}",
            "# HELP atlasflow_last_gold_refresh_timestamp_seconds Last Gold refresh timestamp.",
            "# TYPE atlasflow_last_gold_refresh_timestamp_seconds gauge",
            f"atlasflow_last_gold_refresh_timestamp_seconds {last_refresh_ms / 1000:.3f}",
            "# HELP atlasflow_up Local web/Python service is up.",
            "# TYPE atlasflow_up gauge",
            "atlasflow_up 1",
            "",
        ]
    )
    return "\n".join(lines)


def kafka_style_topics(connection: sqlite3.Connection) -> list[dict]:
    return cdc.topic_summary(connection)
