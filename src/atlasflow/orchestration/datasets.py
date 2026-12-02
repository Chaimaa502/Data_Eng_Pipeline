"""Build the ML dataset from the real Gold Iceberg tables.

The training frame is a SQL projection over ``iceberg.gold.shipment_control_tower``
joined to the Silver dimensions for the attributes Gold does not store
(``service_level``, ``order_created_at``, disruption severity).  No synthetic
row is generated here.

Leakage rules
-------------
* ``actual_delivery_at`` is only used to build the label ``is_late``; it is
  never part of the feature columns.
* ``shipment_status`` for *training* is reconstructed from tracking events that
  happened **before** the promised delivery time.  Using the current status
  (``delivered``) would leak the outcome.
"""
from __future__ import annotations

from typing import Any

import pandas as pd

from .. import config
from ..ml.data.build_dataset import stratified_split
from .trino import TrinoClient, trino_client

GOLD = "iceberg.gold.shipment_control_tower"
ORDERS = "iceberg.silver.orders_current"
CARRIERS = "iceberg.silver.carriers_current"
DISRUPTIONS = "iceberg.silver.disruptions_current"
TRACKING = "iceberg.silver.tracking_events_current"

HISTORY_COLUMNS: tuple[str, ...] = (
    "shipment_id", "order_id", "carrier_id", "carrier_name", "service_level",
    "destination_country", "order_quantity", "available_inventory",
    "current_delay_minutes", "active_disruption", "disruption_severity",
    "shipment_status", "order_created_at", "promised_delivery_at",
    "actual_delivery_at", "is_late", "data_split", "generated_at",
)

ALLOWED_STATUSES = ("booked", "planned", "in_transit", "delayed", "exception")
ALLOWED_SERVICE_LEVELS = ("express", "premium", "standard", "economy")
ALLOWED_SEVERITIES = ("none", "low", "medium", "high", "critical")


def _ts(expression: str) -> str:
    """Cast an ISO-8601 string column to a Trino timestamp, tolerating formats."""
    return (
        f"COALESCE(try(from_iso8601_timestamp({expression})), "
        f"try_cast({expression} AS timestamp))"
    )


def training_sql() -> str:
    """SQL that builds one row per delivered shipment with pre-delivery features."""
    promised = _ts("g.promised_delivery_at")
    tracking_before = f"""
        SELECT t.shipment_id,
               MAX(COALESCE(t.delay_minutes, 0)) AS max_delay_minutes
        FROM {TRACKING} AS t
        JOIN {GOLD} AS g ON g.shipment_id = t.shipment_id
        WHERE t.is_deleted = FALSE
          AND {_ts('t.event_time')} <= {promised}
        GROUP BY t.shipment_id
    """
    latest_status = f"""
        SELECT shipment_id, event_type
        FROM (
            SELECT t.shipment_id,
                   t.event_type,
                   ROW_NUMBER() OVER (
                       PARTITION BY t.shipment_id
                       ORDER BY {_ts('t.event_time')} DESC
                   ) AS rn
            FROM {TRACKING} AS t
            JOIN {GOLD} AS g ON g.shipment_id = t.shipment_id
            WHERE t.is_deleted = FALSE
              AND t.event_type <> 'delivered'
              AND {_ts('t.event_time')} <= {promised}
        )
        WHERE rn = 1
    """
    severity = f"""
        SELECT d.shipment_id,
               MAX(CASE lower(d.severity)
                       WHEN 'critical' THEN 4
                       WHEN 'high' THEN 3
                       WHEN 'medium' THEN 2
                       WHEN 'low' THEN 1
                       ELSE 0
                   END) AS severity_rank
        FROM {DISRUPTIONS} AS d
        JOIN {GOLD} AS g ON g.shipment_id = d.shipment_id
        WHERE d.is_deleted = FALSE
          AND d.active = TRUE
          AND {_ts('d.created_at')} <= {promised}
        GROUP BY d.shipment_id
    """
    return f"""
        SELECT
            g.shipment_id,
            g.order_id,
            ca.carrier_id,
            COALESCE(ca.carrier_name, g.carrier_name) AS carrier_name,
            ca.service_level,
            g.destination_country,
            g.order_quantity,
            COALESCE(g.available_to_promise, 0) AS available_inventory,
            COALESCE(tr.max_delay_minutes, 0) AS current_delay_minutes,
            CASE WHEN COALESCE(g.active_disruption_count, 0) > 0 THEN 1 ELSE 0 END
                AS active_disruption,
            CASE sev.severity_rank
                WHEN 4 THEN 'critical'
                WHEN 3 THEN 'high'
                WHEN 2 THEN 'medium'
                WHEN 1 THEN 'low'
                ELSE 'none'
            END AS disruption_severity,
            CASE lower(COALESCE(st.event_type, 'planned'))
                WHEN 'exception' THEN 'exception'
                WHEN 'delay' THEN 'delayed'
                WHEN 'in_transit' THEN 'in_transit'
                WHEN 'arrived_facility' THEN 'in_transit'
                ELSE 'planned'
            END AS shipment_status,
            {_ts('o.order_created_at')} AS order_created_at,
            {promised} AS promised_delivery_at,
            {_ts('g.actual_delivery_at')} AS actual_delivery_at,
            CASE WHEN g.is_late THEN 1 ELSE 0 END AS is_late
        FROM {GOLD} AS g
        LEFT JOIN {ORDERS} AS o
            ON o.order_id = g.order_id AND o.is_deleted = FALSE
        LEFT JOIN {CARRIERS} AS ca
            ON ca.carrier_name = g.carrier_name AND ca.is_deleted = FALSE
        LEFT JOIN ({tracking_before}) AS tr ON tr.shipment_id = g.shipment_id
        LEFT JOIN ({latest_status}) AS st ON st.shipment_id = g.shipment_id
        LEFT JOIN ({severity}) AS sev ON sev.shipment_id = g.shipment_id
        WHERE g.actual_delivery_at IS NOT NULL
          AND g.promised_delivery_at IS NOT NULL
          AND g.is_late IS NOT NULL
    """


def scoring_sql() -> str:
    """SQL for shipments that are not delivered yet (the serving population)."""
    return f"""
        SELECT
            g.shipment_id,
            g.order_id,
            ca.carrier_id,
            COALESCE(ca.carrier_name, g.carrier_name) AS carrier_name,
            ca.service_level,
            g.destination_country,
            g.order_quantity,
            COALESCE(g.available_to_promise, 0) AS available_inventory,
            COALESCE(g.tracking_delay_minutes, 0) AS current_delay_minutes,
            CASE WHEN COALESCE(g.active_disruption_count, 0) > 0 THEN 1 ELSE 0 END
                AS active_disruption,
            CASE sev.severity_rank
                WHEN 4 THEN 'critical'
                WHEN 3 THEN 'high'
                WHEN 2 THEN 'medium'
                WHEN 1 THEN 'low'
                ELSE 'none'
            END AS disruption_severity,
            g.shipment_status,
            {_ts('o.order_created_at')} AS order_created_at,
            {_ts('g.promised_delivery_at')} AS promised_delivery_at
        FROM {GOLD} AS g
        LEFT JOIN {ORDERS} AS o
            ON o.order_id = g.order_id AND o.is_deleted = FALSE
        LEFT JOIN {CARRIERS} AS ca
            ON ca.carrier_name = g.carrier_name AND ca.is_deleted = FALSE
        LEFT JOIN (
            SELECT d.shipment_id,
                   MAX(CASE lower(d.severity)
                           WHEN 'critical' THEN 4
                           WHEN 'high' THEN 3
                           WHEN 'medium' THEN 2
                           WHEN 'low' THEN 1
                           ELSE 0
                       END) AS severity_rank
            FROM {DISRUPTIONS} AS d
            WHERE d.is_deleted = FALSE AND d.active = TRUE
            GROUP BY d.shipment_id
        ) AS sev ON sev.shipment_id = g.shipment_id
        WHERE g.shipment_status NOT IN ('delivered', 'cancelled')
    """


def _frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    if frame.empty:
        return frame
    for column in (
        "order_quantity", "available_inventory", "current_delay_minutes",
        "active_disruption", "is_late",
    ):
        if column in frame.columns:
            frame[column] = pd.to_numeric(frame[column], errors="coerce")
    for column in ("order_created_at", "promised_delivery_at", "actual_delivery_at"):
        if column in frame.columns:
            frame[column] = pd.to_datetime(frame[column], utc=True, errors="coerce")
    return frame


def _clean_training(frame: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    """Drop rows that cannot satisfy the feature contract, and report why."""
    total = len(frame)
    mask = (
        frame["shipment_id"].notna()
        & frame["order_id"].notna()
        & frame["carrier_id"].notna()
        & frame["carrier_name"].notna()
        & frame["service_level"].isin(ALLOWED_SERVICE_LEVELS)
        & frame["destination_country"].astype(str).str.len().eq(2)
        & frame["order_quantity"].gt(0)
        & frame["available_inventory"].ge(0)
        & frame["current_delay_minutes"].ge(0)
        & frame["active_disruption"].isin([0, 1])
        & frame["disruption_severity"].isin(ALLOWED_SEVERITIES)
        & frame["shipment_status"].isin(ALLOWED_STATUSES)
        & frame["order_created_at"].notna()
        & frame["promised_delivery_at"].notna()
        & frame["actual_delivery_at"].notna()
        & frame["is_late"].isin([0, 1])
        & frame["promised_delivery_at"].ge(frame["order_created_at"])
        & frame["actual_delivery_at"].ge(frame["order_created_at"])
    )
    label_consistent = (
        (frame["actual_delivery_at"] > frame["promised_delivery_at"]).astype(int)
        == frame["is_late"].astype(int)
    )
    mask &= label_consistent
    cleaned = frame.loc[mask].copy()
    dropped = {
        "total": int(total),
        "kept": int(len(cleaned)),
        "dropped": int(total - len(cleaned)),
    }
    return cleaned, dropped


def load_training_frame(
    client: TrinoClient | None = None,
    *,
    min_rows: int = 100,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Read Gold, clean it, assign a stratified split and return the frame."""
    client = client or trino_client()
    rows = client.query(training_sql())
    frame, dropped = _clean_training(_frame(rows))
    if len(frame) < min_rows:
        raise ValueError(
            f"Gold returned only {len(frame)} usable training rows "
            f"(minimum {min_rows}); dropped={dropped}"
        )
    frame = stratified_split(frame)
    frame["generated_at"] = pd.Timestamp.now(tz="UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
    frame = frame[list(HISTORY_COLUMNS)]
    report = {
        "source": GOLD,
        "rows": int(len(frame)),
        "dropped": dropped,
        "late_rate": round(float(frame["is_late"].mean()), 4),
        "split_strategy": "stratified",
        "splits": {
            str(key): int(value)
            for key, value in frame["data_split"].value_counts().items()
        },
    }
    return frame, report


def load_scoring_frame(client: TrinoClient | None = None) -> pd.DataFrame:
    client = client or trino_client()
    frame = _frame(client.query(scoring_sql()))
    if frame.empty:
        return frame
    frame = frame[
        frame["carrier_id"].notna()
        & frame["service_level"].isin(ALLOWED_SERVICE_LEVELS)
        & frame["order_quantity"].gt(0)
    ].copy()
    frame["available_inventory"] = frame["available_inventory"].clip(lower=0)
    frame["current_delay_minutes"] = frame["current_delay_minutes"].clip(lower=0)
    frame["active_disruption"] = frame["active_disruption"].fillna(0).astype(int)
    return frame.reset_index(drop=True)


def dataset_path() -> str:
    return str(config.TRAINING_DATASET_PATH)
