"""Persistence helpers for ML history and served delay predictions.

This module deliberately depends only on the standard library and ``db`` so the
dashboard can read predictions without importing scikit-learn or MLflow.
"""
from __future__ import annotations

import json
import sqlite3
from typing import Any, Iterable

from .. import db

ML_SCHEMA = """
CREATE TABLE IF NOT EXISTS ml_delivery_history (
    shipment_id           TEXT PRIMARY KEY,
    order_id              TEXT NOT NULL,
    carrier_id            TEXT NOT NULL,
    carrier_name          TEXT NOT NULL,
    service_level         TEXT NOT NULL,
    destination_country   TEXT NOT NULL,
    order_quantity        INTEGER NOT NULL CHECK (order_quantity > 0),
    available_inventory   INTEGER NOT NULL CHECK (available_inventory >= 0),
    current_delay_minutes INTEGER NOT NULL CHECK (current_delay_minutes >= 0),
    active_disruption     INTEGER NOT NULL CHECK (active_disruption IN (0, 1)),
    disruption_severity   TEXT NOT NULL,
    shipment_status       TEXT NOT NULL,
    order_created_at      TEXT NOT NULL,
    promised_delivery_at  TEXT NOT NULL,
    actual_delivery_at    TEXT NOT NULL,
    is_late               INTEGER NOT NULL CHECK (is_late IN (0, 1)),
    data_split            TEXT NOT NULL,
    generated_at          TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ml_history_split
    ON ml_delivery_history(data_split, promised_delivery_at);

CREATE TABLE IF NOT EXISTS ml_delay_predictions (
    prediction_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    shipment_id       TEXT NOT NULL,
    delay_probability REAL NOT NULL CHECK (delay_probability >= 0 AND delay_probability <= 1),
    predicted_late    INTEGER NOT NULL CHECK (predicted_late IN (0, 1)),
    threshold         REAL NOT NULL,
    model_name        TEXT,
    model_version     TEXT,
    run_id            TEXT,
    features_json     TEXT,
    predicted_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ml_predictions_shipment
    ON ml_delay_predictions(shipment_id, predicted_at DESC);
"""


def ensure_ml_tables(connection: sqlite3.Connection) -> None:
    connection.executescript(ML_SCHEMA)
    connection.commit()


def save_history(connection: sqlite3.Connection, rows: Iterable[dict[str, Any]]) -> int:
    """Insert or replace synthetic delivery history rows."""
    ensure_ml_tables(connection)
    columns = (
        "shipment_id", "order_id", "carrier_id", "carrier_name", "service_level",
        "destination_country", "order_quantity", "available_inventory",
        "current_delay_minutes", "active_disruption", "disruption_severity",
        "shipment_status", "order_created_at", "promised_delivery_at",
        "actual_delivery_at", "is_late", "data_split", "generated_at",
    )
    placeholders = ", ".join(f":{column}" for column in columns)
    sql = (
        f"INSERT OR REPLACE INTO ml_delivery_history ({', '.join(columns)}) "
        f"VALUES ({placeholders})"
    )
    count = 0
    with db.transaction(connection):
        for row in rows:
            connection.execute(sql, {column: row.get(column) for column in columns})
            count += 1
    return count


def save_predictions(
    connection: sqlite3.Connection,
    predictions: Iterable[dict[str, Any]],
) -> int:
    """Append a batch of model predictions."""
    ensure_ml_tables(connection)
    predicted_at = db.utc_now()
    columns = (
        "shipment_id", "delay_probability", "predicted_late", "threshold",
        "model_name", "model_version", "run_id", "features_json", "predicted_at",
    )
    placeholders = ", ".join(f":{column}" for column in columns)
    sql = (
        f"INSERT INTO ml_delay_predictions ({', '.join(columns)}) "
        f"VALUES ({placeholders})"
    )
    count = 0
    with db.transaction(connection):
        for row in predictions:
            payload = dict(row)
            payload.setdefault("predicted_at", predicted_at)
            features = payload.get("features_json")
            if isinstance(features, (dict, list)):
                payload["features_json"] = json.dumps(features, ensure_ascii=False)
            connection.execute(sql, {column: payload.get(column) for column in columns})
            count += 1
    return count


def latest_predictions(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    """Return the newest prediction per shipment."""
    ensure_ml_tables(connection)
    return db.rows(
        connection,
        """
        SELECT *
        FROM (
            SELECT p.*,
                   ROW_NUMBER() OVER (
                       PARTITION BY shipment_id
                       ORDER BY predicted_at DESC, prediction_id DESC
                   ) AS row_rank
            FROM ml_delay_predictions AS p
        )
        WHERE row_rank = 1
        ORDER BY delay_probability DESC, shipment_id
        """,
    )


def latest_by_shipment(connection: sqlite3.Connection) -> dict[str, dict[str, Any]]:
    return {row["shipment_id"]: row for row in latest_predictions(connection)}


def prediction_summary(connection: sqlite3.Connection) -> dict[str, Any]:
    rows = latest_predictions(connection)
    probabilities = [float(row["delay_probability"]) for row in rows]
    predicted_late = sum(int(row["predicted_late"]) for row in rows)
    return {
        "ml_available": bool(rows),
        "predicted_shipments": len(rows),
        "predicted_late": predicted_late,
        "average_delay_probability": (
            round(sum(probabilities) / len(probabilities), 4) if probabilities else 0.0
        ),
        "max_delay_probability": round(max(probabilities), 4) if probabilities else 0.0,
        "model_version": rows[0]["model_version"] if rows else None,
        "model_name": rows[0]["model_name"] if rows else None,
        "scored_at": rows[0]["predicted_at"] if rows else None,
    }


def clear_predictions(connection: sqlite3.Connection) -> int:
    ensure_ml_tables(connection)
    with db.transaction(connection):
        cursor = connection.execute("DELETE FROM ml_delay_predictions")
    return int(cursor.rowcount or 0)
