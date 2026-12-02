"""Score Gold shipments and persist the result back into Iceberg.

Predictions are written to ``iceberg.gold.ml_predictions`` through Trino.  The
table is a real Iceberg table stored in RustFS, so FastAPI, Superset and the
monitoring DAG read the same data without SQLite.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable

import pandas as pd

from ..ml.models.predict import DelayPredictor
from . import datasets
from .trino import TrinoClient, trino_client

PREDICTIONS_TABLE = "iceberg.gold.ml_predictions"

DDL = f"""
CREATE TABLE IF NOT EXISTS {PREDICTIONS_TABLE} (
    prediction_id     VARCHAR,
    shipment_id       VARCHAR,
    delay_probability DOUBLE,
    predicted_late    BOOLEAN,
    threshold         DOUBLE,
    risk_level        VARCHAR,
    model_name        VARCHAR,
    model_version     VARCHAR,
    run_id            VARCHAR,
    features_json     VARCHAR,
    predicted_at      TIMESTAMP(3)
)
WITH (format = 'PARQUET')
"""

INSERT_COLUMNS = (
    "prediction_id", "shipment_id", "delay_probability", "predicted_late",
    "threshold", "risk_level", "model_name", "model_version", "run_id",
    "features_json", "predicted_at",
)


def risk_level(probability: float, predicted_late: int) -> str:
    if predicted_late:
        return "HIGH"
    if probability >= 0.40:
        return "MEDIUM"
    return "LOW"


def _literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    text = str(value).replace("'", "''")
    return f"'{text}'"


def ensure_table(client: TrinoClient | None = None) -> None:
    client = client or trino_client()
    client.execute(DDL)


def build_payloads(
    frame: pd.DataFrame,
    predictor: DelayPredictor | None = None,
    *,
    predicted_at: datetime | None = None,
) -> list[dict[str, Any]]:
    """Score a feature frame and turn it into Iceberg-ready rows."""
    if frame.empty:
        return []
    predictor = predictor or DelayPredictor()
    scored = predictor.predict_frame(frame)
    stamp = predicted_at or datetime.now(timezone.utc)
    payloads: list[dict[str, Any]] = []
    for row, prediction in zip(frame.to_dict(orient="records"), scored):
        probability = float(prediction["delay_probability"])
        predicted_late = int(prediction["predicted_late"])
        features = {
            key: row.get(key)
            for key in (
                "shipment_id", "carrier_id", "service_level", "destination_country",
                "order_quantity", "available_inventory", "current_delay_minutes",
                "active_disruption", "disruption_severity", "shipment_status",
                "order_created_at", "promised_delivery_at",
            )
        }
        payloads.append(
            {
                "prediction_id": uuid.uuid4().hex,
                "shipment_id": row["shipment_id"],
                "delay_probability": round(probability, 6),
                "predicted_late": bool(predicted_late),
                "threshold": float(prediction["threshold"]),
                "risk_level": risk_level(probability, predicted_late),
                "model_name": prediction.get("model_name"),
                "model_version": prediction.get("model_version"),
                "run_id": prediction.get("run_id"),
                "features_json": json.dumps(features, default=str, ensure_ascii=False),
                "predicted_at": stamp,
            }
        )
    return payloads


def persist_payloads(
    payloads: Iterable[dict[str, Any]],
    client: TrinoClient | None = None,
    *,
    replace: bool = True,
    batch_size: int = 250,
) -> int:
    """Insert predictions in batches; optionally replace the previous snapshot."""
    rows = list(payloads)
    client = client or trino_client()
    ensure_table(client)
    if replace:
        client.execute(f"DELETE FROM {PREDICTIONS_TABLE}")
    if not rows:
        return 0
    written = 0
    for start in range(0, len(rows), batch_size):
        chunk = rows[start:start + batch_size]
        values = ",\n".join(
            "(" + ", ".join(
                [
                    _literal(row["prediction_id"]),
                    _literal(row["shipment_id"]),
                    _literal(row["delay_probability"]),
                    _literal(row["predicted_late"]),
                    _literal(row["threshold"]),
                    _literal(row["risk_level"]),
                    _literal(row["model_name"]),
                    _literal(row["model_version"]),
                    _literal(row["run_id"]),
                    _literal(row["features_json"]),
                    f"CAST(from_iso8601_timestamp({_literal(row['predicted_at'].isoformat())}) AS timestamp(3))",
                ]
            ) + ")"
            for row in chunk
        )
        client.execute(
            f"INSERT INTO {PREDICTIONS_TABLE} "
            f"({', '.join(INSERT_COLUMNS)}) VALUES {values}"
        )
        written += len(chunk)
    return written


def score_and_persist(
    predictor: DelayPredictor | None = None,
    client: TrinoClient | None = None,
    *,
    replace: bool = True,
) -> dict[str, Any]:
    """Full batch path used by the ML DAG: Gold -> model -> Iceberg."""
    client = client or trino_client()
    frame = datasets.load_scoring_frame(client)
    payloads = build_payloads(frame, predictor)
    written = persist_payloads(payloads, client, replace=replace)
    probabilities = [row["delay_probability"] for row in payloads]
    return {
        "scored": written,
        "shipments": len(frame),
        "predicted_late": sum(1 for row in payloads if row["predicted_late"]),
        "average_probability": (
            round(sum(probabilities) / len(probabilities), 4) if probabilities else 0.0
        ),
        "table": PREDICTIONS_TABLE,
    }


def latest_predictions(
    limit: int = 100,
    client: TrinoClient | None = None,
) -> list[dict[str, Any]]:
    client = client or trino_client()
    return client.query(
        f"""
        SELECT shipment_id, delay_probability, predicted_late, threshold,
               risk_level, model_name, model_version, run_id, predicted_at
        FROM {PREDICTIONS_TABLE}
        ORDER BY delay_probability DESC, shipment_id
        LIMIT {int(limit)}
        """
    )


def prediction_summary(client: TrinoClient | None = None) -> dict[str, Any]:
    client = client or trino_client()
    rows = client.query(
        f"""
        SELECT count(*) AS predictions,
               sum(CASE WHEN predicted_late THEN 1 ELSE 0 END) AS predicted_late,
               round(avg(delay_probability), 4) AS average_probability,
               max(predicted_at) AS scored_at,
               max(model_version) AS model_version
        FROM {PREDICTIONS_TABLE}
        """
    )
    return rows[0] if rows else {}
