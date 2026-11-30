"""Load a trained model and score shipments for late-delivery probability."""
from __future__ import annotations

import json
import sqlite3
from typing import Any

import joblib
import pandas as pd

from ... import config, db
from ..data.build_dataset import SEVERITY_WEIGHT
from ..store import (
    clear_predictions,
    latest_by_shipment,
    latest_predictions,
    save_predictions,
)
from ..tracking import mlflow_manager


class DelayPredictor:
    """A thin, testable wrapper around the registered or local model."""

    def __init__(self, model_uri: str | None = None) -> None:
        self.model_uri = model_uri
        self._model: Any = None
        self.metadata: dict[str, Any] = {}
        try:
            self.metadata = mlflow_manager.read_metadata()
        except FileNotFoundError:
            self.metadata = {}
        self.threshold = float(
            self.metadata.get("threshold", config.ML_DEFAULT_THRESHOLD)
        )

    @property
    def model(self) -> Any:
        if self._model is None:
            self._model = self._load_model()
        return self._model

    def _load_model(self) -> Any:
        if self.model_uri:
            import mlflow

            return mlflow.sklearn.load_model(self.model_uri)
        try:
            return mlflow_manager.load_champion_model()
        except Exception:
            if config.MODEL_PATH.is_file():
                return joblib.load(config.MODEL_PATH)
            raise FileNotFoundError(
                "no registered or local model found. Run: python atlasflow.py ml train"
            )

    @property
    def model_name(self) -> str | None:
        return self.metadata.get("best_model") or config.MLFLOW_REGISTERED_MODEL

    @property
    def model_version(self) -> str | None:
        return str(self.metadata["version"]) if self.metadata.get("version") else None

    @property
    def run_id(self) -> str | None:
        return self.metadata.get("best_run_id")

    def predict_frame(self, frame: pd.DataFrame) -> list[dict[str, Any]]:
        if frame.empty:
            return []
        probability = self.model.predict_proba(frame)[:, 1]
        rows = []
        for index, value in enumerate(probability):
            rows.append(
                {
                    "delay_probability": round(float(value), 6),
                    "predicted_late": int(value >= self.threshold),
                    "threshold": self.threshold,
                    "model_name": self.model_name,
                    "model_version": self.model_version,
                    "run_id": self.run_id,
                }
            )
        return rows

    def predict_one(self, payload: dict[str, Any]) -> dict[str, Any]:
        frame = pd.DataFrame([payload])
        result = self.predict_frame(frame)[0]
        result["shipment_id"] = payload.get("shipment_id")
        return result


def _active_severity(connection: sqlite3.Connection) -> dict[str, str]:
    rows = connection.execute(
        """SELECT shipment_id, severity
           FROM disruptions
           WHERE active = 1 AND shipment_id IS NOT NULL"""
    ).fetchall()
    best: dict[str, str] = {}
    for row in rows:
        shipment_id = row["shipment_id"]
        severity = str(row["severity"] or "none").lower()
        if shipment_id not in best or SEVERITY_WEIGHT.get(severity, 0) > SEVERITY_WEIGHT.get(
            best[shipment_id], 0
        ):
            best[shipment_id] = severity
    return best


def gold_scoring_frame(connection: sqlite3.Connection) -> pd.DataFrame:
    """Build the serving frame from Gold plus the joins needed by the model."""
    rows = db.rows(
        connection,
        """
        SELECT g.shipment_id,
               g.carrier_id,
               g.carrier_name,
               g.destination_country,
               g.order_quantity,
               g.available_to_promise AS available_inventory,
               COALESCE(g.tracking_delay_minutes, 0) AS current_delay_minutes,
               CASE WHEN COALESCE(g.active_disruption_count, 0) > 0 THEN 1 ELSE 0 END
                   AS active_disruption,
               g.shipment_status,
               c.service_level,
               o.order_created_at,
               o.promised_delivery_at
        FROM gold_shipment_control_tower AS g
        LEFT JOIN carriers AS c ON c.carrier_id = g.carrier_id
        LEFT JOIN orders AS o ON o.order_id = g.order_id
        WHERE g.shipment_status NOT IN ('delivered', 'cancelled')
        ORDER BY g.shipment_id
        """,
    )
    frame = pd.DataFrame(rows)
    if frame.empty:
        return frame
    severity = _active_severity(connection)
    frame["disruption_severity"] = frame["shipment_id"].map(severity).fillna("none")
    return frame


def score_gold_shipments(
    connection: sqlite3.Connection,
    predictor: DelayPredictor | None = None,
    *,
    persist: bool = True,
) -> dict[str, Any]:
    """Score every current Gold shipment and persist the predictions."""
    predictor = predictor or DelayPredictor()
    frame = gold_scoring_frame(connection)
    if frame.empty:
        return {"scored": 0, "predictions": [], "summary": {}}
    predictions = predictor.predict_frame(frame)
    payload = []
    for row, prediction in zip(frame.to_dict(orient="records"), predictions):
        feature_payload = {
            key: row.get(key)
            for key in (
                "shipment_id", "carrier_id", "service_level", "destination_country",
                "order_quantity", "available_inventory", "current_delay_minutes",
                "active_disruption", "disruption_severity", "shipment_status",
                "order_created_at", "promised_delivery_at",
            )
        }
        payload.append(
            {
                "shipment_id": row["shipment_id"],
                "delay_probability": prediction["delay_probability"],
                "predicted_late": prediction["predicted_late"],
                "threshold": prediction["threshold"],
                "model_name": prediction["model_name"],
                "model_version": prediction["model_version"],
                "run_id": prediction["run_id"],
                "features_json": json.dumps(feature_payload, ensure_ascii=False, default=str),
            }
        )
    saved = 0
    if persist:
        # A Gold scoring pass is a full snapshot: remove stale predictions
        # (for example a shipment that has since been delivered).
        clear_predictions(connection)
        saved = save_predictions(connection, payload)
    return {
        "scored": saved,
        "predictions": payload,
        "summary": {
            "predicted_late": sum(item["predicted_late"] for item in payload),
            "average_probability": round(
                sum(item["delay_probability"] for item in payload) / len(payload), 4
            ),
        },
    }


def load_predictions(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    return latest_predictions(connection)


__all__ = [
    "DelayPredictor",
    "gold_scoring_frame",
    "score_gold_shipments",
    "load_predictions",
    "latest_by_shipment",
]
