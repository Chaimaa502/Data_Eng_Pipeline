"""FastAPI routes for model serving and Gold scoring."""
from __future__ import annotations

from typing import Any, Optional

import pandas as pd
from fastapi import APIRouter, HTTPException, Query

from ... import config, db
from ...ml import store as ml_store
from ...ml.models.predict import DelayPredictor, score_gold_shipments
from .schemas import (
    BatchPredictionRequest,
    BatchPredictionResponse,
    HealthResponse,
    ModelInfo,
    PredictionResponse,
    ShipmentFeatures,
)

router = APIRouter()

_predictor: Optional[DelayPredictor] = None


def get_predictor() -> DelayPredictor:
    global _predictor
    if _predictor is None:
        _predictor = DelayPredictor()
    return _predictor


def _risk_level(probability: float, predicted_late: int) -> str:
    if predicted_late:
        return "HIGH"
    if probability >= 0.40:
        return "MEDIUM"
    return "LOW"


def _as_response(payload: dict[str, Any], shipment_id: Optional[str]) -> PredictionResponse:
    probability = float(payload["delay_probability"])
    predicted_late = int(payload["predicted_late"])
    return PredictionResponse(
        shipment_id=shipment_id,
        delay_probability=probability,
        predicted_late=predicted_late,
        threshold=float(payload["threshold"]),
        risk_level=_risk_level(probability, predicted_late),
        model_name=payload.get("model_name"),
        model_version=payload.get("model_version"),
        run_id=payload.get("run_id"),
    )


@router.get("/health", response_model=HealthResponse, tags=["ops"])
def health() -> HealthResponse:
    predictor = get_predictor()
    loaded = predictor._model is not None  # noqa: SLF001 - cheap readiness probe
    return HealthResponse(
        status="ok",
        app=config.APP_NAME,
        version=config.VERSION,
        model_loaded=loaded,
        model_version=predictor.model_version,
    )


@router.get("/model", response_model=ModelInfo, tags=["model"])
def model_info() -> ModelInfo:
    predictor = get_predictor()
    return ModelInfo(
        model_name=predictor.model_name,
        model_version=predictor.model_version,
        threshold=predictor.threshold,
        tracking_uri=config.MLFLOW_TRACKING_URI,
        registered_model=config.MLFLOW_REGISTERED_MODEL,
        alias=config.MLFLOW_CHAMPION_ALIAS,
        test_metrics=predictor.metadata.get("test", {}),
    )


@router.post("/predict", response_model=PredictionResponse, tags=["model"])
def predict(features: ShipmentFeatures) -> PredictionResponse:
    predictor = get_predictor()
    try:
        payload = predictor.predict_one(features.model_dump())
    except FileNotFoundError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=f"prediction failed: {exc}") from exc
    return _as_response(payload, features.shipment_id)


@router.post("/predict/batch", response_model=BatchPredictionResponse, tags=["model"])
def predict_batch(request: BatchPredictionRequest) -> BatchPredictionResponse:
    predictor = get_predictor()
    rows = [item.model_dump() for item in request.shipments]
    try:
        payloads = predictor.predict_frame(pd.DataFrame(rows))
    except FileNotFoundError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=f"prediction failed: {exc}") from exc

    predictions = [
        _as_response(payload, row.get("shipment_id"))
        for row, payload in zip(rows, payloads)
    ]
    persisted = 0
    if request.persist:
        connection = db.connect()
        try:
            persisted = ml_store.save_predictions(
                connection,
                [
                    {
                        "shipment_id": item.shipment_id or "UNKNOWN",
                        "delay_probability": item.delay_probability,
                        "predicted_late": item.predicted_late,
                        "threshold": item.threshold,
                        "model_name": item.model_name,
                        "model_version": item.model_version,
                        "run_id": item.run_id,
                        "features_json": rows[index],
                    }
                    for index, item in enumerate(predictions)
                ],
            )
        finally:
            connection.close()
    return BatchPredictionResponse(
        count=len(predictions), persisted=persisted, predictions=predictions
    )


@router.post("/score/gold", tags=["model"])
def score_gold(persist: bool = Query(True, description="Persist predictions.")) -> dict:
    """Score the current Gold shipments (the batch path used by Airflow)."""
    import os

    if os.environ.get("ATLASFLOW_PREDICTIONS_BACKEND", "sqlite") == "iceberg":
        from ...orchestration import predictions as iceberg_predictions

        try:
            return iceberg_predictions.score_and_persist(
                get_predictor(), replace=persist
            )
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(
                status_code=503, detail=f"Iceberg scoring failed: {exc}"
            ) from exc

    connection = db.connect()
    try:
        predictor = get_predictor()
        return score_gold_shipments(connection, predictor, persist=persist)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    finally:
        connection.close()


@router.get("/predictions", tags=["model"])
def predictions() -> dict:
    import os

    if os.environ.get("ATLASFLOW_PREDICTIONS_BACKEND", "sqlite") == "iceberg":
        from ...orchestration import predictions as iceberg_predictions

        try:
            return {
                "summary": iceberg_predictions.prediction_summary(),
                "predictions": iceberg_predictions.latest_predictions(limit=500),
            }
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(
                status_code=503, detail=f"Iceberg predictions unavailable: {exc}"
            ) from exc

    connection = db.connect()
    try:
        return {
            "summary": ml_store.prediction_summary(connection),
            "predictions": ml_store.latest_predictions(connection),
        }
    finally:
        connection.close()
