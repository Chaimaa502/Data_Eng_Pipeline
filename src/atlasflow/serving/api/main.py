"""FastAPI application exposing the AtlasFlow delay-prediction model."""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI
from fastapi.responses import PlainTextResponse

from ... import config
from ...ml.tracking import mlflow_manager
from .routes import get_predictor, router

LOGGER = logging.getLogger("atlasflow.api")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Warm the model at startup but never prevent the API from booting."""
    try:
        get_predictor()
        info = mlflow_manager.latest_model_version()
        LOGGER.info("Model ready: %s", info)
    except Exception as exc:  # noqa: BLE001
        LOGGER.warning("Model not loaded at startup: %s", exc)
    yield


app = FastAPI(
    title="AtlasFlow Delay Prediction API",
    version=config.VERSION,
    description=(
        "Predicts the probability that a shipment will be delivered after its "
        "promised date. The model is loaded from the MLflow registry "
        f"({config.MLFLOW_REGISTERED_MODEL}@{config.MLFLOW_CHAMPION_ALIAS})."
    ),
    lifespan=lifespan,
)
app.include_router(router)


@app.get("/", include_in_schema=False)
def root() -> dict:
    return {
        "app": config.APP_NAME,
        "version": config.VERSION,
        "docs": "/docs",
        "health": "/health",
        "predict": "/predict",
    }


@app.get("/metrics", response_class=PlainTextResponse, tags=["ops"])
def metrics() -> str:
    """Minimal Prometheus exposition for the serving layer."""
    predictor = get_predictor()
    loaded = 1 if predictor._model is not None else 0  # noqa: SLF001
    threshold = predictor.threshold
    return (
        "# HELP atlasflow_model_loaded Whether the champion model is loaded.\n"
        "# TYPE atlasflow_model_loaded gauge\n"
        f"atlasflow_model_loaded {loaded}\n"
        "# HELP atlasflow_model_threshold Decision threshold of the champion.\n"
        "# TYPE atlasflow_model_threshold gauge\n"
        f"atlasflow_model_threshold {threshold}\n"
    )
