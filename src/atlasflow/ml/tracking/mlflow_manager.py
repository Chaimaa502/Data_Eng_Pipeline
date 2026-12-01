"""MLflow experiment tracking and model registry helpers."""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import mlflow
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient

from ... import config

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")


def configure_mlflow() -> tuple[MlflowClient, str]:
    """Point MLflow at the local SQLite store and return the experiment id."""
    config.ensure_directories()
    mlflow.set_tracking_uri(config.MLFLOW_TRACKING_URI)
    client = MlflowClient()
    experiment = client.get_experiment_by_name(config.MLFLOW_EXPERIMENT)
    if experiment is None:
        # A SQL-backed tracking server (Docker) decides its own artifact root
        # (``--default-artifact-root``). Forcing a local ``file://`` path there
        # would write artifacts inside the client container, where the server
        # and the API cannot read them. Only pin the local directory when the
        # tracking URI is a local store.
        remote = config.MLFLOW_TRACKING_URI.startswith(("http://", "https://"))
        artifact_location = (
            None if remote else config.MLARTIFACTS_DIR.resolve().as_uri()
        )
        experiment_id = client.create_experiment(
            config.MLFLOW_EXPERIMENT,
            artifact_location=artifact_location,
        )
    else:
        experiment_id = experiment.experiment_id
    mlflow.set_experiment(experiment_id=experiment_id)
    return client, experiment_id


def log_training_run(
    *,
    model_name: str,
    model: Any,
    params: dict[str, Any],
    metrics: dict[str, float],
    feature_importance: dict[str, float] | None = None,
    classification_report: dict[str, Any] | None = None,
    input_example: Any = None,
    tags: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Log one experiment run and return its id and model URI."""
    _, experiment_id = configure_mlflow()
    signature = None
    if input_example is not None:
        try:
            prediction = model.predict_proba(input_example)[:, 1]
            signature = infer_signature(input_example, prediction)
        except Exception:  # signature is helpful, never mandatory
            signature = None

    with mlflow.start_run(run_name=model_name, tags=tags or {}) as run:
        mlflow.log_params({key: value for key, value in params.items() if value is not None})
        mlflow.log_metrics({key: float(value) for key, value in metrics.items()})
        if feature_importance:
            mlflow.log_dict(feature_importance, "reports/feature_importance.json")
        if classification_report:
            mlflow.log_dict(classification_report, "reports/classification_report.json")
        model_info = mlflow.sklearn.log_model(
            sk_model=model,
            name="model",
            signature=signature,
            input_example=input_example,
            registered_model_name=None,
            serialization_format="pickle",
        )
        return {
            "run_id": run.info.run_id,
            "experiment_id": experiment_id,
            "model_uri": model_info.model_uri,
            "model_name": model_name,
            "metrics": metrics,
        }


def register_champion(
    model_uri: str,
    *,
    metrics: dict[str, float],
    threshold: float,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Register the selected model and point the ``champion`` alias at it."""
    client, _ = configure_mlflow()
    model_version = mlflow.register_model(
        model_uri=model_uri,
        name=config.MLFLOW_REGISTERED_MODEL,
    )
    version = str(model_version.version)
    client.set_registered_model_alias(
        name=config.MLFLOW_REGISTERED_MODEL,
        alias=config.MLFLOW_CHAMPION_ALIAS,
        version=version,
    )
    client.set_model_version_tag(
        name=config.MLFLOW_REGISTERED_MODEL,
        version=version,
        key="threshold",
        value=str(threshold),
    )
    client.set_model_version_tag(
        name=config.MLFLOW_REGISTERED_MODEL,
        version=version,
        key="roc_auc",
        value=str(round(float(metrics.get("roc_auc", 0.0)), 6)),
    )
    if metadata:
        client.set_model_version_tag(
            name=config.MLFLOW_REGISTERED_MODEL,
            version=version,
            key="selection_metric",
            value=str(metadata.get("selection_metric", "roc_auc")),
        )
    return {
        "registered_model": config.MLFLOW_REGISTERED_MODEL,
        "version": version,
        "alias": config.MLFLOW_CHAMPION_ALIAS,
        "model_uri": model_uri,
    }


def champion_model_uri() -> str:
    return (
        f"models:/{config.MLFLOW_REGISTERED_MODEL}"
        f"@{config.MLFLOW_CHAMPION_ALIAS}"
    )


def load_champion_model() -> Any:
    configure_mlflow()
    return mlflow.sklearn.load_model(champion_model_uri())


def latest_model_version() -> dict[str, Any] | None:
    client, _ = configure_mlflow()
    try:
        version = client.get_model_version_by_alias(
            config.MLFLOW_REGISTERED_MODEL,
            config.MLFLOW_CHAMPION_ALIAS,
        )
    except Exception:
        return None
    return {
        "name": version.name,
        "version": version.version,
        "run_id": version.run_id,
        "status": version.status,
        "alias": config.MLFLOW_CHAMPION_ALIAS,
    }


def write_metadata(metadata: dict[str, Any], path: Path | None = None) -> Path:
    target = Path(path or config.MODEL_METADATA_PATH)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(metadata, indent=2, ensure_ascii=False, default=str),
        encoding="utf-8",
    )
    return target


def read_metadata(path: Path | None = None) -> dict[str, Any]:
    target = Path(path or config.MODEL_METADATA_PATH)
    if not target.is_file():
        raise FileNotFoundError(
            f"model metadata not found: {target}. Run: python atlasflow.py ml train"
        )
    return json.loads(target.read_text(encoding="utf-8"))


def experiment_runs(limit: int = 20) -> list[dict[str, Any]]:
    configure_mlflow()
    frame = mlflow.search_runs(
        experiment_names=[config.MLFLOW_EXPERIMENT],
        order_by=["metrics.roc_auc DESC"],
        max_results=limit,
    )
    if frame is None or frame.empty:
        return []
    keep = [
        "run_id", "status", "start_time", "tags.mlflow.runName",
        "params.model", "metrics.roc_auc", "metrics.accuracy",
        "metrics.precision", "metrics.recall", "metrics.f1",
    ]
    columns = [column for column in keep if column in frame.columns]
    return frame[columns].to_dict(orient="records")
