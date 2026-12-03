"""Evaluate the registered champion and compare MLflow experiments."""
from __future__ import annotations

from pathlib import Path
from typing import Any

import joblib
from sklearn.metrics import (
    accuracy_score,
    classification_report,
    f1_score,
    log_loss,
    precision_score,
    recall_score,
    roc_auc_score,
)

from ... import config
from ..data.build_dataset import load_dataset, split_frames
from ..features.engineering import split_xy
from ..tracking import mlflow_manager


def _score(y_true, probability, threshold: float) -> dict[str, float]:
    prediction = (probability >= threshold).astype(int)
    return {
        "roc_auc": float(roc_auc_score(y_true, probability)),
        "accuracy": float(accuracy_score(y_true, prediction)),
        "precision": float(precision_score(y_true, prediction, zero_division=0)),
        "recall": float(recall_score(y_true, prediction, zero_division=0)),
        "f1": float(f1_score(y_true, prediction, zero_division=0)),
        "log_loss": float(log_loss(y_true, probability, labels=[0, 1])),
    }


def load_model_for_evaluation(prefer_local: bool = False) -> tuple[Any, str]:
    """Load the model to evaluate.

    ``prefer_local`` is used by the Airflow DAG right after ``train_models``:
    the freshly trained artefact is the one under evaluation, not the previous
    champion (which may have been trained on another split).
    """
    if prefer_local and config.MODEL_PATH.is_file():
        return joblib.load(config.MODEL_PATH), "local-joblib"
    try:
        return mlflow_manager.load_champion_model(), "mlflow-registry"
    except Exception:
        if config.MODEL_PATH.is_file():
            return joblib.load(config.MODEL_PATH), "local-joblib"
        raise FileNotFoundError(
            "no registered or local model found. Run: python atlasflow.py ml train"
        )


def evaluate_best(
    dataset_path: Path | None = None,
    *,
    prefer_local: bool = False,
) -> dict[str, Any]:
    metadata = mlflow_manager.read_metadata()
    frame = load_dataset(dataset_path)
    _, _, test = split_frames(frame)
    x_test, y_test = split_xy(test)
    model, source = load_model_for_evaluation(prefer_local=prefer_local)
    probability = model.predict_proba(x_test)[:, 1]
    threshold = float(metadata.get("threshold", config.ML_DEFAULT_THRESHOLD))
    metrics = _score(y_test, probability, threshold)
    report = classification_report(
        y_test,
        (probability >= threshold).astype(int),
        output_dict=True,
        zero_division=0,
    )
    return {
        "model_source": source,
        "best_model": metadata.get("best_model"),
        "version": metadata.get("version"),
        "threshold": threshold,
        "test_rows": len(test),
        "metrics": metrics,
        "classification_report": report,
    }


def compare_experiments(limit: int = 20) -> list[dict[str, Any]]:
    return mlflow_manager.experiment_runs(limit=limit)
