"""Train, compare and register delay-prediction models with scikit-learn + MLflow."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    classification_report,
    f1_score,
    log_loss,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.pipeline import Pipeline

from ... import config, db
from ..data.build_dataset import build_dataset, load_dataset, split_frames
from ..features.engineering import (
    FEATURE_COLUMNS,
    build_model_pipeline,
    inference_example,
    split_xy,
)
from ..quality.validate import validate_history
from ..tracking import mlflow_manager

try:  # XGBoost is optional so the core project stays installable without it.
    from xgboost import XGBClassifier
except ImportError:  # pragma: no cover - depends on the local environment
    XGBClassifier = None  # type: ignore[assignment]


def _metrics(y_true: pd.Series, probability: np.ndarray, threshold: float) -> dict[str, float]:
    prediction = (probability >= threshold).astype(int)
    return {
        "roc_auc": float(roc_auc_score(y_true, probability)),
        "accuracy": float(accuracy_score(y_true, prediction)),
        "precision": float(precision_score(y_true, prediction, zero_division=0)),
        "recall": float(recall_score(y_true, prediction, zero_division=0)),
        "f1": float(f1_score(y_true, prediction, zero_division=0)),
        "log_loss": float(log_loss(y_true, probability, labels=[0, 1])),
        "late_rate": float(np.mean(y_true)),
    }


def _best_threshold(y_true: pd.Series, probability: np.ndarray) -> float:
    precision, recall, thresholds = precision_recall_curve(y_true, probability)
    if len(thresholds) == 0:
        return config.ML_DEFAULT_THRESHOLD
    denominator = precision + recall
    f1 = np.divide(
        2 * precision * recall,
        denominator,
        out=np.zeros_like(denominator),
        where=denominator != 0,
    )
    index = int(np.argmax(f1[:-1])) if len(f1) > 1 else 0
    threshold = float(thresholds[index])
    return round(min(max(threshold, 0.10), 0.90), 4)


def _feature_importance(pipeline: Pipeline) -> dict[str, float]:
    try:
        names = pipeline.named_steps["preprocessor"].get_feature_names_out()
        classifier = pipeline.named_steps["classifier"]
        if hasattr(classifier, "feature_importances_"):
            values = np.asarray(classifier.feature_importances_, dtype=float)
        elif hasattr(classifier, "coef_"):
            values = np.abs(np.asarray(classifier.coef_[0], dtype=float))
        else:
            return {}
        pairs = sorted(
            zip(map(str, names), values.tolist()),
            key=lambda item: item[1],
            reverse=True,
        )
        return {name: round(value, 6) for name, value in pairs[:30]}
    except Exception:
        return {}


def model_specs(seed: int) -> list[dict[str, Any]]:
    specs: list[dict[str, Any]] = [
        {
            "name": "logistic_regression",
            "estimator": LogisticRegression(
                max_iter=2000,
                class_weight="balanced",
                random_state=seed,
            ),
        },
        {
            "name": "random_forest",
            "estimator": RandomForestClassifier(
                n_estimators=350,
                max_depth=14,
                min_samples_leaf=4,
                class_weight="balanced",
                n_jobs=-1,
                random_state=seed,
            ),
        },
    ]
    if XGBClassifier is not None:
        specs.append(
            {
                "name": "xgboost",
                "estimator": XGBClassifier(
                    n_estimators=350,
                    max_depth=4,
                    learning_rate=0.08,
                    subsample=0.9,
                    colsample_bytree=0.9,
                    eval_metric="logloss",
                    n_jobs=-1,
                    random_state=seed,
                ),
            }
        )
    return specs


def train_models(
    dataset_path: Path | None = None,
    *,
    n_rows: int = config.ML_HISTORY_ROWS,
    seed: int = config.ML_RANDOM_SEED,
    register: bool = True,
    regenerate: bool = False,
    verbose: bool = True,
) -> dict[str, Any]:
    """Train all candidates, select the best on validation, test it and register it."""
    config.ensure_directories()
    path = Path(dataset_path or config.TRAINING_DATASET_PATH)
    if regenerate or not path.is_file():
        frame, path = build_dataset(n_rows=n_rows, seed=seed, path=path)
    else:
        frame = load_dataset(path)

    quality = validate_history(frame)
    if not quality.valid:
        raise ValueError(
            "training dataset failed Pandera validation: "
            + json.dumps(quality.errors[:3], ensure_ascii=False)
        )

    train, validation, test = split_frames(frame)
    x_train, y_train = split_xy(train)
    x_validation, y_validation = split_xy(validation)
    x_test, y_test = split_xy(test)
    example = inference_example()

    results: list[dict[str, Any]] = []
    for spec in model_specs(seed):
        name = str(spec["name"])
        pipeline = build_model_pipeline(spec["estimator"])
        pipeline.fit(x_train, y_train)
        probability = pipeline.predict_proba(x_validation)[:, 1]
        threshold = _best_threshold(y_validation, probability)
        metrics = _metrics(y_validation, probability, threshold)
        report = classification_report(
            y_validation,
            (probability >= threshold).astype(int),
            output_dict=True,
            zero_division=0,
        )
        importance = _feature_importance(pipeline)
        logged = mlflow_manager.log_training_run(
            model_name=name,
            model=pipeline,
            params={
                "model": name,
                **{
                    key: value
                    for key, value in pipeline.named_steps["classifier"].get_params().items()
                    if isinstance(value, (str, int, float, bool)) or value is None
                },
                "threshold": threshold,
                "dataset_rows": len(frame),
                "seed": seed,
            },
            metrics=metrics,
            feature_importance=importance,
            classification_report=report,
            input_example=example,
            tags={"stage": "validation", "project": "atlasflow-2.0"},
        )
        result = {
            **logged,
            "name": name,
            "threshold": threshold,
            "validation": metrics,
            "pipeline": pipeline,
            "importance": importance,
        }
        results.append(result)
        if verbose:
            print(
                f"  {name:<20} ROC-AUC={metrics['roc_auc']:.4f} "
                f"F1={metrics['f1']:.4f} threshold={threshold:.2f}"
            )

    best = max(results, key=lambda item: item["validation"]["roc_auc"])
    best_pipeline: Pipeline = best["pipeline"]
    test_probability = best_pipeline.predict_proba(x_test)[:, 1]
    test_metrics = _metrics(y_test, test_probability, best["threshold"])
    test_report = classification_report(
        y_test,
        (test_probability >= best["threshold"]).astype(int),
        output_dict=True,
        zero_division=0,
    )

    registration: dict[str, Any] | None = None
    if register:
        registration = mlflow_manager.register_champion(
            best["model_uri"],
            metrics=best["validation"],
            threshold=best["threshold"],
            metadata={"selection_metric": "roc_auc"},
        )

    joblib.dump(best_pipeline, config.MODEL_PATH)

    metadata: dict[str, Any] = {
        "trained_at": db.utc_now(),
        "experiment": config.MLFLOW_EXPERIMENT,
        "registered_model": config.MLFLOW_REGISTERED_MODEL,
        "alias": config.MLFLOW_CHAMPION_ALIAS,
        "version": registration["version"] if registration else None,
        "best_model": best["name"],
        "best_run_id": best["run_id"],
        "model_uri": best["model_uri"],
        "local_model_path": str(config.MODEL_PATH),
        "threshold": best["threshold"],
        "selection_metric": "roc_auc",
        "validation": best["validation"],
        "test": test_metrics,
        "test_classification_report": test_report,
        "features": list(FEATURE_COLUMNS),
        "dataset": {
            "path": str(path),
            "rows": len(frame),
            "splits": {
                "train": len(train),
                "validation": len(validation),
                "test": len(test),
            },
            "late_rate": float(frame["is_late"].mean()),
        },
        "candidates": [
            {
                "name": item["name"],
                "run_id": item["run_id"],
                "model_uri": item["model_uri"],
                "threshold": item["threshold"],
                "validation": item["validation"],
            }
            for item in results
        ],
    }
    metadata_path = mlflow_manager.write_metadata(metadata)

    if verbose:
        print("\nBest model:", best["name"])
        print(
            f"Validation ROC-AUC={best['validation']['roc_auc']:.4f} | "
            f"Test ROC-AUC={test_metrics['roc_auc']:.4f} | "
            f"Test F1={test_metrics['f1']:.4f}"
        )
        if registration:
            print(
                f"Registered: {registration['registered_model']} "
                f"v{registration['version']} @ {registration['alias']}"
            )
        print(f"Metadata: {metadata_path}")
        print(f"Local model: {config.MODEL_PATH}")

    metadata["metadata_path"] = str(metadata_path)
    return metadata
