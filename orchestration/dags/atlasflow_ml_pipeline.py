"""Airflow DAG for the AtlasFlow MLOps lifecycle, trained on real Gold data.

Flow::

    Gold (Iceberg/Trino) -> dataset -> Pandera -> train -> evaluate
        -> MLflow registry -> score Gold -> gold.ml_predictions (Iceberg)

The dataset is *not* synthetic: :func:`atlasflow.ml.data.build_dataset.build_from_gold`
runs SQL against ``iceberg.gold.shipment_control_tower`` through Trino.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

DEFAULT_ARGS = {
    "owner": "atlasflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}

MINIMUM_ROC_AUC = 0.60


def build_training_data(**context) -> dict:
    from atlasflow.ml.data.build_dataset import build_from_gold

    frame, path, report = build_from_gold()
    context["ti"].xcom_push(key="dataset_path", value=str(path))
    context["ti"].xcom_push(key="dataset_rows", value=len(frame))
    context["ti"].xcom_push(key="dataset_report", value=report)
    return {"dataset_path": str(path), **report}


def validate_training_data(**context) -> dict:
    from atlasflow.ml.quality.validate import validate_dataset_file

    path = context["ti"].xcom_pull(key="dataset_path")
    result = validate_dataset_file(path)
    if not result.valid:
        raise ValueError(f"Pandera validation failed: {result.errors[:3]}")
    return result.as_dict()


def train_model(**context) -> dict:
    from atlasflow.ml.models.train import train_models

    path = context["ti"].xcom_pull(key="dataset_path")
    metadata = train_models(dataset_path=path, register=False, verbose=True)
    context["ti"].xcom_push(key="model_uri", value=metadata["model_uri"])
    context["ti"].xcom_push(key="threshold", value=metadata["threshold"])
    return {
        "best_model": metadata["best_model"],
        "model_uri": metadata["model_uri"],
        "threshold": metadata["threshold"],
        "validation_roc_auc": metadata["validation"]["roc_auc"],
        "dataset": metadata["dataset"],
    }


def evaluate_model(**context) -> dict:
    from atlasflow.ml.models.evaluate import evaluate_best

    result = evaluate_best(prefer_local=True)
    if result["metrics"]["roc_auc"] < MINIMUM_ROC_AUC:
        raise ValueError(
            f"champion ROC-AUC {result['metrics']['roc_auc']:.4f} < {MINIMUM_ROC_AUC}"
        )
    return result


def promote_model(**context) -> dict:
    from atlasflow.ml.tracking import mlflow_manager

    metadata = mlflow_manager.read_metadata()
    registration = mlflow_manager.register_champion(
        metadata["model_uri"],
        metrics=metadata["validation"],
        threshold=metadata["threshold"],
        metadata={"selection_metric": "roc_auc"},
    )
    metadata["version"] = registration["version"]
    metadata["registered_model"] = registration["registered_model"]
    metadata["alias"] = registration["alias"]
    mlflow_manager.write_metadata(metadata)
    return registration


def score_gold_shipments(**context) -> dict:
    from atlasflow.orchestration import predictions

    result = predictions.score_and_persist()
    context["ti"].xcom_push(key="scored", value=result["scored"])
    return result


def verify_predictions(**context) -> dict:
    from atlasflow.ml.tracking import mlflow_manager
    from atlasflow.orchestration import predictions

    summary = predictions.prediction_summary()
    if int(summary.get("predictions", 0) or 0) <= 0:
        raise RuntimeError(f"no predictions persisted in Iceberg: {summary}")
    champion = mlflow_manager.latest_model_version()
    if champion is None:
        raise RuntimeError("no champion alias found in the MLflow registry")
    return {"summary": summary, "champion": champion}


with DAG(
    dag_id="atlasflow_ml_pipeline",
    description="Train on Gold, register the champion, score Gold and persist to Iceberg.",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["atlasflow", "mlops", "mlflow", "gold"],
) as dag:
    dataset = PythonOperator(
        task_id="build_dataset_from_gold", python_callable=build_training_data
    )
    validate = PythonOperator(
        task_id="validate_training_data", python_callable=validate_training_data
    )
    train = PythonOperator(task_id="train_models", python_callable=train_model)
    evaluate = PythonOperator(
        task_id="evaluate_champion", python_callable=evaluate_model
    )
    promote = PythonOperator(
        task_id="register_and_promote", python_callable=promote_model
    )
    score = PythonOperator(
        task_id="score_gold_shipments", python_callable=score_gold_shipments
    )
    verify = PythonOperator(
        task_id="verify_predictions", python_callable=verify_predictions
    )

    dataset >> validate >> train >> evaluate >> promote >> score >> verify
