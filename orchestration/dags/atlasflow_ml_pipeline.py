"""Airflow DAG orchestrating the AtlasFlow ML lifecycle.

Heavy libraries (pandas, scikit-learn, xgboost, mlflow) are imported **inside**
the task callables. Importing them at module level makes DagBag parsing take
longer than Airflow's default 30 s import timeout and prevents the DAG from
loading.

Responsibilities are deliberately separated:

* Kafka/Flink handle continuous streaming.
* Airflow schedules this batch workflow: history -> quality -> train -> evaluate
  -> promote -> score.
* MLflow stores experiments, artifacts and the registered champion.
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


def prepare_training_data(**context) -> str:
    from atlasflow import config
    from atlasflow.ml.data.build_dataset import build_dataset

    frame, path = build_dataset(
        n_rows=config.ML_HISTORY_ROWS,
        seed=config.ML_RANDOM_SEED,
    )
    context["ti"].xcom_push(key="dataset_path", value=str(path))
    context["ti"].xcom_push(key="dataset_rows", value=len(frame))
    return str(path)


def check_data_quality(**context) -> dict:
    from atlasflow.ml.quality.validate import validate_dataset_file

    path = context["ti"].xcom_pull(key="dataset_path")
    result = validate_dataset_file(path)
    if not result.valid:
        raise ValueError(f"Pandera validation failed: {result.errors[:3]}")
    return result.as_dict()


def train_model(**context) -> dict:
    from atlasflow.ml.models.train import train_models

    path = context["ti"].xcom_pull(key="dataset_path")
    metadata = train_models(dataset_path=path, register=False, verbose=False)
    context["ti"].xcom_push(key="model_uri", value=metadata["model_uri"])
    return {
        "best_model": metadata["best_model"],
        "model_uri": metadata["model_uri"],
        "threshold": metadata["threshold"],
        "validation_roc_auc": metadata["validation"]["roc_auc"],
    }


def evaluate_model(**context) -> dict:
    from atlasflow.ml.models.evaluate import evaluate_best

    result = evaluate_best()
    minimum_auc = 0.65
    if result["metrics"]["roc_auc"] < minimum_auc:
        raise ValueError(
            f"champion ROC-AUC {result['metrics']['roc_auc']:.4f} < {minimum_auc}"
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


def score_current_shipments(**context) -> dict:
    from atlasflow import db
    from atlasflow.lakehouse import pipeline
    from atlasflow.ml.models.predict import score_gold_shipments

    connection = db.connect()
    try:
        pipeline.ensure_ready(connection)
        pipeline.run_all(connection)
        result = score_gold_shipments(connection)
    finally:
        connection.close()
    return {
        "scored": result["scored"],
        "predicted_late": result["summary"].get("predicted_late", 0),
        "average_probability": result["summary"].get("average_probability", 0.0),
    }


with DAG(
    dag_id="atlasflow_ml_pipeline",
    description="Generate history, validate, train, evaluate, promote and score delays.",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["atlasflow", "mlops", "mlflow", "pandera"],
) as dag:
    prepare_data = PythonOperator(
        task_id="prepare_training_data",
        python_callable=prepare_training_data,
    )
    validate_data = PythonOperator(
        task_id="validate_training_data",
        python_callable=check_data_quality,
    )
    train = PythonOperator(
        task_id="train_models",
        python_callable=train_model,
    )
    evaluate = PythonOperator(
        task_id="evaluate_champion",
        python_callable=evaluate_model,
    )
    promote = PythonOperator(
        task_id="register_and_promote",
        python_callable=promote_model,
    )
    score = PythonOperator(
        task_id="score_gold_shipments",
        python_callable=score_current_shipments,
    )

    prepare_data >> validate_data >> train >> evaluate >> promote >> score
