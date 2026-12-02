"""AtlasFlow lakehouse pipeline: Flink batch -> Iceberg -> RustFS -> Trino.

The DAG submits the real Flink batch definitions (Silver dimensions, Gold fact,
Gold performance), waits for them to finish, then proves the result through
Trino and by listing the Parquet objects physically written in RustFS.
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


def check_flink(**context) -> dict:
    from atlasflow.orchestration.checks import check_flink as probe, require

    result = require(probe())
    context["ti"].xcom_push(key="flink_overview", value=result.get("overview", {}))
    return {"ok": result["ok"], "detail": result["detail"]}


def ensure_streaming(**context) -> dict:
    from atlasflow.orchestration import lakehouse
    from atlasflow.streaming.job_manager import ACTIVE_STATES

    lakehouse.ensure_streaming()
    states = lakehouse.streaming_states()
    broken = {name: state for name, state in states.items() if state not in ACTIVE_STATES}
    if broken:
        raise RuntimeError(f"streaming jobs are not running: {broken}")
    return states


def run_batch_jobs(**context) -> dict:
    from atlasflow.orchestration import lakehouse

    result = lakehouse.run_batch()
    return result


def verify_iceberg_layers(**context) -> dict:
    from atlasflow.orchestration import lakehouse

    result = lakehouse.verify_layers()
    context["ti"].xcom_push(key="layer_counts", value=result["counts"])
    return result


def verify_gold_kpis(**context) -> dict:
    from atlasflow.orchestration import lakehouse

    kpis = lakehouse.gold_kpis()
    fact = kpis.get("fact") or {}
    if int(fact.get("shipments", 0) or 0) <= 0:
        raise RuntimeError(f"Gold fact is empty: {kpis}")
    return kpis


def verify_rustfs_objects(**context) -> dict:
    from atlasflow.orchestration.checks import check_rustfs, require

    result = require(check_rustfs(bucket="warehouse", prefix="gold/"))
    return result


with DAG(
    dag_id="atlasflow_lakehouse_pipeline",
    description="Run Flink batch jobs and verify Iceberg/RustFS/Trino end to end.",
    default_args=DEFAULT_ARGS,
    schedule="0 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["atlasflow", "lakehouse", "iceberg", "rustfs", "trino"],
) as dag:
    flink = PythonOperator(task_id="check_flink", python_callable=check_flink)
    streaming = PythonOperator(task_id="ensure_streaming", python_callable=ensure_streaming)
    batch = PythonOperator(task_id="run_flink_batch", python_callable=run_batch_jobs)
    layers = PythonOperator(
        task_id="verify_iceberg_layers", python_callable=verify_iceberg_layers
    )
    kpis = PythonOperator(task_id="verify_gold_kpis", python_callable=verify_gold_kpis)
    objects = PythonOperator(
        task_id="verify_rustfs_objects", python_callable=verify_rustfs_objects
    )

    flink >> streaming >> batch >> layers >> kpis >> objects
