"""AtlasFlow ingestion pipeline: PostgreSQL -> Debezium -> Kafka -> Flink.

Each task performs a real probe (SQL query, Debezium REST call, Kafka offsets,
Flink REST API).  The DAG fails if the CDC chain is broken; it never assumes a
container being up means data is flowing.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

DEFAULT_ARGS = {
    "owner": "atlasflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": False,
}


def check_postgres(**context) -> dict:
    from atlasflow.orchestration.checks import check_postgres as probe, require

    result = require(probe())
    context["ti"].xcom_push(key="postgres", value=result)
    return result


def check_debezium(**context) -> dict:
    from atlasflow.orchestration.checks import check_debezium as probe, require

    result = require(probe())
    context["ti"].xcom_push(key="debezium", value=result)
    return {"ok": result["ok"], "detail": result["detail"]}


def check_kafka(**context) -> dict:
    from atlasflow.orchestration.checks import check_kafka as probe, require

    result = require(probe())
    context["ti"].xcom_push(key="kafka", value=result)
    return result


def ensure_streaming_jobs(**context) -> dict:
    from atlasflow.orchestration import lakehouse
    from atlasflow.streaming.job_manager import ACTIVE_STATES

    submitted = lakehouse.ensure_streaming()
    states = lakehouse.streaming_states()
    missing = {
        name: state
        for name, state in states.items()
        if state not in ACTIVE_STATES
    }
    if missing:
        raise RuntimeError(f"streaming jobs not running: {missing}")
    context["ti"].xcom_push(key="streaming_states", value=states)
    return {"submitted": submitted, "states": states}


def verify_bronze_ingestion(**context) -> dict:
    from atlasflow.orchestration import lakehouse

    client = lakehouse.trino_client()
    rows = client.query(
        """
        SELECT count(*) AS events,
               count(DISTINCT source_table) AS source_tables,
               max(ingested_at) AS last_event_at
        FROM iceberg.bronze.cdc_events
        """
    )[0]
    if int(rows["events"]) <= 0:
        raise RuntimeError("Bronze is empty: no CDC event reached Iceberg")
    return rows


with DAG(
    dag_id="atlasflow_ingestion_pipeline",
    description="Verify PostgreSQL CDC, Debezium, Kafka and the Flink streaming jobs.",
    default_args=DEFAULT_ARGS,
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["atlasflow", "ingestion", "cdc", "kafka", "flink"],
) as dag:
    postgres = PythonOperator(task_id="check_postgres", python_callable=check_postgres)
    debezium = PythonOperator(task_id="check_debezium", python_callable=check_debezium)
    kafka = PythonOperator(task_id="check_kafka", python_callable=check_kafka)
    streaming = PythonOperator(
        task_id="ensure_flink_streaming", python_callable=ensure_streaming_jobs
    )
    bronze = PythonOperator(
        task_id="verify_bronze_ingestion", python_callable=verify_bronze_ingestion
    )

    postgres >> debezium >> kafka >> streaming >> bronze
