"""AtlasFlow data-quality DAG: SQL contracts on Bronze, Silver and Gold.

Every check runs in Trino against the Iceberg tables.  A failing contract makes
the task fail, which prevents the ML DAG from training on corrupt data.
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


def check_bronze(**context) -> dict:
    from atlasflow.orchestration import quality

    checks = quality.bronze_checks()
    failures = [check for check in checks if not check["ok"]]
    if failures:
        raise RuntimeError(f"Bronze quality failed: {failures}")
    return {"checks": checks}


def check_silver(**context) -> dict:
    from atlasflow.orchestration import quality

    checks = quality.silver_checks()
    failures = [check for check in checks if not check["ok"]]
    if failures:
        raise RuntimeError(f"Silver quality failed: {failures}")
    return {"checks": checks}


def check_gold(**context) -> dict:
    from atlasflow.orchestration import quality

    result = quality.require_quality(quality.gold_checks())
    context["ti"].xcom_push(key="gold_checks", value=result["results"])
    return result


def check_performance_aggregate(**context) -> dict:
    from atlasflow.orchestration import quality

    result = quality.require_quality(quality.performance_checks())
    return result


def publish_quality_report(**context) -> dict:
    from atlasflow.orchestration import quality

    checks = quality.all_checks()
    quality.require_quality(checks)
    return {
        "ok": True,
        "checks": len(checks),
        "passed": sum(1 for check in checks if check["ok"]),
        "results": checks,
    }


with DAG(
    dag_id="atlasflow_data_quality",
    description="Trino SQL contracts for Bronze, Silver and Gold.",
    default_args=DEFAULT_ARGS,
    schedule="30 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["atlasflow", "quality", "trino", "iceberg"],
) as dag:
    bronze = PythonOperator(task_id="check_bronze", python_callable=check_bronze)
    silver = PythonOperator(task_id="check_silver", python_callable=check_silver)
    gold = PythonOperator(task_id="check_gold", python_callable=check_gold)
    performance = PythonOperator(
        task_id="check_delivery_performance", python_callable=check_performance_aggregate
    )
    report = PythonOperator(
        task_id="publish_quality_report", python_callable=publish_quality_report
    )

    bronze >> silver >> gold >> performance >> report
