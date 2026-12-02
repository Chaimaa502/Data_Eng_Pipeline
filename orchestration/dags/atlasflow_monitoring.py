"""AtlasFlow monitoring DAG: services, Gold KPIs, predictions and freshness.

This DAG is read-only.  It fails when a critical dependency is down or when the
Gold/prediction metrics drift outside their expected bounds, which is what
should page an operator.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

DEFAULT_ARGS = {
    "owner": "atlasflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": False,
}

CRITICAL_SERVICES = ("postgres", "debezium", "kafka", "flink", "trino")


def check_services(**context) -> dict:
    from atlasflow.orchestration.checks import all_services

    results = all_services()
    by_name = {result["name"]: result for result in results}
    failures = {
        name: by_name.get(name, {}).get("detail", "missing probe")
        for name in CRITICAL_SERVICES
        if not by_name.get(name, {}).get("ok")
    }
    if failures:
        raise RuntimeError(f"critical services are down: {failures}")
    return {
        "services": {result["name"]: result["ok"] for result in results},
        "details": {result["name"]: result["detail"] for result in results},
    }


def gold_health(**context) -> dict:
    from atlasflow.orchestration import lakehouse

    kpis = lakehouse.gold_kpis()
    fact = kpis.get("fact") or {}
    if int(fact.get("shipments", 0) or 0) <= 0:
        raise RuntimeError(f"Gold fact is empty: {kpis}")
    late_rate = float(fact.get("late_rate_pct") or 0.0)
    if late_rate > 60.0:
        raise RuntimeError(f"Gold late rate is abnormal: {late_rate}%")
    context["ti"].xcom_push(key="gold_kpis", value=kpis)
    return kpis


def prediction_health(**context) -> dict:
    from atlasflow.orchestration import predictions

    summary = predictions.prediction_summary()
    count = int(summary.get("predictions", 0) or 0)
    if count <= 0:
        raise RuntimeError(f"no predictions available: {summary}")
    predicted_late = int(summary.get("predicted_late", 0) or 0)
    predicted_rate = round(100.0 * predicted_late / count, 2)
    return {"summary": summary, "predicted_late_rate_pct": predicted_rate}


def freshness(**context) -> dict:
    from atlasflow.orchestration import lakehouse

    client = lakehouse.trino_client()
    row = client.query(
        f"""
        SELECT max(refreshed_at) AS last_refresh,
               date_diff('minute', max(refreshed_at), now()) AS age_minutes,
               count(*) AS shipments
        FROM {lakehouse.GOLD_TABLES[0]}
        """
    )[0]
    age = row.get("age_minutes")
    if age is None:
        raise RuntimeError(f"Gold has no refresh timestamp: {row}")
    if int(age) > 180:
        raise RuntimeError(f"Gold is stale: last refresh {age} minutes ago")
    return row


def storage_health(**context) -> dict:
    from atlasflow.orchestration.checks import check_rustfs, require

    return require(check_rustfs(bucket="warehouse", prefix="gold/"))


def monitoring_summary(**context) -> dict:
    ti = context["ti"]
    return {
        "gold": ti.xcom_pull(task_ids="gold_health"),
        "predictions": ti.xcom_pull(task_ids="prediction_health"),
        "freshness": ti.xcom_pull(task_ids="freshness"),
        "storage": ti.xcom_pull(task_ids="storage_health"),
    }


with DAG(
    dag_id="atlasflow_monitoring",
    description="Service, Gold, prediction and freshness monitoring.",
    default_args=DEFAULT_ARGS,
    schedule="*/10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["atlasflow", "monitoring", "observability"],
) as dag:
    services = PythonOperator(task_id="check_services", python_callable=check_services)
    gold = PythonOperator(task_id="gold_health", python_callable=gold_health)
    preds = PythonOperator(
        task_id="prediction_health", python_callable=prediction_health
    )
    fresh = PythonOperator(task_id="freshness", python_callable=freshness)
    storage = PythonOperator(
        task_id="storage_health", python_callable=storage_health
    )
    summary = PythonOperator(
        task_id="monitoring_summary", python_callable=monitoring_summary
    )

    services >> [gold, preds, fresh, storage] >> summary
