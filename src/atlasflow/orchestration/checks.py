"""Real health/contract checks for every AtlasFlow service.

Each function returns a JSON-serialisable dictionary and never pretends a
service is healthy: failures are reported with the underlying exception.
``require`` converts a failed check into an exception so an Airflow task fails
loudly instead of silently continuing.
"""
from __future__ import annotations

import os
import socket
from typing import Any


class OrchestrationError(RuntimeError):
    """Raised when a required service or data contract is not satisfied."""


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default).rstrip("/")


def postgres_dsn() -> str:
    return os.environ.get(
        "ATLASFLOW_POSTGRES_DSN",
        "postgresql://atlasflow:atlasflow@postgres:5432/atlasflow",
    )


def debezium_url() -> str:
    return _env("ATLASFLOW_DEBEZIUM_URL", "http://debezium:8083")


def flink_rest_url() -> str:
    return _env("ATLASFLOW_FLINK_REST", "http://flink-jobmanager:8081")


def kafka_bootstrap() -> str:
    return os.environ.get("ATLASFLOW_KAFKA_BOOTSTRAP", "kafka:29092")


def mlflow_url() -> str:
    uri = os.environ.get("ATLASFLOW_MLFLOW_TRACKING_URI", "http://mlflow:5000")
    return uri.rstrip("/")


def require(check: dict[str, Any]) -> dict[str, Any]:
    if not check.get("ok"):
        raise OrchestrationError(
            f"{check.get('name', 'check')} failed: {check.get('detail', 'unknown error')}"
        )
    return check


# --------------------------------------------------------------------- checks
def check_postgres() -> dict[str, Any]:
    """Connect to the source-of-truth PostgreSQL and read the business tables."""
    try:
        import psycopg2

        with psycopg2.connect(postgres_dsn(), connect_timeout=10) as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT current_database(), current_user")
                database, user = cursor.fetchone()
                cursor.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = 'public'
                      AND table_name IN (
                        'customers','orders','shipments','tracking_events',
                        'disruptions','inventory','carriers','warehouses'
                      )
                    ORDER BY table_name
                    """
                )
                tables = [row[0] for row in cursor.fetchall()]
                cursor.execute("SELECT count(*) FROM shipments")
                shipments = int(cursor.fetchone()[0])
        return {
            "name": "postgres",
            "ok": len(tables) == 8,
            "detail": f"database={database} user={user} tables={len(tables)} shipments={shipments}",
            "tables": tables,
            "shipments": shipments,
        }
    except Exception as exc:  # noqa: BLE001 - reported to Airflow
        return {"name": "postgres", "ok": False, "detail": f"{type(exc).__name__}: {exc}"}


def check_debezium() -> dict[str, Any]:
    try:
        from ..streaming import debezium_client

        status = debezium_client.connector_status(debezium_url())
        connector = status.get("connector", {})
        tasks = status.get("tasks", [])
        ok = connector.get("state") == "RUNNING" and all(
            task.get("state") == "RUNNING" for task in tasks
        )
        return {
            "name": "debezium",
            "ok": ok,
            "detail": (
                f"connector={connector.get('state')} "
                f"tasks={[task.get('state') for task in tasks]}"
            ),
            "status": status,
        }
    except Exception as exc:  # noqa: BLE001
        return {"name": "debezium", "ok": False, "detail": f"{type(exc).__name__}: {exc}"}


def check_kafka() -> dict[str, Any]:
    """List topics and end offsets; at least one CDC topic must carry events."""
    try:
        from ..streaming import kafka_admin

        topics = kafka_admin.list_topics(kafka_bootstrap())
        expected = kafka_admin.expected_topics()
        offsets = kafka_admin.topic_offsets(kafka_bootstrap(), expected)
        present = [topic for topic in expected if topic in topics]
        total = sum(offsets.values())
        return {
            "name": "kafka",
            "ok": len(present) == len(expected) and total > 0,
            "detail": f"topics={len(present)}/{len(expected)} events={total}",
            "topics": present,
            "offsets": offsets,
        }
    except Exception as exc:  # noqa: BLE001
        return {"name": "kafka", "ok": False, "detail": f"{type(exc).__name__}: {exc}"}


def check_flink() -> dict[str, Any]:
    try:
        from ..streaming.flink_client import FlinkRestClient

        client = FlinkRestClient(base_url=flink_rest_url())
        overview = client.overview()
        jobs = client.jobs()
        return {
            "name": "flink",
            "ok": int(overview.get("taskmanagers", 0)) > 0,
            "detail": (
                f"taskmanagers={overview.get('taskmanagers')} "
                f"slots={overview.get('slots-total')} jobs={len(jobs)}"
            ),
            "overview": overview,
            "jobs": [
                {"name": job.get("name"), "state": job.get("state"), "jid": job.get("jid")}
                for job in jobs
            ],
        }
    except Exception as exc:  # noqa: BLE001
        return {"name": "flink", "ok": False, "detail": f"{type(exc).__name__}: {exc}"}


def check_trino() -> dict[str, Any]:
    try:
        from .trino import trino_client

        client = trino_client()
        value = client.scalar("SELECT 1")
        return {
            "name": "trino",
            "ok": int(value or 0) == 1,
            "detail": f"url={client.base_url} select1={value}",
        }
    except Exception as exc:  # noqa: BLE001
        return {"name": "trino", "ok": False, "detail": f"{type(exc).__name__}: {exc}"}


def check_mlflow() -> dict[str, Any]:
    import json
    import urllib.request

    url = mlflow_url()
    try:
        with urllib.request.urlopen(f"{url}/health", timeout=10) as response:
            body = response.read().decode("utf-8")
            payload = json.loads(body) if body else {}
        return {
            "name": "mlflow",
            "ok": response.status == 200,
            "detail": f"url={url} status={payload.get('status', 'ok')}",
        }
    except Exception as exc:  # noqa: BLE001
        return {"name": "mlflow", "ok": False, "detail": f"{type(exc).__name__}: {exc}"}


def check_rustfs(bucket: str = "warehouse", prefix: str = "gold/") -> dict[str, Any]:
    """Count physical objects written by Iceberg in the RustFS bucket."""
    try:
        import boto3
        from botocore.config import Config

        client = boto3.client(
            "s3",
            endpoint_url=os.environ.get("ATLASFLOW_RUSTFS_ENDPOINT", "http://rustfs:9000"),
            aws_access_key_id=os.environ.get("ATLASFLOW_RUSTFS_ACCESS_KEY", "atlasflow"),
            aws_secret_access_key=os.environ.get(
                "ATLASFLOW_RUSTFS_SECRET_KEY", "atlasflow123"
            ),
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
        paginator = client.get_paginator("list_objects_v2")
        count = 0
        size = 0
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for item in page.get("Contents", []):
                count += 1
                size += int(item.get("Size", 0))
        return {
            "name": "rustfs",
            "ok": count > 0,
            "detail": f"bucket={bucket} prefix={prefix} objects={count} bytes={size}",
            "objects": count,
            "bytes": size,
        }
    except Exception as exc:  # noqa: BLE001
        return {"name": "rustfs", "ok": False, "detail": f"{type(exc).__name__}: {exc}"}


def tcp_check(host: str, port: int, timeout: float = 5.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def all_services() -> list[dict[str, Any]]:
    """Run every probe. Used by the monitoring DAG and the CLI."""
    return [
        check_postgres(),
        check_debezium(),
        check_kafka(),
        check_flink(),
        check_trino(),
        check_mlflow(),
    ]
