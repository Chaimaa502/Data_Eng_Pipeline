"""Submit AtlasFlow Flink SQL jobs to the SQL Gateway.

Each definition is a real SQL script executed statement by statement.  Streaming
definitions keep their SQL Gateway session (the job runs in the standalone
cluster); batch definitions wait for FINISHED and close their session.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from .. import config
from .flink_client import FlinkError, FlinkRestClient, FlinkSqlGateway
from .flink_sql import render_template, split_statements


@dataclass(frozen=True)
class JobDefinition:
    key: str
    files: tuple[str, ...]
    streaming: bool
    job_names: tuple[str, ...]


DEFINITIONS: tuple[JobDefinition, ...] = (
    JobDefinition(
        key="bronze",
        files=(
            "bronze/create_sources.sql",
            "bronze/create_tables.sql",
            "bronze/ingest_cdc.sql",
        ),
        streaming=True,
        job_names=("atlasflow-bronze-cdc",),
    ),
    JobDefinition(
        key="silver-shipments",
        files=("silver/transform_shipments.sql",),
        streaming=True,
        job_names=("atlasflow-silver-shipments",),
    ),
    JobDefinition(
        key="silver-tracking",
        files=("silver/transform_tracking.sql",),
        streaming=True,
        job_names=("atlasflow-silver-tracking",),
    ),
    JobDefinition(
        key="silver-dimensions",
        files=("silver/transform_dimensions.sql",),
        streaming=False,
        job_names=(
            "atlasflow-silver-customers",
            "atlasflow-silver-carriers",
            "atlasflow-silver-warehouses",
            "atlasflow-silver-orders",
            "atlasflow-silver-inventory",
            "atlasflow-silver-disruptions",
        ),
    ),
    JobDefinition(
        key="gold-fact",
        files=("gold/create_fact_shipments.sql",),
        streaming=False,
        job_names=("atlasflow-gold-fact-shipments",),
    ),
    JobDefinition(
        key="gold-performance",
        files=("gold/create_delivery_performance.sql",),
        streaming=False,
        job_names=("atlasflow-gold-delivery-performance",),
    ),
)

STREAMING_KEYS = tuple(job.key for job in DEFINITIONS if job.streaming)
BATCH_KEYS = tuple(job.key for job in DEFINITIONS if not job.streaming)


def definition(key: str) -> JobDefinition:
    for job in DEFINITIONS:
        if job.key == key:
            return job
    raise KeyError(f"Unknown Flink job: {key}")


def render_definition(job: JobDefinition) -> str:
    root = config.ROOT / "sql"
    chunks: list[str] = []
    for relative in job.files:
        path = root / relative
        if not path.is_file():
            raise FileNotFoundError(f"Flink SQL file not found: {path}")
        chunks.append(render_template(path))
    return "\n;\n".join(chunks)


def submit_definition(
    job: JobDefinition,
    gateway: FlinkSqlGateway | None = None,
) -> dict[str, object]:
    gateway = gateway or FlinkSqlGateway()
    script = render_definition(job)
    session = gateway.open_session()
    try:
        results = gateway.run_script(
            session,
            script,
            expect_streaming=job.streaming,
        )
        return {
            "job": job.key,
            "streaming": job.streaming,
            "session": session,
            "statements": len(results),
            "operations": [result.__dict__ for result in results],
        }
    except Exception:
        gateway.close_session(session)
        raise


def submit_many(keys: Iterable[str]) -> list[dict[str, object]]:
    gateway = FlinkSqlGateway()
    submitted: list[dict[str, object]] = []
    for key in keys:
        job = definition(key)
        submitted.append(submit_definition(job, gateway))
        # A small delay lets the JobManager register the job before the next
        # session is created; it also keeps the REST API readable.
        time.sleep(1)
    return submitted


def wait_for_jobs(
    names: Iterable[str],
    timeout: float = 180.0,
) -> dict[str, str]:
    rest = FlinkRestClient()
    deadline = time.monotonic() + timeout
    last: dict[str, str] = {}
    while time.monotonic() < deadline:
        last = {job["name"]: job["state"] for job in rest.jobs()}
        if all(last.get(name) == "RUNNING" for name in names):
            return last
        time.sleep(3)
    return last


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all", action="store_true", help="Submit streaming jobs.")
    parser.add_argument(
        "--include-batch",
        action="store_true",
        help="Also run the Gold batch jobs once.",
    )
    parser.add_argument("--job", action="append", default=[], help="Specific job key.")
    parser.add_argument("--wait", action="store_true", help="Wait for RUNNING jobs.")
    args = parser.parse_args(argv)

    keys: list[str] = list(args.job)
    if args.all:
        keys = list(STREAMING_KEYS)
    if args.include_batch:
        keys.extend(BATCH_KEYS)
    if not keys:
        parser.print_help()
        return 2

    result = submit_many(keys)
    print(json.dumps(result, indent=2, default=str))
    if args.wait:
        names = [name for key in keys if definition(key).streaming
                 for name in definition(key).job_names]
        print(json.dumps(wait_for_jobs(names), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
