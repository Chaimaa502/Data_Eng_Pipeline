"""Long-running supervisor for the AtlasFlow Flink jobs.

Responsibilities:
  * submit every streaming definition once;
  * detect a crashed/restarted job and resubmit it;
  * run the Gold batch definitions periodically;
  * expose a JSON status that scripts and Airflow can consume.

Used by the Compose ``flink-supervisor`` service and by
``python atlasflow.py streaming flink status``.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Any

from . import flink_submitter
from .flink_client import FlinkError, FlinkRestClient, FlinkSqlGateway

ACTIVE_STATES = {"RUNNING", "RESTARTING", "INITIALIZING", "CREATED", "RECONCILING"}
TERMINAL_STATES = {"FINISHED", "FAILED", "CANCELED", "CANCELLED"}


def jobs_by_name(rest: FlinkRestClient | None = None) -> dict[str, dict[str, Any]]:
    rest = rest or FlinkRestClient()
    return {job["name"]: job for job in rest.jobs()}


def streaming_state() -> dict[str, str]:
    jobs = jobs_by_name()
    result: dict[str, str] = {}
    for key in flink_submitter.STREAMING_KEYS:
        definition = flink_submitter.definition(key)
        for name in definition.job_names:
            job = jobs.get(name)
            result[name] = job["state"] if job else "MISSING"
    return result


def ensure_streaming(
    gateway: FlinkSqlGateway | None = None,
    sessions: list[str] | None = None,
) -> dict[str, object]:
    gateway = gateway or FlinkSqlGateway()
    sessions = sessions if sessions is not None else []
    jobs = jobs_by_name()
    submitted: list[str] = []

    for key in flink_submitter.STREAMING_KEYS:
        definition = flink_submitter.definition(key)
        states = []
        for name in definition.job_names:
            job = jobs.get(name)
            states.append(job["state"] if job else "MISSING")

        if all(state in ACTIVE_STATES for state in states):
            continue
        if any(state in ACTIVE_STATES for state in states):
            # A partial dimension set is inconsistent; do not create duplicates.
            print(
                f"[supervisor] {key}: partial state {dict(zip(definition.job_names, states))};"
                " leaving it untouched",
                flush=True,
            )
            continue

        print(f"[supervisor] submitting {key} (states={states})", flush=True)
        result = flink_submitter.submit_definition(definition, gateway)
        sessions.append(str(result["session"]))
        submitted.append(key)

    return {"submitted": submitted, "sessions": sessions}


def run_batch(
    gateway: FlinkSqlGateway | None = None,
    sessions: list[str] | None = None,
) -> dict[str, object]:
    gateway = gateway or FlinkSqlGateway()
    sessions = sessions if sessions is not None else []
    jobs = jobs_by_name()
    submitted: list[str] = []

    for key in flink_submitter.BATCH_KEYS:
        definition = flink_submitter.definition(key)
        if any(
            jobs.get(name, {}).get("state") in ACTIVE_STATES
            for name in definition.job_names
        ):
            continue
        print(f"[supervisor] running batch {key}", flush=True)
        result = flink_submitter.submit_definition(definition, gateway)
        sessions.append(str(result["session"]))
        submitted.append(key)

    return {"submitted": submitted, "sessions": sessions}


def status() -> dict[str, Any]:
    rest = FlinkRestClient()
    return {
        "overview": rest.overview(),
        "jobs": [
            {
                "name": job.get("name"),
                "state": job.get("state"),
                "jid": job.get("jid"),
                "start-time": job.get("start-time"),
            }
            for job in rest.jobs()
        ],
    }


def supervise(
    interval: float = 30.0,
    batch_interval: float = 120.0,
) -> None:
    gateway = FlinkSqlGateway()
    sessions: list[str] = []
    last_batch = 0.0
    while True:
        try:
            ensure_streaming(gateway, sessions)
            now = time.monotonic()
            if now - last_batch >= batch_interval:
                run_batch(gateway, sessions)
                last_batch = now
            print(json.dumps(status(), indent=2), flush=True)
        except (FlinkError, OSError, RuntimeError) as exc:
            print(f"[supervisor] retrying after error: {exc}", flush=True)
        time.sleep(interval)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--supervise", action="store_true")
    parser.add_argument("--interval", type=float, default=30.0)
    parser.add_argument("--batch-interval", type=float, default=120.0)
    parser.add_argument("--status", action="store_true")
    parser.add_argument("--ensure", action="store_true")
    parser.add_argument("--batch", action="store_true")
    args = parser.parse_args(argv)

    if args.status:
        print(json.dumps(status(), indent=2))
    elif args.ensure:
        print(json.dumps(ensure_streaming(), indent=2, default=str))
    elif args.batch:
        print(json.dumps(run_batch(), indent=2, default=str))
    elif args.supervise:
        supervise(interval=args.interval, batch_interval=args.batch_interval)
    else:
        parser.print_help()
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
