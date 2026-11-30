"""Command-line interface for AtlasFlow Python Edition.

Every original PowerShell helper has a Python equivalent here:

  prepare-local-env.ps1          -> init
  create-connect-topics.ps1      -> init / status
  setup-cdc-publications.ps1     -> init / verify
  register-debezium-connectors   -> init / verify
  submit-streaming-stage.ps1     -> run --stage bronze|silver|gold
  start-gold-stream.ps1          -> run --stage gold --watch
  wait-for-cdc-snapshot.py       -> wait --table ... --minimum ...
  wait-for-demo-events.py        -> wait --demo
  smoke-test-atlasflow.py        -> verify
  check-atlasflow-static.py      -> selftest
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from . import (
    cdc,
    config,
    db,
    generator,
    gold,
    pipeline,
    report,
    seed,
    verify,
    web,
)


def _configure_console() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")
            except (AttributeError, ValueError):
                pass


def _prepare(connection) -> None:
    if not db.table_exists(connection, "customers"):
        db.init_db(connection)
        return
    seed.seed_if_empty(connection)
    cdc.register_connector(connection)


def _print_counts(connection) -> None:
    counts = pipeline.counts(connection)
    print("Pipeline counts")
    print("---------------")
    for key in (
        "outbox",
        "pending_outbox",
        "bronze",
        "silver",
        "gold",
        "tracking_events",
        "disruptions",
    ):
        print(f"  {key:18} {counts[key]}")


def _reset_database(path: Path | None = None, assume_yes: bool = False) -> int:
    target = Path(path or config.DB_PATH)
    if str(target) == ":memory:":
        print("In-memory database reset is a no-op.")
        return 0
    candidates = [target, Path(str(target) + "-wal"), Path(str(target) + "-shm")]
    existing = [item for item in candidates if item.exists()]
    if not existing:
        print(f"Nothing to reset: {target} does not exist.")
        return 0
    if not assume_yes:
        answer = input(f"Delete {target} and its WAL files? [y/N] ").strip().lower()
        if answer not in {"y", "yes", "o", "oui"}:
            print("Reset cancelled.")
            return 1
    for item in existing:
        item.unlink()
    print(f"Deleted: {target}")
    return 0


def _cmd_init(args: argparse.Namespace) -> int:
    if args.reset:
        code = _reset_database(assume_yes=args.yes)
        if code:
            return code
    config.ensure_directories()
    connection = db.connect()
    try:
        db.init_db(connection)
        pipeline.ensure_ready(connection)
        _print_counts(connection)
        print(f"\nDatabase ready: {config.DB_PATH}")
        print("Next: python atlasflow.py serve")
    finally:
        connection.close()
    return 0


def _cmd_demo(args: argparse.Namespace) -> int:
    if args.reset:
        code = _reset_database(assume_yes=args.yes)
        if code:
            return code
    config.ensure_directories()

    print("=" * 64)
    print("AtlasFlow Python Edition - end-to-end demo")
    print("=" * 64)
    print("\n[1/4] Initializing SQLite and capturing the 34-row snapshot...")
    connection = db.connect()
    try:
        db.init_db(connection)
        pipeline.run_all(connection)
        _print_counts(connection)
    finally:
        connection.close()

    print(f"\n[2/4] Generating {args.count} baseline tracking events...")
    generator.generate(
        scenario="baseline",
        count=args.count,
        seed_value=args.seed,
        run_pipeline=True,
    )

    print("\n[3/4] Generating the SHP-008 fault bundle...")
    generator.generate(scenario="fault-bundle", run_pipeline=True)

    print("\n[4/4] Writing the Markdown report...")
    connection = db.connect()
    try:
        path = report.write_report(connection)
        summary = gold.summary(connection)
        print(f"Report: {path}")
        print(
            "Gold: "
            f"{summary['total_shipments']} shipment(s), "
            f"{summary['high_risk']} HIGH, "
            f"{summary['inventory_shortages']} stock shortage(s), "
            f"{summary['active_disruption_links']} disruption link(s)."
        )
    finally:
        connection.close()

    print("\nDemo complete.")
    print("Start the dashboard: python atlasflow.py serve")
    print("Then open: http://127.0.0.1:8000")
    if args.serve:
        web.serve(port=args.port, open_browser=True)
    return 0


def _cmd_serve(args: argparse.Namespace) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    try:
        web.serve(host=args.host, port=args.port, open_browser=args.open)
    except OSError as exc:
        print(f"ERROR: cannot start the server on {args.host}:{args.port}: {exc}")
        print("Try another port: python atlasflow.py serve --port 8001")
        return 1
    return 0


def _cmd_generate(args: argparse.Namespace) -> int:
    try:
        batches = generator.generate(
            scenario=args.scenario,
            count=args.count,
            seed_value=args.seed,
            continuous=args.continuous,
            interval_seconds=args.interval_seconds,
            run_pipeline=not args.no_pipeline,
        )
    except KeyboardInterrupt:
        print("\nContinuous generation stopped cleanly.")
        return 0
    except (ValueError, RuntimeError, OSError) as exc:
        print(f"ERROR: {exc}")
        return 1
    print(f"Batch(es) completed: {len(batches)}")
    return 0


def _cmd_run(args: argparse.Namespace) -> int:
    connection = db.connect()
    try:
        _prepare(connection)
        while True:
            if args.stage == "all":
                result = pipeline.run_all(connection)
                print(
                    "Pipeline: "
                    + ", ".join(
                        f"{item['stage']} in={item['rows_in']} out={item['rows_out']}"
                        for item in result["stages"]
                    )
                )
            else:
                result = pipeline.run_stage(connection, args.stage)
                print(
                    f"{result['stage']}: in={result['rows_in']} "
                    f"out={result['rows_out']} [{result['status']}]"
                )
            _print_counts(connection)
            if not args.watch:
                break
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nWatch mode stopped.")
    finally:
        connection.close()
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    connection = db.connect()
    try:
        _prepare(connection)
        status = pipeline.status(connection)
        summary = gold.summary(connection)
        print(f"AtlasFlow {config.VERSION} - {config.DB_PATH}")
        print(f"Connector: {status['connector_status']} | topic: {status['topic']} "
              f"({status['partitions']} partitions) | triggers: {status['trigger_count']}")
        print(f"Outbox pending: {status['pending_outbox']} | Bronze: {status['bronze_rows']} "
              f"| Silver: {status['silver_rows']} | Gold: {status['gold_rows']}")
        print(
            f"Risk: HIGH={summary['high_risk']} | shortages={summary['inventory_shortages']} "
            f"| disruption links={summary['active_disruption_links']}"
        )
        print(f"Last Gold refresh: {status['last_gold_refresh'] or '—'}")
        if summary["total_shipments"] == 0:
            print("\nGold is empty. Run: python atlasflow.py demo")
        print("\nRecent pipeline runs:")
        if not status["last_runs"]:
            print("  (none yet)")
        for run in status["last_runs"][:8]:
            print(
                f"  {run['started_at']}  {run['stage']:<8} {run['status']:<8} "
                f"in={run['rows_in']} out={run['rows_out']}"
            )
    finally:
        connection.close()
    return 0


def _cmd_wait(args: argparse.Namespace) -> int:
    connection = db.connect()
    try:
        _prepare(connection)
        if args.demo:
            print("Waiting for generated demo events to reach Silver...")
            ok = pipeline.wait_for_demo_events(
                connection, timeout=args.timeout, log=print
            )
            if ok:
                print("PASS: generated changes and the SHP-008 delay reached Silver.")
                return 0
            print(f"FAIL: demo events were not visible after {args.timeout:g}s.")
            return 1

        print(
            f"Waiting for {args.table} to reach {args.minimum} row(s) "
            f"(timeout {args.timeout:g}s)..."
        )
        ok = pipeline.wait_for_table(
            connection,
            table=args.table,
            minimum_rows=args.minimum,
            timeout=args.timeout,
            log=print,
        )
        if ok:
            print(f"PASS: {args.table} reached {args.minimum} row(s).")
            return 0
        print(f"FAIL: {args.table} did not reach {args.minimum} row(s).")
        return 1
    finally:
        connection.close()


def _cmd_verify(args: argparse.Namespace) -> int:
    connection = db.connect()
    try:
        pipeline.ensure_ready(connection)
        results = verify.run_checks(connection, quiet=args.quiet)
    finally:
        connection.close()
    return 0 if all(result["ok"] for result in results) else 1


def _cmd_report(args: argparse.Namespace) -> int:
    connection = db.connect()
    try:
        pipeline.ensure_ready(connection)
        path = report.write_report(connection, args.out)
    finally:
        connection.close()
    print(f"Report written: {path}")
    return 0


def _cmd_export(args: argparse.Namespace) -> int:
    connection = db.connect()
    try:
        pipeline.ensure_ready(connection)
        rows = gold.all_rows(connection)
    finally:
        connection.close()

    if args.format == "json":
        payload = json.dumps(rows, ensure_ascii=False, indent=2, default=str)
    else:
        buffer = io.StringIO()
        writer = csv.DictWriter(
            buffer, fieldnames=list(gold.GOLD_COLUMNS), extrasaction="ignore"
        )
        writer.writeheader()
        writer.writerows(rows)
        payload = buffer.getvalue()

    if args.out:
        path = Path(args.out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(payload, encoding="utf-8-sig" if args.format == "csv" else "utf-8")
        print(f"Exported {len(rows)} row(s) to {path}")
    else:
        if hasattr(sys.stdout, "reconfigure"):
            try:
                sys.stdout.reconfigure(encoding="utf-8")
            except (AttributeError, ValueError):
                pass
        sys.stdout.write(payload)
        if not payload.endswith("\n"):
            sys.stdout.write("\n")
    return 0


def _cmd_selftest(args: argparse.Namespace) -> int:
    tests = config.ROOT / "tests"
    if not tests.is_dir():
        print(f"ERROR: tests directory not found: {tests}")
        return 1
    command = [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"]
    print("Running:", " ".join(command))
    return subprocess.call(command, cwd=str(config.ROOT))


def _cmd_reset(args: argparse.Namespace) -> int:
    return _reset_database(assume_yes=args.yes)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="atlasflow",
        description=(
            "AtlasFlow Python Edition - real-time logistics control tower "
            "with SQLite CDC, Bronze/Silver/Gold layers, and a Python dashboard."
        ),
    )
    parser.add_argument("--version", action="version", version=f"AtlasFlow {config.VERSION}")
    subparsers = parser.add_subparsers(dest="command")

    p_init = subparsers.add_parser("init", help="Create the database, triggers, seed data, and Gold.")
    p_init.add_argument("--reset", action="store_true", help="Delete the existing database first.")
    p_init.add_argument("--yes", action="store_true", help="Do not ask for confirmation with --reset.")
    p_init.set_defaults(func=_cmd_init)

    p_demo = subparsers.add_parser("demo", help="Run the complete end-to-end demo.")
    p_demo.add_argument("--reset", action="store_true", help="Start from a clean database.")
    p_demo.add_argument("--yes", action="store_true", help="Do not ask for confirmation with --reset.")
    p_demo.add_argument("--count", type=int, default=12, help="Baseline tracking events (default: 12).")
    p_demo.add_argument("--seed", type=int, default=7, help="Random seed (default: 7).")
    p_demo.add_argument("--serve", action="store_true", help="Start the dashboard after the demo.")
    p_demo.add_argument("--port", type=int, default=config.PORT, help="Dashboard port.")
    p_demo.set_defaults(func=_cmd_demo)

    p_serve = subparsers.add_parser("serve", help="Start the Python dashboard and API.")
    p_serve.add_argument("--host", default=config.HOST, help="Bind host (default: 127.0.0.1).")
    p_serve.add_argument("--port", type=int, default=config.PORT, help="Bind port (default: 8000).")
    p_serve.add_argument("--open", action="store_true", help="Open the browser automatically.")
    p_serve.set_defaults(func=_cmd_serve)

    p_generate = subparsers.add_parser("generate", help="Generate logistics events.")
    p_generate.add_argument("scenario", choices=("baseline", "fault-bundle"))
    p_generate.add_argument("--count", type=int, default=12)
    p_generate.add_argument("--seed", type=int, default=7)
    p_generate.add_argument("--continuous", action="store_true")
    p_generate.add_argument("--interval-seconds", type=float, default=30.0)
    p_generate.add_argument(
        "--no-pipeline",
        action="store_true",
        help="Only write to SQLite; run the pipeline separately.",
    )
    p_generate.set_defaults(func=_cmd_generate)

    p_run = subparsers.add_parser("run", help="Run Bronze, Silver, and/or Gold.")
    p_run.add_argument(
        "--stage",
        choices=("all", "bronze", "silver", "gold"),
        default="all",
    )
    p_run.add_argument("--watch", action="store_true", help="Repeat continuously.")
    p_run.add_argument("--interval", type=float, default=5.0, help="Watch interval in seconds.")
    p_run.set_defaults(func=_cmd_run)

    p_status = subparsers.add_parser("status", help="Show pipeline and risk status.")
    p_status.set_defaults(func=_cmd_status)

    p_wait = subparsers.add_parser("wait", help="Wait for a pipeline table or demo events.")
    p_wait.add_argument(
        "--table",
        default="atlasflow.bronze.cdc_events",
        choices=tuple(pipeline.STAGE_TABLES),
    )
    p_wait.add_argument("--minimum", type=int, default=34)
    p_wait.add_argument("--timeout", type=float, default=60.0)
    p_wait.add_argument("--demo", action="store_true", help="Wait for the SHP-008 demo events.")
    p_wait.set_defaults(func=_cmd_wait)

    p_verify = subparsers.add_parser("verify", help="Run health and contract checks.")
    p_verify.add_argument("--quiet", action="store_true")
    p_verify.set_defaults(func=_cmd_verify)

    p_report = subparsers.add_parser("report", help="Write a Markdown control-tower snapshot.")
    p_report.add_argument("--out", default=None, help="Output path.")
    p_report.set_defaults(func=_cmd_report)

    p_export = subparsers.add_parser("export", help="Export Gold as CSV or JSON.")
    p_export.add_argument("--format", choices=("csv", "json"), default="csv")
    p_export.add_argument("--out", default=None, help="Output file (default: stdout).")
    p_export.set_defaults(func=_cmd_export)

    p_selftest = subparsers.add_parser("selftest", help="Run the unit test suite.")
    p_selftest.set_defaults(func=_cmd_selftest)

    p_reset = subparsers.add_parser("reset", help="Delete the local SQLite database.")
    p_reset.add_argument("--yes", action="store_true", help="Do not ask for confirmation.")
    p_reset.set_defaults(func=_cmd_reset)

    return parser


def main(argv: list[str] | None = None) -> int:
    _configure_console()
    parser = build_parser()
    args = parser.parse_args(argv)

    if not getattr(args, "command", None):
        parser.print_help()
        print("\nQuick start:")
        print("  python atlasflow.py demo")
        print("  python atlasflow.py serve")
        print("  http://127.0.0.1:8000")
        return 0

    try:
        return int(args.func(args))
    except KeyboardInterrupt:
        print("\nInterrupted.")
        return 130
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}")
        logging.getLogger("atlasflow").exception("Command failed")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
