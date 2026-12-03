"""Single Typer CLI for AtlasFlow 2.0.

One entry point replaces the original PowerShell helpers::

    python atlasflow.py setup
    python atlasflow.py demo
    python atlasflow.py serve
    python atlasflow.py pipeline start
    python atlasflow.py generate baseline --count 12
    python atlasflow.py ml generate-history
    python atlasflow.py ml train
    python atlasflow.py ml evaluate
    python atlasflow.py ml score
    python atlasflow.py validate
    python atlasflow.py verify
    python atlasflow.py docker up --profile core
"""
from __future__ import annotations

import csv
import io
import json
import logging
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional

import click
import typer

from . import config, db
from .analytics import report, web
from .ingestion import cdc, generator
from .lakehouse import gold, pipeline, verify
from .ml import store as ml_store

app = typer.Typer(
    add_completion=False,
    no_args_is_help=True,
    help="AtlasFlow 2.0 - Data Engineering + MLOps logistics control tower.",
)
ml_app = typer.Typer(no_args_is_help=True, help="Machine Learning lifecycle commands.")
pipeline_app = typer.Typer(no_args_is_help=True, help="Bronze / Silver / Gold commands.")
docker_app = typer.Typer(no_args_is_help=True, help="Docker Compose infrastructure commands.")
streaming_app = typer.Typer(no_args_is_help=True, help="Kafka, Debezium and Flink commands.")
flink_app = typer.Typer(no_args_is_help=True, help="Submit and observe Flink SQL jobs.")
postgres_app = typer.Typer(no_args_is_help=True, help="PostgreSQL operational source commands.")

streaming_app.add_typer(flink_app, name="flink")
app.add_typer(ml_app, name="ml")
app.add_typer(pipeline_app, name="pipeline")
app.add_typer(docker_app, name="docker")
app.add_typer(streaming_app, name="streaming")
app.add_typer(postgres_app, name="postgres")


# --------------------------------------------------------------------------- utils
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
    from .ingestion import seed

    seed.seed_if_empty(connection)
    cdc.register_connector(connection)


def _print_counts(connection) -> None:
    counts = pipeline.counts(connection)
    typer.echo("Pipeline counts")
    typer.echo("---------------")
    for key in (
        "outbox",
        "pending_outbox",
        "bronze",
        "silver",
        "gold",
        "tracking_events",
        "disruptions",
    ):
        typer.echo(f"  {key:18} {counts[key]}")


def _reset_database(path: Optional[Path] = None, assume_yes: bool = False) -> int:
    target = Path(path or config.DB_PATH)
    if str(target) == ":memory:":
        typer.echo("In-memory database reset is a no-op.")
        return 0
    candidates = [target, Path(str(target) + "-wal"), Path(str(target) + "-shm")]
    existing = [item for item in candidates if item.exists()]
    if not existing:
        typer.echo(f"Nothing to reset: {target} does not exist.")
        return 0
    if not assume_yes:
        if not typer.confirm(f"Delete {target} and its WAL files?"):
            typer.echo("Reset cancelled.")
            return 1
    for item in existing:
        item.unlink()
    typer.echo(f"Deleted: {target}")
    return 0


def _run(command: list[str], cwd: Optional[Path] = None) -> int:
    typer.echo("$ " + " ".join(command))
    return subprocess.call(command, cwd=str(cwd or config.ROOT))


# ------------------------------------------------------------------------- lifecycle
@app.command()
def setup(
    reset: bool = typer.Option(False, "--reset", help="Delete the existing SQLite database first."),
    yes: bool = typer.Option(False, "--yes", help="Skip the reset confirmation."),
) -> None:
    """Prepare directories, SQLite schema, seed data, CDC and Gold."""
    if reset and _reset_database(assume_yes=yes):
        raise typer.Exit(code=1)
    config.ensure_directories()
    connection = db.connect()
    try:
        db.init_db(connection)
        pipeline.ensure_ready(connection)
        ml_store.ensure_ml_tables(connection)
        _print_counts(connection)
        typer.echo(f"\nDatabase ready: {config.DB_PATH}")
        typer.echo("Next: python atlasflow.py demo")
    finally:
        connection.close()


@app.command("init")
def init_command(
    reset: bool = typer.Option(False, "--reset"),
    yes: bool = typer.Option(False, "--yes"),
) -> None:
    """Alias kept for the v1 workflow."""
    setup(reset=reset, yes=yes)


@app.command()
def demo(
    reset: bool = typer.Option(False, "--reset", help="Start from a clean database."),
    yes: bool = typer.Option(False, "--yes", help="Skip the reset confirmation."),
    count: int = typer.Option(12, help="Baseline tracking events."),
    seed: int = typer.Option(7, help="Random seed."),
    serve_after: bool = typer.Option(False, "--serve", help="Start the dashboard afterwards."),
    port: int = typer.Option(config.PORT, help="Dashboard port."),
) -> None:
    """Run the complete end-to-end demo (rules + ML if a model exists)."""
    if reset and _reset_database(assume_yes=yes):
        raise typer.Exit(code=1)
    config.ensure_directories()

    typer.echo("=" * 64)
    typer.echo("AtlasFlow 2.0 - end-to-end demo")
    typer.echo("=" * 64)
    typer.echo("\n[1/5] Initializing SQLite, CDC and the Gold snapshot...")
    connection = db.connect()
    try:
        db.init_db(connection)
        pipeline.run_all(connection)
        ml_store.ensure_ml_tables(connection)
        _print_counts(connection)
    finally:
        connection.close()

    typer.echo(f"\n[2/5] Generating {count} baseline tracking events...")
    generator.generate(
        scenario="baseline",
        count=count,
        seed_value=seed,
        run_pipeline=True,
    )

    typer.echo("\n[3/5] Generating the SHP-008 fault bundle...")
    generator.generate(scenario="fault-bundle", run_pipeline=True)

    typer.echo("\n[4/5] Scoring shipments with the ML champion (if available)...")
    try:
        from .ml.models.predict import score_gold_shipments

        connection = db.connect()
        try:
            result = score_gold_shipments(connection)
            typer.echo(
                f"ML scored {result['scored']} shipment(s), "
                f"{result['summary'].get('predicted_late', 0)} predicted late."
            )
        finally:
            connection.close()
    except Exception as exc:  # noqa: BLE001 - demo must not fail without a model
        typer.echo(f"ML scoring skipped: {exc}")
        typer.echo("Run: python atlasflow.py ml train")

    typer.echo("\n[5/5] Writing the Markdown report...")
    connection = db.connect()
    try:
        path = report.write_report(connection)
        summary = gold.summary(connection)
        typer.echo(f"Report: {path}")
        typer.echo(
            "Gold: "
            f"{summary['total_shipments']} shipment(s), "
            f"{summary['high_risk']} HIGH, "
            f"{summary['inventory_shortages']} stock shortage(s), "
            f"{summary['active_disruption_links']} disruption link(s)."
        )
    finally:
        connection.close()

    typer.echo("\nDemo complete.")
    typer.echo("Start the dashboard: python atlasflow.py serve")
    typer.echo("Open: http://127.0.0.1:8000")
    if serve_after:
        web.serve(port=port, open_browser=True)


@app.command()
def serve(
    host: str = typer.Option(config.HOST, help="Bind host."),
    port: int = typer.Option(config.PORT, help="Bind port."),
    open_browser: bool = typer.Option(False, "--open", help="Open the browser."),
) -> None:
    """Start the server-rendered control-tower dashboard."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    try:
        web.serve(host=host, port=port, open_browser=open_browser)
    except OSError as exc:
        typer.echo(f"ERROR: cannot start the server on {host}:{port}: {exc}")
        raise typer.Exit(code=1)


@app.command()
def api(
    host: str = typer.Option(config.HOST, help="Bind host."),
    port: int = typer.Option(config.API_PORT, help="Bind port."),
    reload: bool = typer.Option(False, "--reload", help="Auto-reload for development."),
) -> None:
    """Start the FastAPI delay-prediction service."""
    import uvicorn

    uvicorn.run(
        "atlasflow.serving.api.main:app",
        host=host,
        port=port,
        reload=reload,
    )


@app.command()
def status() -> None:
    """Show pipeline, risk and ML status."""
    connection = db.connect()
    try:
        _prepare(connection)
        state = pipeline.status(connection)
        summary = gold.summary(connection)
        ml = ml_store.prediction_summary(connection)
        typer.echo(f"AtlasFlow {config.VERSION} - {config.DB_PATH}")
        typer.echo(
            f"Connector: {state['connector_status']} | topic: {state['topic']} "
            f"({state['partitions']} partitions) | triggers: {state['trigger_count']}"
        )
        typer.echo(
            f"Outbox pending: {state['pending_outbox']} | Bronze: {state['bronze_rows']} "
            f"| Silver: {state['silver_rows']} | Gold: {state['gold_rows']}"
        )
        typer.echo(
            f"Risk: HIGH={summary['high_risk']} | shortages={summary['inventory_shortages']} "
            f"| disruption links={summary['active_disruption_links']}"
        )
        if ml["ml_available"]:
            typer.echo(
                f"ML: {ml['predicted_late']}/{ml['predicted_shipments']} predicted late | "
                f"average probability {ml['average_delay_probability']:.2%} | "
                f"model v{ml['model_version']}"
            )
        else:
            typer.echo("ML: no predictions yet. Run: python atlasflow.py ml score")
        typer.echo(f"Last Gold refresh: {state['last_gold_refresh'] or '-'}")
        if summary["total_shipments"] == 0:
            typer.echo("\nGold is empty. Run: python atlasflow.py demo")
        typer.echo("\nRecent pipeline runs:")
        if not state["last_runs"]:
            typer.echo("  (none yet)")
        for run in state["last_runs"][:8]:
            typer.echo(
                f"  {run['started_at']}  {run['stage']:<8} {run['status']:<8} "
                f"in={run['rows_in']} out={run['rows_out']}"
            )
    finally:
        connection.close()


@app.command()
def generate(
    scenario: str = typer.Argument("baseline", help="baseline or fault-bundle."),
    count: int = typer.Option(12),
    seed: int = typer.Option(7),
    continuous: bool = typer.Option(False, "--continuous"),
    interval_seconds: float = typer.Option(30.0),
    no_pipeline: bool = typer.Option(False, "--no-pipeline"),
) -> None:
    """Generate logistics events into SQLite (CDC then processes them)."""
    if scenario not in {"baseline", "fault-bundle"}:
        raise typer.BadParameter("scenario must be 'baseline' or 'fault-bundle'")
    try:
        batches = generator.generate(
            scenario=scenario,
            count=count,
            seed_value=seed,
            continuous=continuous,
            interval_seconds=interval_seconds,
            run_pipeline=not no_pipeline,
        )
    except KeyboardInterrupt:
        typer.echo("\nContinuous generation stopped cleanly.")
        raise typer.Exit(code=0)
    except (ValueError, RuntimeError, OSError) as exc:
        typer.echo(f"ERROR: {exc}")
        raise typer.Exit(code=1)
    typer.echo(f"Batch(es) completed: {len(batches)}")


@pipeline_app.command("start")
def pipeline_start(
    stage: str = typer.Option("all", help="all, bronze, silver or gold."),
    watch: bool = typer.Option(False, "--watch"),
    interval: float = typer.Option(5.0),
) -> None:
    """Run Bronze, Silver and Gold in the right order."""
    if stage not in {"all", "bronze", "silver", "gold"}:
        raise typer.BadParameter("stage must be all, bronze, silver or gold")
    connection = db.connect()
    try:
        _prepare(connection)
        while True:
            if stage == "all":
                result = pipeline.run_all(connection)
                typer.echo(
                    "Pipeline: "
                    + ", ".join(
                        f"{item['stage']} in={item['rows_in']} out={item['rows_out']}"
                        for item in result["stages"]
                    )
                )
            else:
                result = pipeline.run_stage(connection, stage)
                typer.echo(
                    f"{result['stage']}: in={result['rows_in']} "
                    f"out={result['rows_out']} [{result['status']}]"
                )
            _print_counts(connection)
            if not watch:
                break
            time.sleep(interval)
    except KeyboardInterrupt:
        typer.echo("\nWatch mode stopped.")
    finally:
        connection.close()


@pipeline_app.command("status")
def pipeline_status() -> None:
    """Show pipeline state without running a stage."""
    status()


@pipeline_app.command("run")
def pipeline_run(
    stage: str = typer.Option("all"),
    watch: bool = typer.Option(False, "--watch"),
    interval: float = typer.Option(5.0),
) -> None:
    """Backward-compatible alias for ``pipeline start``."""
    pipeline_start(stage=stage, watch=watch, interval=interval)


@pipeline_app.command("repair-deliveries")
def pipeline_repair_deliveries() -> None:
    """Backfill deliveries marked before their promised date (PG + Iceberg).

    Applies the same deterministic rule to PostgreSQL (source of truth), Silver
    and Gold, then rebuilds the Gold performance aggregate.
    """
    from .ingestion import postgres_generator
    from .orchestration import repair

    connection = postgres_generator.connect()
    try:
        postgres = postgres_generator.repair_premature_deliveries(connection)
    finally:
        connection.close()
    lakehouse = repair.repair_lakehouse()
    typer.echo(
        json.dumps(
            {"postgres": postgres, "lakehouse": lakehouse},
            indent=2,
            default=str,
        )
    )


@app.command("verify")
def verify_command(quiet: bool = typer.Option(False, "--quiet")) -> None:
    """Run the health and contract checks."""
    connection = db.connect()
    try:
        pipeline.ensure_ready(connection)
        results = verify.run_checks(connection, quiet=quiet)
    finally:
        connection.close()
    if not all(result["ok"] for result in results):
        raise typer.Exit(code=1)


@app.command()
def validate() -> None:
    """Validate the ML dataset and Gold data with Pandera."""
    from .ml.quality.validate import validate_dataset_file, validate_gold

    failures = 0
    try:
        dataset = validate_dataset_file()
    except FileNotFoundError as exc:
        typer.echo(f"Dataset: MISSING - {exc}")
        failures += 1
    else:
        state = "PASS" if dataset.valid else "FAIL"
        typer.echo(
            f"Dataset: {state} ({dataset.row_count} rows, splits={dataset.split_counts})"
        )
        if not dataset.valid:
            failures += 1
            typer.echo(json.dumps(dataset.errors[:5], indent=2, default=str))

    connection = db.connect()
    try:
        pipeline.ensure_ready(connection)
        quality = validate_gold(connection)
    finally:
        connection.close()
    state = "PASS" if quality.valid else "FAIL"
    typer.echo(f"Gold:    {state} ({quality.row_count} rows)")
    if not quality.valid:
        failures += 1
        typer.echo(json.dumps(quality.errors[:5], indent=2, default=str))
    if failures:
        raise typer.Exit(code=1)


@app.command("report")
def report_command(
    out: Optional[Path] = typer.Option(None, "--out", help="Output path."),
) -> None:
    """Write a Markdown control-tower snapshot."""
    connection = db.connect()
    try:
        pipeline.ensure_ready(connection)
        path = report.write_report(connection, out)
    finally:
        connection.close()
    typer.echo(f"Report written: {path}")


@app.command()
def export(
    fmt: str = typer.Option("csv", "--format", help="csv or json."),
    out: Optional[Path] = typer.Option(None, "--out", help="Output file."),
) -> None:
    """Export Gold as CSV or JSON."""
    if fmt not in {"csv", "json"}:
        raise typer.BadParameter("format must be csv or json")
    connection = db.connect()
    try:
        pipeline.ensure_ready(connection)
        rows = gold.all_rows(connection)
    finally:
        connection.close()

    if fmt == "json":
        payload = json.dumps(rows, ensure_ascii=False, indent=2, default=str)
    else:
        buffer = io.StringIO()
        writer = csv.DictWriter(
            buffer, fieldnames=list(gold.GOLD_COLUMNS), extrasaction="ignore"
        )
        writer.writeheader()
        writer.writerows(rows)
        payload = buffer.getvalue()

    if out:
        path = Path(out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(payload, encoding="utf-8-sig" if fmt == "csv" else "utf-8")
        typer.echo(f"Exported {len(rows)} row(s) to {path}")
    else:
        sys.stdout.write(payload)
        if not payload.endswith("\n"):
            sys.stdout.write("\n")


@app.command()
def selftest() -> None:
    """Run the unit test suite."""
    tests = config.ROOT / "tests"
    if not tests.is_dir():
        typer.echo(f"ERROR: tests directory not found: {tests}")
        raise typer.Exit(code=1)
    code = _run(
        [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
        cwd=config.ROOT,
    )
    raise typer.Exit(code=code)


@app.command()
def reset(yes: bool = typer.Option(False, "--yes")) -> None:
    """Delete the local SQLite database."""
    if _reset_database(assume_yes=yes):
        raise typer.Exit(code=1)


# ------------------------------------------------------------------------------- ML
@ml_app.command("generate-history")
def ml_generate_history(
    rows: int = typer.Option(config.ML_HISTORY_ROWS, help="Number of synthetic journeys."),
    seed: int = typer.Option(config.ML_RANDOM_SEED),
) -> None:
    """Generate the synthetic delivery history and mirror it into SQLite."""
    from .ml.data.build_dataset import build_dataset

    frame, path = build_dataset(n_rows=rows, seed=seed)
    typer.echo(
        f"Generated {len(frame)} journeys "
        f"(late rate {frame['is_late'].mean():.2%}) -> {path}"
    )
    typer.echo(f"Splits: {frame['data_split'].value_counts().to_dict()}")


@ml_app.command("train")
def ml_train(
    rows: int = typer.Option(config.ML_HISTORY_ROWS),
    seed: int = typer.Option(config.ML_RANDOM_SEED),
    regenerate: bool = typer.Option(False, "--regenerate", help="Rebuild the dataset first."),
    no_register: bool = typer.Option(False, "--no-register", help="Skip MLflow registry."),
) -> None:
    """Train Logistic Regression, Random Forest and XGBoost; register the champion."""
    from .ml.models.train import train_models

    metadata = train_models(
        n_rows=rows,
        seed=seed,
        regenerate=regenerate,
        register=not no_register,
    )
    typer.echo(json.dumps(
        {
            "best_model": metadata["best_model"],
            "version": metadata["version"],
            "threshold": metadata["threshold"],
            "validation": metadata["validation"],
            "test": metadata["test"],
        },
        indent=2,
    ))


@ml_app.command("evaluate")
def ml_evaluate() -> None:
    """Evaluate the champion on the future test split and list experiments."""
    from .ml.models.evaluate import compare_experiments, evaluate_best

    result = evaluate_best()
    typer.echo(json.dumps(result, indent=2, default=str))
    typer.echo("\nMLflow experiments (ROC-AUC desc):")
    for run in compare_experiments(limit=10):
        name = run.get("tags.mlflow.runName", run.get("run_id"))
        auc = run.get("metrics.roc_auc")
        typer.echo(f"  {name:<24} ROC-AUC={auc}")


@ml_app.command("score")
def ml_score(
    run_pipeline_first: bool = typer.Option(
        True,
        "--pipeline/--no-pipeline",
        help="Refresh Bronze/Silver/Gold before scoring.",
    ),
) -> None:
    """Score current Gold shipments and persist the predictions."""
    from .ml.models.predict import score_gold_shipments

    connection = db.connect()
    try:
        pipeline.ensure_ready(connection)
        if run_pipeline_first:
            pipeline.run_all(connection)
        result = score_gold_shipments(connection)
    finally:
        connection.close()
    typer.echo(
        f"Scored {result['scored']} shipment(s): "
        f"{result['summary'].get('predicted_late', 0)} predicted late, "
        f"average probability {result['summary'].get('average_probability', 0):.2%}."
    )
    for item in result["predictions"]:
        flag = "LATE" if item["predicted_late"] else "on-time"
        typer.echo(
            f"  {item['shipment_id']:<10} p={item['delay_probability']:.4f}  {flag}"
        )


@ml_app.command("status")
def ml_status() -> None:
    """Show the MLflow champion, metadata and stored predictions."""
    from .ml.tracking import mlflow_manager

    connection = db.connect()
    try:
        summary = ml_store.prediction_summary(connection)
    finally:
        connection.close()
    typer.echo(f"Experiment: {config.MLFLOW_EXPERIMENT}")
    typer.echo(f"Registered model: {config.MLFLOW_REGISTERED_MODEL}")
    typer.echo(f"Tracking URI: {config.MLFLOW_TRACKING_URI}")
    try:
        metadata = mlflow_manager.read_metadata()
    except FileNotFoundError:
        typer.echo("Local metadata: missing (run ml train)")
    else:
        typer.echo(
            f"Champion: {metadata.get('best_model')} v{metadata.get('version')} "
            f"threshold={metadata.get('threshold')}"
        )
        typer.echo(f"Test ROC-AUC: {metadata.get('test', {}).get('roc_auc')}")
    typer.echo(json.dumps(summary, indent=2, default=str))


# ------------------------------------------------------------------------- Streaming
@streaming_app.command("topics")
def streaming_topics() -> None:
    """Show Kafka topics and client settings used by the streaming stack."""
    from .streaming.kafka_config import settings

    typer.echo(json.dumps(settings().as_dict(), indent=2))


@streaming_app.command("templates")
def streaming_templates() -> None:
    """List the Flink SQL templates (Python never hides the SQL)."""
    from .streaming.flink_sql import list_templates

    for path in list_templates():
        typer.echo(path.relative_to(config.ROOT))


@streaming_app.command("render")
def streaming_render(
    name: str = typer.Argument(..., help="Template path relative to sql/, e.g. bronze/01_bronze_cdc.sql."),
    out: Optional[Path] = typer.Option(None, "--out", help="Write the rendered SQL to a file."),
) -> None:
    """Render a Flink SQL template with the deployment variables."""
    from .streaming.flink_sql import render_template, sql_root

    path = sql_root() / name
    if not path.is_file():
        raise typer.BadParameter(f"template not found: {path}")
    rendered = render_template(path)
    if out:
        Path(out).parent.mkdir(parents=True, exist_ok=True)
        Path(out).write_text(rendered, encoding="utf-8")
        typer.echo(f"Rendered {path.name} -> {out}")
    else:
        typer.echo(rendered)


@streaming_app.command("debezium-register")
def streaming_debezium_register(
    url: str = typer.Option("http://localhost:8083", help="Debezium Connect REST URL."),
    config_path: str = typer.Option(
        "connectors/debezium/postgres-connector.json",
        help="Connector JSON file.",
    ),
) -> None:
    """Create/update the PostgreSQL Debezium connector."""
    from .streaming import debezium_client

    typer.echo(json.dumps(debezium_client.register(url, config_path), indent=2))


@streaming_app.command("debezium-status")
def streaming_debezium_status(
    url: str = typer.Option("http://localhost:8083", help="Debezium Connect REST URL."),
) -> None:
    """Show the Debezium connector and task states."""
    from .streaming import debezium_client

    typer.echo(json.dumps(debezium_client.connector_status(url), indent=2))


@streaming_app.command("kafka-verify")
def streaming_kafka_verify(
    bootstrap: Optional[str] = typer.Option(None, help="Kafka bootstrap servers."),
) -> None:
    """Check that the CDC topics exist and contain messages."""
    from .streaming import kafka_admin

    result = kafka_admin.verify(bootstrap)
    typer.echo(json.dumps(result, indent=2))
    if result["missing_topics"] or result["total_events"] == 0:
        raise typer.Exit(code=1)


@flink_app.command("submit")
def flink_submit(
    all_jobs: bool = typer.Option(False, "--all", help="Submit all streaming jobs."),
    job: Optional[list[str]] = typer.Option(None, "--job", help="Specific job key."),
    include_batch: bool = typer.Option(False, "--include-batch", help="Also run Gold batches."),
    wait: bool = typer.Option(False, "--wait", help="Wait for the jobs to be RUNNING."),
) -> None:
    """Submit the real Flink SQL jobs through the SQL Gateway."""
    from .streaming import flink_submitter

    keys = list(job or [])
    if all_jobs:
        keys = list(flink_submitter.STREAMING_KEYS)
    if include_batch:
        keys.extend(flink_submitter.BATCH_KEYS)
    if not keys:
        raise typer.BadParameter("Use --all or --job <key>.")
    result = flink_submitter.submit_many(keys)
    typer.echo(json.dumps(result, indent=2, default=str))
    if wait:
        names = [
            name
            for key in keys
            if flink_submitter.definition(key).streaming
            for name in flink_submitter.definition(key).job_names
        ]
        typer.echo(json.dumps(flink_submitter.wait_for_jobs(names), indent=2))


@flink_app.command("status")
def flink_status() -> None:
    """Show the jobs visible in the Flink UI."""
    from .streaming import job_manager

    typer.echo(json.dumps(job_manager.status(), indent=2))


@flink_app.command("ensure")
def flink_ensure() -> None:
    """Submit any missing streaming job (idempotent)."""
    from .streaming import job_manager

    typer.echo(json.dumps(job_manager.ensure_streaming(), indent=2, default=str))


@flink_app.command("batch")
def flink_batch() -> None:
    """Run the Gold batch jobs once."""
    from .streaming import job_manager

    typer.echo(json.dumps(job_manager.run_batch(), indent=2, default=str))


@flink_app.command("supervise")
def flink_supervise(
    interval: float = typer.Option(30.0, help="Health-check interval in seconds."),
    batch_interval: float = typer.Option(120.0, help="Gold batch interval in seconds."),
) -> None:
    """Keep streaming jobs alive and refresh the Gold batches."""
    from .streaming import job_manager

    job_manager.supervise(interval=interval, batch_interval=batch_interval)


@flink_app.command("cancel")
def flink_cancel(
    job_id: str = typer.Argument(..., help="Flink job id."),
) -> None:
    """Cancel a Flink job by id."""
    from .streaming.flink_client import FlinkRestClient

    typer.echo(json.dumps(FlinkRestClient().cancel(job_id), indent=2))


# ---------------------------------------------------------------------------- Docker
def _compose(args: list[str]) -> int:
    return _run(["docker", "compose", *args], cwd=config.ROOT)


@docker_app.command("up")
def docker_up(
    profile: Optional[list[str]] = typer.Option(
        None,
        "--profile",
        help="Compose profile(s): core, ml, observability, full.",
    ),
) -> None:
    """Start the Docker Compose stack (detached)."""
    command = ["up", "-d", "--remove-orphans"]
    for item in profile or []:
        command[0:0] = ["--profile", item]
    raise typer.Exit(code=_compose(command))


# Groups of services that are expected to run together.  Docker Desktop on a
# 16 GB laptop only gets ~8 GB by default, so starting the 38 services of the
# ``full`` profile freezes the engine.  ``docker stack <group>`` stops the
# other groups first, which keeps the memory footprint predictable.
_STACK_GROUPS: dict[str, tuple[str, ...]] = {
    "ml": (
        "postgres",
        "rustfs",
        "storage-init",
        "iceberg-rest",
        "trino",
        "mlflow",
        "airflow",
        "api",
        "dashboard",
    ),
    "core": (
        "postgres",
        "rustfs",
        "storage-init",
        "iceberg-rest",
        "kafka",
        "kafka-init",
        "kafka-ui",
        "debezium",
        "debezium-init",
        "flink-permissions",
        "flink-jobmanager",
        "flink-taskmanager",
        "flink-sql-gateway",
        "flink-supervisor",
        "generator",
        "trino",
    ),
    "bi": ("postgres", "rustfs", "storage-init", "iceberg-rest", "trino", "superset"),
    "observability": ("prometheus", "grafana"),
}
_STACK_PROFILES: dict[str, str] = {
    "ml": "ml",
    "core": "core",
    "bi": "core",
    "observability": "observability",
}


@docker_app.command("stack")
def docker_stack(
    group: str = typer.Argument(
        ...,
        help="Service group to run: ml, core, bi or observability.",
    ),
    build: bool = typer.Option(False, "--build", help="Rebuild images first."),
    keep_others: bool = typer.Option(
        False,
        "--keep-others",
        help="Do not stop the services of the other groups.",
    ),
) -> None:
    """Start one group of services and stop the conflicting ones.

    Use ``ml`` for Airflow / MLflow / API / dashboard, ``core`` for
    PostgreSQL -> Kafka -> Flink -> Iceberg -> Trino, ``bi`` for Superset and
    ``observability`` for Grafana / Prometheus.  This avoids the 38-container
    ``full`` profile that saturates Docker Desktop's memory.
    """
    if group not in _STACK_GROUPS:
        typer.echo(
            f"unknown group '{group}'. Choose one of: {', '.join(_STACK_GROUPS)}"
        )
        raise typer.Exit(code=2)

    selected = set(_STACK_GROUPS[group])
    everything = {name for services in _STACK_GROUPS.values() for name in services}
    others = sorted(everything - selected)

    if not keep_others and others:
        typer.echo(f"stopping other groups: {' '.join(others)}")
        _compose(["--profile", "full", "stop", *others])

    command = ["--profile", _STACK_PROFILES[group], "up", "-d", "--remove-orphans"]
    if build:
        command.append("--build")
    command.extend(_STACK_GROUPS[group])
    typer.echo(f"starting group '{group}': {' '.join(_STACK_GROUPS[group])}")
    raise typer.Exit(code=_compose(command))


@docker_app.command("down")
def docker_down(
    volumes: bool = typer.Option(False, "--volumes", help="Remove named volumes."),
) -> None:
    """Stop the Docker Compose stack."""
    command = ["down", "--remove-orphans"]
    if volumes:
        command.append("--volumes")
    raise typer.Exit(code=_compose(command))


@docker_app.command("ps")
def docker_ps() -> None:
    """List Compose services."""
    raise typer.Exit(code=_compose(["ps"]))


@docker_app.command("config")
def docker_config() -> None:
    """Validate the Compose file."""
    raise typer.Exit(code=_compose(["config", "--quiet"]))


@docker_app.command("logs")
def docker_logs(
    service: Optional[str] = typer.Argument(None),
    tail: int = typer.Option(100, "--tail"),
) -> None:
    """Follow service logs."""
    command = ["logs", "-f", "--tail", str(tail)]
    if service:
        command.append(service)
    raise typer.Exit(code=_compose(command))


# ------------------------------------------------------------------------ PostgreSQL
@postgres_app.command("init")
def postgres_init(
    orders: int = typer.Option(500, help="Number of historical orders to seed."),
    seed: int = typer.Option(7, help="Deterministic seed for the initial dataset."),
) -> None:
    """Create the stable PostgreSQL reference data and historical orders."""
    from .ingestion import postgres_generator

    connection = postgres_generator.connect()
    try:
        counts = postgres_generator.seed_initial(connection, orders=orders, seed=seed)
        typer.echo(json.dumps(counts, indent=2))
        typer.echo(json.dumps(postgres_generator.status(connection), indent=2))
    finally:
        connection.close()


@postgres_app.command("repair-deliveries")
def postgres_repair_deliveries() -> None:
    """Fix shipments marked delivered before their promised date.

    The repair is deterministic and idempotent; it moves the promise back to a
    realistic value derived from the actual delivery time.
    """
    from .ingestion import postgres_generator

    connection = postgres_generator.connect()
    try:
        result = postgres_generator.repair_premature_deliveries(connection)
        typer.echo(json.dumps(result, indent=2))
        typer.echo(json.dumps(postgres_generator.status(connection), indent=2))
    finally:
        connection.close()


@postgres_app.command("batch")
def postgres_batch(
    batches: int = typer.Option(1, help="Number of micro-batches to run."),
    interval: float = typer.Option(5.0, help="Seconds between micro-batches."),
) -> None:
    """Write one or more committed micro-batches (orders, stock, tracking, deletes)."""
    from .ingestion import postgres_generator

    connection = postgres_generator.connect()
    try:
        for batch in range(1, batches + 1):
            counts = postgres_generator.run_batch(connection, batch_number=batch)
            typer.echo(f"batch {batch}: {json.dumps(counts)}")
            if batch < batches:
                time.sleep(interval)
    finally:
        connection.close()


@postgres_app.command("stream")
def postgres_stream(
    interval: float = typer.Option(5.0, help="Seconds between micro-batches."),
    once: bool = typer.Option(False, "--once", help="Run a single batch and exit."),
) -> None:
    """Continuously modify PostgreSQL so Debezium has a real CDC stream."""
    from .ingestion import postgres_generator

    postgres_generator.stream(interval_seconds=interval, once=once)


@postgres_app.command("status")
def postgres_status() -> None:
    """Show row counts of the seven operational tables."""
    from .ingestion import postgres_generator

    connection = postgres_generator.connect()
    try:
        typer.echo(json.dumps(postgres_generator.status(connection), indent=2))
    finally:
        connection.close()


# ------------------------------------------------------------------------------- main
def main(argv: Optional[list[str]] = None) -> int:
    """Entry point used by ``atlasflow.py``, ``python -m atlasflow`` and the script."""
    _configure_console()
    try:
        app(args=list(argv) if argv is not None else None, standalone_mode=False)
    except click.exceptions.Exit as exc:
        return int(exc.exit_code)
    except click.exceptions.Abort:
        typer.echo("\nInterrupted.")
        return 130
    except click.ClickException as exc:
        exc.show()
        return int(exc.exit_code or 1)
    except KeyboardInterrupt:
        typer.echo("\nInterrupted.")
        return 130
    except Exception as exc:  # noqa: BLE001
        typer.echo(f"ERROR: {exc}")
        logging.getLogger("atlasflow").exception("Command failed")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
