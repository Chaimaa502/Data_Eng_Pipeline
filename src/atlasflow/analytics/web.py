"""Pure-Python web dashboard and JSON API.

Replaces Superset, Trino, Flink UI, Kafka UI, Prometheus, and Grafana with one
standard-library HTTP server.  The dashboard is always server-rendered, so an
empty database produces an explicit empty state rather than a white page.
"""
from __future__ import annotations

import csv
import io
import json
import logging
import sqlite3
import traceback
import urllib.parse
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .. import config, db
from ..ingestion import cdc, generator
from ..lakehouse import gold, pipeline, silver
from ..ml import store as ml_store
from . import metrics, templates

LOGGER = logging.getLogger("atlasflow.web")


def _as_params(query: dict[str, list[str]]) -> dict[str, str]:
    return {key: values[0] for key, values in query.items() if values}


def _filter_rows(rows: list[dict], params: dict[str, str]) -> list[dict]:
    risk = (params.get("risk") or "").strip().upper()
    carrier = (params.get("carrier") or "").strip()
    region = (params.get("region") or "").strip()
    filtered = []
    for row in rows:
        if risk and (row["risk_level"] or "").upper() != risk:
            continue
        if carrier and (row["carrier_name"] or "") != carrier:
            continue
        if region and (row["warehouse_region"] or "") != region:
            continue
        filtered.append(row)
    return filtered


def build_dashboard_data(
    connection: sqlite3.Connection,
    params: dict[str, str] | None = None,
) -> dict[str, Any]:
    params = params or {}
    all_rows = gold.all_rows(connection)
    summary = gold.summary(connection)
    filtered_rows = _filter_rows(all_rows, params)

    predictions = ml_store.latest_by_shipment(connection)
    ml_summary = ml_store.prediction_summary(connection)
    for row in all_rows:
        prediction = predictions.get(row["shipment_id"])
        if prediction:
            probability = float(prediction["delay_probability"])
            row["ml_probability"] = round(probability, 4)
            row["ml_predicted_late"] = int(prediction["predicted_late"])
            row["ml_model_version"] = prediction.get("model_version")
            row["ml_scored_at"] = prediction.get("predicted_at")
            if prediction["predicted_late"]:
                row["ml_risk"] = "LATE"
            elif probability >= 0.40:
                row["ml_risk"] = "WATCH"
            else:
                row["ml_risk"] = "LOW"
        else:
            row["ml_probability"] = None
            row["ml_predicted_late"] = None
            row["ml_risk"] = None

    risk = [
        {
            "level": level,
            "count": summary["by_risk"].get(level, 0),
            "color": config.RISK_COLORS[level],
        }
        for level in config.RISK_LEVELS
    ]

    carrier_counts: dict[str, int] = {}
    for row in all_rows:
        if row["risk_level"] == "HIGH":
            name = row["carrier_name"] or "Non affecté"
            carrier_counts[name] = carrier_counts.get(name, 0) + 1
    carriers = [
        {"carrier_name": name, "count": count}
        for name, count in sorted(
            carrier_counts.items(), key=lambda item: (-item[1], item[0])
        )
    ]

    region_counts: dict[str, int] = {}
    for row in all_rows:
        if row["inventory_shortage_flag"]:
            region = row["warehouse_region"] or "Non affecté"
            region_counts[region] = region_counts.get(region, 0) + 1
    regions = [
        {"warehouse_region": name, "count": count}
        for name, count in sorted(
            region_counts.items(), key=lambda item: (-item[1], item[0])
        )
    ]

    return {
        "summary": summary,
        "risk": risk,
        "carriers": carriers,
        "regions": regions,
        "ml_summary": ml_summary,
        "rows": filtered_rows[:80],
        "events": silver.recent_changes(connection, limit=8),
        "status": pipeline.status(connection),
        "filters": {
            "risk": (params.get("risk") or "").upper(),
            "carrier": params.get("carrier") or "",
            "region": params.get("region") or "",
        },
        "options": {
            "carriers": sorted(
                {row["carrier_name"] for row in all_rows if row["carrier_name"]}
            ),
            "regions": sorted(
                {row["warehouse_region"] for row in all_rows if row["warehouse_region"]}
            ),
        },
        "flash": params.get("msg") or "",
    }


def build_observability_data(connection: sqlite3.Connection) -> dict[str, Any]:
    status = pipeline.status(connection)
    row = connection.execute(
        "SELECT value FROM pipeline_state WHERE key = 'connector_config'"
    ).fetchone()
    connector_json = row["value"] if row else json.dumps(cdc.connector_config(), indent=2)
    failures = int(
        db.scalar(connection, "SELECT COUNT(*) FROM pipeline_runs WHERE status = 'FAILED'")
        or 0
    )
    return {
        "status": status,
        "metrics": metrics.snapshot(connection),
        "topics": cdc.topic_summary(connection),
        "connector_json": connector_json,
        "failures": failures,
    }


class AtlasFlowHandler(BaseHTTPRequestHandler):
    server_version = "AtlasFlow/2.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
        LOGGER.info("%s - %s", self.address_string(), fmt % args)

    # ------------------------------------------------------------------ HTTP
    def do_GET(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        params = _as_params(urllib.parse.parse_qs(parsed.query))

        try:
            if path == "/":
                connection = db.connect()
                try:
                    data = build_dashboard_data(connection, params)
                    self._send_html(200, templates.render_dashboard(data))
                finally:
                    connection.close()
                return
            if path == "/observability":
                connection = db.connect()
                try:
                    data = build_observability_data(connection)
                    self._send_html(200, templates.render_observability(data))
                finally:
                    connection.close()
                return
            if path == "/docs":
                self._send_html(200, templates.render_docs())
                return
            if path == "/favicon.ico":
                self._send(204, b"", "image/x-icon")
                return

            connection = db.connect()
            try:
                if path == "/api/health":
                    self._api_health(connection)
                elif path == "/api/summary":
                    self._api_summary(connection)
                elif path == "/api/shipments":
                    self._api_shipments(connection, params)
                elif path == "/api/events":
                    self._api_events(connection, params)
                elif path == "/api/pipeline":
                    self._api_pipeline(connection)
                elif path == "/api/predictions":
                    self._api_predictions(connection)
                elif path == "/metrics":
                    self._send_text(200, metrics.prometheus_text(connection), "text/plain; version=0.0.4; charset=utf-8")
                elif path == "/export/shipments.csv":
                    self._export_csv(connection)
                else:
                    self._send_html(404, templates.render_not_found(path))
            finally:
                connection.close()
        except Exception as exc:  # keep a visible page instead of a blank 500
            LOGGER.exception("Request failed: %s", path)
            self._send_html(
                500,
                templates.render_error(
                    "Le dashboard a rencontré une erreur",
                    str(exc),
                    traceback.format_exc(limit=6),
                ),
            )

    def do_POST(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)

        try:
            message = self._run_action(path)
            self._redirect("/?" + urllib.parse.urlencode({"msg": message}))
        except Exception as exc:
            LOGGER.exception("Action failed: %s", path)
            self._redirect(
                "/?" + urllib.parse.urlencode({"msg": f"Erreur : {exc}"})
            )

    # --------------------------------------------------------------- routes
    def _run_action(self, path: str) -> str:
        if path == "/actions/refresh":
            connection = db.connect()
            try:
                result = pipeline.run_all(connection)
            finally:
                connection.close()
            return (
                "Pipeline exécuté : "
                + ", ".join(
                    f"{item['stage']} +{item['rows_out']}"
                    for item in result["stages"]
                )
            )
        if path == "/actions/baseline":
            generator.generate(
                scenario="baseline",
                count=4,
                seed_value=7,
                run_pipeline=True,
            )
            return "4 événements baseline générés et traités par le pipeline."
        if path == "/actions/fault":
            generator.generate(
                scenario="fault-bundle",
                run_pipeline=True,
            )
            return "Scénario incident SHP-008 rejoué : retard, exception et disruption active."
        raise ValueError(f"Action inconnue : {path}")

    def _api_health(self, connection: sqlite3.Connection) -> None:
        summary = gold.summary(connection)
        status = pipeline.status(connection)
        payload = {
            "ok": True,
            "app": config.APP_NAME,
            "edition": config.EDITION,
            "version": config.VERSION,
            "database": str(config.DB_PATH),
            "gold": summary,
            "ml": ml_store.prediction_summary(connection),
            "pipeline": {
                "connector_status": status["connector_status"],
                "pending_outbox": status["pending_outbox"],
                "bronze_rows": status["bronze_rows"],
                "silver_rows": status["silver_rows"],
                "gold_rows": status["gold_rows"],
                "trigger_count": status["trigger_count"],
                "last_gold_refresh": status["last_gold_refresh"],
            },
        }
        self._send_json(200, payload)

    def _api_summary(self, connection: sqlite3.Connection) -> None:
        summary = gold.summary(connection)
        status = pipeline.status(connection)
        self._send_json(
            200,
            {
                "summary": summary,
                "risk_levels": [
                    {
                        "level": level,
                        "count": summary["by_risk"].get(level, 0),
                        "color": config.RISK_COLORS[level],
                    }
                    for level in config.RISK_LEVELS
                ],
                "counts": {
                    "outbox_pending": status["pending_outbox"],
                    "bronze": status["bronze_rows"],
                    "silver": status["silver_rows"],
                    "gold": status["gold_rows"],
                },
                "refreshed_at": status["last_gold_refresh"],
            },
        )

    def _api_shipments(
        self, connection: sqlite3.Connection, params: dict[str, str]
    ) -> None:
        rows = _filter_rows(gold.all_rows(connection), params)
        self._send_json(
            200,
            {
                "count": len(rows),
                "filters": {
                    "risk": params.get("risk", ""),
                    "carrier": params.get("carrier", ""),
                    "region": params.get("region", ""),
                },
                "shipments": rows,
            },
        )

    def _api_events(
        self, connection: sqlite3.Connection, params: dict[str, str]
    ) -> None:
        try:
            limit = max(1, min(200, int(params.get("limit", "20"))))
        except ValueError:
            limit = 20
        changes = silver.recent_changes(connection, limit=limit)
        self._send_json(200, {"count": len(changes), "events": changes})

    def _api_pipeline(self, connection: sqlite3.Connection) -> None:
        status = pipeline.status(connection)
        status["topics"] = cdc.topic_summary(connection)
        self._send_json(200, status)

    def _api_predictions(self, connection: sqlite3.Connection) -> None:
        self._send_json(
            200,
            {
                "summary": ml_store.prediction_summary(connection),
                "predictions": ml_store.latest_predictions(connection),
            },
        )

    def _export_csv(self, connection: sqlite3.Connection) -> None:
        rows = gold.all_rows(connection)
        buffer = io.StringIO()
        fieldnames = list(gold.GOLD_COLUMNS)
        writer = csv.DictWriter(buffer, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
        self._send(
            200,
            buffer.getvalue().encode("utf-8-sig"),
            "text/csv; charset=utf-8",
            {"Content-Disposition": 'attachment; filename="atlasflow_shipments.csv"'},
        )

    # -------------------------------------------------------------- responses
    def _send(
        self,
        status: int,
        payload: bytes,
        content_type: str,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)

    def _send_html(self, status: int, body: str) -> None:
        self._send(status, body.encode("utf-8"), "text/html; charset=utf-8")

    def _send_text(self, status: int, body: str, content_type: str) -> None:
        self._send(status, body.encode("utf-8"), content_type)

    def _send_json(self, status: int, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False, indent=2, default=str)
        self._send(status, body.encode("utf-8"), "application/json; charset=utf-8")

    def _redirect(self, location: str) -> None:
        self._send(
            303,
            b"",
            "text/plain; charset=utf-8",
            {"Location": location},
        )


def serve(
    host: str | None = None,
    port: int | None = None,
    open_browser: bool = False,
) -> None:
    config.ensure_directories()
    connection = db.connect()
    try:
        pipeline.ensure_ready(connection)
    finally:
        connection.close()

    bind_host = host or config.HOST
    bind_port = port or config.PORT
    server = ThreadingHTTPServer((bind_host, bind_port), AtlasFlowHandler)
    url = f"http://{bind_host}:{bind_port}"
    print(f"AtlasFlow 2.0 is running at {url}")
    print("Press Ctrl+C to stop the server.")
    if open_browser:
        try:
            webbrowser.open(url)
        except Exception:
            pass
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping AtlasFlow.")
    finally:
        server.server_close()
