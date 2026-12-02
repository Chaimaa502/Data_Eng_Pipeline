from __future__ import annotations

import json
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from atlasflow.ml.features.engineering import FEATURE_COLUMNS
from atlasflow.orchestration import datasets, predictions, quality
from atlasflow.orchestration.checks import OrchestrationError
from atlasflow.orchestration.trino import TrinoClient, TrinoError


class _TrinoHandler(BaseHTTPRequestHandler):
    pages: list[dict] = []
    received: list[str] = []

    def log_message(self, *args) -> None:  # silence the test server
        return

    def _send(self, payload: dict) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # noqa: N802 - http.server API
        length = int(self.headers.get("Content-Length", 0))
        self.received.append(self.rfile.read(length).decode("utf-8"))
        self._send(self.pages[0])

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        self._send(self.pages[1])


class TrinoClientTest(unittest.TestCase):
    def setUp(self) -> None:
        _TrinoHandler.pages = [
            {
                "id": "q1",
                "columns": [{"name": "shipment_id"}, {"name": "is_late"}],
                "data": [["SHP-1", True]],
                "nextUri": "http://127.0.0.1:PORT/v1/statement/q1/2",
            },
            {
                "id": "q1",
                "columns": [{"name": "shipment_id"}, {"name": "is_late"}],
                "data": [["SHP-2", False]],
            },
        ]
        self.server = HTTPServer(("127.0.0.1", 0), _TrinoHandler)
        port = self.server.server_address[1]
        _TrinoHandler.pages[0]["nextUri"] = (
            f"http://127.0.0.1:{port}/v1/statement/q1/2"
        )
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.client = TrinoClient(base_url=f"http://127.0.0.1:{port}")

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def test_paginates_and_returns_dicts(self) -> None:
        rows = self.client.query("SELECT 1")
        self.assertEqual(
            rows,
            [
                {"shipment_id": "SHP-1", "is_late": True},
                {"shipment_id": "SHP-2", "is_late": False},
            ],
        )
        self.assertEqual(_TrinoHandler.received, ["SELECT 1"])

    def test_trino_error_is_raised(self) -> None:
        _TrinoHandler.pages[0] = {
            "id": "q2",
            "error": {"errorName": "SYNTAX_ERROR", "message": "bad sql"},
        }
        with self.assertRaises(TrinoError) as caught:
            self.client.query("BAD SQL")
        self.assertIn("SYNTAX_ERROR", str(caught.exception))


class GoldDatasetTest(unittest.TestCase):
    def test_training_sql_reads_gold_and_orders(self) -> None:
        sql = datasets.training_sql()
        self.assertIn("iceberg.gold.shipment_control_tower", sql)
        self.assertIn("iceberg.silver.orders_current", sql)
        self.assertIn("iceberg.silver.tracking_events_current", sql)
        self.assertIn("g.actual_delivery_at", sql)

    def test_features_never_contain_actual_delivery(self) -> None:
        self.assertNotIn("actual_delivery_at", FEATURE_COLUMNS)
        self.assertNotIn("is_late", FEATURE_COLUMNS)
        self.assertIn("shipment_status", FEATURE_COLUMNS)

    def test_history_columns_contract(self) -> None:
        self.assertEqual(len(datasets.HISTORY_COLUMNS), 18)
        self.assertIn("actual_delivery_at", datasets.HISTORY_COLUMNS)
        self.assertIn("is_late", datasets.HISTORY_COLUMNS)

    def test_quality_gate_raises_on_failure(self) -> None:
        with self.assertRaises(OrchestrationError):
            quality.require_quality(
                [{"name": "gold_rows", "value": 0, "ok": False, "detail": "empty"}]
            )
        self.assertTrue(
            quality.require_quality(
                [{"name": "gold_rows", "value": 1, "ok": True, "detail": "ok"}]
            )["ok"]
        )


class PredictionPersistenceTest(unittest.TestCase):
    def test_literal_escapes_quotes(self) -> None:
        self.assertEqual(predictions._literal("O'Hare"), "'O''Hare'")
        self.assertEqual(predictions._literal(True), "TRUE")
        self.assertEqual(predictions._literal(None), "NULL")

    def test_risk_levels(self) -> None:
        self.assertEqual(predictions.risk_level(0.8, 1), "HIGH")
        self.assertEqual(predictions.risk_level(0.45, 0), "MEDIUM")
        self.assertEqual(predictions.risk_level(0.1, 0), "LOW")

    def test_payloads_have_iceberg_columns(self) -> None:
        import pandas as pd

        class FakePredictor:
            threshold = 0.5
            model_name = "fake"
            model_version = "1"
            run_id = "run-1"

            def predict_frame(self, frame):
                return [
                    {
                        "delay_probability": 0.72,
                        "predicted_late": 1,
                        "threshold": 0.5,
                        "model_name": self.model_name,
                        "model_version": self.model_version,
                        "run_id": self.run_id,
                    }
                ]

        frame = pd.DataFrame(
            [
                {
                    "shipment_id": "SHP-1",
                    "carrier_id": "CARR-001",
                    "service_level": "express",
                    "destination_country": "FR",
                    "order_quantity": 10,
                    "available_inventory": 5,
                    "current_delay_minutes": 15,
                    "active_disruption": 0,
                    "disruption_severity": "none",
                    "shipment_status": "in_transit",
                    "order_created_at": "2026-01-01T00:00:00Z",
                    "promised_delivery_at": "2026-01-05T00:00:00Z",
                }
            ]
        )
        payloads = predictions.build_payloads(frame, FakePredictor())
        self.assertEqual(len(payloads), 1)
        row = payloads[0]
        for column in predictions.INSERT_COLUMNS:
            self.assertIn(column, row)
        self.assertEqual(row["risk_level"], "HIGH")
        self.assertTrue(row["predicted_late"])


if __name__ == "__main__":
    unittest.main()
