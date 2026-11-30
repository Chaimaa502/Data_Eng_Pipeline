from __future__ import annotations

import random
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from atlasflow import db
from atlasflow.analytics import report, templates, web
from atlasflow.ingestion import cdc, generator
from atlasflow.lakehouse import gold, pipeline, silver, verify


class AtlasFlowPipelineTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp.name) / "atlasflow_test.db"
        self.connection = db.connect(self.db_path)
        db.init_db(self.connection)

    def tearDown(self) -> None:
        self.connection.close()
        self.temp.cleanup()

    def _run(self) -> None:
        pipeline.run_all(self.connection)

    def _shipment(self, shipment_id: str) -> dict:
        row = self.connection.execute(
            "SELECT * FROM gold_shipment_control_tower WHERE shipment_id = ?",
            (shipment_id,),
        ).fetchone()
        self.assertIsNotNone(row, f"missing gold row for {shipment_id}")
        return dict(row)

    def test_initial_snapshot_and_gold(self) -> None:
        self.assertEqual(db.count(self.connection, "customers"), 6)
        self.assertEqual(db.count(self.connection, "orders"), 8)
        self.assertEqual(db.count(self.connection, "inventory_balances"), 8)
        self.assertEqual(db.count(self.connection, "carriers"), 4)
        self.assertEqual(db.count(self.connection, "shipments"), 8)
        self.assertEqual(cdc.pending_count(self.connection), 34)
        self.assertEqual(cdc.trigger_count(self.connection), 21)

        self._run()

        self.assertEqual(cdc.pending_count(self.connection), 0)
        self.assertEqual(cdc.count(self.connection), 34)
        self.assertEqual(silver.count(self.connection), 34)
        self.assertEqual(gold.count(self.connection), 8)

    def test_risk_priority(self) -> None:
        self._run()
        self.assertEqual(self._shipment("SHP-002")["risk_level"], "HIGH")
        self.assertIn("delay", self._shipment("SHP-002")["primary_risk_reason"].lower())
        self.assertEqual(self._shipment("SHP-004")["risk_level"], "LOW")
        self.assertEqual(self._shipment("SHP-007")["risk_level"], "WATCH")
        self.assertEqual(self._shipment("SHP-001")["risk_level"], "HIGH")
        self.assertEqual(self._shipment("SHP-001")["inventory_shortage_flag"], 1)

    def test_classify_function(self) -> None:
        self.assertEqual(gold.classify("delayed", None, 0, 100, 10)[0], "HIGH")
        self.assertEqual(gold.classify("delivered", None, 0, 100, 10)[0], "LOW")
        self.assertEqual(gold.classify("in_transit", "delay", 0, 100, 10)[0], "MEDIUM")
        self.assertEqual(gold.classify("in_transit", "in_transit", 0, 100, 10)[0], "WATCH")
        self.assertEqual(gold.classify("in_transit", "in_transit", 1, 100, 10)[0], "HIGH")
        self.assertEqual(gold.classify("in_transit", None, 0, 5, 10)[0], "HIGH")
        self.assertEqual(gold.classify("delivered", "exception", 0, 100, 10)[0], "HIGH")

    def test_baseline_generation(self) -> None:
        self._run()
        before_silver = silver.count(self.connection)
        tracking, disruptions, _ = generator.execute_once(
            self.connection, "baseline", 12, random.Random(7)
        )
        self.assertEqual(tracking, 12)
        self.assertEqual(disruptions, 0)
        self._run()
        self.assertGreater(silver.count(self.connection), before_silver)
        self.assertEqual(gold.count(self.connection), 8)
        self.assertEqual(db.count(self.connection, "tracking_events"), 12)

    def test_fault_bundle_is_repeatable(self) -> None:
        self._run()
        generator.execute_once(self.connection, "fault-bundle", 1, random.Random(1))
        self._run()

        shipment = self._shipment("SHP-008")
        self.assertEqual(shipment["risk_level"], "HIGH")
        self.assertEqual(shipment["latest_tracking_event_type"], "exception")
        self.assertEqual(shipment["tracking_delay_minutes"], 180)
        self.assertEqual(shipment["active_disruption_count"], 1)
        self.assertIn("delay", shipment["primary_risk_reason"].lower())

        generator.execute_once(self.connection, "fault-bundle", 1, random.Random(1))
        self._run()
        self.assertEqual(self._shipment("SHP-008")["active_disruption_count"], 1)
        active = self.connection.execute(
            """SELECT COUNT(*) FROM disruptions
               WHERE shipment_id = 'SHP-008' AND active = 1
                 AND disruption_type = 'port_congestion'"""
        ).fetchone()[0]
        self.assertEqual(active, 1)

    def test_pipeline_is_idempotent(self) -> None:
        self._run()
        counts = (
            cdc.count(self.connection),
            silver.count(self.connection),
            gold.count(self.connection),
        )
        pipeline.run_all(self.connection)
        self.assertEqual(
            counts,
            (
                cdc.count(self.connection),
                silver.count(self.connection),
                gold.count(self.connection),
            ),
        )

    def test_dashboard_and_report(self) -> None:
        self._run()
        data = web.build_dashboard_data(self.connection)
        html = templates.render_dashboard(data)
        self.assertIn("AtlasFlow", html)
        self.assertIn("File d'attention", html)
        self.assertEqual(data["summary"]["total_shipments"], 8)

        output = Path(self.temp.name) / "report.md"
        path = report.write_report(self.connection, output)
        self.assertTrue(path.is_file())
        content = path.read_text(encoding="utf-8")
        self.assertIn("AtlasFlow", content)
        self.assertIn("SHP-002", content)

    def test_verify_contract(self) -> None:
        self._run()
        results = verify.run_checks(self.connection, quiet=True)
        failures = [item for item in results if not item["ok"]]
        self.assertEqual(failures, [])


if __name__ == "__main__":
    unittest.main()
