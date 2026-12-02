from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from atlasflow import db
from atlasflow.ml import store as ml_store
from atlasflow.ml.data.build_dataset import (
    generate_delivery_history,
    split_frames,
    stratified_split,
    temporal_split,
)
from atlasflow.ml.features.engineering import (
    FEATURE_COLUMNS,
    build_model_pipeline,
    split_xy,
)
from atlasflow.ml.quality.validate import validate_history
from atlasflow.ml.tracking import mlflow_manager
from atlasflow.serving.api.schemas import ShipmentFeatures


class DeliveryDatasetTest(unittest.TestCase):
    def setUp(self) -> None:
        self.frame = generate_delivery_history(n_rows=600, seed=11)

    def test_temporal_split_is_chronological(self) -> None:
        frame = temporal_split(self.frame)
        train, validation, test = split_frames(frame)
        self.assertEqual(len(train), 420)
        self.assertEqual(len(validation), 90)
        self.assertEqual(len(test), 90)
        self.assertLessEqual(
            train["promised_delivery_at"].max(),
            validation["promised_delivery_at"].min(),
        )
        self.assertLessEqual(
            validation["promised_delivery_at"].max(),
            test["promised_delivery_at"].min(),
        )

    def test_stratified_split_keeps_both_classes(self) -> None:
        frame = stratified_split(self.frame)
        train, validation, test = split_frames(frame)
        self.assertEqual(len(train) + len(validation) + len(test), len(self.frame))
        for name, subset in (
            ("train", train),
            ("validation", validation),
            ("test", test),
        ):
            with self.subTest(split=name):
                self.assertEqual(set(subset["is_late"].unique()), {0, 1})
                self.assertAlmostEqual(
                    subset["is_late"].mean(),
                    self.frame["is_late"].mean(),
                    delta=0.05,
                )

    def test_label_matches_dates(self) -> None:
        expected = (
            self.frame["actual_delivery_at"] > self.frame["promised_delivery_at"]
        ).astype(int)
        self.assertTrue((expected == self.frame["is_late"]).all())
        self.assertGreater(self.frame["is_late"].mean(), 0.15)
        self.assertLess(self.frame["is_late"].mean(), 0.65)

    def test_pandera_schema_passes(self) -> None:
        result = validate_history(self.frame)
        self.assertTrue(result.valid, result.errors)
        self.assertEqual(result.split_counts["train"], 420)

    def test_no_target_or_actual_delivery_leakage(self) -> None:
        self.assertNotIn("is_late", FEATURE_COLUMNS)
        self.assertNotIn("actual_delivery_at", FEATURE_COLUMNS)
        self.assertNotIn("promised_delivery_at", FEATURE_COLUMNS)

    def test_api_contract_rejects_actual_delivery(self) -> None:
        with self.assertRaises(Exception):
            ShipmentFeatures(
                carrier_id="CARR-001",
                actual_delivery_at="2026-01-01T00:00:00Z",
            )

    def test_pipeline_can_be_fitted_and_scored(self) -> None:
        train, _, test = split_frames(self.frame)
        x_train, y_train = split_xy(train)
        x_test, _ = split_xy(test)
        from sklearn.linear_model import LogisticRegression

        pipeline = build_model_pipeline(
            LogisticRegression(max_iter=500, class_weight="balanced")
        )
        pipeline.fit(x_train, y_train)
        probabilities = pipeline.predict_proba(x_test)[:, 1]
        self.assertEqual(len(probabilities), len(test))
        self.assertTrue(((probabilities >= 0) & (probabilities <= 1)).all())


class PredictionStoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.connection = db.connect(Path(self.temp.name) / "store.db")
        db.init_db(self.connection)

    def tearDown(self) -> None:
        self.connection.close()
        self.temp.cleanup()

    def test_save_and_read_latest_predictions(self) -> None:
        saved = ml_store.save_predictions(
            self.connection,
            [
                {
                    "shipment_id": "SHP-001",
                    "delay_probability": 0.2,
                    "predicted_late": 0,
                    "threshold": 0.5,
                    "model_name": "test",
                    "model_version": "1",
                    "features_json": {"shipment_id": "SHP-001"},
                },
                {
                    "shipment_id": "SHP-001",
                    "delay_probability": 0.8,
                    "predicted_late": 1,
                    "threshold": 0.5,
                    "model_name": "test",
                    "model_version": "1",
                },
            ],
        )
        self.assertEqual(saved, 2)
        latest = ml_store.latest_by_shipment(self.connection)
        self.assertEqual(latest["SHP-001"]["delay_probability"], 0.8)
        summary = ml_store.prediction_summary(self.connection)
        self.assertTrue(summary["ml_available"])
        self.assertEqual(summary["predicted_late"], 1)


class MetadataTest(unittest.TestCase):
    def test_metadata_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "metadata.json"
            mlflow_manager.write_metadata({"best_model": "xgb", "version": "3"}, path)
            self.assertEqual(
                mlflow_manager.read_metadata(path),
                {"best_model": "xgb", "version": "3"},
            )


if __name__ == "__main__":
    unittest.main()
