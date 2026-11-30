"""Feature engineering shared by training, evaluation and serving.

Only information available *before* delivery is used.  ``actual_delivery_at``
and ``is_late`` are deliberately excluded from the feature list.
"""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, TransformerMixin
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from ..data.build_dataset import SEVERITY_WEIGHT

TARGET = "is_late"

CATEGORICAL_FEATURES: tuple[str, ...] = (
    "carrier_id",
    "service_level",
    "destination_country",
    "shipment_status",
    "disruption_severity",
)

NUMERIC_FEATURES: tuple[str, ...] = (
    "order_quantity",
    "available_inventory",
    "current_delay_minutes",
    "active_disruption",
    "inventory_ratio",
    "delay_ratio",
    "disruption_score",
    "lead_time_days",
    "quantity_pressure",
    "is_weekend",
)

FEATURE_COLUMNS: tuple[str, ...] = CATEGORICAL_FEATURES + NUMERIC_FEATURES

DEFAULTS: dict[str, Any] = {
    "carrier_id": "UNKNOWN",
    "service_level": "standard",
    "destination_country": "FR",
    "shipment_status": "in_transit",
    "disruption_severity": "none",
    "order_quantity": 1,
    "available_inventory": 0,
    "current_delay_minutes": 0,
    "active_disruption": 0,
    "order_created_at": None,
    "promised_delivery_at": None,
}


def _to_datetime(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True, errors="coerce")


def enrich(frame: pd.DataFrame) -> pd.DataFrame:
    """Add derived features and fill missing inference fields."""
    output = frame.copy()
    for column, default in DEFAULTS.items():
        if column not in output.columns:
            output[column] = default
        elif default is not None:
            output[column] = output[column].fillna(default)

    for column in (
        "order_quantity", "available_inventory", "current_delay_minutes",
        "active_disruption",
    ):
        output[column] = pd.to_numeric(output[column], errors="coerce").fillna(
            DEFAULTS[column]
        )

    order_created = _to_datetime(output["order_created_at"])
    promised = _to_datetime(output["promised_delivery_at"])
    output["lead_time_days"] = (
        (promised - order_created).dt.total_seconds() / 86400.0
    ).fillna(7.0)
    output["inventory_ratio"] = (
        output["available_inventory"] / output["order_quantity"].clip(lower=1)
    )
    output["delay_ratio"] = output["current_delay_minutes"] / 60.0
    output["disruption_score"] = output.apply(
        lambda row: float(row["active_disruption"])
        * SEVERITY_WEIGHT.get(str(row["disruption_severity"]).lower(), 0.0),
        axis=1,
    )
    output["quantity_pressure"] = (
        output["order_quantity"] / output["available_inventory"].clip(lower=1)
    )
    output["is_weekend"] = order_created.dt.dayofweek.ge(5).fillna(False).astype(int)

    for column in CATEGORICAL_FEATURES:
        output[column] = output[column].astype(str)
    for column in NUMERIC_FEATURES:
        output[column] = pd.to_numeric(output[column], errors="coerce").fillna(0.0)
    return output


def prepare_features(frame: pd.DataFrame) -> pd.DataFrame:
    return enrich(frame)[list(FEATURE_COLUMNS)]


def split_xy(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    if TARGET not in frame.columns:
        raise ValueError(f"target column missing: {TARGET}")
    return prepare_features(frame), frame[TARGET].astype(int)


def build_preprocessor() -> ColumnTransformer:
    numeric_pipeline = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
        ]
    )
    categorical_pipeline = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="most_frequent")),
            (
                "onehot",
                OneHotEncoder(handle_unknown="ignore", sparse_output=False),
            ),
        ]
    )
    return ColumnTransformer(
        transformers=[
            ("numeric", numeric_pipeline, list(NUMERIC_FEATURES)),
            ("categorical", categorical_pipeline, list(CATEGORICAL_FEATURES)),
        ],
        remainder="drop",
        verbose_feature_names_out=False,
    )


class FeatureEnricher(BaseEstimator, TransformerMixin):
    """Scikit-learn transformer that turns raw shipment rows into model features.

    Keeping this step inside the pipeline means the serialized MLflow model can
    accept raw API payloads, while still excluding ``actual_delivery_at`` and
    the target from the feature matrix.
    """

    def fit(self, X, y=None):  # noqa: N803 - sklearn naming convention
        return self

    def transform(self, X):  # noqa: N803
        frame = X if isinstance(X, pd.DataFrame) else pd.DataFrame(X)
        return prepare_features(frame)

    def get_feature_names_out(self, input_features=None):  # noqa: N803
        return np.asarray(FEATURE_COLUMNS, dtype=object)


def build_model_pipeline(classifier) -> Pipeline:
    return Pipeline(
        steps=[
            ("features", FeatureEnricher()),
            ("preprocessor", build_preprocessor()),
            ("classifier", classifier),
        ]
    )


def inference_example() -> pd.DataFrame:
    """A safe example used for MLflow model signatures."""
    return pd.DataFrame(
        [
            {
                "carrier_id": "CARR-002",
                "service_level": "standard",
                "destination_country": "FR",
                "shipment_status": "in_transit",
                "disruption_severity": "none",
                "order_quantity": 40,
                "available_inventory": 25,
                "current_delay_minutes": 30,
                "active_disruption": 0,
                "order_created_at": "2026-01-01T08:00:00Z",
                "promised_delivery_at": "2026-01-08T18:00:00Z",
            }
        ]
    )


def probability_of_late(probability: float, threshold: float) -> int:
    return int(np.asarray(probability) >= threshold)
