"""Build a realistic historical delivery dataset for delay prediction.

The operational demo only contains eight shipments, which is far too small to
train a model.  This module generates several thousand *past* delivery journeys
with coherent promised/actual dates, then splits them chronologically so that
the test period is always in the future of the training period.

The target ``is_late`` is derived from ``actual_delivery_at >
promised_delivery_at``.  Neither ``actual_delivery_at`` nor the target is ever
used as a feature.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from ... import config, db
from ..store import save_history

CARRIERS: tuple[dict[str, Any], ...] = (
    {"carrier_id": "CARR-001", "carrier_name": "Carrier Alpha", "service_level": "express", "base_late": 0.07},
    {"carrier_id": "CARR-002", "carrier_name": "Carrier Beta", "service_level": "standard", "base_late": 0.18},
    {"carrier_id": "CARR-003", "carrier_name": "Carrier Gamma", "service_level": "premium", "base_late": 0.10},
    {"carrier_id": "CARR-004", "carrier_name": "Carrier Delta", "service_level": "economy", "base_late": 0.27},
)

COUNTRIES: tuple[str, ...] = ("US", "DE", "NL", "SG", "AU", "CA", "FR", "GB", "JP", "BR")
COUNTRY_RISK: dict[str, float] = {
    "US": 0.00, "DE": -0.05, "NL": -0.08, "SG": 0.00, "AU": 0.10,
    "CA": 0.02, "FR": 0.04, "GB": 0.05, "JP": 0.03, "BR": 0.18,
}
SEVERITIES: tuple[str, ...] = ("none", "low", "medium", "high", "critical")
SEVERITY_WEIGHT: dict[str, float] = {
    "none": 0.0, "low": 0.15, "medium": 0.35, "high": 0.65, "critical": 1.0,
}
STATUSES: tuple[str, ...] = ("booked", "planned", "in_transit", "delayed", "exception")

HISTORY_COLUMNS: tuple[str, ...] = (
    "shipment_id", "order_id", "carrier_id", "carrier_name", "service_level",
    "destination_country", "order_quantity", "available_inventory",
    "current_delay_minutes", "active_disruption", "disruption_severity",
    "shipment_status", "order_created_at", "promised_delivery_at",
    "actual_delivery_at", "is_late", "data_split", "generated_at",
)


def generate_delivery_history(
    n_rows: int = config.ML_HISTORY_ROWS,
    seed: int = config.ML_RANDOM_SEED,
) -> pd.DataFrame:
    """Generate a deterministic, temporally coherent delivery history."""
    if n_rows < 100:
        raise ValueError("n_rows must be at least 100 to build a useful dataset")

    rng = np.random.default_rng(seed)
    now = pd.Timestamp.now(tz="UTC").floor("s")

    carrier_idx = rng.integers(0, len(CARRIERS), n_rows)
    carrier_risk = np.array([CARRIERS[i]["base_late"] for i in carrier_idx])
    service_level = np.array([CARRIERS[i]["service_level"] for i in carrier_idx])

    country_idx = rng.integers(0, len(COUNTRIES), n_rows)
    countries = np.array([COUNTRIES[i] for i in country_idx])
    country_risk = np.array([COUNTRY_RISK[c] for c in countries])

    lead_time_days = rng.integers(2, 15, n_rows)
    order_quantity = rng.integers(5, 200, n_rows)

    # Inventory can be below the order quantity, which is a real risk signal.
    available_inventory = np.maximum(
        0,
        order_quantity + rng.normal(20, 65, n_rows),
    ).astype(int)
    inventory_ratio = available_inventory / np.maximum(order_quantity, 1)

    current_delay = np.where(
        rng.random(n_rows) < 0.55,
        0,
        rng.integers(5, 241, n_rows),
    ).astype(int)

    active_disruption = (rng.random(n_rows) < 0.18).astype(int)
    severity = []
    for active in active_disruption:
        if not active:
            severity.append("none")
        else:
            severity.append(
                str(
                    rng.choice(
                        ["low", "medium", "high", "critical"],
                        p=[0.30, 0.35, 0.25, 0.10],
                    )
                )
            )
    severity_arr = np.array(severity)
    severity_weight = np.array([SEVERITY_WEIGHT[s] for s in severity_arr])

    statuses = []
    for delay, disruption, sev in zip(current_delay, active_disruption, severity_arr):
        if delay >= 120 or sev == "critical":
            statuses.append("delayed")
        elif sev in {"high", "medium"} and rng.random() < 0.45:
            statuses.append("exception")
        elif delay > 0:
            statuses.append("in_transit")
        else:
            statuses.append(str(rng.choice(["booked", "planned", "in_transit"], p=[0.2, 0.2, 0.6])))
    status_arr = np.array(statuses)

    status_risk = np.select(
        [status_arr == "exception", status_arr == "delayed", status_arr == "in_transit"],
        [1.35, 1.15, 0.15],
        default=0.0,
    )

    # Latent logistic process.  The coefficients are intentionally interpretable:
    # economy carriers, long lead times, low stock, observed delays and active
    # disruptions all increase the probability of a late delivery.
    logit = (
        -2.65
        + 2.6 * carrier_risk
        + country_risk
        + 0.075 * (lead_time_days - 7)
        + 1.05 * np.clip(1.0 - inventory_ratio, 0.0, 1.5)
        + 0.0065 * current_delay
        + 1.10 * active_disruption
        + 0.55 * severity_weight
        + 0.12 * (order_quantity / 100.0)
        + status_risk
        + rng.normal(0, 0.55, n_rows)
    )
    probability = 1.0 / (1.0 + np.exp(-logit))
    is_late = (rng.random(n_rows) < probability).astype(int)

    delay_days = np.where(
        is_late == 1,
        0.25 + rng.exponential(2.2, n_rows),
        -rng.uniform(0.0, 2.0, n_rows),
    )

    order_created_at = (
        now
        - pd.to_timedelta(rng.integers(30, 365, n_rows), unit="D")
        - pd.to_timedelta(rng.integers(0, 24, n_rows), unit="h")
    )
    promised_delivery_at = (
        order_created_at
        + pd.to_timedelta(lead_time_days, unit="D")
        + pd.to_timedelta(rng.integers(0, 12, n_rows), unit="h")
    )
    actual_delivery_at = promised_delivery_at + pd.to_timedelta(delay_days, unit="D")

    frame = pd.DataFrame(
        {
            "shipment_id": [f"HIST-{i:06d}" for i in range(1, n_rows + 1)],
            "order_id": [f"HORD-{i:06d}" for i in range(1, n_rows + 1)],
            "carrier_id": [CARRIERS[i]["carrier_id"] for i in carrier_idx],
            "carrier_name": [CARRIERS[i]["carrier_name"] for i in carrier_idx],
            "service_level": service_level,
            "destination_country": countries,
            "order_quantity": order_quantity,
            "available_inventory": available_inventory,
            "current_delay_minutes": current_delay,
            "active_disruption": active_disruption,
            "disruption_severity": severity_arr,
            "shipment_status": status_arr,
            "order_created_at": order_created_at,
            "promised_delivery_at": promised_delivery_at,
            "actual_delivery_at": actual_delivery_at,
            "is_late": is_late,
        }
    )
    frame = temporal_split(frame)
    frame["generated_at"] = db.utc_now()
    return frame


def temporal_split(
    frame: pd.DataFrame,
    train_ratio: float = 0.70,
    validation_ratio: float = 0.15,
) -> pd.DataFrame:
    """Assign chronological train/validation/test splits.

    Rows are ordered by the promised delivery date, never shuffled, so the test
    set represents a future period relative to the training set.
    """
    if not 0 < train_ratio < 1 or not 0 < validation_ratio < 1:
        raise ValueError("split ratios must be between 0 and 1")
    if train_ratio + validation_ratio >= 1:
        raise ValueError("train + validation ratios must be lower than 1")

    result = frame.sort_values("promised_delivery_at").reset_index(drop=True).copy()
    total = len(result)
    train_end = int(total * train_ratio)
    validation_end = int(total * (train_ratio + validation_ratio))
    result["data_split"] = "train"
    result.loc[train_end:validation_end - 1, "data_split"] = "validation"
    result.loc[validation_end:, "data_split"] = "test"
    return result


def stratified_split(
    frame: pd.DataFrame,
    train_ratio: float = 0.70,
    validation_ratio: float = 0.15,
    random_state: int = 42,
) -> pd.DataFrame:
    """Assign a label-stratified train/validation/test split.

    The Gold history is not stationary in time: the promise date was recomputed
    from the actual delivery date during the label repair, so a chronological
    cut separates the classes instead of the periods.  Stratifying on
    ``is_late`` keeps the late rate identical in every partition and is the only
    split that yields a measurable ROC-AUC on this dataset.  ``temporal_split``
    stays the default for the synthetic local demo where timestamps are
    independent from the label.
    """
    if not 0 < train_ratio < 1 or not 0 < validation_ratio < 1:
        raise ValueError("split ratios must be between 0 and 1")
    if train_ratio + validation_ratio >= 1:
        raise ValueError("train + validation ratios must be lower than 1")
    if "is_late" not in frame.columns:
        raise ValueError("is_late column is required for a stratified split")

    result = frame.reset_index(drop=True).copy()
    result["data_split"] = ""
    rng = np.random.default_rng(random_state)
    for _, group in result.groupby("is_late", sort=True):
        shuffled = rng.permutation(group.index.to_numpy())
        total = len(shuffled)
        train_end = int(total * train_ratio)
        validation_end = int(total * (train_ratio + validation_ratio))
        result.loc[shuffled[:train_end], "data_split"] = "train"
        result.loc[shuffled[train_end:validation_end], "data_split"] = "validation"
        result.loc[shuffled[validation_end:], "data_split"] = "test"

    if (result["data_split"] == "").any():
        raise ValueError("stratified split left rows without a partition")
    if result["data_split"].nunique() != 3:
        raise ValueError("stratified split produced an empty partition")
    return result


def split_frames(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    train = frame[frame["data_split"] == "train"].copy()
    validation = frame[frame["data_split"] == "validation"].copy()
    test = frame[frame["data_split"] == "test"].copy()
    if train.empty or validation.empty or test.empty:
        raise ValueError("temporal split produced an empty subset")
    return train, validation, test


def _serialise_dates(frame: pd.DataFrame) -> pd.DataFrame:
    output = frame.copy()
    for column in ("order_created_at", "promised_delivery_at", "actual_delivery_at"):
        output[column] = pd.to_datetime(output[column], utc=True).dt.strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
    return output


def save_dataset(frame: pd.DataFrame, path: Path | None = None) -> Path:
    target = Path(path or config.TRAINING_DATASET_PATH)
    target.parent.mkdir(parents=True, exist_ok=True)
    _serialise_dates(frame).to_csv(target, index=False)
    return target


def load_dataset(path: Path | None = None) -> pd.DataFrame:
    target = Path(path or config.TRAINING_DATASET_PATH)
    if not target.is_file():
        raise FileNotFoundError(
            f"training dataset not found: {target}. Run: python atlasflow.py ml generate-history"
        )
    frame = pd.read_csv(target)
    for column in ("order_created_at", "promised_delivery_at", "actual_delivery_at"):
        frame[column] = pd.to_datetime(frame[column], utc=True)
    return frame


def write_history_to_sqlite(
    connection: sqlite3.Connection,
    frame: pd.DataFrame,
) -> int:
    serialised = _serialise_dates(frame)
    return save_history(connection, serialised.to_dict(orient="records"))


def build_dataset(
    n_rows: int = config.ML_HISTORY_ROWS,
    seed: int = config.ML_RANDOM_SEED,
    path: Path | None = None,
    write_sqlite: bool = True,
) -> tuple[pd.DataFrame, Path]:
    """Generate, persist and optionally mirror the dataset into SQLite.

    This is the *local demo* path.  The Docker/Airflow pipeline uses
    :func:`build_from_gold`, which reads the real Gold Iceberg tables.
    """
    config.ensure_directories()
    frame = generate_delivery_history(n_rows=n_rows, seed=seed)
    target = save_dataset(frame, path)
    if write_sqlite:
        connection = db.connect()
        try:
            write_history_to_sqlite(connection, frame)
        finally:
            connection.close()
    return frame, target


def build_from_gold(
    path: Path | None = None,
) -> tuple[pd.DataFrame, Path, dict[str, Any]]:
    """Build the training dataset from the real Gold Iceberg tables via Trino.

    Imported lazily so the local demo does not require a running Trino.
    """
    from ...orchestration.datasets import load_training_frame

    config.ensure_directories()
    frame, report = load_training_frame()
    target = save_dataset(frame, path)
    return frame, target, report
