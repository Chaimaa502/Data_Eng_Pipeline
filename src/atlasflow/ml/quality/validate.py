"""Dataset quality gates backed by Pandera."""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from typing import Any

import pandas as pd
import pandera.pandas as pa

from ..data.build_dataset import load_dataset
from .schemas import DELIVERY_HISTORY_SCHEMA, GOLD_SERVING_SCHEMA


@dataclass
class ValidationResult:
    valid: bool
    row_count: int
    split_counts: dict[str, int] = field(default_factory=dict)
    errors: list[dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "row_count": self.row_count,
            "split_counts": self.split_counts,
            "errors": self.errors,
        }


def validate_history(frame: pd.DataFrame, lazy: bool = True) -> ValidationResult:
    split_counts = (
        {str(k): int(v) for k, v in frame["data_split"].value_counts().items()}
        if "data_split" in frame.columns
        else {}
    )
    try:
        DELIVERY_HISTORY_SCHEMA.validate(frame, lazy=lazy)
        return ValidationResult(
            valid=True,
            row_count=len(frame),
            split_counts=split_counts,
        )
    except pa.errors.SchemaErrors as exc:
        failures = exc.failure_cases
        if failures is None:
            errors: list[dict[str, Any]] = [{"error": str(exc)}]
        else:
            errors = failures.head(50).to_dict(orient="records")
        return ValidationResult(
            valid=False,
            row_count=len(frame),
            split_counts=split_counts,
            errors=errors,
        )


def validate_dataset_file(path=None) -> ValidationResult:
    return validate_history(load_dataset(path))


def validate_gold(connection: sqlite3.Connection) -> ValidationResult:
    frame = pd.read_sql_query(
        """SELECT shipment_id, order_quantity, available_to_promise,
                  tracking_delay_minutes, active_disruption_count,
                  inventory_shortage_flag, risk_level
           FROM gold_shipment_control_tower""",
        connection,
    )
    try:
        GOLD_SERVING_SCHEMA.validate(frame, lazy=True)
        return ValidationResult(valid=True, row_count=len(frame))
    except pa.errors.SchemaErrors as exc:
        failures = exc.failure_cases
        errors = (
            [{"error": str(exc)}]
            if failures is None
            else failures.head(50).to_dict(orient="records")
        )
        return ValidationResult(valid=False, row_count=len(frame), errors=errors)
