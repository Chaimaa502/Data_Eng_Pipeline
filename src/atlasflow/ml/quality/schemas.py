"""Pandera schemas for the ML training dataset and Gold serving data."""
from __future__ import annotations

import pandera.pandas as pa
from pandera.pandas import Check, Column, DataFrameSchema

DELIVERY_HISTORY_SCHEMA = DataFrameSchema(
    columns={
        "shipment_id": Column(str, nullable=False, unique=True),
        "order_id": Column(str, nullable=False),
        "carrier_id": Column(str, nullable=False),
        "carrier_name": Column(str, nullable=False),
        "service_level": Column(
            str, Check.isin(["express", "premium", "standard", "economy"])
        ),
        "destination_country": Column(str, Check.str_length(2, 2)),
        "order_quantity": Column(int, Check.gt(0)),
        "available_inventory": Column(int, Check.ge(0)),
        "current_delay_minutes": Column(int, Check.ge(0)),
        "active_disruption": Column(int, Check.isin([0, 1])),
        "disruption_severity": Column(
            str, Check.isin(["none", "low", "medium", "high", "critical"])
        ),
        "shipment_status": Column(
            str, Check.isin(["booked", "planned", "in_transit", "delayed", "exception"])
        ),
        "order_created_at": Column("datetime64[ns, UTC]", nullable=False),
        "promised_delivery_at": Column("datetime64[ns, UTC]", nullable=False),
        "actual_delivery_at": Column("datetime64[ns, UTC]", nullable=False),
        "is_late": Column(int, Check.isin([0, 1])),
        "data_split": Column(str, Check.isin(["train", "validation", "test"])),
        "generated_at": Column(str, nullable=False),
    },
    checks=[
        Check(
            lambda frame: (frame["promised_delivery_at"] >= frame["order_created_at"]).all(),
            error="promised_delivery_at must be after order_created_at",
        ),
        Check(
            lambda frame: (frame["actual_delivery_at"] >= frame["order_created_at"]).all(),
            error="actual_delivery_at must be after order_created_at",
        ),
        Check(
            lambda frame: (
                (frame["actual_delivery_at"] > frame["promised_delivery_at"]).astype(int)
                == frame["is_late"]
            ).all(),
            error="is_late must equal actual_delivery_at > promised_delivery_at",
        ),
    ],
    coerce=True,
    strict=True,
)

GOLD_SERVING_SCHEMA = pa.DataFrameSchema(
    columns={
        "shipment_id": Column(str, nullable=False, unique=True),
        "order_quantity": Column("Int64", Check.ge(0), nullable=True),
        "available_to_promise": Column("Int64", Check.ge(0), nullable=True),
        "tracking_delay_minutes": Column("Int64", Check.ge(0), nullable=True),
        "active_disruption_count": Column("Int64", Check.ge(0), nullable=True),
        "inventory_shortage_flag": Column("Int64", Check.isin([0, 1]), nullable=True),
        "risk_level": Column(str, Check.isin(["HIGH", "MEDIUM", "WATCH", "LOW"])),
    },
    coerce=True,
    strict=False,
)
