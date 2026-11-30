"""Pydantic contracts for the delay-prediction API."""
from __future__ import annotations

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field


class ShipmentFeatures(BaseModel):
    """Everything the model may know *before* delivery.

    ``actual_delivery_at`` is intentionally absent: it is the label source and
    using it at inference time would leak the future.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    shipment_id: Optional[str] = Field(default=None, examples=["SHP-008"])
    carrier_id: str = Field(default="UNKNOWN", examples=["CARR-002"])
    service_level: str = Field(default="standard", examples=["standard"])
    destination_country: str = Field(default="FR", min_length=2, max_length=2)
    order_quantity: int = Field(default=1, ge=0)
    available_inventory: int = Field(default=0, ge=0)
    current_delay_minutes: int = Field(default=0, ge=0)
    active_disruption: int = Field(default=0, ge=0, le=1)
    disruption_severity: str = Field(default="none")
    shipment_status: str = Field(default="in_transit")
    order_created_at: Optional[datetime] = None
    promised_delivery_at: Optional[datetime] = None


class PredictionResponse(BaseModel):
    shipment_id: Optional[str]
    delay_probability: float = Field(ge=0.0, le=1.0)
    predicted_late: int = Field(ge=0, le=1)
    threshold: float
    risk_level: str
    model_name: Optional[str] = None
    model_version: Optional[str] = None
    run_id: Optional[str] = None


class BatchPredictionRequest(BaseModel):
    shipments: list[ShipmentFeatures] = Field(min_length=1, max_length=500)
    persist: bool = False


class BatchPredictionResponse(BaseModel):
    count: int
    persisted: int
    predictions: list[PredictionResponse]


class ModelInfo(BaseModel):
    model_name: Optional[str]
    model_version: Optional[str]
    threshold: float
    tracking_uri: str
    registered_model: str
    alias: str
    test_metrics: dict = Field(default_factory=dict)


class HealthResponse(BaseModel):
    status: str
    app: str
    version: str
    model_loaded: bool
    model_version: Optional[str] = None
