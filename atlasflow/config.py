"""Central configuration for the pure-Python AtlasFlow edition.

The original project configured everything through Docker Compose, a ``.env``
file, Debezium JSON, and Flink SQL templates.  This module replaces all of
those knobs with plain Python variables that can also be overridden through
environment variables or a local ``.env`` file.
"""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _load_dotenv() -> None:
    """Load a minimal KEY=VALUE .env file without external dependencies."""
    env_file = ROOT / ".env"
    if not env_file.is_file():
        return
    for raw_line in env_file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, value)


_load_dotenv()


def _as_path(value: str, default: Path) -> Path:
    if not value:
        return default
    path = Path(value).expanduser()
    return path if path.is_absolute() else (ROOT / path)


APP_NAME = "AtlasFlow"
EDITION = "Python Edition"
VERSION = "2.0.0"

DATA_DIR = _as_path(os.environ.get("ATLASFLOW_DATA_DIR", ""), ROOT / "data")
REPORT_DIR = _as_path(os.environ.get("ATLASFLOW_REPORT_DIR", ""), ROOT / "reports")
DB_PATH = _as_path(os.environ.get("ATLASFLOW_DB", ""), DATA_DIR / "atlasflow.db")

HOST = os.environ.get("ATLASFLOW_HOST", "127.0.0.1")
PORT = int(os.environ.get("ATLASFLOW_PORT", "8000"))

TOPIC = os.environ.get("ATLASFLOW_TOPIC", "atlasflow.cdc.v1")
PARTITIONS = int(os.environ.get("ATLASFLOW_PARTITIONS", "3"))
CONNECTOR_NAME = os.environ.get("ATLASFLOW_CONNECTOR_NAME", "atlasflow-sqlite-cdc")

SOURCE_TABLES = (
    "customers",
    "orders",
    "inventory_balances",
    "carriers",
    "shipments",
    "tracking_events",
    "disruptions",
)

RISK_LEVELS = ("HIGH", "MEDIUM", "WATCH", "LOW")

RISK_COLORS = {
    "HIGH": "#ef4444",
    "MEDIUM": "#f59e0b",
    "WATCH": "#38bdf8",
    "LOW": "#22c55e",
}


def ensure_directories() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
