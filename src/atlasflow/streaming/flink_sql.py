"""Load and render the Flink SQL templates kept in ``sql/``.

Python never hides the SQL: it only substitutes deployment variables and can
submit the rendered statements to a Flink SQL gateway / REST endpoint.
"""
from __future__ import annotations

import os
from pathlib import Path

from .. import config

TEMPLATE_VARIABLES: dict[str, str] = {
    "KAFKA_BOOTSTRAP": os.environ.get(
        "ATLASFLOW_KAFKA_BOOTSTRAP", "kafka:29092"
    ),
    "WAREHOUSE": os.environ.get("ATLASFLOW_ICEBERG_WAREHOUSE", "s3://warehouse/"),
    "ICEBERG_REST_URI": os.environ.get(
        "ATLASFLOW_ICEBERG_REST_URI", "http://iceberg-rest:8181"
    ),
    "RUSTFS_ENDPOINT": os.environ.get(
        "ATLASFLOW_RUSTFS_ENDPOINT", "http://rustfs:9000"
    ),
    "RUSTFS_ACCESS_KEY": os.environ.get("RUSTFS_ACCESS_KEY", "atlasflow"),
    "RUSTFS_SECRET_KEY": os.environ.get("RUSTFS_SECRET_KEY", "atlasflow123"),
    "FLINK_PARALLELISM": os.environ.get("ATLASFLOW_FLINK_PARALLELISM", "2"),
}


def sql_root() -> Path:
    return config.ROOT / "sql"


def list_templates() -> list[Path]:
    root = sql_root()
    if not root.is_dir():
        return []
    return sorted(root.glob("**/*.sql"))


def render_template(path: Path, variables: dict[str, str] | None = None) -> str:
    values = {**TEMPLATE_VARIABLES, **(variables or {})}
    text = Path(path).read_text(encoding="utf-8")
    for key, value in values.items():
        text = text.replace("${" + key + "}", value)
    return text


def split_statements(script: str) -> list[str]:
    """Split a Flink SQL script on semicolons, ignoring comment-only lines."""
    without_comments = "\n".join(
        line for line in script.splitlines() if not line.strip().startswith("--")
    )
    statements: list[str] = []
    for chunk in without_comments.split(";"):
        statement = chunk.strip()
        if statement:
            statements.append(statement)
    return statements
