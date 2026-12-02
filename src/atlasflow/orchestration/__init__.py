"""Reusable orchestration helpers shared by the Airflow DAGs.

The modules in this package talk to the *real* services of the Docker stack:

* :mod:`atlasflow.orchestration.trino` - Trino REST client (Gold queries, DDL).
* :mod:`atlasflow.orchestration.checks` - health probes for PostgreSQL,
  Debezium, Kafka, Flink, Trino and MLflow.
* :mod:`atlasflow.orchestration.lakehouse` - Flink job submission/status and
  Iceberg table verification through Trino.
* :mod:`atlasflow.orchestration.datasets` - builds the ML training/scoring
  frames from the Gold Iceberg tables (never from a synthetic generator).
* :mod:`atlasflow.orchestration.predictions` - persists scored shipments back
  into Iceberg (``gold.ml_predictions``).

Nothing here imports Airflow, so the modules are unit-testable and can also be
used from ``python atlasflow.py``.
"""
from __future__ import annotations

from .trino import TrinoClient, TrinoError, trino_client

__all__ = ["TrinoClient", "TrinoError", "trino_client"]
