"""AtlasFlow 2.0.

A logistics Data Engineering + MLOps platform: SQLite/PostgreSQL CDC,
Bronze/Silver/Gold layers, MLflow-tracked delay prediction, FastAPI serving and
a server-rendered control-tower dashboard.
"""
from .config import APP_NAME, EDITION, VERSION

__all__ = ["APP_NAME", "EDITION", "VERSION"]
__version__ = VERSION
