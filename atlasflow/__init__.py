"""AtlasFlow Python Edition.

A dependency-free Python rewrite of the AtlasFlow logistics control tower:
SQLite operational tables, trigger-based CDC, Bronze/Silver/Gold layers, and a
server-rendered web dashboard.
"""
from .config import APP_NAME, EDITION, VERSION

__all__ = ["APP_NAME", "EDITION", "VERSION"]
__version__ = VERSION
