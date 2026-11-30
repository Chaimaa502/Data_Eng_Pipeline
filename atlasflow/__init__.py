"""Compatibility shim for the ``src/`` layout.

``python atlasflow.py`` remains the primary entry point. This shim makes
``python -m atlasflow`` and ``python -m atlasflow.cli`` resolve to the real
package in ``src/atlasflow`` even when the current directory is the repo root.
"""
from __future__ import annotations

import sys
from pathlib import Path

_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

# Point submodule resolution at the real package directory.
__path__ = [str(_SRC / "atlasflow")]

from atlasflow.config import APP_NAME, EDITION, VERSION  # noqa: E402

__all__ = ["APP_NAME", "EDITION", "VERSION"]
__version__ = VERSION
