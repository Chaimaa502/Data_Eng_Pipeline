#!/usr/bin/env python3
"""Single entry point for AtlasFlow 2.0.

Usage:
    python atlasflow.py <command> [options]
    python -m atlasflow <command> [options]
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SRC = ROOT / "src"

# ``python -m atlasflow`` resolves this launcher before the ``src/atlasflow``
# package, which would shadow it. Re-execute from ``src`` so the real package
# (and ``python -m atlasflow.cli``) is importable.
if __name__ == "__main__" and __spec__ is not None:
    import subprocess

    raise SystemExit(
        subprocess.call(
            [sys.executable, "-m", "atlasflow", *sys.argv[1:]],
            cwd=str(SRC),
        )
    )

if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from atlasflow.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
