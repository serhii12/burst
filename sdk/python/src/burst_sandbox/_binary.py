from __future__ import annotations

import os
from pathlib import Path

from ._errors import BurstError


def find_binary() -> str:
    """Finds the binary that came with this package.

    It never downloads one and never looks into PATH, because a burst of another version speaks
    another contract.
    """
    binary = Path(__file__).with_name("bin") / "burst"
    if not binary.is_file():
        raise BurstError(f"{binary} is missing. Install a wheel for macOS or Linux on arm64 or x86-64: pip install --force-reinstall --only-binary :all: burst-sandbox")
    if not os.access(binary, os.X_OK):
        raise BurstError(f"{binary} can't be run. Install it again: pip install --force-reinstall burst-sandbox")
    return str(binary)
