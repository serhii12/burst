from __future__ import annotations

import os
from pathlib import Path
from typing import Final

from ._errors import BurstError


#: All that burst reads from its environment. The rest may be secrets, and burst needs none.
PASSED: Final = ("HOME", "USER", "PATH", "TMPDIR", "XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "SSL_CERT_FILE", "SSL_CERT_DIR")


def environment() -> dict[str, str]:
    return {name: os.environ[name] for name in PASSED if name in os.environ}


def given_binary(path: str | os.PathLike[str]) -> str:
    """Takes the path that a caller gave. A bare name would run whatever PATH has first."""
    text = os.fspath(path)
    if not isinstance(text, str) or "/" not in text:
        raise BurstError(f"can't start {text!r}: want the path of a burst binary, such as /opt/burst")
    full = os.path.abspath(text)
    if not os.path.isfile(full) or not os.access(full, os.X_OK):
        raise BurstError(f"can't start {full}: want an executable file")
    return full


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
