"""Runs the burst binary in place of Python, with the same arguments and streams."""

import os
import sys

from ._binary import find_binary
from ._errors import BurstError


def main() -> None:
    try:
        binary = find_binary()
    except BurstError as err:
        print(f"burst: {err}", file=sys.stderr)
        sys.exit(4)
    os.execv(binary, [binary, *sys.argv[1:]])


if __name__ == "__main__":
    main()
