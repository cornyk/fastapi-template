#!/usr/bin/env python3
"""FastAPI entry point.

Project wiring lives in src.bootstrap.host; importing this module loads no
config and opens no connections.
"""

from foundation.entry.host import api_main
from src.bootstrap.host import HOST


def main(argv: list[str] | None = None) -> int:
    """Run the entry with this project's host description."""
    return api_main(HOST, argv)


if __name__ == "__main__":
    raise SystemExit(main())
