#!/usr/bin/env python3
"""Console entry point: one-shot commands and resident workers.

Project wiring lives in src.bootstrap.host; importing this module loads no config.
"""

from foundation.entry.host import cli_main
from src.bootstrap.host import HOST


def main(argv: list[str] | None = None) -> int:
    """Run the entry with this project's host description."""
    return cli_main(HOST, argv)


if __name__ == "__main__":
    raise SystemExit(main())
