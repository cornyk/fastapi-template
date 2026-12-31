"""dev:export_openapi: write or check the saved OpenAPI contracts offline."""

import argparse
import json
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import anyio

from foundation.entry.cli.command import Command

# Builds every contract to save, keyed by its file path; runs only on execution.
ContractBuilder = Callable[[], Mapping[Path, Mapping[str, Any]]]


def render_openapi(schema: Mapping[str, Any]) -> str:
    """Serialize a contract in a stable form: sorted keys, two-space indent, UTF-8."""
    return json.dumps(schema, ensure_ascii=False, indent=2, sort_keys=True) + "\n"


def export_openapi_command(
    *,
    contracts: ContractBuilder,
    validate: Callable[[Mapping[str, Any]], None] | None = None,
    name: str = "dev:export_openapi",
) -> Command:
    """Build the command over the host's contract builder.

    The builder usually assembles the application offline (placeholder
    settings, no lifespan) and returns channel documents. validate may reject
    a contract that breaks host API rules by raising ValueError; nothing is
    written then. --check compares the saved files and changes nothing.
    """

    async def run(args: argparse.Namespace) -> int:
        """Write all contracts, or with --check report missing or stale ones."""
        try:
            rendered = {}
            for path, schema in contracts().items():
                if validate is not None:
                    validate(schema)
                rendered[path] = render_openapi(schema)
            for path, expected in rendered.items():
                target = anyio.Path(path)
                if not args.check:
                    await target.parent.mkdir(parents=True, exist_ok=True)
                    await target.write_text(expected, encoding="utf-8")
                    print(f"Generated {path.name}")
                    continue
                if (
                    not await target.is_file()
                    or await target.read_text(encoding="utf-8") != expected
                ):
                    print(f"OpenAPI contract is missing or stale; run ./cli.sh {name}")
                    return 1
            if args.check:
                print("OpenAPI contracts are up to date.")
            return 0
        except Exception as error:  # noqa: BLE001 - Offline terminal boundary; never invoke external reporting.
            print(f"{name} failed: {type(error).__name__}: {error}", file=sys.stderr)
            return 1

    def configure_parser(parser: argparse.ArgumentParser) -> None:
        """--check verifies instead of writing."""
        parser.add_argument(
            "--check", action="store_true", help="Fail if a saved contract is stale"
        )

    return Command(
        name,
        "Generate or check the OpenAPI contract offline",
        run,
        configure=configure_parser,
        example=f"./cli.sh {name}",
    )
