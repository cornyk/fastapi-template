"""check:integration: run integration tests against the services in .env.test.

Tests run directly on this machine, like api.py and cli.py. The command starts
no service: it only runs unittest, and the suites read SERVICES_FILE themselves.
Suites whose service is not configured there are skipped, never the project's
.env used instead.
"""

import argparse
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

import anyio
from dotenv import dotenv_values

from foundation.entry.cli.command import Command

# Local file in the project root naming the services tests may use; not committed.
SERVICES_FILE = ".env.test"


def configured_services(path: Path) -> list[str]:
    """Profiles with an address, such as REDIS_DEFAULT; never their values."""
    values = dotenv_values(path, interpolate=False) if path.exists() else {}
    return sorted(
        name.rpartition("_")[0]
        for name, value in values.items()
        if name.endswith(("_HOST", "_ENDPOINT")) and name != "API_HOST" and value
    )


def integration_test_runs(
    modules: Sequence[str], test_dirs: Sequence[str]
) -> list[list[str]]:
    """Run the given modules, or discover each test directory in turn."""
    if modules:
        return [["-m", "unittest", *modules]]
    return [
        ["-m", "unittest", "discover", "-s", directory, "-t", "."]
        for directory in test_dirs
    ]


def check_integration_command(
    *,
    root: Path,
    test_scopes: Mapping[str, Sequence[str]],
    default_scope: str,
    name: str = "check:integration",
) -> Command:
    """Build the command for a project root and its integration test scopes.

    test_scopes maps a --scope choice to test directories relative to root.
    A failed suite returns non-zero; the closing message reminds that suites
    without a configured service were skipped.
    """
    scopes = {scope: tuple(dirs) for scope, dirs in test_scopes.items()}
    if default_scope not in scopes:
        raise ValueError("default_scope must be one of test_scopes")

    def configure_parser(parser: argparse.ArgumentParser) -> None:
        """Optional modules; otherwise discover the selected scope."""
        parser.add_argument(
            "--scope",
            choices=tuple(scopes),
            default=default_scope,
            help="Integration tests to run when no modules are given "
            f"(default: {default_scope})",
        )
        parser.add_argument(
            "modules",
            nargs="*",
            help="Dotted test modules, e.g. tests.integration.test_cart",
        )

    async def run(args: argparse.Namespace) -> int:
        """Run the suites in turn and stop at the first failure."""
        try:
            services = configured_services(root / SERVICES_FILE)
            print(
                f"Services in {SERVICES_FILE}: {', '.join(services) or 'none'}",
                flush=True,
            )
            for arguments in integration_test_runs(args.modules, scopes[args.scope]):
                print(
                    f"Running integration tests: {' '.join(arguments[2:])}", flush=True
                )
                result = await anyio.run_process(
                    [sys.executable, *arguments],
                    cwd=root,
                    stdout=None,
                    stderr=None,
                    check=False,
                )
                if result.returncode:
                    print(
                        f"Integration tests failed (exit {result.returncode}).",
                        flush=True,
                    )
                    return result.returncode if result.returncode > 0 else 1
            print(
                "Integration tests passed; those whose service is not in "
                f"{SERVICES_FILE} were skipped."
            )
            return 0
        except Exception as error:  # noqa: BLE001 - Local terminal boundary; never invoke external reporting.
            print(f"{name} failed: {type(error).__name__}: {error}", file=sys.stderr)
            return 1

    return Command(
        name,
        f"Run integration tests against the services in {SERVICES_FILE}",
        run,
        configure=configure_parser,
        example=f"./cli.sh {name} [--scope {'|'.join(scopes)}] [tests.module ...]",
    )
