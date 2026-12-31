"""check:quality: run offline checks one by one and stop at the first failure."""

import argparse
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

import anyio

from foundation.entry.cli.command import Command

# One check: a display label and the arguments after the Python interpreter.
QualityStep = tuple[str, tuple[str, ...]]

# Steps every Python project shares; unit tests and host steps follow them.
BASE_QUALITY_STEPS: tuple[QualityStep, ...] = (
    ("Dependency consistency", ("-m", "pip", "check")),
    ("Lint", ("-m", "ruff", "check", ".")),
    ("Formatting", ("-m", "ruff", "format", "--check", ".")),
    ("Types", ("-m", "mypy")),
)


def quality_steps(
    test_dirs: Sequence[str],
    extra_steps: Sequence[QualityStep] = (),
    base_steps: Sequence[QualityStep] = BASE_QUALITY_STEPS,
) -> list[QualityStep]:
    """Base steps, one unittest discovery per directory, then the host's steps."""
    unit = [
        (
            f"Unit tests ({directory})",
            ("-m", "unittest", "discover", "-s", directory, "-t", "."),
        )
        for directory in test_dirs
    ]
    return [*base_steps, *unit, *extra_steps]


def check_quality_command(
    *,
    root: Path,
    test_scopes: Mapping[str, Sequence[str]],
    default_scope: str,
    extra_steps: Sequence[QualityStep] = (),
    base_steps: Sequence[QualityStep] = BASE_QUALITY_STEPS,
    name: str = "check:quality",
) -> Command:
    """Build the command for a project root and its unit test scopes.

    test_scopes maps a --scope choice to unit test directories relative to
    root; base_steps (pip check, ruff, mypy by default) run first and may be
    replaced by another toolchain; extra_steps (for example an OpenAPI
    contract check) run last. Every
    step uses the current interpreter with output streamed to the terminal;
    nothing is fixed in place and no external reporting happens on failure.
    """
    scopes = {scope: tuple(dirs) for scope, dirs in test_scopes.items()}
    if default_scope not in scopes:
        raise ValueError("default_scope must be one of test_scopes")
    extra = tuple(extra_steps)
    base = tuple(base_steps)

    def configure_parser(parser: argparse.ArgumentParser) -> None:
        """Select the unit test scope; lint, format and types always cover all."""
        parser.add_argument(
            "--scope",
            choices=tuple(scopes),
            default=default_scope,
            help=f"Unit tests to run (default: {default_scope})",
        )

    async def run(args: argparse.Namespace) -> int:
        """Stream each step; a failed or missing tool returns non-zero."""
        try:
            for label, arguments in quality_steps(scopes[args.scope], extra, base):
                print(f"Checking {label}...", flush=True)
                result = await anyio.run_process(
                    [sys.executable, *arguments],
                    cwd=root,
                    stdout=None,
                    stderr=None,
                    check=False,
                )
                if result.returncode:
                    print(f"{label} failed (exit {result.returncode}).", flush=True)
                    return result.returncode if result.returncode > 0 else 1
            print("All offline quality checks passed.")
            return 0
        except Exception as error:  # noqa: BLE001 - Offline terminal boundary; never invoke external reporting.
            print(f"{name} failed: {type(error).__name__}: {error}", file=sys.stderr)
            return 1

    return Command(
        name,
        "Run offline dependency, lint, type, unit test and contract checks",
        run,
        configure=configure_parser,
        example=f"./cli.sh {name} [--scope {'|'.join(scopes)}]",
    )
