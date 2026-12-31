"""check:services: probe every configured service connection, read-only."""

import argparse
from collections.abc import Sequence
from functools import partial
from pathlib import Path
from typing import Any

import anyio

from foundation.core.config.service import ServiceProvider
from foundation.core.config.settings import load_settings
from foundation.core.resources.runtime import probe
from foundation.entry.cli.command import Command
from foundation.entry.console import report_health
from foundation.entry.setup import configure


def check_services_command(
    *,
    providers: Sequence[ServiceProvider[Any, Any]],
    log_dir: Path,
    name: str = "check:services",
) -> Command:
    """Build the command for the host's enabled providers and log directory.

    Only service connections are validated; host settings extensions (such as
    storage or alarm channels) are not required, so the check runs even when
    those sections are incomplete. The exit code follows report_health.
    """
    enabled = tuple(providers)

    def configure_parser(parser: argparse.ArgumentParser) -> None:
        """Accept an explicit env file; values override code defaults."""
        parser.add_argument(
            "--env-file",
            default=argparse.SUPPRESS,
            help="Explicit .env path (file values override code defaults)",
        )

    async def run(args: argparse.Namespace) -> int:
        """Load the selected settings off the loop, then probe each connection."""
        settings = await anyio.to_thread.run_sync(
            partial(
                configure,
                args.env_file,
                log_dir=log_dir,
                load=partial(load_settings, providers=enabled),
                log_entry="cli",
            )
        )
        return report_health(await probe(settings))

    return Command(
        name,
        "Check configured services",
        run,
        configure=configure_parser,
        example=f"./cli.sh {name}",
    )
