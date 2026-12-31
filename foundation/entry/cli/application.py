"""The single console entry: one-shot commands and resident workers.

``list`` shows the discovered commands; ``worker ...`` hands the rest
of the arguments to the resident-worker runner before any command discovery,
so worker stop/status keep working even when a command module fails to import.
"""

import argparse
import asyncio
import logging
import os
import shlex
import shutil
import socket
import sys
import textwrap
import time
from collections.abc import Callable, Sequence
from functools import partial
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import anyio
from fastapi import Depends

from foundation.core.config.settings import ConfigurationError, Settings
from foundation.core.exceptions.exception_handler import BaseExceptionHandler
from foundation.core.lifecycle import join_owned_task
from foundation.core.logging.context import request_id as log_request_id
from foundation.core.logging.writer import shutdown_logging
from foundation.core.resources.injection import DependencyOverrides, invoke
from foundation.entry.cli.command import Command
from foundation.entry.cli.discovery import CommandDiscoveryError, collect_commands
from foundation.entry.cli.recording import (
    ARGUMENTS_MAX_CHARS,
    REQUEST_ID_PATTERN,
    CommandExitError,
    CommandRunEnd,
    CommandRunRecorder,
    CommandRunStart,
    RunStatus,
    TriggerSource,
    summarize,
    truncate,
)
from foundation.entry.console import (
    add_environment_argument,
    colors_enabled,
    guarded,
    guarded_async,
    paint,
)

if TYPE_CHECKING:
    from foundation.core.resources.scope import HostResource

logger = logging.getLogger("app")

# Built-in subcommands; discovered commands must not reuse these names.
_HELP = "help"
_LIST = "list"
_WORKER = "worker"
# Name column indent below a group title, and the title's own indent.
_ROW_INDENT = "    "
_TITLE_INDENT = "  "
# Global options that take a value and must precede the command name.
_VALUE_OPTIONS = ("--env-file", "--request-id", "--trigger")


def _selected_env(argv: list[str]) -> str | None:
    """Return the --env-file value wherever it appears, without discovery."""
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--env-file")
    args, _ = parser.parse_known_args(argv)
    return args.env_file


def _first_positional(argv: list[str]) -> int | None:
    """Index of the subcommand token, skipping options and their values."""
    index = 0
    while index < len(argv):
        token = argv[index]
        if token in _VALUE_OPTIONS:
            index += 2
        elif token.startswith("-"):
            index += 1
        else:
            return index
    return None


def _discover(
    package: ModuleType, builtin_commands: Sequence[Command] = ()
) -> dict[str, Command]:
    """Discover commands and add the host's built-ins, rejecting reserved names.

    Built-ins are commands the host builds from foundation factories (such as
    foundation.entry.cli.builtin) with its own paths and providers; a name
    used by both a built-in and a discovered command is a configuration error.
    """
    commands = collect_commands(package, builtin_commands)
    for name in (_HELP, _LIST, _WORKER):
        if name in commands:
            raise CommandDiscoveryError(f"Command name '{name}' is reserved.")
    return commands


def _request_id(value: str) -> str:
    """Accept the same correlation ID format as HTTP request IDs."""
    if not REQUEST_ID_PATTERN.fullmatch(value):
        raise argparse.ArgumentTypeError("expected 1-64 characters of A-Z a-z 0-9 _ -")
    return value


def _print_commands(
    commands: dict[str, Command],
    *,
    workers: bool,
    group: str | None = None,
    prog: str = "./cli.sh",
) -> None:
    """Print usage, built-ins, then one titled block per group with two columns.

    Group titles are indented two spaces and commands four, like Laravel artisan;
    on a terminal titles are yellow and command names green. Descriptions wrap
    to the terminal width. Examples stay in ``./cli.sh help <command>`` so the
    overview fits one screen.
    """
    color = colors_enabled()
    builtins: dict[str, str] = {
        _HELP: "Show arguments and an example of one command",
        _LIST: "List commands, optionally one group",
    }
    if workers:
        builtins[_WORKER] = "Run or control resident workers"
    sections: dict[str, dict[str, str]] = {"": builtins}
    for name, definition in commands.items():
        sections.setdefault(definition.group, {})[name] = definition.description
    if group is not None:
        sections = {group: sections[group]}
    name_width = max(len(name) for rows in sections.values() for name in rows) + 2
    indent = len(_ROW_INDENT) + name_width
    text_width = max(shutil.get_terminal_size((100, 24)).columns - indent, 30)
    title = partial(paint, code="33", enabled=color)
    print(title("Usage:"))
    print(f"  {prog} [--env-file FILE] [--request-id ID] <command> [arguments]")
    print(f"  {prog} help <command>")
    print(f"  {prog} list [group]")
    print()
    print(title("Available commands:"))
    for section, rows in sorted(sections.items()):
        if section:
            print(_TITLE_INDENT + title(section))
        for name, description in sorted(rows.items()):
            lines = textwrap.wrap(description, text_width) or [""]
            label = paint(name.ljust(name_width), "32", enabled=color)
            print(_ROW_INDENT + label + lines[0])
            for line in lines[1:]:
                print(" " * indent + line)


def run_cli(
    argv: list[str] | None = None,
    *,
    commands: ModuleType,
    builtin_commands: Sequence[Command] = (),
    env_file: str | Path | None,
    exception_handler_factory: Callable[[str | None], BaseExceptionHandler],
    load_settings: Callable[[str | None], Settings],
    load_resources: Callable[[], Sequence["HostResource[Any]"]] = tuple,
    dependency_overrides_factory: Callable[[argparse.Namespace], DependencyOverrides]
    | None = None,
    workers: Callable[[list[str]], int] | None = None,
    run_recorder: Callable[..., CommandRunRecorder] | None = None,
    prog: str = "./cli.sh",
) -> int:
    """Route to the worker runner or discover, list and run one command.

    prog is how operators invoke this console (shown in usage and errors).

    Discovery does not execute handlers. The list command and offline commands
    need no settings or services: host resource declarations are loaded only
    for an execution, and settings, runtime and resources are bound lazily and
    opened only when the selected handler resolves them, then closed when that
    execution ends. Importing this module loads no service client library.
    Execution enters one event loop and awaits failure reporting there before
    guarded() drains local logs at exit.

    Every execution runs under one request ID (--request-id, or a generated
    one) so its logs and alarms correlate. Commands declared with record_runs
    write a start and end record through the host's ``run_recorder`` dependency.
    """
    argv = sys.argv[1:] if argv is None else list(argv)
    first = _first_positional(argv)
    if workers is not None and first is not None and argv[first] == _WORKER:
        return workers(argv[:first] + argv[first + 1 :])
    selected_env = _selected_env(argv)
    default_env = None if env_file is None else str(env_file)
    exception_handler = exception_handler_factory(selected_env or default_env)
    try:
        discovered = _discover(commands, builtin_commands)
        # Top-level -h/--help shows the grouped list instead of argparse's
        # one-line choice dump; command help stays with each subparser.
        parser = argparse.ArgumentParser(prog=prog, add_help=False)
        parser.add_argument("-h", "--help", dest="cli_help", action="store_true")
        add_environment_argument(parser, env_file=env_file)
        # Distinct destinations keep command options of the same name separate.
        parser.add_argument(
            "--request-id",
            dest="cli_request_id",
            metavar="ID",
            type=_request_id,
            help="Correlation ID for logs, alarms and run records (default: new)",
        )
        parser.add_argument(
            "--trigger",
            dest="cli_trigger",
            choices=[source.value for source in TriggerSource],
            default=TriggerSource.MANUAL.value,
            help="Who started this run; the scheduler passes schedule",
        )
        subparsers = parser.add_subparsers(dest="command", metavar="<command>")
        help_parser = subparsers.add_parser(_HELP, help="Show help of one command")
        list_parser = subparsers.add_parser(_LIST, help="List available commands")
        list_parser.add_argument(
            "group",
            nargs="?",
            choices=sorted({c.group for c in discovered.values() if c.group}),
            help="Only list commands of this group",
        )
        if workers is not None:
            subparsers.add_parser(_WORKER, help="Run or control resident workers")
        for name, definition in discovered.items():
            subparser = subparsers.add_parser(
                name,
                help=definition.description,
                description=definition.description,
                epilog=(
                    f"Example:\n  {definition.example}" if definition.example else None
                ),
                formatter_class=argparse.RawDescriptionHelpFormatter,
            )
            if definition.configure is not None:
                try:
                    definition.configure(subparser)
                except Exception as error:
                    raise CommandDiscoveryError(
                        f"Cannot configure command: {name}"
                    ) from error
    except CommandDiscoveryError as error:
        try:
            exception_handler.handle_report(error, boundary="cli")
        finally:
            shutdown_logging()
        print(f"Error: {error}", file=sys.stderr)
        return 2
    help_parser.add_argument(
        "name",
        nargs="?",
        metavar="command",
        help="Command to describe; omit to list all commands",
    )
    args = parser.parse_args(argv)
    if args.command == _HELP and args.name is not None:
        if args.name == _WORKER and workers is not None:
            return workers(["--help"])
        if args.name not in subparsers.choices:
            help_parser.error(
                f"unknown command {args.name!r}; run {prog} list to see all commands"
            )
        subparsers.choices[args.name].print_help()
        return 0
    if args.cli_help or args.command in (None, _HELP, _LIST):
        _print_commands(
            discovered,
            workers=workers is not None,
            group=getattr(args, "group", None),
            prog=prog,
        )
        return 0
    selected = discovered[args.command]
    request_id = args.cli_request_id or uuid4().hex
    position = _first_positional(argv)
    arguments = shlex.join(argv[position + 1 :]) if position is not None else ""
    loaded: list[Settings] = []

    async def load() -> Settings:
        """Read the selected configuration off the event loop, once per process."""
        if not loaded:
            loaded.append(
                await anyio.to_thread.run_sync(partial(load_settings, args.env_file))
            )
        return loaded[0]

    async def dispatch() -> int:
        """Bind scope, command and host overrides; run the handler in its own scope."""
        # Service client libraries load only when a command actually executes.
        from foundation.core.resources.scope import lazy_execution_scope  # noqa: PLC0415 - list/help must not import service SDKs.

        recorder = run_recorder
        if selected.record_runs and recorder is None:
            raise ConfigurationError(
                f"Command {selected.name} records runs but no recorder is configured"
            )
        # One execution: the run record's start, the command and its end share
        # settings, runtime and host resources, each opened on first use.
        outcome: list[int] = []
        try:
            async with lazy_execution_scope(
                load, load_resources(), required=selected.requires
            ) as scoped:
                outcome.append(await run_in_scope(scoped, recorder))
        except Exception as error:
            if not outcome:
                raise
            # The command finished (and any run record was written); closing its
            # resources afterwards must not rewrite that outcome. Report only.
            error.add_note(
                f"Closing resources failed after command {selected.name} finished"
            )
            await exception_handler.handle_report_async(error, boundary="cli")
        return outcome[0]

    async def run_in_scope(
        scoped: Callable[[], DependencyOverrides],
        recorder: Callable[..., CommandRunRecorder] | None,
    ) -> int:
        """Run the command (and its run record) inside one execution scope."""
        command_bindings = selected.bind(args) if selected.bind else {}
        host_bindings = (
            dependency_overrides_factory(args) if dependency_overrides_factory else {}
        )

        def overrides() -> DependencyOverrides:
            """Bindings for one dependency scope of this execution."""
            return {**scoped(), **command_bindings, **host_bindings}

        if recorder is None or not selected.record_runs:
            return await invoke(
                selected.handler, args, dependency_overrides=overrides()
            )
        run = CommandRunStart(
            request_id=request_id,
            command=selected.name,
            arguments=truncate(arguments, ARGUMENTS_MAX_CHARS),
            trigger_source=TriggerSource(args.cli_trigger),
            started_at=int(time.time()),
            host=socket.gethostname(),
            pid=os.getpid(),
        )
        return await _run_recorded(
            selected,
            args,
            run,
            recorder=recorder,
            overrides=overrides,
            exception_handler=exception_handler,
        )

    async def execute() -> int:
        """Keep command execution and asynchronous failure reporting on one loop."""
        token = log_request_id.set(request_id)
        try:
            return await guarded_async(dispatch, exception_handler=exception_handler)
        finally:
            log_request_id.reset(token)

    return guarded(lambda: asyncio.run(execute()), exception_handler=exception_handler)


async def _run_recorded(
    selected: Command,
    args: argparse.Namespace,
    run: CommandRunStart,
    *,
    recorder: Callable[..., CommandRunRecorder],
    overrides: Callable[[], DependencyOverrides],
    exception_handler: BaseExceptionHandler,
) -> int:
    """Record start, run the handler, record the outcome and alarm on failure.

    A start record that cannot be written aborts the command, so no recorded
    command runs untracked. Exceptions keep their normal boundary reporting;
    a nonzero exit without an exception is reported once as CommandExitError.
    Closing the record never changes the command's exit code.
    """

    async def start(store: CommandRunRecorder = Depends(recorder)) -> None:
        """Persist the running record in its own dependency scope."""
        await store.start(run)

    async def finish(
        end: CommandRunEnd, store: CommandRunRecorder = Depends(recorder)
    ) -> bool:
        """Close the running record in its own dependency scope."""
        return await store.finish(end)

    await invoke(start, dependency_overrides=overrides())
    logger.info(
        "Command started: command=%s trigger=%s arguments=%s",
        run.command,
        run.trigger_source.value,
        run.arguments,
    )
    began = time.monotonic()

    async def close(status: RunStatus, exit_code: int, summary: str) -> None:
        """Write the outcome; a failed write is reported, never raised."""
        elapsed_ms = int((time.monotonic() - began) * 1000)
        end = CommandRunEnd(
            request_id=run.request_id,
            status=status,
            exit_code=exit_code,
            finished_at=int(time.time()),
            elapsed_ms=elapsed_ms,
            error_summary=summary,
        )
        logger.info(
            "Command finished: command=%s status=%s exit_code=%d elapsed_ms=%d",
            run.command,
            status.value,
            exit_code,
            elapsed_ms,
        )
        try:
            if not await invoke(finish, end, dependency_overrides=overrides()):
                logger.warning(
                    "Command run record was no longer running: command=%s",
                    run.command,
                )
        except Exception as error:  # noqa: BLE001 - the command outcome stands.
            error.add_note(f"Closing command run record failed: command={run.command}")
            await exception_handler.handle_report_async(error, boundary="cli")

    try:
        result = await invoke(selected.handler, args, dependency_overrides=overrides())
    except (KeyboardInterrupt, asyncio.CancelledError) as error:
        # Finish the record even through repeated cancellation, before the
        # execution scope can close the runtime the record write is using.
        await join_owned_task(
            asyncio.create_task(close(RunStatus.FAILED, 130, summarize(error)))
        )
        raise
    except (ConfigurationError, ModuleNotFoundError) as error:
        await close(RunStatus.FAILED, 2, summarize(error))
        raise
    except Exception as error:
        await close(RunStatus.FAILED, 1, summarize(error))
        raise
    exit_code = result or 0
    if exit_code == 0:
        await close(RunStatus.SUCCEEDED, 0, "")
        return 0
    await close(RunStatus.FAILED, exit_code, f"Exited with code {exit_code}")
    await exception_handler.handle_report_async(
        CommandExitError(
            f"Command failed: command={run.command} exit_code={exit_code}"
            f" trigger={run.trigger_source.value}"
        ),
        boundary="cli",
    )
    return exit_code
