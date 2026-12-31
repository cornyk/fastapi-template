"""Named resident workers: discovery, process control and graceful execution.

The console entry hands over the arguments after its ``worker`` subcommand:
``worker [list]`` or ``worker <name> start|stop|restart|status``.
"""

import argparse
import asyncio
import os
import re
from collections.abc import Awaitable, Callable, Sequence
from contextlib import AsyncExitStack, ExitStack
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any

import anyio

from foundation.core.config.settings import Settings
from foundation.core.exceptions.exception_handler import BaseExceptionHandler
from foundation.core.lifecycle import preserve_failure
from foundation.core.resources.injection import DependencyOverrides
from foundation.entry.console import (
    add_environment_argument,
    colors_enabled,
    guarded,
    guarded_async,
    paint,
    report_process_status,
)
from foundation.entry.process import ManagedProcess, ProcessError, stop_on_signal
from foundation.entry.worker.base_worker import BaseWorker, WorkerContext, serve_worker
from foundation.entry.worker.discovery import WorkerDiscoveryError, collect_workers

if TYPE_CHECKING:
    from foundation.core.resources.scope import HostResource

SettingsFactory = Callable[[Path], Awaitable[Settings]]
HandlerFactory = Callable[[type[BaseWorker] | None, Path], BaseExceptionHandler]
# Host bindings for one worker process that are not scope resources, selected
# by the process's env file (for example, a lazily configured alarm producer).
OverridesFactory = Callable[[Path], DependencyOverrides]
_ACTIONS = ("start", "stop", "restart", "status")
_WORKER_NAME = re.compile(r"[a-z][a-z0-9_]*")


def _example(name: str, definition: type[BaseWorker], prog: str) -> str:
    """Return the declared example or the conventional start invocation."""
    return definition.example or f"{prog} worker {name} start"


def print_workers(
    definitions: dict[str, type[BaseWorker]], prog: str = "./cli.sh"
) -> None:
    """Display discovered tasks without creating workers or loading configuration."""
    color = colors_enabled()
    width = max((len(name) for name in definitions), default=0) + 2
    print(paint("Usage:", "33", enabled=color))
    print(f"  {prog} worker <name> start|stop|restart|status [--env-file FILE]")
    print()
    print(paint("Available workers:", "33", enabled=color))
    for name, definition in definitions.items():
        label = paint(name.ljust(width), "32", enabled=color)
        print(f"    {label}{definition.description}")


def _control_args(argv: list[str], env_file: str | Path) -> argparse.Namespace | None:
    """Parse stop/status without discovery, so a broken module cannot block them."""
    parser = argparse.ArgumentParser(prog="worker", add_help=False)
    add_environment_argument(parser, env_file=env_file)
    parser.add_argument("name", nargs="?")
    parser.add_argument("action", nargs="?")
    args, unknown = parser.parse_known_intermixed_args(argv)
    if args.action not in ("stop", "status") or {"-h", "--help"} & set(unknown):
        return None
    args = parser.parse_intermixed_args(argv)
    if not _WORKER_NAME.fullmatch(args.name) or args.name == "list":
        parser.error("invalid worker name")
    return args


def _parse_args(
    package: ModuleType,
    argv: list[str],
    env_file: str | Path,
    builtin_workers: Sequence[type[BaseWorker]] = (),
    prog: str = "./cli.sh",
) -> tuple[argparse.Namespace, type[BaseWorker] | None]:
    """Parse control commands first; discover declarations only for start/help."""
    control = _control_args(argv, env_file)
    if control is not None:
        return control, None
    definitions = collect_workers(package, builtin_workers)
    parser = argparse.ArgumentParser(
        prog=f"{prog} worker", description="Resident workers"
    )
    add_environment_argument(parser, env_file=env_file)
    names = parser.add_subparsers(dest="name")
    names.add_parser("list", help="List available workers")
    for name, definition in definitions.items():
        command = names.add_parser(
            name,
            help=definition.description,
            description=definition.description,
            epilog=f"Example: {_example(name, definition, prog)}",
        )
        command.add_argument("action", choices=_ACTIONS)
        command.add_argument("--env-file", default=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.name in (None, "list"):
        print_workers(definitions, prog)
        return args, None
    return args, definitions[args.name]


async def _stop(process: ManagedProcess) -> int:
    """Ask the saved owner to drain and wait for it to release its lease."""
    with process.control():
        state = await anyio.to_thread.run_sync(process.stop)
    print(f"{process.label} stopped." if state else f"{process.label} is not running.")
    return 0


async def _run(
    args: argparse.Namespace,
    *,
    process: ManagedProcess,
    env_file: Path,
    expected_identity: str | None,
    handler: BaseExceptionHandler,
    definition: type[BaseWorker],
    settings_factory: SettingsFactory,
    resources: Sequence["HostResource[Any]"],
    dependency_overrides_factory: OverridesFactory | None,
) -> int:
    """Open the process scope, validate, take over the lease, then drain work.

    A restart validates the replacement before stopping the current owner. The
    scope closes before the run lock is released, so owners never overlap.
    """
    # Service client libraries load only when a worker actually starts.
    from foundation.core.resources.scope import open_scope  # noqa: PLC0415 - stop/status/list must not import service SDKs.

    stop = asyncio.Event()
    # Install signal handling before publishing the control channel, so a
    # stop arriving during startup cannot bypass resource/lease cleanup.
    with stop_on_signal(stop), ExitStack() as lease:
        async with AsyncExitStack() as scope_stack:
            with process.control():
                if (
                    args.action == "restart"
                    and process.read_state()["identity"] != expected_identity
                ):
                    raise ProcessError("Worker ownership changed; retry restart.")
                settings = await settings_factory(env_file)

                async def report_startup(error: Exception) -> None:
                    """Warn-mode startup failures are reported; the worker starts."""
                    await handler.handle_report_async(error, boundary="worker")

                # Strict startup checks run here, so a restart whose replacement
                # cannot reach its services leaves the current owner running.
                scope = await scope_stack.enter_async_context(
                    preserve_failure(
                        open_scope(
                            settings,
                            resources,
                            required=definition.required_profiles(),
                            startup_report=report_startup,
                        )
                    )
                )
                host = (
                    dependency_overrides_factory(env_file)
                    if dependency_overrides_factory is not None
                    else {}
                )
                context = WorkerContext(
                    settings,
                    env_file,
                    handler,
                    scope.runtime,
                    {**scope.overrides(), **host},
                )
                worker = definition()
                await worker.validate(context)
                if stop.is_set():
                    return 0
                if (
                    args.action == "restart"
                    and await anyio.to_thread.run_sync(process.stop) is None
                ):
                    raise ProcessError(f"{process.label} is not running; use start.")
                if stop.is_set():
                    return 0
                lease.enter_context(
                    process.running(
                        "start", env_file, settings.worker_graceful_timeout_seconds
                    )
                )
            print(f"Starting worker: name={args.name}, pid={os.getpid()}", flush=True)
            await serve_worker(worker, context, stop)
            print(f"{process.label} exited.", flush=True)
            return 0


def run_workers(
    package: ModuleType,
    argv: list[str],
    *,
    env_file: str | Path,
    runtime_dir: str | Path,
    settings_factory: SettingsFactory,
    exception_handler_factory: HandlerFactory,
    load_resources: Callable[[], Sequence["HostResource[Any]"]] = tuple,
    dependency_overrides_factory: OverridesFactory | None = None,
    builtin_workers: Sequence[type[BaseWorker]] = (),
    prog: str = "./cli.sh",
) -> int:
    """Run a named task in the foreground or control its existing owner.

    builtin_workers adds foundation-built workers (such as the scheduler) to
    those discovered in package; duplicate names are rejected.

    Discovery/list/help do not load environment files or instantiate workers.
    Stop/status bypass discovery and configuration. Restart reuses the owner's
    env file, validates the replacement before stopping, and never overlaps two
    owners. Each started process loads the host resource declarations and opens
    one resource scope (runtime and host resources) after loading settings and
    before validation; the scope closes after the worker drains and before the
    run lock is released. Control paths import no service client library.
    """
    early_handler = exception_handler_factory(None, Path(env_file))

    def dispatch() -> int:
        """Select control or execution paths before loading optional worker resources."""
        try:
            args, definition = _parse_args(
                package, argv, env_file, builtin_workers, prog
            )
        except WorkerDiscoveryError as error:
            early_handler.handle_report(error, boundary="worker")
            print(f"Error: {error}")
            return 2
        if args.name in (None, "list"):
            return 0
        process = ManagedProcess(
            runtime_dir, name=f"worker.{args.name}", label=f"Worker {args.name}"
        )
        if args.action == "status":
            return report_process_status(process.label, process.status())
        selected_env = Path(args.env_file).resolve()
        expected_identity = None
        if args.action == "restart":
            try:
                with process.control():
                    saved = process.read_state()
                    selected_env = Path(saved["env_file"])
                    expected_identity = saved["identity"]
            except ProcessError as error:
                early_handler.handle_report(error, boundary="worker", business=True)
                print(str(error), flush=True)
                return 1
        handler = exception_handler_factory(definition, selected_env)

        async def execute() -> int:
            """Stop, or start/restart the declared worker, reporting control errors."""
            try:
                if args.action == "stop":
                    return await _stop(process)
                if definition is None:
                    raise ProcessError("Missing worker declaration.")
                return await _run(
                    args,
                    process=process,
                    env_file=selected_env,
                    expected_identity=expected_identity,
                    handler=handler,
                    definition=definition,
                    settings_factory=settings_factory,
                    resources=load_resources(),
                    dependency_overrides_factory=dependency_overrides_factory,
                )
            except ProcessError as error:
                await handler.handle_report_async(
                    error, boundary="worker", business=True
                )
                print(str(error), flush=True)
                return 1

        return asyncio.run(
            guarded_async(execute, exception_handler=handler, boundary="worker")
        )

    # The synchronous boundary handles discovery failures and drains logging only
    # after the sole event loop and all worker-owned resources have been closed.
    return guarded(dispatch, exception_handler=early_handler, boundary="worker")
