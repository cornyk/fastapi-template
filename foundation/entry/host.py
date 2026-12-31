"""One host description shared by the API, console commands and workers.

A host fills a Host once (paths, settings loader, exception handler factory,
resources, dependency overrides, command and worker packages, optional run
records and schedule) and its entry scripts call api_main(HOST) and
cli_main(HOST). The lower-level run_api, run_cli and run_workers keep their
explicit parameters; this module only derives them consistently, so every
entry configures settings, logging and failure reporting the same way.

When the host provides a run store and a schedule file, the console gains the
built-in schedule:check, schedule:status and schedule:runs commands and the
"schedule" worker, which validates commands against the same command set as
the console. Importing this module loads no service client library.
"""

import argparse
import importlib
import sys
import traceback
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from functools import cached_property, partial
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any, Literal

import anyio
from fastapi import Depends

from foundation.core.config.settings import Settings
from foundation.core.exceptions.exception_handler import BaseExceptionHandler
from foundation.core.resources.injection import DependencyOverrides, invoke
from foundation.entry.cli.application import run_cli
from foundation.entry.cli.builtin.schedule import (
    ScheduleCommandHost,
    schedule_commands,
)
from foundation.entry.cli.command import Command
from foundation.entry.cli.discovery import collect_commands
from foundation.entry.cli.recording import CommandRunEnd
from foundation.entry.schedule.launcher import control_descriptor, serve_runs
from foundation.entry.schedule.schedule_worker import (
    BaseScheduleWorker,
    parse_arguments,
)
from foundation.entry.server.runner import (
    run_api,
    serve_development,
    serve_production,
)
from foundation.entry.setup import configure
from foundation.entry.worker.application import run_workers
from foundation.entry.worker.base_worker import BaseWorker, WorkerContext

if TYPE_CHECKING:
    from fastapi import FastAPI

    from foundation.core.resources.scope import HostResource

EntryKind = Literal["api", "cli", "worker"]


@dataclass(frozen=True, slots=True)
class Entry:
    """Which entry asks the host for a handler or overrides."""

    kind: EntryKind
    # Configuration file the entry runs with; None when not yet known.
    env_file: Path | None = None
    # Development console output (the API's dev mode).
    dev_console: bool = False
    # Whether failures may go to external reporting (False for a worker that
    # delivers those reports itself; see BaseWorker.reports_failures_externally).
    report_externally: bool = True


@dataclass(frozen=True)
class Host:
    """Everything the entries need from one application, declared once."""

    # "module:ATTRIBUTE" of this Host, so hot-reload children can import it.
    import_path: str
    # Backend root, runtime (locks, control files) and log directories.
    backend_dir: Path
    runtime_dir: Path
    log_dir: Path
    # Configuration file used when an entry is given none.
    env_file: Path
    # Validated settings (providers, extensions, required profiles) for a file;
    # reads configuration only, never initializes logging or opens clients.
    load_settings: Callable[[str | Path | None], Settings]
    # The entry's exception handler (logging policy and alarm reporting).
    exception_handler: Callable[[Entry], BaseExceptionHandler]
    # "module:function" building the HTTP app: factory(settings, *,
    # configure_logs: bool, dev_console: bool) -> FastAPI. Imported lazily.
    app_factory: str
    # Packages scanned for *_command and *_worker modules.
    commands: ModuleType
    workers: ModuleType
    # Commands built from foundation factories with host parameters.
    builtin_commands: Sequence[Command] = ()
    # Host resource declarations, loaded only when an execution needs them.
    resources: Callable[[], Sequence["HostResource[Any]"]] = tuple
    # Extra dependency bindings per entry (for example a manual alarm tool).
    dependency_overrides: Callable[[Entry], DependencyOverrides] | None = None
    # Dependency provider of the command run store (CommandRunRecorder and
    # RunStore), such as foundation.patterns.command_run_sql.command_run_store.
    run_store: Callable[..., Any] | None = None
    # Schedule file selected by the loaded settings; with run_store it enables
    # the schedule commands and the "schedule" worker.
    schedule_file: Callable[[Settings], Path] | None = None
    # Modules most scheduled runs import on first use, such as the database
    # client; loaded once ahead of the runs together with their commands.
    schedule_modules: Sequence[str] = ()
    # How operators invoke the console, and the script the scheduler runs.
    cli_name: str = "./cli.sh"
    cli_path: Path | None = None
    # Backend subdirectories hot reload ignores.
    reload_excludes: Sequence[str] = field(
        default=(".venv", "runtime", "tests", "build", "dist")
    )

    @cached_property
    def all_commands(self) -> tuple[Command, ...]:
        """Built-in commands plus the schedule commands when scheduling is on."""
        scheduled: tuple[Command, ...] = ()
        if self.schedule_file is not None and self.run_store is not None:
            scheduled = schedule_commands(
                ScheduleCommandHost(
                    schedule_path=self.schedule_file,
                    scheduler=lambda: self.schedule_worker(),
                    run_store=self.run_store,
                )
            )
        return (*self.builtin_commands, *scheduled)

    @cached_property
    def builtin_workers(self) -> tuple[type[BaseWorker], ...]:
        """The scheduler when scheduling is configured."""
        if self.schedule_file is None or self.run_store is None:
            return ()
        return (self._scheduler_class,)

    @cached_property
    def _scheduler_class(self) -> type[BaseScheduleWorker]:
        """One scheduler class per host, shared by the worker and the commands."""
        return _schedule_worker(self)

    def schedule_worker(self) -> BaseScheduleWorker:
        """A scheduler instance (used by the schedule commands' validation)."""
        if self.schedule_file is None or self.run_store is None:
            raise RuntimeError("Scheduling needs run_store and schedule_file")
        return self._scheduler_class()


def configure_entry(
    host: Host,
    env_file: str | Path | None,
    *,
    kind: EntryKind,
    dev_console: bool = False,
) -> Settings:
    """Load the host's settings and initialize the entry's logging (one place)."""
    return configure(
        env_file,
        dev_console=dev_console,
        log_dir=host.log_dir,
        load=host.load_settings,
        log_entry=None if kind == "api" else kind,
    )


def cli_main(host: Host, argv: list[str] | None = None) -> int:
    """The console entry: commands, built-ins and resident workers.

    The scheduler also starts this entry as its launcher, whose forks come back
    here with the arguments of one run.
    """
    argv = sys.argv[1:] if argv is None else argv
    control = control_descriptor(argv)
    if control is not None:
        return serve_runs(
            control, load=partial(_load_commands, host), run=partial(cli_main, host)
        )

    async def worker_settings(env_file: Path) -> Settings:
        """Load worker settings off the event loop."""
        return await anyio.to_thread.run_sync(
            partial(configure_entry, host, env_file, kind="worker")
        )

    def worker_handler(
        definition: type[BaseWorker] | None, env_file: Path
    ) -> BaseExceptionHandler:
        """Workers that deliver alarms never report into their own queue."""
        reports = definition is None or definition.reports_failures_externally
        return host.exception_handler(
            Entry("worker", env_file, report_externally=reports)
        )

    def overrides(kind: EntryKind, env_file: Path | None) -> DependencyOverrides:
        """Host bindings for one entry, or none."""
        if host.dependency_overrides is None:
            return {}
        return host.dependency_overrides(Entry(kind, env_file))

    def command_overrides(args: argparse.Namespace) -> DependencyOverrides:
        """Bindings for one command execution."""
        selected = getattr(args, "env_file", None)
        return overrides("cli", Path(selected) if selected else None)

    return run_cli(
        argv,
        commands=host.commands,
        builtin_commands=host.all_commands,
        env_file=host.env_file,
        exception_handler_factory=lambda env_file: host.exception_handler(
            Entry("cli", Path(env_file) if env_file else None)
        ),
        load_settings=partial(_configure_cli, host),
        load_resources=host.resources,
        dependency_overrides_factory=command_overrides,
        run_recorder=host.run_store,
        prog=host.cli_name,
        workers=partial(
            run_workers,
            host.workers,
            env_file=host.env_file,
            runtime_dir=host.runtime_dir,
            settings_factory=worker_settings,
            exception_handler_factory=worker_handler,
            load_resources=host.resources,
            dependency_overrides_factory=lambda env_file: overrides("worker", env_file),
            builtin_workers=host.builtin_workers,
            prog=host.cli_name,
        ),
    )


def _load_commands(host: Host, commands: Sequence[Sequence[str]]) -> None:
    """Import what these commands need, in the launcher that forks their runs.

    A command's bind only imports and selects its services, so calling it here
    loads them without opening anything. A command that fails to load is printed
    and left out: its own run hits the same failure and reports it.
    """
    from foundation.core.resources.scope import lazy_execution_scope  # noqa: F401, PLC0415 - loads the execution scope.

    for module in host.schedule_modules:
        importlib.import_module(module)
    host.resources()
    available = collect_commands(host.commands, host.all_commands)
    for name, *arguments in commands:
        try:
            command = available[name]
            if command.bind is not None:
                command.bind(parse_arguments(command, arguments))
        except Exception:  # noqa: BLE001 - loading ahead is only an optimization.
            traceback.print_exc()


def _configure_cli(host: Host, env_file: str | Path | None) -> Settings:
    """Console settings with the cli log prefix and retention."""
    return configure_entry(host, env_file, kind="cli")


def run_development(
    host: Host, settings: Settings, *, env_file: str | Path | None = None
) -> None:
    """Hot reload; each replacement child rebuilds the app from the host."""
    serve_development(
        settings,
        app_factory=f"{__name__}:create_dev_app",
        env_file=env_file if env_file is not None else host.env_file,
        reload_dir=host.backend_dir,
        reload_excludes=host.reload_excludes,
        log_dir=host.log_dir,
        factory_kwargs={"host": host.import_path},
    )


def run_production(host: Host, settings: Settings) -> None:
    """Gunicorn with Uvicorn workers; each worker builds the app after logging."""
    serve_production(
        settings,
        load_app=lambda loaded: _app_factory(host)(loaded, configure_logs=False),
        report_startup_failure=lambda error: host.exception_handler(
            Entry("api")
        ).handle_report(error, boundary="api_startup"),
        log_dir=host.log_dir,
    )


def api_main(host: Host, argv: list[str] | None = None) -> int:
    """The API entry: dev (hot reload), start, stop, restart and status."""
    return run_api(
        argv,
        env_file=host.env_file,
        runtime_dir=host.runtime_dir,
        log_dir=host.log_dir,
        configure=lambda env_file, *, dev_console: configure_entry(
            host, env_file, kind="api", dev_console=dev_console
        ),
        exception_handler_factory=lambda dev_console: host.exception_handler(
            Entry("api", dev_console=dev_console)
        ),
        run_development=partial(run_development, host),
        run_production=partial(run_production, host),
    )


def create_dev_app(*, env_file: str | None = None, host: str) -> "FastAPI":
    """Hot-reload factory: rebuild the app from fresh code on every reload.

    Imported by the reload child with the host's import path; failures are
    reported through the host's handler and exit without a raw traceback, so
    the reload supervisor keeps watching.
    """
    selected = _import(host)
    if not isinstance(selected, Host):
        raise TypeError(f"{host} is not a foundation Host")
    chosen = env_file if env_file is not None else selected.env_file
    try:
        settings = configure_entry(selected, chosen, kind="api", dev_console=True)
        # Logging is ready before application code (and its syntax) is imported.
        return _app_factory(selected)(settings, configure_logs=False, dev_console=True)
    except Exception as error:  # noqa: BLE001 - report every startup failure.
        selected.exception_handler(
            Entry("api", Path(chosen), dev_console=True)
        ).handle_report(error, boundary="api_startup")
        raise SystemExit(1) from None


def _app_factory(host: Host) -> Callable[..., "FastAPI"]:
    """The host's app factory, imported on use."""
    factory = _import(host.app_factory)
    if not callable(factory):
        raise TypeError(f"{host.app_factory} is not callable")
    return factory


def _import(reference: str) -> Any:
    """Resolve "package.module:attribute"."""
    module_name, _, attribute = reference.partition(":")
    if not module_name or not attribute:
        raise ValueError(f"Expected module:attribute, got {reference!r}")
    return getattr(importlib.import_module(module_name), attribute)


def _schedule_worker(host: Host) -> type[BaseScheduleWorker]:
    """The scheduler for this host, with the console's full command set."""
    run_store = host.run_store
    schedule_file = host.schedule_file
    if run_store is None or schedule_file is None:
        raise RuntimeError("Scheduling needs run_store and schedule_file")
    # Narrowed once for the nested class below.
    store: Callable[..., Any] = run_store
    select_file: Callable[[Settings], Path] = schedule_file

    async def check_table(records: Any = Depends(store)) -> None:
        """The run record table must exist before the scheduler starts."""
        await records.check_table()

    async def finish(end: CommandRunEnd, records: Any = Depends(store)) -> None:
        """Close records of runs the scheduler stopped (only those still running)."""
        await records.finish(end)

    class ScheduleWorker(BaseScheduleWorker):
        """Run console commands from the schedule file; one per environment."""

        name = "schedule"
        description = "Run console commands from the schedule file"
        example = f"{host.cli_name} worker schedule start|stop|restart|status"
        commands = host.commands
        builtin_commands = tuple(host.all_commands)
        cli_path = host.cli_path or host.backend_dir / "cli.py"

        def schedule_path(self, context: WorkerContext) -> Path:
            """The file selected by the loaded settings."""
            return select_file(context.settings)

        async def validate(self, context: WorkerContext) -> None:
            """Validate the schedule, then refuse to start without the run table."""
            await super().validate(context)
            await invoke(check_table, dependency_overrides=context.dependency_overrides)

        async def record_end(self, context: WorkerContext, end: CommandRunEnd) -> None:
            """Close stopped runs through the same store as the console."""
            await invoke(finish, end, dependency_overrides=context.dependency_overrides)

    return ScheduleWorker
