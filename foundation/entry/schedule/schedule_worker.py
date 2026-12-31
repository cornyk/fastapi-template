"""Resident scheduler: start console commands from a crontab-style schedule file.

The scheduler only decides when to start a command. Every run executes in its
own process exactly like ``./cli.sh --env-file <file> <command>``, so commands
keep their own event loop, resources, exit codes and failure reporting. Runs are
forked from a launcher that has loaded the scheduled commands (see launcher.py),
so code changes take effect when the scheduler restarts; configuration is still
read by every run. One iteration never waits for a run to finish: it collects
finished runs, enforces timeouts and starts the entries due in a new minute.

Deployment runs a single scheduler per environment; the process run lock only
prevents a second owner within one runtime directory. Missed minutes (startup,
restarts, pauses) are not replayed: commands resume from persisted progress.
"""

import argparse
import asyncio
import logging
import signal
import sys
import time
from abc import abstractmethod
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from types import ModuleType
from typing import ClassVar, NoReturn
from uuid import uuid4
from zoneinfo import ZoneInfo

import anyio

from foundation.core.config.settings import ConfigurationError
from foundation.core.exceptions.exception_handler import BaseExceptionHandler
from foundation.core.logging.context import request_id as log_request_id
from foundation.entry.cli.command import Command
from foundation.entry.cli.discovery import CommandDiscoveryError, collect_commands
from foundation.entry.cli.recording import (
    CommandRunEnd,
    RunStatus,
    TriggerSource,
)
from foundation.entry.schedule.launcher import LaunchedRun, RunLauncher
from foundation.entry.schedule.schedule_file import ScheduleEntry, parse_schedule
from foundation.entry.worker.base_worker import BaseWorker, WorkerContext

logger = logging.getLogger("app")

# Applied when a command declares no timeout_seconds.
DEFAULT_TIMEOUT_SECONDS = 3600
# Seconds between SIGTERM and SIGKILL for a timed-out or interrupted run.
KILL_GRACE_SECONDS = 5.0
# Bounded wait for the operating system to reap a killed child.
_REAP_SECONDS = 1.0


class ScheduledRunError(RuntimeError):
    """A scheduled run the child process could not report itself (timeout/signal)."""


@dataclass(frozen=True, slots=True)
class ScheduledJob:
    """A schedule entry joined with its command's scheduler policy."""

    # The validated schedule line.
    entry: ScheduleEntry
    # Whether a new run may start while a run of the same command is active.
    allow_overlap: bool
    # Seconds before the run is terminated.
    timeout_seconds: int


@dataclass(slots=True)
class _ActiveRun:
    """One run started by the scheduler."""

    job: ScheduledJob
    # Scheduler execution ID, logged with every state change of this run.
    run_id: str
    process: LaunchedRun
    # The run's exit status.
    waiter: "asyncio.Future[int]"
    started: float
    deadline: float
    # Monotonic time the scheduler sent SIGTERM, if it did.
    terminated_at: float | None = None
    killed: bool = False
    # Why the scheduler stopped the run: "timeout" or "shutdown".
    stop_reason: str | None = None


@dataclass(slots=True)
class _SchedulerState:
    """Running state of one scheduler lifespan, owned by that lifespan."""

    jobs: tuple[ScheduledJob, ...]
    timezone: ZoneInfo
    # Starts every run; opened and closed by the scheduler lifespan.
    launcher: RunLauncher
    # Console options passed to every run, such as the selected env file.
    options: tuple[str, ...]
    exception_handler: BaseExceptionHandler
    # Closes run records the scheduler had to stop; None records nothing.
    record_end: Callable[[CommandRunEnd], Awaitable[None]] | None = None
    # Last evaluated minute since the epoch; None until the first iteration.
    last_minute: int | None = None
    active: list[_ActiveRun] = field(default_factory=list)


class BaseScheduleWorker(BaseWorker):
    """Host-neutral scheduler; a project subclass supplies commands and paths.

    Subclasses declare ``name``/``description``, the trusted ``commands`` package,
    the ``cli_path`` console entry and implement ``schedule_path``. Command
    policies come from ``@command(..., allow_overlap=..., timeout_seconds=...)``.
    """

    # Polling interval; minute boundaries are detected within one second.
    interval_seconds = 1.0
    # Trusted package scanned for command declarations (same as the console).
    commands: ClassVar[ModuleType]
    # Host built-in commands, as passed to the console; scheduled like others.
    builtin_commands: ClassVar[tuple[Command, ...]] = ()
    # Console entry executed with the current interpreter for every run.
    cli_path: ClassVar[Path]

    def __init__(self) -> None:
        """Start inactive; a lifespan creates the state and clears it."""
        self._state: _SchedulerState | None = None

    @abstractmethod
    def schedule_path(self, context: WorkerContext) -> Path:
        """Return the schedule file selected by the loaded configuration."""

    async def validate(self, context: WorkerContext) -> None:
        """Reject an unreadable file, invalid lines, unknown commands or arguments."""
        await super().validate(context)
        await anyio.to_thread.run_sync(self.load_jobs, context)

    def load_jobs(self, context: WorkerContext) -> tuple[ScheduledJob, ...]:
        """Read and validate the configured schedule; synchronous file and imports."""
        return self.load_jobs_from(self.schedule_path(context))

    def load_jobs_from(self, path: Path) -> tuple[ScheduledJob, ...]:
        """Read and validate one schedule file, as checks and status commands do."""
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as error:
            raise ConfigurationError(f"Cannot read schedule file: {path}") from error
        entries = parse_schedule(text, source=path.name)
        try:
            commands = collect_commands(self.commands, self.builtin_commands)
        except CommandDiscoveryError as error:
            raise ConfigurationError(str(error)) from error
        jobs = []
        for entry in entries:
            command = commands.get(entry.command)
            if command is None:
                raise ConfigurationError(
                    f"{path.name}:{entry.line}: unknown command {entry.command}"
                )
            if not command.record_runs:
                raise ConfigurationError(
                    f"{path.name}:{entry.line}: {entry.command} must declare"
                    " record_runs=True to be scheduled"
                )
            _check_arguments(command, entry, source=path.name)
            jobs.append(
                ScheduledJob(
                    entry,
                    allow_overlap=command.allow_overlap,
                    timeout_seconds=command.timeout_seconds or DEFAULT_TIMEOUT_SECONDS,
                )
            )
        return tuple(jobs)

    @asynccontextmanager
    async def lifespan(self, context: WorkerContext) -> AsyncGenerator[None, None]:
        """Own the child processes; stop them within the graceful budget on exit."""
        if self._state is not None:
            raise RuntimeError("Scheduler lifespan is already active")
        jobs = await anyio.to_thread.run_sync(self.load_jobs, context)
        state = _SchedulerState(
            jobs=jobs,
            timezone=ZoneInfo(context.settings.app_timezone),
            launcher=RunLauncher(
                (sys.executable, str(self.cli_path)),
                [(job.entry.command, *job.entry.arguments) for job in jobs],
            ),
            options=("--env-file", str(context.env_file)),
            exception_handler=context.exception_handler,
            record_end=lambda end: self.record_end(context, end),
        )
        self._state = state
        try:
            await state.launcher.open()
            logger.info(
                "Scheduler started: entries=%d timezone=%s",
                len(jobs),
                context.settings.app_timezone,
            )
            yield
        finally:
            try:
                await _drain(state, context.settings.worker_graceful_timeout_seconds)
            finally:
                self._state = None
                await state.launcher.aclose()

    async def record_end(self, context: WorkerContext, end: CommandRunEnd) -> None:
        """Close the record of a run stopped by the scheduler or by a signal.

        Hosts persist through the same recorder as the CLI boundary, which only
        updates records that are still running.
        """

    async def run_once(self, context: WorkerContext) -> None:
        """Collect finished runs, enforce timeouts, then start newly due entries."""
        state = self._state
        if state is None:
            raise RuntimeError("Scheduler lifespan is not active")
        await tick(state, now=time.time(), monotonic=time.monotonic())


def _check_arguments(command: Command, entry: ScheduleEntry, *, source: str) -> None:
    """Parse the entry's arguments with the command's own parser at startup.

    A typo would otherwise only surface as a failing child process every run.
    """
    try:
        parse_arguments(command, entry.arguments)
    except ArgumentCheckError as error:
        raise ConfigurationError(
            f"{source}:{entry.line}: invalid arguments for {command.name}: {error}"
        ) from None


def parse_arguments(command: Command, arguments: Sequence[str]) -> argparse.Namespace:
    """Parse with the command's own parser, raising instead of exiting."""
    parser = _CheckingParser(prog=command.name, add_help=False)
    if command.configure is not None:
        command.configure(parser)
    return parser.parse_args(list(arguments))


class ArgumentCheckError(Exception):
    """An argparse rejection captured instead of exiting the process."""


class _CheckingParser(argparse.ArgumentParser):
    """Raise on invalid arguments instead of printing usage and exiting."""

    def error(self, message: str) -> NoReturn:
        """Report the argparse message to the caller."""
        raise ArgumentCheckError(message)

    def exit(self, status: int = 0, message: str | None = None) -> NoReturn:
        """Treat help or version actions as invalid scheduled arguments."""
        raise ArgumentCheckError(message or "unexpected exit")


async def tick(state: _SchedulerState, *, now: float, monotonic: float) -> None:
    """One bounded scheduler iteration; clocks are injected for tests."""
    await _collect(state, monotonic)
    _enforce_timeouts(state, monotonic)
    minute = int(now // 60)
    if state.last_minute is None:
        # Start with the next full minute; a partial first minute is not run.
        state.last_minute = minute
        return
    if minute <= state.last_minute:
        return
    skipped = minute - state.last_minute - 1
    if skipped:
        logger.warning(
            "Scheduler skipped minutes without running them: count=%d", skipped
        )
    state.last_minute = minute
    moment = datetime.fromtimestamp(minute * 60, state.timezone)
    for job in state.jobs:
        if job.entry.is_due(moment):
            await _start(state, job, monotonic)


async def _start(state: _SchedulerState, job: ScheduledJob, monotonic: float) -> None:
    """Start one run unless overlap is forbidden and a run is still active."""
    entry = job.entry
    if not job.allow_overlap and any(
        run.job.entry.command == entry.command for run in state.active
    ):
        logger.warning(
            "Scheduled run skipped, previous run still active: command=%s line=%d",
            entry.command,
            entry.line,
        )
        return
    run_id = uuid4().hex
    with _correlated(run_id):
        await _spawn(state, job, run_id, monotonic)


@contextmanager
def _correlated(run_id: str) -> Iterator[None]:
    """Scheduler logs and reports about one run carry its ID as the request ID."""
    token = log_request_id.set(run_id)
    try:
        yield
    finally:
        log_request_id.reset(token)


async def _spawn(
    state: _SchedulerState, job: ScheduledJob, run_id: str, monotonic: float
) -> None:
    """Start the child with the run ID as its request ID and track it."""
    entry = job.entry
    try:
        process = await state.launcher.start(
            (
                *state.options,
                "--request-id",
                run_id,
                "--trigger",
                TriggerSource.SCHEDULE.value,
                entry.command,
                *entry.arguments,
            )
        )
    except OSError as error:
        error.add_note(f"Scheduled run start failed: command={entry.command}")
        await state.exception_handler.handle_report_async(error, boundary="worker")
        return
    logger.info(
        "Scheduled run started: command=%s line=%d run_id=%s pid=%d",
        entry.command,
        entry.line,
        run_id,
        process.pid,
    )
    state.active.append(
        _ActiveRun(
            job=job,
            run_id=run_id,
            process=process,
            waiter=process.exited,
            started=monotonic,
            deadline=monotonic + job.timeout_seconds,
        )
    )


async def _collect(state: _SchedulerState, monotonic: float) -> None:
    """Log every finished run; report runs the child could not report itself."""
    finished = [run for run in state.active if run.waiter.done()]
    for run in finished:
        state.active.remove(run)
        with _correlated(run.run_id):
            await _finish(state, run, monotonic)


async def _finish(state: _SchedulerState, run: _ActiveRun, monotonic: float) -> None:
    """Record one exit; command failures are reported by the command itself.

    Runs the scheduler stopped, or that a signal killed, could not close their
    own record, so the scheduler closes it; timeouts and signals also alarm.
    """
    entry = run.job.entry
    exit_code = run.waiter.result()
    elapsed = monotonic - run.started
    if run.stop_reason == "shutdown":
        logger.warning(
            "Scheduled run interrupted by scheduler shutdown: command=%s run_id=%s",
            entry.command,
            run.run_id,
        )
        await _record_end(
            state, run, RunStatus.KILLED, exit_code, "Interrupted by shutdown"
        )
        return
    if run.stop_reason == "timeout" or exit_code < 0:
        reason = (
            f"timed out after {run.job.timeout_seconds}s"
            if run.stop_reason == "timeout"
            else f"terminated by signal {-exit_code}"
        )
        status = (
            RunStatus.TIMED_OUT if run.stop_reason == "timeout" else RunStatus.KILLED
        )
        await _record_end(state, run, status, exit_code, f"Scheduled run {reason}")
        error = ScheduledRunError(
            f"Scheduled run {reason}: command={entry.command} line={entry.line}"
            f" run_id={run.run_id}"
        )
        await state.exception_handler.handle_report_async(error, boundary="worker")
        return
    log = logger.info if exit_code == 0 else logger.warning
    log(
        "Scheduled run finished: command=%s run_id=%s exit_code=%d elapsed=%.1fs",
        entry.command,
        run.run_id,
        exit_code,
        elapsed,
    )


async def _record_end(
    state: _SchedulerState,
    run: _ActiveRun,
    status: RunStatus,
    exit_code: int,
    summary: str,
) -> None:
    """Close a run record on the child's behalf; failures are reported, not raised."""
    if state.record_end is None:
        return
    end = CommandRunEnd(
        request_id=run.run_id,
        status=status,
        exit_code=exit_code,
        finished_at=int(time.time()),
        elapsed_ms=max(int((time.monotonic() - run.started) * 1000), 0),
        error_summary=summary,
    )
    try:
        await state.record_end(end)
    except Exception as error:  # noqa: BLE001 - the scheduler keeps running.
        error.add_note(f"Closing run record failed: run_id={run.run_id}")
        await state.exception_handler.handle_report_async(error, boundary="worker")


def _enforce_timeouts(state: _SchedulerState, monotonic: float) -> None:
    """SIGTERM runs past their deadline, then SIGKILL after the grace period."""
    for run in state.active:
        if run.terminated_at is None and monotonic >= run.deadline:
            run.stop_reason = "timeout"
            _terminate(run, monotonic)
        elif _kill_due(run, monotonic):
            _kill(run)


def _kill_due(run: _ActiveRun, monotonic: float) -> bool:
    """Whether a terminated run ignored SIGTERM for the whole grace period."""
    return (
        run.terminated_at is not None
        and not run.killed
        and monotonic >= run.terminated_at + KILL_GRACE_SECONDS
    )


def _terminate(run: _ActiveRun, monotonic: float) -> None:
    """Ask the child to stop; it may already have exited."""
    run.terminated_at = monotonic
    with suppress(ProcessLookupError):
        run.process.send_signal(signal.SIGTERM)


def _kill(run: _ActiveRun) -> None:
    """Force the child to stop; it may already have exited."""
    run.killed = True
    with suppress(ProcessLookupError):
        run.process.kill()


async def _drain(state: _SchedulerState, graceful_seconds: float) -> None:
    """Wait for active runs, then terminate and kill them within the budget.

    The total stays close to the worker graceful timeout so the process-control
    wait and the container stop grace period remain sufficient. Interrupted
    commands are resumable by contract and run again at their next schedule.
    """
    if not state.active:
        return
    logger.info("Scheduler draining active runs: count=%d", len(state.active))
    try:
        wait_seconds = max(graceful_seconds - KILL_GRACE_SECONDS, 0)
        await _wait(state, wait_seconds)
        for run in state.active:
            if not run.waiter.done():
                run.stop_reason = run.stop_reason or "shutdown"
                _terminate(run, time.monotonic())
        await _wait(state, KILL_GRACE_SECONDS)
    finally:
        for run in state.active:
            if not run.waiter.done():
                _kill(run)
        await _wait(state, _REAP_SECONDS)
        await _collect(state, time.monotonic())
        for run in state.active:
            run.waiter.cancel()
            logger.error(
                "Scheduled run not reaped at shutdown: command=%s pid=%d",
                run.job.entry.command,
                run.process.pid,
            )
        state.active.clear()


async def _wait(state: _SchedulerState, seconds: float) -> None:
    """Wait until every active run exits or the bounded time passes."""
    pending = [run.waiter for run in state.active if not run.waiter.done()]
    if pending and seconds > 0:
        await asyncio.wait(pending, timeout=seconds)
