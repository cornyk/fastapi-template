"""schedule:check, schedule:status and schedule:runs over the host's run records.

The host owns the command run table; these commands only need the protocols
below and read status and trigger codes from foundation.entry.cli.recording.
The host passes a ScheduleCommandHost with its schedule file location, its
scheduler and the dependency provider of its run store (usually
foundation.patterns.command_run_sql.command_run_store).
"""

import argparse
import shlex
import time
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol
from zoneinfo import ZoneInfo

import anyio
from fastapi import Depends

from foundation.core.config.settings import Settings
from foundation.core.resources.bindings import get_settings
from foundation.core.resources.injection import DependencyOverrides
from foundation.entry.cli.command import Command
from foundation.entry.cli.recording import (
    RUN_STATUS_CODES,
    TRIGGER_SOURCE_CODES,
    RunStatus,
    TriggerSource,
)
from foundation.entry.console import (
    CommandError,
    format_elapsed,
    format_table,
    format_time,
)

if TYPE_CHECKING:
    from foundation.entry.schedule.schedule_worker import BaseScheduleWorker

# An entry whose due time passed this long ago without a start record is missed.
MISSED_GRACE = timedelta(seconds=120)


class RunRecord(Protocol):
    """One stored command run as displayed (codes from recording)."""

    request_id: str
    command: str
    arguments: str
    trigger_source: int
    status: int
    exit_code: int
    started_at: int
    finished_at: int
    elapsed_ms: int
    host: str
    pid: int
    error_summary: str


class RunStore(Protocol):
    """Read access to the host's run records, plus its table check."""

    async def check_table(self) -> None:
        """Raise ConfigurationError when the table or a column is missing."""
        ...

    async def get(self, request_id: str) -> RunRecord | None:
        """One run by correlation ID."""
        ...

    async def list_recent(
        self,
        *,
        command: str | None,
        trigger_source: int | None,
        status: int | None,
        limit: int,
    ) -> list[RunRecord]:
        """Runs newest first, filtered by the given codes."""
        ...

    async def latest_scheduled(
        self, entries: Collection[tuple[str, str]]
    ) -> Mapping[tuple[str, str], RunRecord]:
        """The most recent scheduled run of each (command, arguments) pair.

        arguments is the shell-quoted argument string the scheduler records
        (shlex.join of the entry's arguments). Manual runs do not count.
        """
        ...


@dataclass(frozen=True, slots=True)
class ScheduleCommandHost:
    """What the schedule commands need from the host, all loaded lazily."""

    # Schedule file selected by the loaded settings.
    schedule_path: Callable[[Settings], Path]
    # Creates the host's scheduler (imported on execution, not on discovery).
    scheduler: Callable[[], "BaseScheduleWorker"]
    # Dependency provider of the host's RunStore, such as
    # foundation.patterns.command_run_sql.command_run_store(model).
    run_store: Callable[..., Any]
    # Default and largest number of runs listed by schedule:runs.
    list_limit_default: int = 20
    list_limit_max: int = 100


async def get_run_store() -> RunStore:
    """Bound to the host's store when a schedule command is selected."""
    raise RuntimeError("Command run store is not bound")


def schedule_commands(host: ScheduleCommandHost) -> tuple[Command, ...]:
    """Build schedule:check, schedule:status and schedule:runs for one host."""
    if not 1 <= host.list_limit_default <= host.list_limit_max:
        raise ValueError("list_limit_default must be within 1..list_limit_max")
    status_names = {code: status.value for status, code in RUN_STATUS_CODES.items()}
    trigger_names = {
        code: source.value for source, code in TRIGGER_SOURCE_CODES.items()
    }
    running = RUN_STATUS_CODES[RunStatus.RUNNING]

    def bind(args: argparse.Namespace) -> DependencyOverrides:
        """Load the host's store only for the selected command."""
        return {get_run_store: host.run_store}

    def load_jobs(settings: Settings) -> tuple[Path, Any]:
        """Validate the schedule exactly as the scheduler does at start."""
        path = host.schedule_path(settings)
        return path, host.scheduler().load_jobs_from(path)

    def configure_check(parser: argparse.ArgumentParser) -> None:
        """Environments without a database (such as CI) check the file only."""
        parser.add_argument(
            "--skip-database",
            action="store_true",
            help="Only validate the schedule file, without connecting to the database",
        )

    async def check(
        args: argparse.Namespace,
        settings: Settings = Depends(get_settings),
        store: RunStore = Depends(get_run_store),
    ) -> int:
        """Same validation as scheduler start; failures exit as configuration errors."""
        path, jobs = await anyio.to_thread.run_sync(load_jobs, settings)
        print(f"Schedule: {path.name}  Timezone: {settings.app_timezone}")
        print(
            format_table(
                ["LINE", "SCHEDULE", "COMMAND", "OVERLAP", "TIMEOUT"],
                [
                    [
                        str(job.entry.line),
                        job.entry.expression,
                        " ".join([job.entry.command, *job.entry.arguments]),
                        "allowed" if job.allow_overlap else "skip",
                        f"{job.timeout_seconds}s",
                    ]
                    for job in jobs
                ],
            )
        )
        if args.skip_database:
            print("command_runs: skipped")
        else:
            await store.check_table()
            print("command_runs: ok")
        print("Schedule check passed")
        return 0

    def result(last: RunRecord | None) -> str:
        """Status name, with the exit code for failures."""
        if last is None:
            return "never"
        name = status_names.get(last.status, str(last.status))
        if last.status == running or last.exit_code == 0:
            return name
        return f"{name} ({last.exit_code})"

    async def status(
        args: argparse.Namespace,
        settings: Settings = Depends(get_settings),
        store: RunStore = Depends(get_run_store),
    ) -> int:
        """One row per entry; returns 1 when any entry missed its run."""
        path, jobs = await anyio.to_thread.run_sync(load_jobs, settings)
        keys = {
            job: (job.entry.command, shlex.join(job.entry.arguments)) for job in jobs
        }
        latest = await store.latest_scheduled(set(keys.values()))
        timezone = ZoneInfo(settings.app_timezone)
        now = datetime.fromtimestamp(time.time(), timezone)
        rows = []
        missed = 0
        for job in jobs:
            entry = job.entry
            last = latest.get(keys[job])
            # A run still "running" past its timeout was killed without closing
            # its record (SIGKILL, OOM, lost host); it no longer hides a miss.
            stale = (
                last is not None
                and last.status == running
                and last.started_at + job.timeout_seconds + MISSED_GRACE.seconds
                < now.timestamp()
            )
            # Missed: no start since the last due time before the grace period and
            # nothing still running. Never-run entries lack a baseline (new
            # environment or entry), so they only show "never".
            previous = entry.previous_due(now - MISSED_GRACE)
            overdue = (
                last is not None
                and last.started_at < previous.timestamp()
                and (last.status != running or stale)
            )
            missed += overdue
            rows.append(
                [
                    entry.expression,
                    " ".join([entry.command, *entry.arguments]),
                    format_time(last.started_at, timezone) if last else "-",
                    f"{result(last)} (stale)" if stale else result(last),
                    format_elapsed(last.elapsed_ms)
                    if last and last.elapsed_ms
                    else "-",
                    entry.next_due(now).strftime("%Y-%m-%d %H:%M:%S"),
                    "MISSED" if overdue else "ok",
                ]
            )
        print(f"Schedule: {path.name}  Timezone: {timezone.key}")
        print(
            format_table(
                ["SCHEDULE", "COMMAND", "LAST START", "RESULT", "ELAPSED", "NEXT"]
                + ["CHECK"],
                rows,
            )
        )
        return 1 if missed else 0

    def limit(value: str) -> int:
        """A count within 1..list_limit_max."""
        number = int(value)
        if not 1 <= number <= host.list_limit_max:
            raise argparse.ArgumentTypeError(f"expected 1 to {host.list_limit_max}")
        return number

    def configure_runs(parser: argparse.ArgumentParser) -> None:
        """Optional filters; --show prints one run and excludes filters."""
        # args.command holds the subcommand name, so the filter uses another dest.
        parser.add_argument(
            "--command",
            dest="command_filter",
            metavar="NAME",
            help="Only runs of this command",
        )
        parser.add_argument(
            "--source",
            choices=[source.value for source in TriggerSource],
            help="Only manual or scheduled runs",
        )
        parser.add_argument(
            "--status",
            choices=[status.value for status in RunStatus],
            help="Only runs in this status",
        )
        parser.add_argument(
            "--limit",
            type=limit,
            default=host.list_limit_default,
            help=f"Number of runs, 1-{host.list_limit_max}"
            f" (default {host.list_limit_default})",
        )
        parser.add_argument(
            "--show", metavar="REQUEST_ID", help="Show one run in detail"
        )

    def print_detail(record: RunRecord, timezone: ZoneInfo) -> None:
        """One labelled line per field."""
        fields = (
            ("Request ID", record.request_id),
            ("Command", record.command),
            ("Arguments", record.arguments or "-"),
            ("Trigger", trigger_names.get(record.trigger_source, "?")),
            ("Status", status_names.get(record.status, "?")),
            ("Exit code", str(record.exit_code)),
            ("Started", format_time(record.started_at, timezone)),
            ("Finished", format_time(record.finished_at, timezone)),
            (
                "Elapsed",
                format_elapsed(record.elapsed_ms) if record.finished_at else "-",
            ),
            ("Host", f"{record.host} (pid {record.pid})"),
            ("Error", record.error_summary or "-"),
        )
        width = max(len(label) for label, _ in fields) + 2
        for label, value in fields:
            print(f"{(label + ':').ljust(width)}{value}")

    async def runs(
        args: argparse.Namespace,
        settings: Settings = Depends(get_settings),
        store: RunStore = Depends(get_run_store),
    ) -> int:
        """Read-only listing; a missing --show record returns 1."""
        timezone = ZoneInfo(settings.app_timezone)
        if args.show is not None:
            if args.command_filter or args.source or args.status:
                raise CommandError("--show cannot be combined with filters")
            record = await store.get(args.show)
            if record is None:
                print(f"No run found: request_id={args.show}")
                return 1
            print_detail(record, timezone)
            return 0
        records = await store.list_recent(
            command=args.command_filter,
            trigger_source=(
                TRIGGER_SOURCE_CODES[TriggerSource(args.source)]
                if args.source
                else None
            ),
            status=RUN_STATUS_CODES[RunStatus(args.status)] if args.status else None,
            limit=args.limit,
        )
        print(
            format_table(
                ["STARTED", "COMMAND", "TRIGGER", "STATUS", "EXIT", "ELAPSED"]
                + ["REQUEST ID"],
                [
                    [
                        format_time(record.started_at, timezone),
                        record.command,
                        trigger_names.get(record.trigger_source, "?"),
                        status_names.get(record.status, "?"),
                        str(record.exit_code),
                        format_elapsed(record.elapsed_ms)
                        if record.finished_at
                        else "-",
                        record.request_id,
                    ]
                    for record in records
                ],
            )
        )
        return 0

    return (
        Command(
            "schedule:check",
            "Validate the schedule file and the command_runs table",
            check,
            configure=configure_check,
            example="./cli.sh schedule:check [--skip-database]",
            bind=bind,
        ),
        Command(
            "schedule:status",
            "Show last and next run of every schedule entry",
            status,
            example="./cli.sh schedule:status",
            bind=bind,
        ),
        Command(
            "schedule:runs",
            "List recorded command runs or show one by request ID",
            runs,
            configure=configure_runs,
            example="./cli.sh schedule:runs --command report:build --limit 20",
            bind=bind,
        ),
    )
