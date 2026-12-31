"""Command run records: the contract between the CLI boundary and its host.

A command declared with ``record_runs=True`` writes one record when it starts
and updates it when it ends. The host supplies a ``CommandRunRecorder`` as a
dependency-injected callable: usually the shared SQL store over its own table
(foundation.patterns.command_run_sql), or its own implementation. This module
imports no database client. The scheduler uses the
same recorder to close records for runs it had to stop.
"""

import re
from dataclasses import dataclass
from enum import Enum
from typing import Protocol

# Correlation ID format shared with HTTP request IDs.
REQUEST_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,64}")
# Bounds for stored text; longer values are truncated, never rejected.
ARGUMENTS_MAX_CHARS = 1000
ERROR_SUMMARY_MAX_CHARS = 500


class TriggerSource(Enum):
    """Who started a run; scheduled children receive --trigger schedule."""

    MANUAL = "manual"
    SCHEDULE = "schedule"


class RunStatus(Enum):
    """Lifecycle of one recorded run."""

    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    KILLED = "killed"


# Persisted codes shared with host tables (foundation.patterns.command_run_sql);
# never renumber or reuse.
TRIGGER_SOURCE_CODES: dict[TriggerSource, int] = {
    TriggerSource.MANUAL: 1,
    TriggerSource.SCHEDULE: 2,
}
RUN_STATUS_CODES: dict[RunStatus, int] = {
    RunStatus.RUNNING: 1,
    RunStatus.SUCCEEDED: 2,
    RunStatus.FAILED: 3,
    RunStatus.TIMED_OUT: 4,
    RunStatus.KILLED: 5,
}
# Columns a host table must provide for the shared SQL store, with a unique
# constraint on request_id. The host owns the table (name, types, indexes,
# extra columns, which need database defaults). Types: id integer primary
# key; request_id text (>=64); command text (>=100); arguments text
# (>= ARGUMENTS_MAX_CHARS); host text (>=255); error_summary text
# (>= ERROR_SUMMARY_MAX_CHARS); the rest integers (times in Unix seconds,
# elapsed in milliseconds, deleted_at 0 when active).
COMMAND_RUN_REQUIRED_COLUMNS = (
    "id",
    "request_id",
    "command",
    "arguments",
    "trigger_source",
    "status",
    "exit_code",
    "started_at",
    "finished_at",
    "elapsed_ms",
    "host",
    "pid",
    "error_summary",
    "created_at",
    "updated_at",
    "deleted_at",
)


@dataclass(frozen=True, slots=True)
class CommandRunStart:
    """Facts known when a recorded command starts."""

    request_id: str
    command: str
    # Command arguments joined shell-style, truncated to ARGUMENTS_MAX_CHARS.
    arguments: str
    trigger_source: TriggerSource
    # Unix seconds.
    started_at: int
    host: str
    pid: int


@dataclass(frozen=True, slots=True)
class CommandRunEnd:
    """Final outcome; recorders only update records that are still running."""

    request_id: str
    status: RunStatus
    exit_code: int
    # Unix seconds.
    finished_at: int
    elapsed_ms: int
    # Exception type and message, truncated to ERROR_SUMMARY_MAX_CHARS.
    error_summary: str = ""


class CommandRunRecorder(Protocol):
    """Host persistence for run records; each call commits on its own."""

    async def start(self, run: CommandRunStart) -> None:
        """Persist a running record; failing prevents the command from running."""
        ...

    async def finish(self, end: CommandRunEnd) -> bool:
        """Close a running record; return False when none was still running."""
        ...


class CommandExitError(RuntimeError):
    """A recorded command returned a nonzero exit code without raising."""


def truncate(text: str, limit: int) -> str:
    """Bound stored text, marking truncation."""
    return text if len(text) <= limit else text[: limit - 3] + "..."


def summarize(error: BaseException) -> str:
    """Exception type and first message line, bounded for storage."""
    message = str(error).splitlines()[0] if str(error) else ""
    text = f"{type(error).__name__}: {message}" if message else type(error).__name__
    return truncate(text, ERROR_SUMMARY_MAX_CHARS)
