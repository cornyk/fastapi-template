"""Parse the crontab-style schedule file executed by the scheduler worker.

Each non-comment line holds five standard cron time fields (or an ``@hourly``
style alias) followed by a console command name and its arguments, exactly as
typed after ``./cli.sh``. Lines are never passed to a shell: redirection, pipes,
variables and environment lines such as ``CRON_TZ`` are rejected instead of being
silently ignored. All times use the application timezone chosen by the caller.
"""

import re
import shlex
from dataclasses import dataclass
from datetime import datetime

from croniter import croniter

from foundation.core.config.settings import ConfigurationError
from foundation.entry.cli.command import COMMAND_NAME_PATTERN

# Standard aliases accepted in place of the five time fields; @reboot has no
# meaning for a resident scheduler and is rejected with a dedicated message.
_ALIASES = frozenset(
    {"@yearly", "@annually", "@monthly", "@weekly", "@daily", "@midnight", "@hourly"}
)
# Minute, hour, day of month, month and day of week.
_TIME_FIELDS = 5
# crontab environment lines (NAME=value) are not supported.
_VARIABLE_LINE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\s*=")
# Shell syntax that crontab would interpret but the scheduler never executes.
_SHELL_CHARACTERS = frozenset("|&;<>$`")
# The scheduler passes its own configuration file to every child process.
_ENV_FILE_OPTION = "--env-file"


class ScheduleFileError(ConfigurationError):
    """An invalid schedule line, reported with its source and line number."""


@dataclass(frozen=True, slots=True)
class ScheduleEntry:
    """One validated schedule line; arguments exclude the selected env file."""

    # 1-based line number in the schedule file, used in logs and errors.
    line: int
    # Five cron time fields joined by single spaces, or a supported alias.
    expression: str
    # Console command name, as listed by ./cli.sh list.
    command: str
    # Command arguments after shell-style quote removal, without --env-file.
    arguments: tuple[str, ...]

    def is_due(self, minute: datetime) -> bool:
        """Return whether this entry fires in the given timezone-aware minute."""
        return croniter.match(self.expression, minute)

    def previous_due(self, moment: datetime) -> datetime:
        """Latest fire time at or before a timezone-aware moment."""
        due: datetime = croniter(self.expression, moment).get_prev(datetime)
        return due

    def next_due(self, moment: datetime) -> datetime:
        """Earliest fire time after a timezone-aware moment."""
        due: datetime = croniter(self.expression, moment).get_next(datetime)
        return due


def parse_schedule(text: str, *, source: str) -> tuple[ScheduleEntry, ...]:
    """Validate every line, rejecting the whole file on the first invalid one.

    A partially loaded schedule would silently drop tasks, so any error stops
    the scheduler from starting. Command names are checked against the
    discovered commands by the caller; this parser only checks their form.
    """
    entries: list[ScheduleEntry] = []
    for number, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        entries.append(_parse_line(line, number=number, source=source))
    return tuple(entries)


def _parse_line(line: str, *, number: int, source: str) -> ScheduleEntry:
    """Split one non-comment line into its time expression and command."""

    def fail(reason: str) -> ScheduleFileError:
        """Build an error naming the file and line, without echoing the content."""
        return ScheduleFileError(f"{source}:{number}: {reason}")

    if _VARIABLE_LINE.match(line):
        raise fail(
            "environment lines such as CRON_TZ are not supported; "
            "times use APP_TIMEZONE"
        )
    try:
        tokens = shlex.split(line)
    except ValueError:
        raise fail("unbalanced quotes") from None
    if tokens[0].startswith("@"):
        if tokens[0] == "@reboot":
            raise fail("@reboot is not supported")
        if tokens[0] not in _ALIASES:
            raise fail("unknown schedule alias")
        expression, rest = tokens[0], tokens[1:]
    else:
        fields = tokens[:_TIME_FIELDS]
        rest = tokens[_TIME_FIELDS:]
        expression = " ".join(fields)
        if len(fields) < _TIME_FIELDS or not croniter.is_valid(expression, strict=True):
            raise fail("expected five valid cron time fields")
    if not rest:
        raise fail("missing command")
    command, *arguments = rest
    if not COMMAND_NAME_PATTERN.fullmatch(command):
        raise fail("expected a console command name such as cache:clean, not a path")
    for argument in arguments:
        if _SHELL_CHARACTERS.intersection(argument):
            raise fail("shell syntax is not supported")
        if argument == _ENV_FILE_OPTION or argument.startswith(_ENV_FILE_OPTION + "="):
            raise fail("--env-file is supplied by the scheduler")
    return ScheduleEntry(number, expression, command, tuple(arguments))
