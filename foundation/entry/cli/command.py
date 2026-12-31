"""Declarative command metadata; decorating a handler has no registry side effects."""

import argparse
import inspect
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from foundation.core.config.settings import RequiredProfile

if TYPE_CHECKING:
    from foundation.core.resources.injection import DependencyOverrides

CommandHandler = Callable[..., Awaitable[int]]
ParserConfigurer = Callable[[argparse.ArgumentParser], None]
CommandBindings = Callable[[argparse.Namespace], "DependencyOverrides"]
# "group:action" or a bare "action"; each part is lowercase snake_case. Project
# commands use a group; bare names are reserved for built-ins and fixtures.
COMMAND_NAME_PATTERN = re.compile(r"[a-z][a-z0-9_]*(?::[a-z][a-z0-9_]*)?")
# Upper bound for a declared scheduler timeout; longer work must be split or queued.
MAX_TIMEOUT_SECONDS = 86400


@dataclass(frozen=True, slots=True)
class Command:
    """Immutable declaration discovered from its handler's defining module.

    configure adds parser arguments synchronously; handler performs the async
    operation and returns its exit code. Metadata is safe CLI display text, not
    a signal to load settings or connect services during import.
    """

    # Unique CLI name ("group:action" or bare), used as the discovery key.
    name: str
    # Nonempty ASCII summary displayed in command lists and parser help.
    description: str
    # Async implementation; its integer result becomes the process exit code.
    handler: CommandHandler
    # Optional synchronous parser setup, called without opening runtime resources.
    configure: ParserConfigurer | None = None
    # Optional ASCII invocation shown alongside help text.
    example: str | None = None
    # Optional bindings loaded only for this execution. Host overrides take precedence.
    # It only imports and maps providers: the scheduler's launcher also calls it to
    # load a command ahead of its runs.
    bind: CommandBindings | None = None
    # Connection profiles validated before the execution's runtime opens.
    requires: tuple[RequiredProfile, ...] = ()
    # Scheduler policy: whether a new scheduled run may start while one is active.
    # Manual invocations are not restricted; the command stays idempotent either way.
    allow_overlap: bool = False
    # Scheduler policy: seconds before a scheduled run is terminated; None uses
    # the scheduler default. Manual invocations are not limited by this value.
    timeout_seconds: int | None = None
    # Write a run record at start and end through the host recorder; required
    # for commands in the schedule so every scheduled run is traceable.
    record_runs: bool = False

    @property
    def group(self) -> str:
        """The part before the colon, or an empty string for a bare name."""
        return self.name.partition(":")[0] if ":" in self.name else ""

    def __post_init__(self) -> None:
        """Reject ambiguous command names and empty or non-English CLI metadata."""
        if not COMMAND_NAME_PATTERN.fullmatch(self.name):
            raise ValueError("Invalid command name")
        if not inspect.iscoroutinefunction(self.handler):
            raise ValueError("Command handlers must be async functions")
        if not self.description.strip() or not self.description.isascii():
            raise ValueError("Command descriptions must be nonempty ASCII text")
        if self.example is not None and (
            not self.example.strip() or not self.example.isascii()
        ):
            raise ValueError("Command examples must be nonempty ASCII text")
        if type(self.allow_overlap) is not bool:
            raise ValueError("Command allow_overlap must be a boolean")
        if type(self.record_runs) is not bool:
            raise ValueError("Command record_runs must be a boolean")
        if self.timeout_seconds is not None and (
            type(self.timeout_seconds) is not int
            or not 1 <= self.timeout_seconds <= MAX_TIMEOUT_SECONDS
        ):
            raise ValueError(
                "Command timeout_seconds must be an integer"
                f" from 1 to {MAX_TIMEOUT_SECONDS}"
            )


def command(
    name: str,
    *,
    description: str,
    configure: ParserConfigurer | None = None,
    example: str | None = None,
    bind: CommandBindings | None = None,
    requires: tuple[RequiredProfile, ...] = (),
    allow_overlap: bool = False,
    timeout_seconds: int | None = None,
    record_runs: bool = False,
) -> Callable[[CommandHandler], Command]:
    """Replace an async handler with its local, immutable command declaration.

    There is no process-wide registry and no handler execution during decoration.
    Discovery later accepts only declarations owned by each visited module, so
    importing a command into another module does not register it twice.
    """

    def decorate(handler: CommandHandler) -> Command:
        """Capture this handler and metadata without executing or registering it."""
        return Command(
            name,
            description,
            handler,
            configure,
            example,
            bind,
            requires,
            allow_overlap,
            timeout_seconds,
            record_runs,
        )

    return decorate
