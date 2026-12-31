"""Assemble shared logging policy for API, Worker and command entry points.

Entry points opt into console output explicitly. File handlers share writer
registry resources, which outlive individual handler replacements and are drained
by process shutdown. Importing the module computes paths but starts no writers.
"""

import logging
import sys
from collections.abc import Collection
from pathlib import Path
from typing import Protocol, TypedDict, cast

from foundation.core.logging.formatting import LogFormatter
from foundation.core.logging.handlers import (
    PUBLIC_LOGGERS,
    QueuedFileHandler,
    RoutingFileHandler,
)
from foundation.core.logging.safety import set_payload_logging


class _OwnedHandler(Protocol):
    """The marker installed on handlers managed by this configuration boundary."""

    _foundation_owned: bool


class _ServerLoggingConfig(TypedDict):
    """The dictionary structure supplied to the server's logging.dictConfig."""

    version: int
    disable_existing_loggers: bool
    formatters: dict[str, dict[str, object]]
    handlers: dict[str, dict[str, object]]
    root: dict[str, object]
    loggers: dict[str, dict[str, object]]


def _configure(
    logger: logging.Logger, handlers: list[logging.Handler], level: str, timezone: str
) -> None:
    """Replace owned handlers only and stop propagation to prevent duplicate records."""
    for old in logger.handlers[:]:
        if getattr(old, "_foundation_owned", False):
            logger.removeHandler(old)
            old.close()
    logger.setLevel(level)
    logger.propagate = False
    for handler in handlers:
        # Handlers support extension attributes, also installed by dictConfig's
        # documented "." mechanism below. Keep our ownership marker typed.
        owned = cast(_OwnedHandler, handler)
        owned._foundation_owned = True
        if handler.formatter is None:
            handler.setFormatter(LogFormatter(timezone=timezone))
        logger.addHandler(handler)


def _console(level: int) -> logging.StreamHandler:
    """Create a stderr handler with an explicit threshold; formatting is assigned later."""
    handler = logging.StreamHandler()
    handler.setLevel(level)
    return handler


class StdoutFormatter(LogFormatter):
    """Prefix each record with its file category so one stream stays separable."""

    def __init__(self, *, timezone: str = "UTC", prefix: str = "") -> None:
        """Keep the entry prefix so stdout labels match the file names."""
        super().__init__(timezone=timezone)
        self._prefix = prefix

    def format(self, record: logging.LogRecord) -> str:
        """Render the shared layout behind a [category] marker."""
        category = record.name if record.name not in ("", "root") else "app"
        return f"[{self._prefix}{category}]" + super().format(record)


def _stdout(level: str, timezone: str, prefix: str = "") -> logging.StreamHandler:
    """Mirror records to standard output for container log collectors."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(level)
    handler.setFormatter(StdoutFormatter(timezone=timezone, prefix=prefix))
    return handler


def configure_logging(
    level: str,
    *,
    dev_console: bool = False,
    timezone: str = "UTC",
    retention_days: int = 0,
    log_dir: str | Path,
    categories: Collection[str] = (),
    stdout: bool = False,
    file_prefix: str = "",
    payloads: bool = False,
) -> None:
    """Configure root/application logs and independent category destinations.

    The host supplies the file destination explicitly. categories registers
    host logger names (such as an outbound HTTP log) that get their own daily
    files; the framework set is fixed. stdout mirrors every record, already
    filtered by level, to standard output with a [category] prefix, for
    container log collection; files are still written.
    File records are queued for background delivery subject to level. Explicit
    dev mode adds SQL/Redis and ERROR/CRITICAL console output, never access or ordinary messages.
    Repeated calls replace owned handlers, including during dev reload/startup.
    Foreign handlers remain attached; registry-owned writers keep queued records
    while destinations are replaced. Callers serialize process configuration.
    Module-level logging calls use the root logger and write to daily app files.
    Application errors enter error files only; category logs do not propagate.
    Unknown names fall back by severity and produce a separate routing diagnostic.
    file_prefix ("cli_"/"worker_", see entry_prefix) names this entry's files and
    stdout labels in the shared directory; the API keeps unprefixed names.
    payloads lets SQL, Redis and HTTP records contain actual values; the default
    keeps only operation names and sizes.
    """
    set_payload_logging(payloads)
    directory = Path(log_dir)
    directory.mkdir(parents=True, exist_ok=True)
    for name in ("", *sorted(PUBLIC_LOGGERS | frozenset(categories))):
        handler = RoutingFileHandler(
            directory,
            timezone=timezone,
            retention_days=retention_days,
            categories=categories,
            file_prefix=file_prefix,
        )
        # Handler thresholds also filter children with explicitly lower logger levels.
        handler.setLevel(level)
        console: list[logging.Handler] = []
        if dev_console and name != "access":
            console.append(
                _console(logging.ERROR if name in {"", "app"} else logging.NOTSET)
            )
        if stdout:
            console.append(_stdout(level, timezone, file_prefix))
        _configure(
            logging.getLogger(name),
            [handler, *console],
            level,
            timezone,
        )


def server_logging(
    level: str,
    *,
    dev_console: bool = False,
    timezone: str = "UTC",
    retention_days: int = 0,
    log_dir: str | Path,
    categories: Collection[str] = (),
    stdout: bool = False,
) -> _ServerLoggingConfig:
    """Build Uvicorn/Gunicorn dictConfig data, creating the log directory as needed.

    log_dir must match the host application destination, including spawned workers.
    Server records are queued for daily files; errors also enter the daily error file.
    Dev mode mirrors server records to stderr at the configured logging level,
    using a separate handler so ordinary root messages remain file-only.
    Owned root handlers cooperate with later application setup; built-in HTTP
    access output stays disabled. Constructing the mapping does not start writer
    threads; the server's dictConfig invocation instantiates the handlers.
    categories and stdout follow configure_logging.
    """
    directory = Path(log_dir)
    directory.mkdir(parents=True, exist_ok=True)
    config: _ServerLoggingConfig = {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {"server": {"()": LogFormatter, "timezone": timezone}},
        "handlers": {
            "application": {
                "()": RoutingFileHandler,
                "directory": str(directory),
                "timezone": timezone,
                "retention_days": retention_days,
                "categories": list(categories),
                "formatter": "server",
                "level": level,
                ".": {"_foundation_owned": True},
            },
            "server": {
                "()": QueuedFileHandler,
                "directory": str(directory),
                "timezone": timezone,
                "retention_days": retention_days,
                "category": "server",
                "formatter": "server",
            },
            "errors": {
                "()": QueuedFileHandler,
                "directory": str(directory),
                "timezone": timezone,
                "retention_days": retention_days,
                "category": "error",
                "formatter": "server",
                "level": "ERROR",
                ".": {"_foundation_owned": True},
            },
        },
        # Gunicorn merges its default root configuration into this dictionary.
        "root": {
            "handlers": ["application"]
            + (["console"] if dev_console else [])
            + (["stdout"] if stdout else []),
            "level": level,
        },
        "loggers": {
            name: {
                "handlers": ["server", "errors"]
                + (["server_console"] if dev_console else [])
                + (["stdout"] if stdout else []),
                "level": level,
                "propagate": False,
            }
            for name in ("gunicorn.error", "uvicorn", "uvicorn.error")
        }
        | {"uvicorn.access": {"handlers": [], "propagate": False}},
    }
    if stdout:
        config["formatters"]["stdout"] = {"()": StdoutFormatter, "timezone": timezone}
        config["handlers"]["stdout"] = {
            "class": "logging.StreamHandler",
            "stream": "ext://sys.stdout",
            "formatter": "stdout",
            "level": level,
            ".": {"_foundation_owned": True},
        }
    if dev_console:
        config["handlers"]["server_console"] = {
            "class": "logging.StreamHandler",
            "stream": "ext://sys.stderr",
            "formatter": "server",
            "level": level,
            ".": {"_foundation_owned": True},
        }
        config["handlers"]["console"] = {
            "class": "logging.StreamHandler",
            "stream": "ext://sys.stderr",
            "formatter": "server",
            "level": "ERROR",
            ".": {"_foundation_owned": True},
        }
    return config
