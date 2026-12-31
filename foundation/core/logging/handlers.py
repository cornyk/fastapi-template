"""Prepare caller-context records for the shared background file writer.

Handlers own formatting and category selection. The writer registry owns threads,
queue capacity, file I/O and process-exit draining; closing one handler must not
stop delivery for the other handlers sharing its directory and timezone.
"""

import copy
import logging
import os
import sysconfig
from collections.abc import Iterable
from pathlib import Path

from foundation.core.logging.categories import BASE_CATEGORIES, validate_categories
from foundation.core.logging.context import request_id
from foundation.core.logging.formatting import LogFormatter
from foundation.core.logging.writer import get_writer, registered_writers

# Framework logger names with their own files; error and server stay internal.
PUBLIC_LOGGERS = BASE_CATEGORIES - {"error", "server"}
# Where the standard library and installed packages live, with a trailing separator.
_LIBRARY_ROOTS = tuple(
    {
        os.path.join(path, "")
        for key in ("stdlib", "platstdlib", "purelib", "platlib")
        if (path := sysconfig.get_path(key))
    }
)


class QueuedFileHandler(logging.Handler):
    """Freeze a formatted record before crossing the writer thread boundary.

    Caller context is captured synchronously; queued payloads contain bytes, not
    live request objects or exception tracebacks. Formatting follows the shared
    formatter policy and retain actual diagnostic values.
    """

    def __init__(
        self,
        directory: str | Path,
        category: str,
        *,
        timezone: str = "UTC",
        retention_days: int = 0,
        categories: Iterable[str] = (),
        file_prefix: str = "",
    ) -> None:
        """Validate the destination and acquire its process-local shared writer.

        categories adds host-registered names to the framework set. Construction
        may create the directory and start a thread; importing does neither.
        """
        super().__init__()
        # Host-registered categories accepted by this handler's writer.
        self._extra_categories = validate_categories(categories)
        if category not in BASE_CATEGORIES | self._extra_categories:
            raise ValueError("Unknown log category")
        # Absolute path permits stable registry reuse if the working directory changes.
        self._directory = Path(os.path.abspath(directory))
        # Validated fixed destination for handlers that do not perform dynamic routing.
        self._category = category
        # Zone registry key retained for writer lookup after reconfiguration or fork.
        self._timezone = timezone
        # Retain startup policy for a newly acquired writer after fork/shutdown.
        self._retention_days = retention_days
        # Entry prefix of this handler's files; part of the writer registry key.
        self._file_prefix = file_prefix
        self.setFormatter(LogFormatter(timezone=timezone))
        get_writer(
            self._directory,
            timezone=timezone,
            retention_days=retention_days,
            categories=self._extra_categories,
            prefix=file_prefix,
        ).set_retention_days(retention_days)

    def emit(self, record: logging.LogRecord) -> None:
        """Queue the record for this handler's fixed, validated category."""
        self._enqueue(record, self._category)

    def _enqueue(self, record, category):
        """Format in caller context and offer immutable bytes without waiting for disk.

        Resolve the writer again after fork, when the parent's thread and queue
        cannot be reused. Formatter errors are counted without logging the failed
        payload; a full queue drops and counts the record in the writer.
        """
        writer = get_writer(
            self._directory,
            timezone=self._timezone,
            retention_days=self._retention_days,
            categories=self._extra_categories,
            prefix=self._file_prefix,
        )
        try:
            snapshot = copy.copy(record)
            snapshot.request_id = getattr(record, "request_id", request_id.get())
            payload = (self.format(snapshot) + "\n").encode("utf-8")
        except Exception:  # noqa: BLE001 - Formatter failures must not escape logging.
            writer.reject_format(record.levelno)
        else:
            writer.submit(category, record.created, payload, record.levelno)

    def flush(self) -> None:
        """Drain this directory's active writers, including earlier timezone settings.

        Explicit logging shutdown may wait; emit never invokes this method.
        The registry retains ownership so flushing does not stop other handlers.
        """
        for writer in registered_writers(self._directory):
            # Once bounded shutdown ran, logging.shutdown must not wait again per handler.
            if not writer.status()["closing"]:
                writer.flush()


class RoutingFileHandler(QueuedFileHandler):
    """Route public logger names and default calls to a closed set of daily files.

    Ordinary errors go only to error files. Unknown names use the same severity
    routing, plus an ERROR diagnostic with the original timestamp and correlation.
    Records logged by installed packages or the standard library get no diagnostic:
    their logger names (such as "botocore" or "asyncio") are not ours to choose.
    Diagnostics are queued directly instead of recursively calling logging.
    Server and internal writer destinations use QueuedFileHandler explicitly.
    """

    def __init__(
        self,
        directory: str | Path,
        *,
        timezone: str = "UTC",
        retention_days: int = 0,
        categories: Iterable[str] = (),
        file_prefix: str = "",
    ) -> None:
        """Use the shared writer while selecting each record's category at emit time.

        categories names host loggers that also get their own daily files.
        """
        super().__init__(
            directory,
            "app",
            timezone=timezone,
            retention_days=retention_days,
            categories=categories,
            file_prefix=file_prefix,
        )
        # Logger names routed to a same-named file, including host categories.
        self._public = PUBLIC_LOGGERS | self._extra_categories

    def emit(self, record: logging.LogRecord) -> None:
        """Route by exact logger name and report unknown names without recursion."""
        # Outbound attempts have their own logs. Keep HTTPX warnings and errors.
        if (
            record.levelno < logging.WARNING
            and record.name.partition(".")[0] == "httpx"
        ):
            return
        known = record.name in self._public
        if known and record.name != "app":
            category = record.name
        else:
            category = "error" if record.levelno >= logging.ERROR else "app"
        self._enqueue(record, category)
        if (
            not known
            and record.name != "root"
            and not record.pathname.startswith(_LIBRARY_ROOTS)
        ):
            diagnostic = copy.copy(record)
            diagnostic.name = "app"
            diagnostic.levelno = logging.ERROR
            diagnostic.levelname = "ERROR"
            diagnostic.msg = "Unknown logger name %r; using default log routing"
            diagnostic.args = (record.name,)
            diagnostic.exc_info = diagnostic.exc_text = diagnostic.stack_info = None
            # Keep only the routing error; the original record already carries its stack.
            diagnostic.exception_text = None
            self._enqueue(diagnostic, "error")
