"""Apply the shared log layout before console output or background queue admission.

Formatting reads correlation from the current context only when no explicit
snapshot is present. Both timestamps and file routing use record creation time,
so delayed delivery cannot move a record to the writer's current calendar day.
"""

import logging
from datetime import datetime
from zoneinfo import ZoneInfo

from foundation.core.logging.context import request_id
from foundation.core.logging.safety import exception_text, single_line


class LogFormatter(logging.Formatter):
    """Render context fields and actual diagnostic values for every log category.

    Normal records occupy one line; exception and explicit stack information
    retain multiple lines. Timestamps use the explicitly configured application timezone.
    """

    def __init__(self, *, timezone: str = "UTC") -> None:
        """Resolve an application timezone without changing the process-wide TZ.

        Invalid or unavailable zones fail during configuration rather than being
        silently replaced with the host timezone.
        """
        super().__init__()
        # Resolved timezone used per record without modifying process-wide TZ.
        self._timezone = ZoneInfo(timezone)

    def format(self, record: logging.LogRecord) -> str:
        """Render the record without changing the original message or exception.

        Messages, paths, URLs and stack text are retained without masking. Prepared
        exception text is reused unless exc_info supplies the original exception.
        """
        timestamp = datetime.fromtimestamp(record.created, self._timezone).strftime(
            "%Y-%m-%d %H:%M:%S.%f"
        )[:-3]
        correlation = single_line(str(getattr(record, "request_id", request_id.get())))
        prefix = f"{timestamp}[{record.levelname}][{correlation}]"
        if hasattr(record, "connection"):
            prefix += f"[{single_line(str(record.connection))}]"
        if hasattr(record, "duration_ms"):
            prefix += f"[{record.duration_ms:.2f}ms]"
        if hasattr(record, "client_ip"):
            prefix += f"[{single_line(str(record.client_ip))}]"
        message = record.getMessage()
        result = prefix + single_line(message)
        trace = getattr(record, "exception_text", "")
        if record.exc_info and record.exc_info[1]:
            trace = exception_text(record.exc_info[1])
        if trace:
            result += "\n" + trace
        if record.stack_info:
            result += "\n" + record.stack_info
        return result
