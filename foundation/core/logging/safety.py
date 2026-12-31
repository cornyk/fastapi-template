"""Render diagnostic values with bounded nesting and escaped control characters.

The formatters preserve actual values. Whether payloads (SQL and Redis arguments,
HTTP bodies, headers and queries) reach a log at all is one process-wide switch,
off until configure_logging turns it on.
Formatting does not mutate requests or responses or expand captured payloads.
"""

import logging
import re
import traceback
from collections.abc import Mapping
from json.encoder import encode_basestring

from foundation.core.logging.context import request_id

# ASCII controls use the existing one-line wire representation for every category.
_CONTROL_ESCAPES = {code: f"\\u{code:04x}" for code in range(32)}
_CONTROL_ESCAPES.update({10: r"\n", 13: r"\r", 9: r"\t"})

# Marker written in place of a payload while payload logging is off.
OMITTED = "[OMITTED]"
# URL paths and queries can be credentials themselves, such as chat webhooks.
_URL_TAIL = re.compile(r"(\bhttps?://)(?:[^\s/'\"@]*@)?([^\s/?#'\"]+)([/?#][^\s'\"]*)?")
# PostgreSQL repeats the offending row values in the DETAIL line.
_ERROR_DETAIL = re.compile(r"^(\s*DETAIL:).*$", re.MULTILINE)
_payloads_logged = False


def set_payload_logging(enabled: bool) -> None:
    """Choose for this process whether logs may contain actual payload values."""
    global _payloads_logged
    _payloads_logged = enabled


def payloads_logged() -> bool:
    """Return whether log writers may render payload values."""
    return _payloads_logged


def omit_url_details(text: str) -> str:
    """Reduce every URL in the text to its scheme and host."""
    return _URL_TAIL.sub(
        lambda url: url[1] + url[2] + (f"/{OMITTED}" if url[3] else ""), text
    )


def single_line(text: str) -> str:
    """Escape line breaks and low control characters in a normal log record."""
    # Escape control characters to prevent fake records or terminal control sequences.
    # Printable text has none; checking first is far cheaper than translating.
    return text if text.isprintable() else text.translate(_CONTROL_ESCAPES)


def text_value(value: object, *, depth: int = 0) -> str:
    """Render bounded-depth diagnostic values in the project's non-JSON text format.

    Mapping keys and values retain their contents; unsupported objects produce
    a marker instead of invoking arbitrary repr implementations.
    """
    if depth > 20:
        return '"[DEPTH_LIMIT]"'
    # Strings first: they are most of a body, and the Mapping check is slow.
    if isinstance(value, str):
        # What json.dumps(value, ensure_ascii=False) does after building an encoder.
        return encode_basestring(value)
    if value is None:
        return "null"
    if isinstance(value, (dict, Mapping)):
        return (
            "{"
            + ",".join(
                f"{single_line(str(key))}:{text_value(item, depth=depth + 1)}"
                for key, item in value.items()
            )
            + "}"
        )
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(text_value(item, depth=depth + 1) for item in value) + "]"
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, (int, float)):
        return str(value)
    return '"[UNSUPPORTED]"'


def exception_text(error: BaseException) -> str:
    """Render the traceback and chained exception messages without capturing locals.

    While payload logging is off, URL paths and database DETAIL lines are omitted.
    Other message text is kept: raising code must not put secrets in messages.
    """
    trace = traceback.TracebackException.from_exception(error, capture_locals=False)
    text = "".join(trace.format()).rstrip()
    if _payloads_logged:
        return text
    return _ERROR_DETAIL.sub(rf"\1 {OMITTED}", omit_url_details(text))


def log_exception(
    logger: logging.Logger, message: str, error: BaseException, **fields: object
) -> None:
    """Emit one ERROR record with request context and a multiline traceback.

    Use this at the boundary responsible for reporting a failure; it does not
    re-raise the exception, change a response or decide whether an operation retries.
    """
    logger.error(
        message,
        extra={
            "request_id": request_id.get(),
            **fields,
            "exception_text": exception_text(error),
        },
    )
