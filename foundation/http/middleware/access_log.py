"""Produce bounded HTTP previews from bytes already observed by middleware.

RequestMiddleware owns stream forwarding, completion state and correlation.
This module owns only capture buffers and safe text rendering; it never reads
additional ASGI messages or mutates the traffic seen by the application.
"""

import json
from collections.abc import Mapping
from typing import Any
from urllib.parse import parse_qsl

from foundation.core.logging.safety import payloads_logged, text_value

# Retain at most 16 KiB per body; size counters still include all observed bytes.
CAPTURE_LIMIT = 16 * 1024


def client_ip(scope: Mapping[str, Any]) -> str:
    """Return the request's client host as the ASGI server resolved it, or "-".

    The server applies X-Forwarded-For only from its configured trusted proxies
    before the application runs, so this is the same address the application
    sees in request.client; no forwarding header is read here.
    """
    client = scope.get("client")
    if not client or not client[0]:
        return "-"
    return str(client[0])


def query_value(raw: bytes) -> str:
    """Render a bounded UTF-8 query/form preview with repeated-key support.

    Oversized or malformed input produces a marker instead of partially decoded data;
    so does any input while payload logging is off.
    """
    if not raw:
        return "-"
    if not payloads_logged():
        return f"[OMITTED bytes={len(raw)}]"
    if len(raw) > CAPTURE_LIMIT:
        return f"[TRUNCATED bytes={len(raw)}]"
    values: dict[str, str | list[str]] = {}
    try:
        pairs = parse_qsl(
            raw.decode("utf-8"), keep_blank_values=True, max_num_fields=1000
        )
    except (ValueError, UnicodeError):
        return "[UNPARSEABLE]"
    for key, value in pairs:
        previous = values.get(key)
        if previous is None:
            values[key] = value
        elif isinstance(previous, list):
            previous.append(value)
        else:
            values[key] = [previous, value]
    return text_value(values)


class BodyPreview:
    """Keep one request or response preview, owned by its middleware invocation.

    Instances are mutable and must not be shared across requests. The observed
    byte count can exceed the retained prefix; only complete structured bodies
    within the capture limit are eligible for field-aware rendering.
    """

    def __init__(self, *, capture: bool = True) -> None:
        """Start an incomplete preview; an empty final chunk can mark an empty body complete."""
        # False when the host or LOG_PAYLOADS disabled bodies: only sizes are recorded.
        self._capture = capture and payloads_logged()
        # Bounded prefix retained for rendering; never the complete unbounded stream.
        self._data = bytearray()
        # Total observed bytes, including bytes omitted from the capture buffer.
        self._size = 0
        # Whether the last observed chunk marked the end of this body.
        self._complete = False

    def feed(self, body: bytes, more: bool) -> None:
        """Count the whole chunk, retain only the bounded prefix, and track more_body."""
        self._size += len(body)
        if self._capture:
            self._data.extend(body[: max(0, CAPTURE_LIMIT - len(self._data))])
        self._complete = not more

    def render(self, content_type: str, *, streamed: bool = False) -> str:
        """Expose actual JSON/form values only when fully captured within the limit.

        Streamed, truncated, incomplete or unstructured bodies use summary markers;
        a captured prefix is never presented as a complete response or request.
        """
        if not self._capture:
            return f"[OMITTED bytes={self._size}]" if self._size else "-"
        if streamed:
            return f"[STREAM bytes={self._size}]"
        if self._size > CAPTURE_LIMIT:
            return f"[TRUNCATED bytes={self._size}]"
        if not self._complete:
            return f"[NOT_CAPTURED bytes={self._size}]"
        if not self._size:
            return "-"
        mime = content_type.split(";", 1)[0].lower().strip()
        if mime == "application/x-www-form-urlencoded":
            return query_value(bytes(self._data))
        if mime == "application/json" or mime.endswith("+json"):
            try:
                return text_value(json.loads(self._data))
            except (ValueError, UnicodeError, RecursionError):
                return f"[INVALID_JSON bytes={self._size}]"
        # Unstructured/file/multipart contents are summarized rather than buffered in full.
        return f"[CONTENT type={text_value(mime or 'unknown')} bytes={self._size}]"


def format_access_message(
    *,
    path: str,
    method: str,
    query_string: bytes,
    request_body: BodyPreview,
    response_body: BodyPreview,
    request_type: str,
    response_type: str,
    status: int,
    streamed: bool,
    finished: bool,
) -> str:
    """Render observed HTTP data without reading streams or changing request state.

    The caller owns timing and correlation. Preview bounds and truncation use
    the same rules for successful, failed and incomplete requests.
    """
    message = (
        f"URL:{text_value(path)},"
        f"METHOD:{text_value(method)},"
        f"QUERY:{query_value(query_string)},"
        f"BODY:{request_body.render(request_type)},"
        f"STATUS:{status},RESPONSE:{response_body.render(response_type, streamed=streamed)}"
    )
    if not finished:
        message += ",INCOMPLETE:true"
    return message
