"""Outbound HTTP: bounded requests, explicit retries and per-attempt logs."""

import asyncio
import base64
import logging
import math
import ssl
import threading
from collections.abc import Mapping
from time import monotonic

import anyio
import httpx
from pydantic import JsonValue

from foundation.core.logging.safety import (
    omit_url_details,
    payloads_logged,
    single_line,
    text_value,
)
from foundation.http.middleware.access_log import query_value

# Framework log categories (foundation.core.logging.categories.BASE_CATEGORIES):
# one daily file each for successes and failures in the host's log directory.
SEND_REQUEST_LOG = "send_request"
SEND_REQUEST_ERROR_LOG = "send_request_err"
SEND_REQUEST_LOG_CATEGORIES = (SEND_REQUEST_LOG, SEND_REQUEST_ERROR_LOG)
# Default total budget in seconds, including retries and backoff.
_SEND_REQUEST_TIMEOUT_SECONDS = 10
# Linear backoff base in seconds once retries are enabled.
_SEND_REQUEST_RETRY_DELAY_SECONDS = 0.5
# Default response size limit in bytes (1 MiB); callers may lower it.
_SEND_REQUEST_MAX_RESPONSE_BYTES = 1048576

# Logged size of a successful response body (64 KiB). Batch APIs can return
# megabytes per call; the log keeps the start and names the full size.
_SEND_REQUEST_LOG_SUCCESS_BODY_BYTES = 65536

# Encoded request body limit (10 MiB), including multipart overhead.
_SEND_REQUEST_MAX_BODY_BYTES = 10485760

# One verified TLS context per process: parsing the CA bundle takes tens of
# milliseconds of CPU, and the context holds no per-request state. Certificates
# are read once, so a changed CA bundle needs a restart.
_tls_context: ssl.SSLContext | None = None
_tls_lock = threading.Lock()

# Query and form values: scalars or lists of scalars; no nested mappings.
FieldValue = str | int | float | bool | None
FormFields = Mapping[str, FieldValue | list[FieldValue] | tuple[FieldValue, ...]]
# Files as (name, bytes, MIME type); no handles, so retries never read EOF.
UploadFiles = Mapping[str, tuple[str, bytes, str]]


async def send_request(
    method: str,
    url: str,
    *,
    params: FormFields | None = None,
    headers: Mapping[str, str] | None = None,
    body: dict[str, JsonValue] | list[JsonValue] | None = None,
    form: FormFields | None = None,
    files: UploadFiles | None = None,
    content: bytes | str | None = None,
    timeout: float = _SEND_REQUEST_TIMEOUT_SECONDS,
    retries: int = 0,
    retry_delay: float = _SEND_REQUEST_RETRY_DELAY_SECONDS,
    max_response_bytes: int = _SEND_REQUEST_MAX_RESPONSE_BYTES,
) -> httpx.Response:
    """Send one HTTP request with a total budget, optional retries and logs.

    Call ``await send_request(...)`` from services and integrations; no client
    or dependency is needed. Each call owns a short-lived client reused across
    its attempts. Redirects are not followed and no cookies or sessions are
    shared between calls.

    Arguments:
        method: HTTP method such as GET, POST, PUT, PATCH or DELETE.
        url: Absolute URL. Callers read third-party addresses from their own
            configuration; this function reads no environment.
        params: Query fields. Values are str, int, float, bool, None or a list
            or tuple of those; lists repeat the field and None sends an empty
            value. Encoding and escaping are automatic.
        headers: Request headers (case-insensitive names). Content-Length and
            Transfer-Encoding are computed and must not be passed.
        body: A JSON object or list (not a Pydantic model, not pre-serialized).
            application/json is set unless an application/*+json type is
            given. {} and [] are sent as-is; None means no JSON body.
        form: application/x-www-form-urlencoded fields, typed like params; {}
            is an empty form. Nested mappings are rejected.
        files: multipart/form-data files, optionally with form fields:
            {"field": ("name.txt", b"bytes", "text/plain")}. Only bytes are
            accepted (no paths or file objects, so retries never read EOF and
            no file I/O blocks the loop). The boundary header is automatic.
        content: Raw text or bytes for XML, plain text or binary protocols;
            pass the Content-Type explicitly.

        body, form/files and content are mutually exclusive. The encoded body
        (including multipart overhead) is limited to 10 MiB.

        timeout: Total budget in seconds for all attempts and backoff (default
            10, finite and positive). Each attempt is bounded by what remains.
        retries: Extra attempts (default 0). 2 means at most three requests;
            an exhausted budget or a non-retryable error ends early.
        retry_delay: Linear backoff base in seconds (default 0.5): 0.5, 1, 1.5...
        max_response_bytes: Limit on the decoded response body (default 1 MiB);
            exceeding it fails instead of returning a truncated success.

    Returns:
        A fully buffered httpx.Response; only 2xx statuses return. Read
        status_code, headers, text, content or json() without awaiting or
        closing anything. Do not call json() on empty (204) bodies. Streaming
        downloads, streamed uploads and third-party business codes are out of
        scope.

    Retries:
        Only network errors, httpx phase timeouts, remote protocol errors and
        HTTP 429/502/503/504 are retried. Redirects, other non-2xx statuses,
        decoding errors and oversized responses are not. retries > 0 asserts
        that repeating the request is safe; nothing makes a method idempotent.
        A POST read timeout may happen after the server acted.

    Errors and logs:
        Invalid budgets, conflicting bodies or headers and oversized bodies
        raise ValueError; wrong field types raise TypeError, before sending.
        Non-2xx raises httpx.HTTPStatusError; transport failures keep their
        httpx type; oversized responses raise httpx.DecodingError; an
        exhausted budget may raise TimeoutError. Cancellation, including a
        caller's own shorter timeout, propagates after the attempt is logged as
        a failure without a traceback; the server may still have acted.
        Every attempt is logged under SEND_REQUEST_LOG (2xx) or
        SEND_REQUEST_ERROR_LOG (failures), framework log categories written to
        the host's log directory, one line per attempt with the access log's
        fields: URL, METHOD, QUERY, HEADERS, BODY, ATTEMPT, STATUS and RESPONSE,
        plus duration and correlation ID. Bodies are written as sent and
        received (UTF-8, or Base64 when binary): in full, except that 2xx
        responses stop at the first 64 KiB (APIs that return business failures
        with HTTP 200 stay diagnosable). Failures without a response end with
        ERROR instead, followed by the traceback. That detail needs payload
        logging (LOG_PAYLOADS=true), and is then NOT redacted: headers such as
        Authorization are written as sent, so treat those files as secret. By
        default only the host, method, sizes, status and errors are logged.
        HTTP 200 responses carrying business failures must still be checked by
        the caller.

    Example::

        response = await send_request(
            "POST",
            "https://example.invalid/messages",
            params={"language": "en", "tag": ["a", "b"]},
            headers={"Authorization": "Bearer example-token"},
            body={"text": "Example message", "count": 2},
            timeout=10,
            retries=0,
            max_response_bytes=65536,
        )
        data = response.json()
    """
    if (
        not math.isfinite(timeout)
        or timeout <= 0
        or type(retries) is not int
        or retries < 0
        or not math.isfinite(retry_delay)
        or retry_delay < 0
        or type(max_response_bytes) is not int
        or max_response_bytes <= 0
    ):
        raise ValueError("Invalid HTTP request budget")

    deadline = monotonic() + timeout

    def prepare() -> tuple[httpx.Request, str, ssl.SSLContext]:
        """Encode and snapshot once in a thread, with the shared TLS context."""
        request = _prepare_request(
            method, url, params, headers, body, form, files, content
        )
        return request, _request_log_snapshot(request), _shared_tls_context()

    async with asyncio.timeout(timeout):
        request, request_log, tls = await anyio.to_thread.run_sync(prepare)
    async with httpx.AsyncClient(
        timeout=timeout, follow_redirects=False, verify=tls
    ) as http:
        for attempt in range(1, retries + 2):
            started = monotonic()
            status = None
            try:
                remaining = deadline - started
                if remaining <= 0:
                    raise TimeoutError("HTTP request budget exhausted")
                async with asyncio.timeout(remaining):
                    async with http.stream(
                        method,
                        request.url,
                        headers=request.headers,
                        content=request.content,
                        timeout=remaining,
                    ) as response:
                        status = response.status_code
                        # Read non-2xx bodies too (within the limit) so failure logs keep
                        # the details; an oversized error body is dropped, not fatal.
                        response_body = bytearray()
                        async for chunk in response.aiter_bytes():
                            if len(response_body) + len(chunk) > max_response_bytes:
                                if not response.is_success:
                                    response_body.clear()
                                    break
                                raise httpx.DecodingError(
                                    "HTTP response exceeds size limit",
                                    request=response.request,
                                )
                            response_body.extend(chunk)
                        # A detached buffered response stays readable after the stream.
                        result = httpx.Response(
                            status,
                            content=bytes(response_body),
                            request=response.request,
                            extensions=response.extensions,
                        )
                        # The body is already decoded; restore headers afterwards so it
                        # is not decoded twice.
                        result.headers = response.headers.copy()
                        result.raise_for_status()
            except asyncio.CancelledError as error:
                # Shielded: a cancelled anyio scope would also cancel the logging.
                with anyio.CancelScope(shield=True):
                    await anyio.to_thread.run_sync(
                        _log_attempt,
                        request_log,
                        status,
                        attempt,
                        (monotonic() - started) * 1000,
                        error,
                    )
                raise
            except (httpx.HTTPError, TimeoutError) as error:
                await anyio.to_thread.run_sync(
                    _log_attempt,
                    request_log,
                    status,
                    attempt,
                    (monotonic() - started) * 1000,
                    error,
                )
                retryable = isinstance(
                    error,
                    (
                        httpx.TimeoutException,
                        httpx.NetworkError,
                        httpx.RemoteProtocolError,
                    ),
                ) or (
                    isinstance(error, httpx.HTTPStatusError)
                    and status in {429, 502, 503, 504}
                )
                if not retryable or attempt > retries:
                    raise
                # Linear backoff; keep this failure when the budget cannot cover it.
                delay = retry_delay * attempt
                if delay >= deadline - monotonic():
                    raise
                await asyncio.sleep(delay)
                if monotonic() >= deadline:
                    raise
            else:
                await anyio.to_thread.run_sync(
                    _log_attempt,
                    request_log,
                    status,
                    attempt,
                    (monotonic() - started) * 1000,
                    None,
                    result.content,
                )
                return result
    raise RuntimeError("HTTP request did not produce a result")


def _shared_tls_context() -> ssl.SSLContext:
    """Load certificates on first use; call from a thread, not the event loop.

    Only the first callers wait on the lock. A failed load is not kept, so the
    next request tries again. Connections and cookies stay per call.
    """
    global _tls_context
    if _tls_context is None:
        with _tls_lock:
            if _tls_context is None:
                _tls_context = httpx.create_ssl_context()
    return _tls_context


def _log_attempt(
    request_log: str,
    status: int | None,
    attempt: int,
    duration_ms: float,
    error: BaseException | None,
    success_body: bytes = b"",
) -> None:
    """Format and emit one record per attempt in a thread.

    Request and response share the line, so one grep shows the whole exchange.
    Failures without a response name the error on the line and keep the
    traceback below it; a non-2xx status needs none, since its response says
    more than the stack, nor does a cancellation, which the caller caused.
    """
    trace = None
    if isinstance(error, httpx.HTTPStatusError):
        outcome = f"RESPONSE:{_body_text(error.response.content)}"
    elif isinstance(error, asyncio.CancelledError):
        outcome = "ERROR:CancelledError: the caller timed out or was cancelled"
    elif error is not None:
        message = f"{type(error).__name__}: {error}"
        if not payloads_logged():
            message = omit_url_details(message)
        outcome = f"ERROR:{text_value(message)}"
        trace = error
    else:
        outcome = f"RESPONSE:{_success_body_text(success_body)}"
    logging.getLogger(
        SEND_REQUEST_ERROR_LOG if error is not None else SEND_REQUEST_LOG
    ).log(
        logging.ERROR if error is not None else logging.INFO,
        "%s,ATTEMPT:%d,STATUS:%s,%s",
        request_log,
        attempt,
        "-" if status is None else status,
        outcome,
        extra={"duration_ms": duration_ms},
        exc_info=trace,
    )


def _body_text(content: bytes) -> str:
    """The body as sent or received: UTF-8 text, or marked Base64 when binary."""
    if not content:
        return "-"
    if not payloads_logged():
        return f"[OMITTED bytes={len(content)}]"
    try:
        # Already encoded; quoting it again would double-escape it.
        return single_line(content.decode("utf-8"))
    except UnicodeDecodeError:
        return f"[BASE64 bytes={len(content)}]{base64.b64encode(content).decode()}"


def _success_body_text(content: bytes) -> str:
    """A 2xx body cut to the logged size; a cut body names its full size first."""
    if not payloads_logged() or len(content) <= _SEND_REQUEST_LOG_SUCCESS_BODY_BYTES:
        return _body_text(content)
    # Cutting may split a UTF-8 character; drop the partial bytes, keep the text.
    head = content[:_SEND_REQUEST_LOG_SUCCESS_BODY_BYTES]
    text = head.decode("utf-8", errors="ignore").encode("utf-8")
    kept = text if text and len(text) >= len(head) - 3 else head
    return f"[TRUNCATED bytes={len(content)}]{_body_text(kept)}"


def _request_log_snapshot(request: httpx.Request) -> str:
    """The request part of the line, in the access log's field order."""
    if not payloads_logged():
        # The path is dropped too: webhook URLs carry their credential there.
        return (
            f"URL:{text_value(omit_url_details(str(request.url)))},"
            f"METHOD:{text_value(request.method)},"
            f"QUERY:{query_value(request.url.query)},"
            f"BODY:{_body_text(request.content)}"
        )
    return (
        f"URL:{text_value(str(request.url.copy_with(query=None)))},"
        f"METHOD:{text_value(request.method)},"
        f"QUERY:{query_value(request.url.query)},"
        f"HEADERS:{text_value(dict(request.headers))},"
        f"BODY:{_body_text(request.content)}"
    )


def _prepare_request(
    method: str,
    url: str,
    params: FormFields | None,
    headers: Mapping[str, str] | None,
    body: dict[str, JsonValue] | list[JsonValue] | None,
    form: FormFields | None,
    files: UploadFiles | None,
    content: bytes | str | None,
) -> httpx.Request:
    """Validate exclusive bodies and encode with httpx into a replayable request."""
    if (
        sum(
            (
                body is not None,
                form is not None or files is not None,
                content is not None,
            )
        )
        > 1
    ):
        raise ValueError("Use only one of body, form/files or content")
    has_body = body is not None
    if has_body and not isinstance(body, (dict, list)):
        raise TypeError("body must be a JSON object or list")
    if content is not None and not isinstance(content, (str, bytes)):
        raise TypeError("content must be text or bytes")
    for fields in (params, form):
        if fields is None:
            continue
        if not isinstance(fields, Mapping):
            raise TypeError("params and form must be mappings")
        for key, value in fields.items():
            if not isinstance(key, str):
                raise TypeError("Field names must be strings")
            values = value if isinstance(value, (list, tuple)) else (value,)
            if any(
                item is not None and not isinstance(item, (str, int, float, bool))
                for item in values
            ):
                raise TypeError("Field values must be scalars or lists of scalars")
    if files is not None:
        if not isinstance(files, Mapping) or not files:
            raise ValueError("files must be a non-empty mapping")
        for field, file in files.items():
            if not (
                isinstance(field, str)
                and isinstance(file, tuple)
                and len(file) == 3
                and isinstance(file[0], str)
                and isinstance(file[1], bytes)
                and isinstance(file[2], str)
            ):
                raise TypeError("Each file must be (filename, bytes, content_type)")
            if not file[2] or "\r" in file[2] or "\n" in file[2]:
                raise ValueError("Invalid file Content-Type")

    request_headers = httpx.Headers(headers)
    if "content-length" in request_headers or "transfer-encoding" in request_headers:
        raise ValueError("Request framing headers are managed automatically")
    media_type = (
        request_headers.get("content-type", "").split(";", 1)[0].strip().lower()
    )
    if "content-type" in request_headers and not media_type:
        raise ValueError("Content-Type must not be empty")
    if files is not None and "content-type" in request_headers:
        raise ValueError(
            "Multipart Content-Type and boundary are managed automatically"
        )
    if (
        body is not None
        and media_type
        and not (
            media_type == "application/json"
            or (media_type.startswith("application/") and media_type.endswith("+json"))
        )
    ):
        raise ValueError("body requires a JSON Content-Type")
    if form is not None and files is None:
        if media_type and media_type != "application/x-www-form-urlencoded":
            raise ValueError("form requires application/x-www-form-urlencoded")
        # An empty dict is still an empty form, not an untyped body.
        request_headers.setdefault("Content-Type", "application/x-www-form-urlencoded")
    request = httpx.Request(
        method,
        url,
        params=params,
        headers=request_headers,
        json=body,
        data=form,
        files=files,
        content=content,
    )
    # Only in-memory bodies are accepted, so httpx knows the full length upfront.
    if int(request.headers.get("content-length", "0")) > _SEND_REQUEST_MAX_BODY_BYTES:
        raise ValueError("HTTP request body exceeds size limit")
    request.read()
    return request
