"""Own ASGI request context and traffic state while delegating diagnostics.

Streaming, disconnects and cancellation stay on the original ASGI call chain.
Exception policy and safe log formatting live in their respective modules; this
wrapper records only the lifecycle facts those collaborators need.
"""

import logging
import re
from collections.abc import Collection
from time import perf_counter
from uuid import uuid4

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from foundation.core.logging.context import request_id as log_request_id
from foundation.http.errors import HttpExceptionHandler
from foundation.http.middleware.access_log import (
    BodyPreview,
    client_ip,
    format_access_message,
)
from foundation.http.middleware.cors import (
    apply_cors_headers,
    cors_preflight,
    validate_origins,
)
from foundation.http.responses.protocol import ErrorResolver

access_logger = logging.getLogger("access")


class RequestMiddleware:
    """Wrap HTTP traffic with isolated correlation, bounded previews and error reporting.

    ASGI receive/send wrappers observe chunks without pre-reading request bodies
    or buffering complete responses. Non-HTTP scopes pass through unchanged.
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        error_resolver: ErrorResolver,
        exception_handler: HttpExceptionHandler,
        cache_control: str | None = None,
        allow_cross_origin: bool = False,
        cors_origins: Collection[str] | None = None,
        log_bodies: bool = True,
    ) -> None:
        """Wrap the next ASGI application without allocating per-request state yet."""
        # Next ASGI application; its lifespan and protocol handling remain external.
        self.app = app
        self._allow_cross_origin = allow_cross_origin
        # Exact origins allowed cross-origin, or None for every valid origin.
        self._cors_origins = (
            validate_origins(cors_origins) if cors_origins is not None else None
        )
        # Whether access logs include request and response bodies (bounded).
        self._log_bodies = log_bodies
        # Host mapping from HTTP failure status to public application code/message.
        self._error_resolver = error_resolver
        # Host reporting/rendering policy used at the unexpected HTTP failure boundary.
        self._exception_handler = exception_handler
        # Optional host-wide policy; None preserves the downstream caching decision.
        self._cache_control = (
            cache_control.encode("latin1") if cache_control is not None else None
        )
        # Process-local observer failures; no await occurs during an increment.
        self.logging_failures = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Handle one scope and reset its logging context even if sending or logging fails."""
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = dict(scope.get("headers", []))
        cors_headers = Headers(scope=scope) if self._allow_cross_origin else None
        incoming = headers.get(b"x-request-id", b"").decode("ascii", "replace")
        # Accept only a bounded header-safe identifier; do not echo arbitrary client text.
        request_id = (
            incoming if re.fullmatch(r"[A-Za-z0-9_-]{1,64}", incoming) else uuid4().hex
        )
        scope.setdefault("state", {})["request_id"] = request_id
        token = log_request_id.set(request_id)
        begin = perf_counter()
        started = False
        finished = False
        status = 0
        request_body = BodyPreview(capture=self._log_bodies)
        response_body = BodyPreview(capture=self._log_bodies)
        if (
            headers.get(b"content-length", b"0") == b"0"
            and b"transfer-encoding" not in headers
        ):
            request_body.feed(b"", more=False)
        response_type = ""
        streamed = False

        async def receive_with_capture() -> Message:
            """Capture only chunks the application actually requests, preserving backpressure."""
            message = await receive()
            if message["type"] == "http.request":
                request_body.feed(
                    message.get("body", b""), message.get("more_body", False)
                )
            return message

        async def send_with_id(message: Message) -> None:
            """Apply host headers and observe responses without changing body bytes."""
            nonlocal started, finished, status, response_type, streamed
            if message["type"] == "http.response.start":
                # Mark the response before forwarding: a failed send can leave the
                # transport partially started, so emitting a second response is unsafe.
                response_headers = [
                    (k, v)
                    for k, v in message.get("headers", [])
                    if k.lower() != b"x-request-id"
                    and not (
                        self._cache_control is not None
                        and k.lower() == b"cache-control"
                    )
                ]
                # The same send boundary covers normal, streaming and error responses.
                # Replace rather than append so conflicting cache directives cannot leak.
                if self._cache_control is not None:
                    response_headers.append((b"cache-control", self._cache_control))
                message = {
                    **message,
                    "headers": response_headers
                    + [(b"x-request-id", request_id.encode())],
                }
                if cors_headers is not None:
                    apply_cors_headers(
                        cors_headers, MutableHeaders(scope=message), self._cors_origins
                    )
                response_type = (
                    dict(response_headers).get(b"content-type", b"").decode("latin1")
                )
                status = message["status"]
                started = True
            elif message["type"] == "http.response.body":
                more = message.get("more_body", False)
                streamed = streamed or more
                response_body.feed(message.get("body", b""), more)
            await send(message)
            # Only a successful final send proves completion to the access logger.
            if message["type"] == "http.response.body" and not message.get(
                "more_body", False
            ):
                finished = True

        try:
            preflight = (
                cors_preflight(scope["method"], cors_headers)
                if cors_headers is not None
                else None
            )
            if preflight is None:
                await self.app(scope, receive_with_capture, send_with_id)
            else:
                await preflight(scope, receive_with_capture, send_with_id)
        except Exception as error:  # noqa: BLE001 - The HTTP boundary sanitizes unexpected errors.
            # BaseException cancellation is intentionally excluded and still reaches
            # finally below, which records the partial outcome and resets context.
            response = await self._exception_handler.handle_unexpected_error(
                error,
                response_started=started,
                error_resolver=self._error_resolver,
            )
            await response(scope, receive_with_capture, send_with_id)

        finally:
            try:
                # Always emit the observed outcome, including incomplete or failed streams.
                request_type = headers.get(b"content-type", b"").decode("latin1")
                message = format_access_message(
                    path=scope.get("path", ""),
                    method=scope.get("method", ""),
                    query_string=scope.get("query_string", b""),
                    request_body=request_body,
                    response_body=response_body,
                    request_type=request_type,
                    response_type=response_type,
                    status=status,
                    streamed=streamed,
                    finished=finished,
                )
                access_logger.info(
                    message,
                    extra={
                        "request_id": request_id,
                        "duration_ms": (perf_counter() - begin) * 1000,
                        "client_ip": client_ip(scope),
                    },
                )
            except Exception:  # noqa: BLE001 — access diagnostics must not replace request outcomes.
                # The response may already be complete or cancellation in flight.
                # Count loss without another logging call that could fail recursively.
                self.logging_failures += 1
            finally:
                # Reset the token instead of clearing globally, preserving nested contexts.
                log_request_id.reset(token)
