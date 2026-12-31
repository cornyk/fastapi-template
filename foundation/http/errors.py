"""HTTP exception boundary: classification, rendering and FastAPI registration.

The transport-neutral reporting flow stays in foundation.core.exceptions; this module
adds what only an HTTP application needs, so commands and workers never depend
on response types or framework exception classes.
"""

import logging
from abc import abstractmethod
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import MappingProxyType
from typing import Any, ClassVar

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse

from foundation.core.config.service import ServiceProvider, describe_service_failure
from foundation.core.exceptions.business_error import BusinessError
from foundation.core.exceptions.exception_handler import (
    BaseExceptionHandler,
    FailureReporter,
)
from foundation.core.exceptions.server_error import ServerError
from foundation.core.logging.context import request_id
from foundation.core.logging.safety import log_exception
from foundation.core.logging.setup import configure_logging
from foundation.http.responses.api_response import ApiResponse
from foundation.http.responses.protocol import ErrorResolver


class HttpExceptionHandler(BaseExceptionHandler):
    """Report HTTP failures once, then render a safe response with host policy.

    render is independent of reporting eligibility: an excluded error is still
    rendered with its original status and protocol headers.
    """

    def is_business(self, error: Exception) -> bool:
        """Treat request validation and framework 4xx errors as expected input failures."""
        return (
            super().is_business(error)
            or isinstance(error, RequestValidationError)
            or (isinstance(error, HTTPException) and error.status_code < 500)
        )

    @abstractmethod
    def render(
        self, error: Exception, *, error_resolver: ErrorResolver
    ) -> JSONResponse:
        """Build a safe HTTP response without reporting or changing retry policy."""

    async def handle_unexpected_error(
        self, error: Exception, *, response_started: bool, error_resolver: ErrorResolver
    ) -> JSONResponse:
        """Report and render failures only when the ASGI response has not started.

        Once headers have started, raise a stable boundary error instead of sending
        a second response. Reporting exclusions do not alter this transport rule.
        """
        await self.handle_report_async(error, boundary="http")
        if response_started:
            raise RuntimeError("Response failed after headers were sent") from None
        return self.render(error, error_resolver=error_resolver)

    def register_http(self, app: FastAPI, error_resolver: ErrorResolver) -> None:
        """Register FastAPI handlers without connecting resources or reporting.

        Unexpected exceptions remain the request middleware's responsibility,
        because it owns response-start state. Expected types use the same host
        hooks; excluded errors are still rendered with their original semantics.
        """

        async def handle(request: Request, error: Exception) -> JSONResponse:
            """Report one handled HTTP failure, then apply the host response policy."""
            await self.handle_report_async(error, boundary="http")
            return self.render(error, error_resolver=error_resolver)

        for error_type in (
            BusinessError,
            ServerError,
            RequestValidationError,
            HTTPException,
        ):
            app.add_exception_handler(error_type, handle)


class DefaultHttpExceptionHandler(HttpExceptionHandler):
    """A ready exception handler for HTTP, commands and workers alike.

    Hosts subclass it to declare their own policy and usually only set:

    - status_by_code: application error code -> HTTP status, usually
      ErrorCatalog.statuses. Unknown codes use 400 for BusinessError and 500
      for ServerError, and so does a mapping that contradicts the error's
      category (a ServerError never becomes 4xx).
    - dont_report: exception types that need no log line or alarm.

    Public response data comes from the error's own ``data``.

    Reporting writes one "business_error" line for expected failures and the
    full chain as "system_error" otherwise, to the "app" logger (configuring
    fallback file logging first if the entry has not done so yet), then hands
    system failures to report_alarm. Unexpected errors render 503 when an
    enabled provider classifies them as a temporary outage, else 500; their
    public code and message always come from the error resolver, never from
    exception text. 401 responses carry ``WWW-Authenticate: Bearer``.
    """

    # Application error code -> HTTP status; see the class notes for fallbacks.
    status_by_code: ClassVar[Mapping[int, int]] = MappingProxyType({})
    # Exception types (and subclasses) that are rendered but never reported.
    dont_report: ClassVar[tuple[type[Exception], ...]] = ()

    def __init__(
        self,
        *,
        log_dir: str | Path,
        providers: Sequence[ServiceProvider[Any, Any]],
        dev_console: bool = False,
        report_alarm: FailureReporter | None = None,
        log_prefix: str = "",
        error_resolver: ErrorResolver | None = None,
    ) -> None:
        """Keep the entry's policy; reads no configuration and opens nothing.

        log_dir, dev_console and log_prefix ("cli_", "worker_" or "" for the
        API) are used only when a failure arrives before logging was set up.
        providers classify outages and describe failures. error_resolver
        names the code and message logged for request validation failures;
        register_http supplies the application's resolver when omitted.
        """
        self._log_dir = log_dir
        self._dev_console = dev_console
        self._log_prefix = log_prefix
        self._providers = tuple(providers)
        self._error_resolver = error_resolver
        # External reporting callback; None reports nothing externally.
        self.report_alarm = report_alarm

    def register_http(self, app: FastAPI, error_resolver: ErrorResolver) -> None:
        """Also adopt the application's resolver for logging validation failures."""
        if self._error_resolver is None:
            self._error_resolver = error_resolver
        super().register_http(app, error_resolver)

    def should_report(self, error: Exception) -> bool:
        """Report everything except dont_report types; rendering is unaffected."""
        return not isinstance(error, self.dont_report)

    def describe_failure(self, error: Exception) -> str | None:
        """Ask the enabled providers along the exception chain (no secrets)."""
        return describe_service_failure(error, self._providers)

    def report(self, error: Exception, *, boundary: str, business: bool) -> None:
        """Write one business line or the full system failure to the app logger."""
        logger = logging.getLogger("app")
        if not logger.handlers:
            # A failure before the entry configured logging (such as invalid
            # configuration) still reaches the entry's files.
            configure_logging(
                "INFO",
                log_dir=self._log_dir,
                dev_console=self._dev_console,
                file_prefix=self._log_prefix,
            )
        if business:
            if isinstance(error, RequestValidationError):
                # Validation errors may echo request input; log the safe summary.
                code, message = (
                    self._error_resolver(422)
                    if self._error_resolver is not None
                    else (None, "Invalid request parameters")
                )
            else:
                code, message = getattr(error, "code", None), str(error)
            logger.error(
                "business_error boundary=%s code=%s message=%s",
                boundary,
                code,
                message,
                extra={"request_id": request_id.get(), "error_kind": "business"},
            )
            return
        log_exception(
            logger,
            (
                f"system_error boundary={boundary} error_type={type(error).__name__} "
                f"code={getattr(error, 'code', None)}"
            ),
            error,
            error_kind="system",
        )

    async def report_external(
        self, error: Exception, *, boundary: str, business: bool
    ) -> None:
        """Hand system failures to report_alarm; its own failure is only logged."""
        if business or self.report_alarm is None:
            return
        try:
            await self.report_alarm(error, boundary=boundary)
        except Exception as alarm_error:  # noqa: BLE001 - never report the reporter recursively.
            log_exception(logging.getLogger("app"), "alarm_enqueue_failed", alarm_error)

    def render(
        self, error: Exception, *, error_resolver: ErrorResolver
    ) -> JSONResponse:
        """Render the safe error envelope with the failure's status and headers."""
        headers: Mapping[str, str]
        data: BaseModel | dict[str, Any] | None = None
        if isinstance(error, (BusinessError, ServerError)):
            status, headers = self.resolve_error_http_policy(error)
            code, message = error.code, error.message
            if isinstance(error.data, (BaseModel, dict)):
                data = error.data
            elif error.data is not None:
                # Public data must be an explicit object; never echo arbitrary values.
                raise TypeError("Error data must be a dict or a Pydantic model")
        else:
            headers = {}
            if isinstance(error, RequestValidationError):
                status = 422
            elif isinstance(error, HTTPException):
                status = error.status_code
                headers = error.headers or {}
            else:
                status = self.resolve_infrastructure_http_status(error)
            # Framework details, SDK text and stacks never become public messages.
            code, message = error_resolver(status)
        return ApiResponse.error(
            code=code,
            message=message,
            status_code=status,
            headers=headers,
            data=data,
        )

    def resolve_infrastructure_http_status(self, error: Exception) -> int:
        """503 when an enabled provider calls the failure a temporary outage, else 500."""
        if any(provider.is_unavailable(error) for provider in self._providers):
            return 503
        return 500

    def resolve_error_http_policy(
        self, error: BusinessError | ServerError
    ) -> tuple[int, dict[str, str]]:
        """Status from status_by_code with category-safe fallbacks, plus 401 header."""
        system = isinstance(error, ServerError)
        fallback = 500 if system else 400
        status = self.status_by_code.get(error.code, fallback)
        if (status >= 500) != system:
            status = fallback
        headers = {"WWW-Authenticate": "Bearer"} if status == 401 else {}
        return status, headers
