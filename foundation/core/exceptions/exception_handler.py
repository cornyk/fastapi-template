"""Transport-neutral exception reporting; hosts own logging and alarms.

HTTP rendering and framework registration live in foundation.http.errors, so
commands and workers never depend on an HTTP response type.
"""

from abc import ABC, abstractmethod
from typing import Protocol

from foundation.core.exceptions.business_error import BusinessError


class FailureReporter(Protocol):
    """Host callback that reports one failure externally, such as an alarm.

    It receives the original exception and the boundary that caught it
    (http, cli, worker, lifecycle); cancellation propagates.
    """

    async def __call__(self, error: Exception, *, boundary: str) -> None:
        """Report one failure; failures of the callback itself are logged locally."""


class BaseExceptionHandler(ABC):
    """Coordinate exception handling without project configuration or logging.

    Async boundaries await handle_report_async; synchronous startup uses
    handle_report. Boundaries never invoke reporting hooks directly.
    Instances belong to their host; no mutable global handler is registered.
    Retry decisions belong to each queue consumer, never to this handler.
    """

    def should_report(self, error: Exception) -> bool:
        """Allow reporting unless a host explicitly defines an exclusion policy."""
        return True

    @abstractmethod
    def report(self, error: Exception, *, boundary: str, business: bool) -> None:
        """Record local diagnostics through the host's non-blocking logging policy."""

    async def report_external(  # noqa: B027 - Optional hook; subclasses need not report externally.
        self, error: Exception, *, boundary: str, business: bool
    ) -> None:
        """Optionally await host-owned external reporting in the caller's event loop.

        Hosts own transport resources and bounded I/O; the default does nothing.
        This hook is skipped when filtering or local reporting fails.
        """

    def is_business(self, error: Exception) -> bool:
        """Classify expected rejections; transport adapters add their own types."""
        return isinstance(error, BusinessError)

    def describe_failure(self, error: Exception) -> str | None:
        """A safe one-line reason for terminals, or None when unknown.

        Command and worker boundaries print it for unexpected failures. Hosts
        usually delegate to their enabled service providers (see
        foundation.core.config.service.describe_service_failure). The text must
        not contain configured values, hosts, URLs, credentials or payloads.
        """
        return None

    def handle_report(
        self, error: Exception, *, boundary: str, business: bool | None = None
    ) -> None:
        """Report locally when no asynchronous execution boundary is available.

        Startup failures keep their synchronous compatibility without creating
        another event loop or starting an unowned background task.
        """
        self._report_locally(error, boundary=boundary, business=business)

    async def handle_report_async(
        self, error: Exception, *, boundary: str, business: bool | None = None
    ) -> None:
        """Apply one policy decision, log locally, then await external reporting.

        Reporting failures annotate the primary error without replacing it or
        recursively reporting. Cancellation and process signals still propagate.
        """
        classification = self._report_locally(
            error, boundary=boundary, business=business
        )
        if classification is None:
            return
        try:
            await self.report_external(
                error, boundary=boundary, business=classification
            )
        except Exception as reporting_error:  # noqa: BLE001 — preserve the primary failure.
            error.add_note(
                f"External exception reporting failed: {type(reporting_error).__name__}: {reporting_error}"
            )

    def _report_locally(
        self, error: Exception, *, boundary: str, business: bool | None
    ) -> bool | None:
        """Return the classification only after an eligible local report succeeds.

        Keep the original exception type for should_report, including framework
        validation failures. A failing filter or reporter must not replace the
        primary error or recurse; preserve its diagnostic as an exception note.
        Cancellation and other BaseException process signals propagate unchanged.
        """
        try:
            if not self.should_report(error):
                return None
            if business is None:
                business = self.is_business(error)
            self.report(error, boundary=boundary, business=business)
            return business
        except Exception as reporting_error:  # noqa: BLE001 — preserve the primary failure.
            error.add_note(
                f"Exception reporting failed: {type(reporting_error).__name__}: {reporting_error}"
            )
            return None
