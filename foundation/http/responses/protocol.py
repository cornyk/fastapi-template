"""HTTP response protocol shared by the error boundary and response builders."""

from collections.abc import Callable

from foundation.core.exceptions.fields import validate_error_fields

# Hosts select code/message values while the HTTP boundary retains the status.
ErrorResolver = Callable[[int], tuple[int, str]]


def validate_error(code: int, message: str, status_code: int) -> None:
    """Require a negative integer code, public text and a 400..599 HTTP status.

    Boolean codes/statuses are rejected even though bool subclasses int. Invalid
    values raise ValueError (or TypeError for non-string messages); membership in
    the project's code catalog and code/status meaning remain the caller's job.
    """
    validate_error_fields(code, message)
    if type(status_code) is not int or not 400 <= status_code < 600:
        raise ValueError("Failure requires a 4xx or 5xx HTTP status")
