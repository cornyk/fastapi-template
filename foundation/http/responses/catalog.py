"""One error catalog per host: each code's public message and HTTP status.

Hosts declare every application error code that needs a status other than the
default (400 for BusinessError, 500 for ServerError) once, together with its
message. The catalog then answers both directions from that single table:

- statuses: code -> HTTP status, for DefaultHttpExceptionHandler.status_by_code;
- resolve(status): status -> (code, message), the ErrorResolver used for
  framework errors (404 routes, 422 validation, 503 outages).

so a code can never map to one status while that status maps to another code.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from foundation.core.exceptions.fields import validate_error_fields


@dataclass(frozen=True, slots=True)
class ErrorEntry:
    """One application error: negative code, public message and HTTP status."""

    code: int
    message: str
    status: int

    def __post_init__(self) -> None:
        """Reject invalid codes, messages and non-error statuses at declaration."""
        validate_error_fields(self.code, self.message)
        if type(self.status) is not int or not 400 <= self.status < 600:
            raise ValueError("Error entry status must be a 4xx or 5xx HTTP status")


class ErrorCatalog:
    """Both directions of a host's error policy, derived from one entry table."""

    def __init__(
        self,
        entries: Iterable[ErrorEntry],
        *,
        by_status: Mapping[int, int],
        client_default: int,
        server_default: int,
    ) -> None:
        """Index entries and validate the framework-status choices.

        by_status names the code used for a specific framework status (such as
        404 -> NOT_FOUND); its entry must declare that same status. Other 4xx
        statuses use client_default and other 5xx statuses server_default.
        """
        indexed: dict[int, ErrorEntry] = {}
        for entry in entries:
            if entry.code in indexed:
                raise ValueError(f"Duplicate error code in catalog: {entry.code}")
            indexed[entry.code] = entry
        for status, code in by_status.items():
            chosen = indexed.get(code)
            if chosen is None or chosen.status != status:
                raise ValueError(
                    f"Status {status} must name a catalog code declaring that status"
                )
        for code, low in ((client_default, 400), (server_default, 500)):
            default = indexed.get(code)
            if default is None or not low <= default.status < low + 100:
                raise ValueError(
                    f"Default code {code} must declare a {low // 100}xx status"
                )
        self._entries = MappingProxyType(indexed)
        self._by_status = MappingProxyType(dict(by_status))
        self._client_default = indexed[client_default]
        self._server_default = indexed[server_default]
        self.statuses: Mapping[int, int] = MappingProxyType(
            {code: entry.status for code, entry in indexed.items()}
        )

    def entry(self, code: int) -> ErrorEntry | None:
        """The declared entry of a code, or None."""
        return self._entries.get(code)

    def resolve(self, status_code: int) -> tuple[int, str]:
        """Code and message for a failing HTTP status; usable as an ErrorResolver."""
        if type(status_code) is not int or not 400 <= status_code < 600:
            raise ValueError("Expected a failing HTTP status")
        code = self._by_status.get(status_code)
        entry = (
            self._entries[code]
            if code is not None
            else self._client_default
            if status_code < 500
            else self._server_default
        )
        return entry.code, entry.message
