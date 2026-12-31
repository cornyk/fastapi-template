"""Meilisearch provider: configuration, construction and dependency declarations.

Importing this module loads no HTTP client library.
"""

import re
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar

from fastapi import Depends

from foundation.core.config.service import ConfigReader, ServiceProvider
from foundation.core.resources.bindings import get_runtime, validate_profile_name
from foundation.core.resources.runtime import Runtime

if TYPE_CHECKING:
    from foundation.services.meilisearch.client import (
        MeilisearchClient,
        MeilisearchStatusError,
    )


@dataclass(frozen=True, slots=True)
class MeilisearchConfig:
    """One Meilisearch profile; the host excludes scheme, path and credentials."""

    name: str
    host: str = field(repr=False)
    port: int = 7700
    # HTTP transport scheme, restricted to http or https.
    scheme: str = "http"
    api_key: str = field(default="", repr=False)
    # Index probed with an empty search by ping(), for keys that may only
    # search; empty probes the index list, which needs the indexes.get action.
    probe_index: str = ""
    # Maximum pooled HTTP connections per process, and how many stay alive idle.
    max_connections: int = 20
    max_keepalive_connections: int = 10
    # Per-request timeout in seconds.
    io_timeout_seconds: int = 5


class MeilisearchProvider(ServiceProvider[MeilisearchConfig, "MeilisearchClient"]):
    """Bounded async HTTP clients for Meilisearch, one pool per profile."""

    key: ClassVar[str] = "meilisearch"
    env_prefix: ClassVar[str] = "MEILISEARCH"
    shared_fields: ClassVar[tuple[str, ...]] = ("MAX_CONNECTIONS",)
    profile_fields: ClassVar[tuple[str, ...]] = (
        "HOST",
        "PORT",
        "SCHEME",
        "API_KEY",
        "PROBE_INDEX",
    )

    def parse_shared(self, reader: ConfigReader) -> int:
        """Per-profile HTTP pool size shared by every profile."""
        return reader.integer("MEILISEARCH_MAX_CONNECTIONS", 20, maximum=1000)

    def parse_profile(
        self,
        reader: ConfigReader,
        *,
        name: str,
        prefix: str,
        fields: frozenset[str],
        shared: int,
        io_timeout: int,
        required: bool,
    ) -> MeilisearchConfig:
        """Only HOST is required; the scheme is restricted to http or https."""
        scheme = reader.string(prefix + "SCHEME", "http").lower()
        if scheme not in {"http", "https"}:
            reader.errors.append(prefix + "SCHEME: expected http or https")
        return MeilisearchConfig(
            name=name,
            host=reader.host(prefix + "HOST"),
            port=reader.integer(prefix + "PORT", 7700, maximum=65535),
            scheme=scheme,
            api_key=reader.string(prefix + "API_KEY"),
            probe_index=_probe_index(reader, prefix + "PROBE_INDEX"),
            max_connections=shared,
            max_keepalive_connections=max(1, shared // 2),
            io_timeout_seconds=io_timeout,
        )

    def create(self, config: MeilisearchConfig) -> "MeilisearchClient":
        """Construct the HTTP pool; no request is sent yet."""
        from foundation.services.meilisearch.client import MeilisearchClient  # noqa: PLC0415 - HTTP SDK loads with the first profile.

        return MeilisearchClient(config)

    def label(self, config: MeilisearchConfig) -> str:
        """Report the product name in readiness reports."""
        return "meilisearch"

    def is_unavailable(self, error: BaseException) -> bool:
        """Transport failures, timeouts and server-side (5xx) responses only.

        Rejected keys and other 4xx responses are configuration or request
        errors, not a temporary outage.
        """
        if _CLIENT_MODULE not in sys.modules:
            # The client's error types cannot exist before it was ever imported.
            return False
        from foundation.services.meilisearch.client import (  # noqa: PLC0415 - already loaded.
            MeilisearchStatusError,
            MeilisearchTimeoutError,
            MeilisearchUnreachableError,
        )

        if isinstance(error, (MeilisearchTimeoutError, MeilisearchUnreachableError)):
            return True
        return (
            isinstance(error, MeilisearchStatusError)
            and error.response.status_code >= 500
        )

    def describe_failure(self, error: BaseException) -> str | None:
        """Explain rejected keys, unreachable endpoints, timeouts and HTTP errors.

        Only the Meilisearch error code (a short identifier) is shown, never the
        request URL, the key or the response message.
        """
        if _CLIENT_MODULE not in sys.modules:
            return None
        from foundation.services.meilisearch.client import (  # noqa: PLC0415 - already loaded.
            MeilisearchPoolExhaustedError,
            MeilisearchStatusError,
            MeilisearchTimeoutError,
            MeilisearchUnreachableError,
        )

        prefix = self.env_prefix + "_<NAME>_"
        if isinstance(error, MeilisearchPoolExhaustedError):
            # A MeilisearchTimeoutError subclass, but the server was never contacted.
            return (
                f"The Meilisearch connection pool is exhausted; raise "
                f"{self.env_prefix}_MAX_CONNECTIONS or reduce concurrent use"
            )
        if isinstance(error, MeilisearchTimeoutError):
            return (
                f"Meilisearch timed out; check {prefix}HOST, {prefix}PORT and "
                "the server load"
            )
        if isinstance(error, MeilisearchUnreachableError):
            return (
                f"Meilisearch is unreachable; check {prefix}HOST, {prefix}PORT "
                f"and {prefix}SCHEME"
            )
        if not isinstance(error, MeilisearchStatusError):
            return None
        status = error.response.status_code
        detail = f"HTTP {status} {_error_code(error)}"
        if status in (401, 403):
            return (
                f"Meilisearch rejected the API key ({detail}); check "
                f"{prefix}API_KEY and the actions the key allows"
            )
        if status >= 500:
            return f"Meilisearch reported a server error ({detail})"
        return f"Meilisearch rejected the request ({detail})"


def _probe_index(reader: ConfigReader, key: str) -> str:
    """An index uid (letters, digits, - and _), or empty for the index list."""
    value = reader.string(key)
    if value and not re.fullmatch(r"[A-Za-z0-9_-]{1,400}", value):
        reader.errors.append(key + ": expected an index uid")
    return value


# Client module whose exception types this provider classifies.
_CLIENT_MODULE = "foundation.services.meilisearch.client"
# Meilisearch error codes are short snake_case identifiers such as invalid_api_key.
_ERROR_CODE = re.compile(r"[a-z][a-z0-9_]{0,63}")


def _error_code(error: "MeilisearchStatusError") -> str:
    """The response's Meilisearch error code, or "unknown" if absent or unexpected."""
    try:
        code = error.response.json().get("code")
    except Exception:  # noqa: BLE001 - a malformed or non-object body only hides the code.
        return "unknown"
    return code if isinstance(code, str) and _ERROR_CODE.fullmatch(code) else "unknown"


# The provider shipped with the framework; hosts enable it by listing it.
MEILISEARCH = MeilisearchProvider()


@dataclass(frozen=True)
class _MeilisearchDependency:
    """Borrow one named search adapter; the cache key is the profile name."""

    # Lowercase profile identifier; never populated from HTTP input.
    name: str

    def __post_init__(self) -> None:
        """Reject malformed names at declaration time without reading configuration."""
        validate_profile_name(self.name)

    async def __call__(
        self, runtime: Runtime = Depends(get_runtime)
    ) -> "MeilisearchClient":
        """Select the runtime-owned search profile without implicit fallback."""
        return runtime.get(MEILISEARCH, self.name)


def get_meilisearch(
    name: str = "default",
) -> Callable[..., Awaitable["MeilisearchClient"]]:
    """Declare a borrowed search adapter with Depends(get_meilisearch(name))."""
    return _MeilisearchDependency(name)
