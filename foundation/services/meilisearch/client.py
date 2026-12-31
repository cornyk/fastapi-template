"""Async Meilisearch HTTP adapter; hosts own business indexing and query policy."""

from collections.abc import Mapping, Sequence

import httpx

from foundation.core.config.service import url_host
from foundation.services.meilisearch.provider import MeilisearchConfig


class MeilisearchStatusError(httpx.HTTPStatusError):
    """A non-2xx Meilisearch response; ``response`` keeps status and error body.

    Subclassing the httpx type keeps existing handlers working, while the
    provider recognizes only this type, never other httpx-based clients.
    """


class MeilisearchUnreachableError(httpx.TransportError):
    """Connecting to or exchanging data with Meilisearch failed."""


class MeilisearchTimeoutError(httpx.TimeoutException):
    """Meilisearch did not answer within the profile timeout."""


class MeilisearchPoolExhaustedError(MeilisearchTimeoutError):
    """Every pooled connection stayed busy for the whole profile timeout.

    The request never reached Meilisearch, so this is local concurrency above
    MEILISEARCH_MAX_CONNECTIONS rather than a slow or unreachable server.
    """


def _request_of(error: httpx.RequestError) -> httpx.Request | None:
    """The failed request, if httpx recorded one (the property raises otherwise)."""
    try:
        return error.request
    except RuntimeError:
        return None


class MeilisearchClient:
    """Own one bounded async HTTP pool, including an explicitly injected client."""

    def __init__(
        self, config: MeilisearchConfig, *, client: httpx.AsyncClient | None = None
    ) -> None:
        """Adopt or create a client without making a request.

        The profile timeout in seconds applies even to injected clients, whose
        pool is also closed by close(). Pool limits come from the profile.
        """
        # Owned HTTP pool, including clients supplied by the host or tests.
        self._client = (
            client
            if client is not None
            else httpx.AsyncClient(
                timeout=config.io_timeout_seconds,
                limits=httpx.Limits(
                    max_connections=config.max_connections,
                    max_keepalive_connections=config.max_keepalive_connections,
                ),
                follow_redirects=False,
            )
        )
        # Fixed configured origin; requests may supply only service-local paths.
        self._base_url = f"{config.scheme}://{url_host(config.host)}:{config.port}"
        # Index probed by ping(); empty probes the index list instead.
        self._probe_index = config.probe_index
        # Per-request timeout in seconds, overriding any injected client default.
        self._timeout = config.io_timeout_seconds
        # Authentication for this profile; never forwarded through redirects.
        self._headers = (
            {"Authorization": f"Bearer {config.api_key}"} if config.api_key else {}
        )

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str | int] | None = None,
        json: Mapping[str, object] | Sequence[object] | None = None,
    ) -> httpx.Response:
        """Request a path on the configured service, raising on HTTP errors.

        Callers own document schemas, authorization filters and task tracking.
        JSON bodies may be objects or arrays, since document writes take arrays.
        Paths cannot redirect credentials to another host; redirects are disabled
        per request even when a client with different defaults was injected.
        Invalid paths raise ValueError before I/O. Failures raise this module's
        types without retry: MeilisearchStatusError for non-2xx responses,
        MeilisearchTimeoutError and MeilisearchUnreachableError for transport
        failures, each chained to the original httpx error. They subclass the
        matching httpx types, so callers may keep catching those. A successful
        mutation may only enqueue a search task, so callers must inspect its
        result before treating indexing as done.
        """
        if not path.startswith("/") or path.startswith("//"):
            raise ValueError("Search requests require an absolute service path")
        try:
            response = await self._client.request(
                method,
                self._base_url + path,
                params=params,
                json=json,
                headers=self._headers,
                timeout=self._timeout,
                follow_redirects=False,
            )
        except httpx.PoolTimeout as error:
            raise MeilisearchPoolExhaustedError(
                "No Meilisearch connection became free in time",
                request=_request_of(error),
            ) from error
        except httpx.TimeoutException as error:
            raise MeilisearchTimeoutError(
                "Meilisearch request timed out", request=_request_of(error)
            ) from error
        except httpx.TransportError as error:
            raise MeilisearchUnreachableError(
                "Meilisearch transport failed", request=_request_of(error)
            ) from error
        # Like raise_for_status: redirects are not followed, so 3xx fails too.
        if not response.is_success:
            raise MeilisearchStatusError(
                f"Meilisearch returned HTTP {response.status_code}",
                request=response.request,
                response=response,
            )
        return response

    async def ping(self) -> bool:
        """Check availability and the configured key without business writes.

        The public /health endpoint cannot verify the key, so an authenticated
        read follows: an empty search of PROBE_INDEX when configured (enough
        for search-only keys), otherwise the index list (indexes.get).
        """
        health = await self.request("GET", "/health")
        if health.json().get("status") != "available":
            return False
        if self._probe_index:
            await self.request(
                "POST",
                f"/indexes/{self._probe_index}/search",
                json={"q": "", "limit": 0},
            )
        else:
            await self.request("GET", "/indexes", params={"limit": 0})
        return True

    async def close(self) -> None:
        """Release the HTTP pool after all borrowers finish."""
        await self._client.aclose()
