"""HTTP rate-limit dependencies over the shared Redis client.

Routes declare a limit with ``dependencies=[Depends(sliding_window_limit(...))]``
(or take the dependency as a parameter). Exceeding it raises HTTP 429 with a
Retry-After header; the host's error handler renders the response. Keys are
scoped per limit and hashed, so raw addresses or identities never become Redis
key names. The default identity is the ASGI client address supplied by the
server, never a forwarding header; deployments behind proxies must configure
the server's trusted proxy handling or pass their own key function.
"""

import hashlib
import re
from collections.abc import Awaitable, Callable

from fastapi import Depends, Request
from starlette.exceptions import HTTPException

from foundation.services.redis.client import RedisClient
from foundation.services.redis.counters import RateLimitResult
from foundation.services.redis.provider import get_redis

# Limit names become part of Redis keys: lowercase words, dots, colons, dashes.
_SCOPE_PATTERN = re.compile(r"[a-z0-9][a-z0-9_.:-]{0,99}")
# Default first key segment, separating rate-limit keys from cache and session
# keys. Applications sharing one Redis database pass their own namespace.
DEFAULT_NAMESPACE = "rate-limit"
_NAMESPACE_PATTERN = re.compile(r"[a-z0-9][a-z0-9_.:-]{0,63}")

KeyFunction = Callable[[Request], str]


def client_address(request: Request) -> str:
    """The direct peer address reported by the ASGI server, or "unknown"."""
    return request.client.host if request.client is not None else "unknown"


def sliding_window_limit(
    scope: str,
    *,
    limit: int,
    window: int,
    key: KeyFunction = client_address,
    connection: str = "default",
    namespace: str = DEFAULT_NAMESPACE,
) -> Callable[..., Awaitable[None]]:
    """Allow at most limit requests per identity in any rolling window seconds.

    Keys are ``<namespace>:<scope>:<identity digest>``.
    """
    _check_scope(scope)
    _check_namespace(namespace)
    if type(limit) is not int or limit <= 0 or type(window) is not int or window <= 0:
        raise ValueError("Rate limit and window must be positive integers")

    async def enforce(
        request: Request, redis: RedisClient = Depends(get_redis(connection))
    ) -> None:
        """Count this request and reject it with 429 once the limit is reached."""
        result = await redis.counters.sliding_window(
            _redis_key(namespace, scope, key(request)), limit=limit, window=window
        )
        _raise_if_rejected(result)

    return enforce


def token_bucket_limit(
    scope: str,
    *,
    capacity: int,
    rate: float,
    key: KeyFunction = client_address,
    connection: str = "default",
    namespace: str = DEFAULT_NAMESPACE,
) -> Callable[..., Awaitable[None]]:
    """Allow bursts up to capacity per identity, refilled at rate per second."""
    _check_scope(scope)
    _check_namespace(namespace)
    if type(capacity) is not int or capacity <= 0:
        raise ValueError("Token bucket capacity must be a positive integer")
    if isinstance(rate, bool) or not isinstance(rate, int | float) or rate <= 0:
        raise ValueError("Token bucket rate must be positive")

    async def enforce(
        request: Request, redis: RedisClient = Depends(get_redis(connection))
    ) -> None:
        """Take one token for this request and reject it with 429 when empty."""
        result = await redis.counters.token_bucket(
            _redis_key(namespace, scope, key(request)), capacity=capacity, rate=rate
        )
        _raise_if_rejected(result)

    return enforce


def _check_scope(scope: str) -> None:
    """Reject scope names that would make ambiguous or unbounded keys."""
    if not isinstance(scope, str) or not _SCOPE_PATTERN.fullmatch(scope):
        raise ValueError("Rate limit scope must match [a-z0-9][a-z0-9_.:-]{0,99}")


def _check_namespace(namespace: str) -> None:
    """Namespaces are short key segments such as an application name."""
    if not isinstance(namespace, str) or not _NAMESPACE_PATTERN.fullmatch(namespace):
        raise ValueError("Rate limit namespace must match [a-z0-9][a-z0-9_.:-]{0,63}")


def _redis_key(namespace: str, scope: str, identity: str) -> str:
    """Namespace, scope and a digest of the identity (never the identity itself)."""
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:32]
    return f"{namespace}:{scope}:{digest}"


def _raise_if_rejected(result: RateLimitResult) -> None:
    """Translate a rejected decision into HTTP 429 with Retry-After seconds."""
    if not result.allowed:
        raise HTTPException(
            status_code=429, headers={"Retry-After": str(result.retry_after)}
        )
