"""Adapt HTTP application state to the entry-neutral resource providers."""

from collections.abc import Awaitable, Callable
from typing import Any

from fastapi import Request

from foundation.core.resources.runtime import Runtime
from foundation.core.resources.scope import ResourceScope


def _scope(request: Request) -> ResourceScope:
    """Return the scope owned by the ASGI lifespan; fail outside that lifespan."""
    return request.app.state.resource_scope


async def get_http_runtime(request: Request) -> Runtime:
    """Borrow the runtime owned by ASGI lifespan; do not create or close it here."""
    return _scope(request).runtime


def http_resource_provider(
    dependency: Callable[..., Awaitable[Any]],
) -> Callable[[Request], Awaitable[Any]]:
    """Create a provider that lends one host resource from the application scope."""

    async def provide(request: Request) -> Any:
        """Borrow the lifespan-owned value; the lifespan closes it."""
        return _scope(request).values[dependency]

    return provide
