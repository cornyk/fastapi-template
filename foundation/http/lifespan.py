"""Report asynchronous resource lifecycle failures at the server boundary."""

from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import TypeVar

from foundation.core.exceptions.exception_handler import BaseExceptionHandler
from foundation.core.lifecycle import preserve_failure

Resource = TypeVar("Resource")


@asynccontextmanager
async def safe_lifecycle(
    factory: Callable[..., AbstractAsyncContextManager[Resource]],
    *args: object,
    exception_handler: BaseExceptionHandler,
    **kwargs: object,
) -> AsyncGenerator[Resource, None]:
    """Wrap startup, body and shutdown failures at the ASGI lifecycle boundary.

    Resource creation/cleanup remains owned by factory's async context manager.
    Report the original failure to the host, then raise a stable lifecycle error
    for the server to report the failed startup/shutdown phase. Cancellation
    and other BaseException signals propagate unchanged for normal shutdown.
    """
    try:
        async with preserve_failure(factory(*args, **kwargs)) as resource:
            yield resource
    except Exception as error:  # noqa: BLE001 - lifecycle is the final SDK error boundary.
        await exception_handler.handle_report_async(error, boundary="lifecycle")
        raise RuntimeError(
            "Application resource lifecycle failed; inspect service configuration"
        ) from None
