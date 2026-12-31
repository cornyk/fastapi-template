"""Async context ownership helpers that preserve failures during cleanup."""

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from traceback import TracebackException
from typing import TypeVar

import anyio

Result = TypeVar("Result")


def _cleanup_diagnostic(error: BaseException, primary: BaseException) -> str:
    """Keep cleanup cause chains without recursively repeating the primary error.

    Modify only the traceback snapshot, never the live exceptions. Nested cleanup
    scopes can then add diagnostics without copying earlier primary notes again.
    """
    snapshot = TracebackException.from_exception(error)
    pending = [(error, snapshot)]
    visited: set[int] = set()
    while pending:
        original, rendered = pending.pop()
        if id(original) in visited:
            continue
        visited.add(id(original))
        for attribute in ("__cause__", "__context__"):
            linked = getattr(original, attribute)
            rendered_link = getattr(rendered, attribute)
            if linked is primary:
                setattr(rendered, attribute, None)
            elif linked is not None and rendered_link is not None:
                pending.append((linked, rendered_link))
        if isinstance(original, BaseExceptionGroup):
            pending.extend(
                zip(original.exceptions, rendered.exceptions or (), strict=True)
            )
    return "".join(snapshot.format()).rstrip()


@asynccontextmanager
async def preserve_failure(
    manager: AbstractAsyncContextManager[Result],
    *,
    exit_timeout: float | None = None,
) -> AsyncGenerator[Result, None]:
    """Do not let a context suppress or replace the original failure.

    Guard each individual context, not just the handler call: cleanup itself can
    raise after the handler has returned. Outer dependencies still get the error
    and unwind normally, but cannot turn that execution into a successful job.
    """
    value = await manager.__aenter__()
    try:
        yield value
    except BaseException as failure:
        try:
            async with asyncio.timeout(exit_timeout):
                await manager.__aexit__(type(failure), failure, failure.__traceback__)
        except BaseException as cleanup_error:  # noqa: BLE001 - preserve the primary failure, including cancellation.
            if cleanup_error is not failure:
                diagnostic = _cleanup_diagnostic(cleanup_error, failure)
                failure.add_note(f"Context cleanup failed:\n{diagnostic}")
        raise
    else:
        async with asyncio.timeout(exit_timeout):
            await manager.__aexit__(None, None, None)


async def join_owned_task(
    task: asyncio.Task[Result], *, on_cancel: Callable[[], None] | None = None
) -> Result:
    """Join an owned task through repeated cancellation, then propagate the first signal.

    The owner bounds its cleanup. The optional callback interrupts active work
    once, while cleanup continues on the task that owns the resources.
    """
    try:
        # wait() observes completion without forwarding cancellation to the child.
        await asyncio.wait((task,))
    except asyncio.CancelledError as primary:
        if on_cancel is not None:
            on_cancel()
        with anyio.CancelScope(shield=True):
            while not task.done():
                try:
                    await asyncio.wait((task,))
                except asyncio.CancelledError:
                    # A direct Task.cancel() can still interrupt a shielded AnyIO scope.
                    continue
        try:
            task.result()
        except asyncio.CancelledError as child:
            for note in getattr(child, "__notes__", ()):
                primary.add_note(note)
        except Exception as error:  # noqa: BLE001 - retain cleanup diagnostics on the original cancellation.
            primary.add_note(
                f"Context cleanup failed:\n{_cleanup_diagnostic(error, primary)}"
            )
        raise
    return task.result()
