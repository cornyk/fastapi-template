"""One resource scope for every entry: the runtime plus host-declared resources.

Hosts declare each extra resource once as a HostResource: the dependency
declaration that services use, and how to open it inside a runtime scope.
Entries only choose the scope's lifetime:

- HTTP and resident workers call open_scope once per application/process and
  bind scope.overrides() (HTTP reads them from application state).
- One-shot commands enter lazy_execution_scope(): settings, runtime and each
  resource are opened on first resolution and shared by every dependency
  scope of that execution (for example a run record's start, the command and
  its end), then closed when the execution ends.

No resource is created at import time and no registry is global.
"""

import asyncio
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Mapping,
    Sequence,
)
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Generic, TypeVar, cast

from fastapi import Depends

from foundation.core.config.settings import RequiredProfile, Settings
from foundation.core.lifecycle import join_owned_task, preserve_failure
from foundation.core.resources.bindings import get_runtime, get_settings
from foundation.core.resources.injection import DependencyOverrides
from foundation.core.resources.runtime import (
    Factories,
    Runtime,
    check_startup,
    open_runtime,
)

_Value = TypeVar("_Value")


@dataclass(frozen=True, slots=True)
class HostResource(Generic[_Value]):
    """A host resource bound to its dependency declaration for one scope.

    open receives the scope's runtime (and through it the validated settings);
    it may borrow runtime adapters but must not close them. Resources open in
    declaration order and close in reverse, after which the runtime closes.
    """

    # Binding point that services declare with Depends(dependency).
    dependency: Callable[..., Awaitable[_Value]]
    # Acquire the value for one scope and release it on exit.
    open: Callable[[Runtime], AbstractAsyncContextManager[_Value]]

    @classmethod
    def value(
        cls,
        dependency: Callable[..., Awaitable[_Value]],
        create: Callable[[Runtime], _Value],
    ) -> "HostResource[_Value]":
        """Declare a resource that needs construction but no explicit release."""

        @asynccontextmanager
        async def open_value(runtime: Runtime) -> AsyncIterator[_Value]:
            """Construct once for the scope; there is nothing to release."""
            yield create(runtime)

        return cls(dependency, open_value)


@dataclass(frozen=True, slots=True)
class ResourceScope:
    """The values opened for one scope; borrowed, never closed, by consumers."""

    runtime: Runtime
    # Opened host values keyed by their dependency declaration.
    values: Mapping[Callable[..., Any], object]

    def overrides(self) -> DependencyOverrides:
        """Bind settings, runtime and every host resource to this scope's values."""
        bindings: dict[Callable[..., Any], Callable[..., Any]] = {
            get_settings: _constant(self.runtime.settings),
            get_runtime: _constant(self.runtime),
        }
        for dependency, value in self.values.items():
            bindings[dependency] = _constant(value)
        return MappingProxyType(bindings)


def _constant(value: object) -> Callable[[], Awaitable[object]]:
    """Create a provider that lends an already opened scope value."""

    async def provide() -> object:
        """Borrow the scope-owned value without opening or closing it."""
        return value

    return provide


@asynccontextmanager
async def open_scope(
    settings: Settings,
    resources: Sequence[HostResource[Any]] = (),
    *,
    required: Collection[RequiredProfile] = (),
    factories: Factories | None = None,
    startup_report: Callable[[Exception], Awaitable[None]] | None = None,
) -> AsyncGenerator[ResourceScope, None]:
    """Open the runtime, then each host resource; unwind all on any failure.

    Long-running entries pass startup_report (their exception handler's async
    reporting) to verify connections per their STARTUP_CHECK policy before any
    host resource opens; see check_startup. Without it nothing is probed.
    """
    async with (
        preserve_failure(
            open_runtime(settings, factories, required=required)
        ) as runtime,
        preserve_failure(AsyncExitStack()) as stack,
    ):
        if startup_report is not None:
            await check_startup(settings, runtime, report=startup_report)
        _reject_reserved(resources)
        values: dict[Callable[..., Any], object] = {}
        for resource in resources:
            if resource.dependency in values:
                raise ValueError("Duplicate host resource dependency")
            # Later resources close first, before the runtime they may borrow.
            values[resource.dependency] = await stack.enter_async_context(
                preserve_failure(resource.open(runtime))
            )
        yield ResourceScope(runtime, MappingProxyType(values))


@asynccontextmanager
async def lazy_execution_scope(
    load_settings: Callable[[], Awaitable[Settings]],
    resources: Sequence[HostResource[Any]] = (),
    *,
    required: Collection[RequiredProfile] = (),
) -> AsyncGenerator[Callable[[], DependencyOverrides], None]:
    """Own one execution's lazily opened settings, runtime and host resources.

    Yields a factory of dependency overrides. Every dependency scope bound with
    it (each invoke() has its own cache and exit stacks) shares one settings
    load, one runtime and one value per resource; each is opened the first
    time any scope resolves it, so help and offline commands open nothing.

    invoke() resolves dependencies on its own task, so opening there and
    closing here would enter and exit context managers on different tasks
    (fatal for AnyIO cancel scopes and task groups held across a yield). A
    keeper task therefore opens every value and closes them all, in reverse
    order, when this context exits and after every borrowing scope unwound.
    """
    _reject_reserved(resources)
    loop = asyncio.get_running_loop()
    requests: asyncio.Queue[
        tuple[Callable[[], AbstractAsyncContextManager[Any]], asyncio.Future[Any]]
        | None
    ] = asyncio.Queue()

    async def keep() -> None:
        """Open requested values and hold them until asked to close everything."""
        async with AsyncExitStack() as stack:
            while (request := await requests.get()) is not None:
                factory, future = request
                try:
                    value = await stack.enter_async_context(preserve_failure(factory()))
                except Exception as error:  # noqa: BLE001 - handed to the requester.
                    if not future.done():
                        future.set_exception(error)
                    continue
                if not future.done():
                    future.set_result(value)

    keeper = asyncio.create_task(keep(), name="execution-scope")
    opened: dict[object, object] = {}
    lock = asyncio.Lock()

    async def enter(
        key: object, factory: Callable[[], AbstractAsyncContextManager[Any]]
    ) -> Any:
        """Open key once on the keeper task; later requests reuse the value."""
        async with lock:
            if key not in opened:
                future: asyncio.Future[Any] = loop.create_future()
                requests.put_nowait((factory, future))
                opened[key] = await future
            return opened[key]

    async def settings() -> Settings:
        """Load the selected configuration once per execution."""
        async with lock:
            if get_settings not in opened:
                opened[get_settings] = await load_settings()
            return cast(Settings, opened[get_settings])

    async def runtime(selected: Settings = Depends(get_settings)) -> Runtime:
        """Open the execution's runtime on first use; the execution closes it."""
        return cast(
            Runtime,
            await enter(get_runtime, lambda: open_runtime(selected, required=required)),
        )

    bindings: dict[Callable[..., Any], Callable[..., Any]] = {
        get_settings: settings,
        get_runtime: runtime,
    }
    for resource in resources:
        if resource.dependency in bindings:
            raise ValueError("Duplicate host resource dependency")
        bindings[resource.dependency] = _lazy(resource, enter)
    frozen = MappingProxyType(bindings)

    try:
        yield lambda: frozen
    except BaseException as failure:
        requests.put_nowait(None)
        try:
            await join_owned_task(keeper)
        except BaseException as cleanup:  # noqa: BLE001 - keep the primary failure.
            if cleanup is not failure:
                failure.add_note(
                    f"Execution scope cleanup failed: {type(cleanup).__name__}"
                )
        raise
    requests.put_nowait(None)
    await join_owned_task(keeper)


def _lazy(
    resource: HostResource[_Value],
    enter: Callable[
        [object, Callable[[], AbstractAsyncContextManager[Any]]], Awaitable[Any]
    ],
) -> Callable[..., Awaitable[_Value]]:
    """Open one host resource on first use within its execution."""

    async def provide(runtime: Runtime = Depends(get_runtime)) -> _Value:
        """Lend the execution's value; the execution scope releases it."""
        # Opened after the runtime it borrows, so it closes first (stack order).
        return cast(
            _Value, await enter(resource.dependency, lambda: resource.open(runtime))
        )

    return provide


def _reject_reserved(resources: Sequence[HostResource[Any]]) -> None:
    """Settings and runtime are framework bindings, never host resources."""
    if any(
        resource.dependency in (get_settings, get_runtime) for resource in resources
    ):
        raise ValueError("get_settings and get_runtime cannot be host resources")
