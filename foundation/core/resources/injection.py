"""Bind dependency graphs once and run async CLI/task handlers with FastAPI's solver.

Only this adapter uses FastAPI's internal dependency APIs. Keep compatibility
covered when upgrading FastAPI. The synthetic ASGI scope is solver plumbing, not
an HTTP request or an authenticated identity: HTTP-bound dependencies are rejected
before any provider runs. Explicit command/task arguments are never HTTP inputs.

HTTP routes use BoundAPIRoute for the same reason. Graphs are bound once per
overrides state, not per call: FastAPI re-inspects every node of a graph on
every request while any override is registered, and runs every synchronous
dependency (including class constructors) in the thread pool. Both binders
substitute overrides ahead of time and call dependency class constructors
inline on the event loop. Dependency classes must only store their
dependencies in __init__: no I/O or blocking calls.
"""

import asyncio
import inspect
from collections.abc import (
    AsyncGenerator,
    Awaitable,
    Callable,
    Coroutine,
    Generator,
    Mapping,
)
from contextlib import AbstractAsyncContextManager, AsyncExitStack, contextmanager
from dataclasses import replace
from functools import cached_property, partial
from typing import Any, Generic, TypeVar

from anyio import CapacityLimiter, to_thread
from anyio.lowlevel import checkpoint_if_cancelled
from fastapi.dependencies.models import (
    Dependant,
    _get_cache_key,
    _get_oauth_scopes,
    _is_gen_callable,
)
from fastapi.dependencies.utils import (
    get_dependant,
    get_typed_signature,
    solve_dependencies,
)
from fastapi.routing import APIRoute, _effective_route_context_var
from starlette.requests import Request
from starlette.responses import Response

from foundation.core.lifecycle import join_owned_task, preserve_failure

DependencyOverrides = Mapping[Callable, Callable]
Result = TypeVar("Result")
# Each acquired dependency has its own bounded opportunity to finish teardown.
_DEPENDENCY_EXIT_SECONDS = 5.0


class _DependencyExitStack(AsyncExitStack):
    """Use standard stack unwinding with non-suppressing dependency contexts."""

    async def enter_async_context(
        self, cm: AbstractAsyncContextManager[Result]
    ) -> Result:
        """Register a provider while preserving failures across its cleanup boundary."""
        return await super().enter_async_context(
            preserve_failure(cm, exit_timeout=_DEPENDENCY_EXIT_SECONDS)
        )


def _threaded_generator(
    provider: Callable[..., Generator[Result, None, None]],
) -> Callable[..., AsyncGenerator[Result, None]]:
    """Let a sync generator observe cancellation and finish in a worker thread."""
    factory = contextmanager(provider)

    async def provide(**values: object) -> AsyncGenerator[Result, None]:
        """Finish a running enter before exiting, including cancellation during setup."""
        manager = factory(**values)
        entering = asyncio.create_task(to_thread.run_sync(manager.__enter__))
        # Exit must not wait for a permit held by another provider waiting to enter.
        exit_limiter = CapacityLimiter(1)
        try:
            yield await join_owned_task(entering)
        except BaseException as failure:
            if not entering.cancelled() and entering.exception() is None:
                await to_thread.run_sync(
                    manager.__exit__,
                    type(failure),
                    failure,
                    failure.__traceback__,
                    limiter=exit_limiter,
                )
            raise
        else:
            await to_thread.run_sync(
                manager.__exit__, None, None, None, limiter=exit_limiter
            )

    return provide


def _inline_constructor(cls: type[Result]) -> Callable[..., Awaitable[Result]]:
    """Construct a dependency class on the event loop instead of the thread pool.

    The wrapper deliberately sets no __wrapped__: FastAPI unwraps calls before
    classifying them, and would otherwise send the class to the thread pool.
    """

    async def construct(**values: object) -> Result:
        """Call the constructor with the resolved dependencies."""
        return cls(**values)

    construct.__qualname__ = f"inline_constructor[{cls.__qualname__}]"
    return construct


def _overridden(child: Dependant, overrides: DependencyOverrides) -> Dependant:
    """Return the declaration FastAPI would resolve for child under overrides."""
    if child.call is None or child.call not in overrides:
        return child
    return get_dependant(
        path=child.path or "",
        call=overrides[child.call],
        name=child.name,
        use_cache=child.use_cache,
        scope=child.scope,
        parent_oauth_scopes=_get_oauth_scopes(dependant=child),
    )


def _alias(call: Callable) -> Callable:
    """A distinct callable for one declaration; constructors run inline."""
    if inspect.isclass(call):
        return _inline_constructor(call)
    if _is_gen_callable(call):
        return _threaded_generator(call)
    return partial(call)


def _bind_route_children(
    declared: list[Dependant],
    overrides: DependencyOverrides,
    aliases: dict[tuple, Callable],
) -> list[Dependant]:
    """Bind one HTTP route level; see bind_route_dependencies."""
    children = []
    for child in declared:
        effective = _overridden(child, overrides)
        bound = replace(
            effective,
            dependencies=_bind_route_children(
                effective.dependencies, overrides, aliases
            ),
        )
        key = _get_cache_key(dependant=child)
        if child.call is not effective.call or inspect.isclass(effective.call):
            # Native overrides cache by the declaration, even when two declarations
            # use one replacement. One alias per original key keeps that identity,
            # and repeated declarations of one class share one constructor.
            if key not in aliases:
                assert effective.call is not None
                aliases[key] = (
                    _inline_constructor(effective.call)
                    if inspect.isclass(effective.call)
                    else partial(effective.call)
                )
            bound.call = aliases[key]
            if key[2] == "request":
                bound.scope = "request"
        children.append(bound)
    return children


def bind_route_dependencies(
    declared: list[Dependant], overrides: DependencyOverrides
) -> list[Dependant]:
    """Return a route's declared dependencies with overrides bound in advance.

    The result resolves as FastAPI would with these overrides registered,
    except that overridden declarations are substituted once here instead of
    on every request and dependency class constructors run inline on the
    event loop. Cache keys follow the original declarations, so request-level
    caching and use_cache=False behave as with native overrides. Overridden
    sync generators keep FastAPI's own handling. The input is not modified.
    """
    return _bind_route_children(declared, overrides, {})


class BoundAPIRoute(APIRoute):
    """An APIRoute that binds its dependency graph once per overrides state.

    The handler solves a private copy of the route's dependant whose children
    are rebuilt only when the app's dependency_overrides differ from those of
    the last binding, so overrides may still be changed at any time (tests do).
    FastAPI's own per-request override path is disabled for this handler. The
    route's original dependant stays untouched for OpenAPI and inclusion. The
    same applies to every inclusion context that reuses this route.
    """

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        """Build FastAPI's handler around a private, rebindable dependant."""
        # FastAPI builds one handler per inclusion context from the same route
        # object; the context, when present, owns the effective dependant.
        context = _effective_route_context_var.get()
        owner: Any = (
            context if context is not None and context.original_route is self else self
        )
        declared: Dependant = owner.dependant
        provider = owner.dependency_overrides_provider
        solved = replace(declared, dependencies=list(declared.dependencies))
        owner.dependant, owner.dependency_overrides_provider = solved, None
        try:
            handler = super().get_route_handler()
        finally:
            owner.dependant, owner.dependency_overrides_provider = declared, provider
        bound_for: dict[Callable, Callable] | None = None

        async def app(request: Request) -> Response:
            """Rebind when the overrides changed, then run FastAPI's handler."""
            nonlocal bound_for
            overrides = getattr(provider, "dependency_overrides", None) or {}
            if bound_for is None or bound_for != overrides:
                # Requests in flight keep iterating the list they started with.
                solved.dependencies = bind_route_dependencies(
                    declared.dependencies, overrides
                )
                bound_for = dict(overrides)
            return await handler(request)

        return app


def _bind_graph(
    dependant: Dependant, overrides: DependencyOverrides, aliases: dict[tuple, Callable]
) -> Dependant:
    """Validate and bind declarations once, retaining each original FastAPI cache key."""
    if any(
        (
            dependant.path_params,
            dependant.query_params,
            dependant.header_params,
            dependant.cookie_params,
            dependant.body_params,
            dependant.request_param_name,
            dependant.websocket_param_name,
            dependant.http_connection_param_name,
            dependant.response_param_name,
            dependant.background_tasks_param_name,
            dependant.security_scopes_param_name,
        )
    ):
        raise ValueError(
            "HTTP inputs and context are not available in CLI/task dependencies"
        )
    children = []
    for child in dependant.dependencies:
        effective = _overridden(child, overrides)
        bound = _bind_graph(effective, overrides, aliases)
        key = _get_cache_key(dependant=child)
        if (
            _is_gen_callable(effective.call)
            or inspect.isclass(effective.call)
            or child.call is not effective.call
            or key[1]
        ):
            # Native overrides cache by the declaration, even when two declarations
            # use one replacement. A distinct callable preserves that identity.
            if key not in aliases:
                assert effective.call is not None
                aliases[key] = _alias(effective.call)
            bound.call = aliases[key]
        if key[2] == "request":
            bound.scope = "request"
        children.append(bound)
    # No HTTP security context can be injected here. Scope-sensitive identity
    # was captured above before substituting any providers.
    return replace(
        dependant,
        dependencies=children,
        own_oauth_scopes=None,
        parent_oauth_scopes=None,
    )


class DependencyInvoker(Generic[Result]):
    """Reuse one handler's last binding plan within its owning worker or command."""

    def __init__(self, handler: Callable[..., Awaitable[Result]]) -> None:
        """Keep declarations local to this owner, never cache resolved values."""
        self._handler = handler
        self._names: tuple[str, ...] = ()
        self._overrides: dict[Callable, Callable] = {}
        self._graph: Dependant | None = None

    @cached_property
    def _signature(self) -> inspect.Signature:
        """Inspect a handler only once it actually has work to perform."""
        return inspect.signature(self._handler)

    async def __call__(
        self,
        *args: object,
        dependency_overrides: DependencyOverrides | None = None,
        **kwargs: object,
    ) -> Result:
        """Snapshot bindings before the first await and allocate fresh execution scopes."""
        bound = self._signature.bind_partial(*args, **kwargs)
        names = tuple(
            name
            for name, parameter in self._signature.parameters.items()
            if name not in bound.arguments
            and parameter.kind
            not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        )
        if not names:
            return await self._handler(*args, **kwargs)
        overrides = dict(dependency_overrides or {})
        graph = self._graph
        if (
            graph is None
            or names != self._names
            or len(overrides) != len(self._overrides)
            or any(
                self._overrides.get(key) is not value
                for key, value in overrides.items()
            )
        ):

            async def target() -> None:
                """Carry the unresolved signature for FastAPI; never called."""

            signature = get_typed_signature(self._handler)
            vars(target)["__signature__"] = signature.replace(
                parameters=[signature.parameters[name] for name in names]
            )
            graph = _bind_graph(get_dependant(path="", call=target), overrides, {})
            self._graph, self._names, self._overrides = graph, names, overrides
        return await _execute(self._handler, bound, graph)


async def _execute(
    handler: Callable[..., Awaitable[Result]],
    bound: inspect.BoundArguments,
    graph: Dependant,
) -> Result:
    """Keep generator entry, handler and exit on one task and in one Context."""
    closing = False

    async def run() -> Result:
        """Resolve, execute and finish both generator scopes in acquisition context."""
        nonlocal closing
        async with (
            _DependencyExitStack() as request_stack,
            _DependencyExitStack() as function_stack,
        ):
            try:
                request = Request(
                    {
                        "type": "http",
                        "headers": [],
                        "query_string": b"",
                        "fastapi_inner_astack": request_stack,
                        "fastapi_function_astack": function_stack,
                    }
                )
                solved = await solve_dependencies(
                    request=request,
                    dependant=graph,
                    async_exit_stack=request_stack,
                    embed_body_fields=False,
                )
                if solved.errors:
                    raise ValueError("Cannot resolve CLI/task dependencies")
                bound.arguments.update(solved.values)
                return await handler(*bound.args, **bound.kwargs)
            finally:
                closing = True

    # A newly created asyncio task does not inherit an already cancelled AnyIO scope.
    await checkpoint_if_cancelled()
    owner = asyncio.create_task(run())

    def cancel_work() -> None:
        """Interrupt acquisition or work once; the owner bounds and drains cleanup."""
        if not closing:
            owner.cancel()

    return await join_owned_task(owner, on_cancel=cancel_work)


async def invoke(
    handler: Callable[..., Awaitable[Result]],
    *args: object,
    dependency_overrides: DependencyOverrides | None = None,
    **kwargs: object,
) -> Result:
    """Resolve missing dependencies, await the handler, then unwind both yield scopes.

    Each invocation has an independent dependency cache and exit stacks. Native
    use_cache=False and dependency overrides are preserved. Success, exceptions
    and cancellation all unwind providers before returning control to the caller.
    A handler may explicitly acknowledge a job before cleanup; this adapter never
    defers, repeats or rolls back that external side effect.
    This function never begins or commits a database transaction.
    """
    invoker = (
        handler
        if isinstance(handler, DependencyInvoker)
        else DependencyInvoker(handler)
    )
    return await invoker(*args, dependency_overrides=dependency_overrides, **kwargs)
