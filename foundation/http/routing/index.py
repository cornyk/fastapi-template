"""Narrow each request to the routes whose path can match before FastAPI routes it.

FastAPI tries every included router and route in turn, which costs more than the
rest of a small request once an application has hundreds of routes. It also
expands an included router's routes the first time it is tried, so one request
to an unknown path would expand all of them on the event loop.

The index only drops routes that cannot match the path; FastAPI's own routing
then runs over the rest in declaration order. Precedence, 404, 405, trailing
slash redirects and path parameters therefore stay FastAPI's.

FastAPI has no public API for the routes below an included router, so this
module (like foundation.core.resources.injection) uses its internals; keep the
comparison tests passing when upgrading FastAPI.
"""

import copy
import re

from fastapi import FastAPI
from fastapi.routing import APIRouter, _IncludedRouter
from starlette.routing import BaseRoute, Route, compile_path
from starlette.types import Receive, Scope, Send


class RouteIndex:
    """Dispatch one router's HTTP requests over the routes that can match."""

    def __init__(self, router: APIRouter) -> None:
        """Wrap the router's current dispatch, still used for everything else."""
        self._router = router
        self._scan = router.middleware_stack
        # Router state the index was built from; None before the first request.
        self._version: tuple[int, int] | None = None
        # Positions of top-level routes by fixed path, in declaration order.
        self._fixed: dict[str, list[int]] = {}
        # Parameterized paths with the position of their top-level route.
        self._patterns: list[tuple[re.Pattern[str], int]] = []
        # Routes not judged by path here (mounts, hosts, nested routers).
        self._always: set[int] = set()
        # Copies of the router limited to one set of positions. Each set comes
        # from declared routes, so request paths cannot grow this.
        self._narrowed: dict[tuple[int, ...], APIRouter] = {}

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Route one ASGI connection."""
        if scope["type"] != "http" or scope.get("root_path"):
            await self._scan(scope, receive, send)
            return
        # Follows routes added after startup, as FastAPI itself does.
        version = (self._router._get_routes_version(), len(self._router.routes))
        if version != self._version:
            self._build()
            self._version = version
        narrowed = self._narrow(scope["path"])
        # What routing would set; the narrowed copy must not become visible.
        scope.setdefault("router", self._router)
        await narrowed.app(scope, receive, send)

    def _narrow(self, path: str) -> APIRouter:
        """Return a router over the routes that may match path or its redirect."""
        # FastAPI retries an unmatched path with the trailing slash toggled.
        toggled = path.rstrip("/") if path.endswith("/") else path + "/"
        found = set(self._always)
        for candidate in (path, toggled):
            # A route's pattern ends with "$", which also accepts one newline.
            found.update(self._fixed.get(candidate.removesuffix("\n"), ()))
            found.update(
                position
                for pattern, position in self._patterns
                if pattern.match(candidate)
            )
        positions = tuple(sorted(found))
        narrowed = self._narrowed.get(positions)
        if narrowed is None:
            narrowed = copy.copy(self._router)
            narrowed.routes = [self._router.routes[i] for i in positions]
            self._narrowed[positions] = narrowed
        return narrowed

    def _build(self) -> None:
        """Index every top-level route by the paths below it."""
        self._fixed, self._patterns, self._narrowed = {}, [], {}
        self._always = set()
        for position, route in enumerate(self._router.routes):
            paths = _paths(route)
            if paths is None:
                self._always.add(position)
                continue
            for path in dict.fromkeys(paths):
                pattern, _, convertors = compile_path(path)
                if convertors:
                    self._patterns.append((pattern, position))
                else:
                    self._fixed.setdefault(path, []).append(position)


def _paths(route: BaseRoute) -> list[str] | None:
    """Return the full paths a top-level route serves, or None if unknown here."""
    if isinstance(route, Route):
        return [route.path]
    if not isinstance(route, _IncludedRouter) or (
        # Served only after every other route failed, by their own rules.
        route.original_router._low_priority_routes
    ):
        return None
    paths = []
    for child in route.original_router.routes:
        if not isinstance(child, Route):
            return None
        paths.append(route.include_context.path_for(child))
    return paths


def index_routes(app: FastAPI) -> None:
    """Install the index on an application; call once, before it serves."""
    app.router.middleware_stack = RouteIndex(app.router)
