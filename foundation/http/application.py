"""Configure HTTP infrastructure for an application owned by the host."""

from collections.abc import AsyncGenerator, Callable, Collection, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI

from foundation.core.config.settings import RequiredProfile, Settings
from foundation.core.lifecycle import preserve_failure
from foundation.core.logging.setup import configure_logging
from foundation.core.resources.bindings import get_runtime, get_settings
from foundation.core.resources.runtime import Factories
from foundation.core.resources.scope import HostResource, open_scope
from foundation.http.dependencies import get_http_runtime, http_resource_provider
from foundation.http.errors import HttpExceptionHandler
from foundation.http.lifespan import safe_lifecycle
from foundation.http.middleware.request import RequestMiddleware
from foundation.http.responses.protocol import ErrorResolver
from foundation.http.routing.index import index_routes


def http_lifespan(
    settings: Settings,
    exception_handler: HttpExceptionHandler,
    resources: Sequence[HostResource[Any]],
    required: Collection[RequiredProfile],
    factories: Factories | None,
) -> Callable[[FastAPI], AbstractAsyncContextManager[None]]:
    """Own one resource scope (runtime and host resources) for the application."""

    @asynccontextmanager
    async def scope(app: FastAPI) -> AsyncGenerator[None, None]:
        """Publish the scope for request providers, then withdraw it before closing."""

        async def report_startup(error: Exception) -> None:
            """Log and alarm warn-mode startup check failures; serving continues."""
            await exception_handler.handle_report_async(error, boundary="startup")

        async with preserve_failure(
            open_scope(
                settings,
                resources,
                required=required,
                factories=factories,
                startup_report=report_startup,
            )
        ) as opened:
            app.state.resource_scope = opened
            try:
                yield
            finally:
                # Prevent shutdown hooks or later requests from borrowing stale values.
                del app.state.resource_scope

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        """Report lifecycle failures at the ASGI boundary."""
        async with safe_lifecycle(scope, app, exception_handler=exception_handler):
            yield

    return lifespan


def configure_http(
    app: FastAPI,
    settings: Settings,
    *,
    error_resolver: ErrorResolver,
    exception_handler: HttpExceptionHandler,
    configure_logs: bool,
    dev_console: bool,
    log_dir: str | Path,
    cache_control: str | None,
    allow_cross_origin: bool,
    cors_origins: Collection[str] | None = None,
    log_bodies: bool = True,
) -> None:
    """Install shared HTTP middleware, dependencies and exception handling."""
    if configure_logs:
        configure_logging(
            settings.log_level,
            timezone=settings.app_timezone,
            retention_days=settings.log_retention_days,
            categories=settings.log_categories,
            stdout=settings.log_stdout,
            payloads=settings.log_payloads,
            dev_console=dev_console,
            log_dir=log_dir,
        )

    app.dependency_overrides.setdefault(get_runtime, get_http_runtime)

    async def provide_settings() -> Settings:
        """Lend the settings this application was created with."""
        return settings

    app.dependency_overrides.setdefault(get_settings, provide_settings)
    app.add_middleware(
        RequestMiddleware,
        error_resolver=error_resolver,
        exception_handler=exception_handler,
        cache_control=cache_control,
        allow_cross_origin=allow_cross_origin,
        cors_origins=cors_origins,
        log_bodies=log_bodies,
    )

    exception_handler.register_http(app, error_resolver)


def create_http_app(
    settings: Settings,
    *,
    error_resolver: ErrorResolver,
    exception_handler: HttpExceptionHandler,
    log_dir: str | Path,
    resources: Sequence[HostResource[Any]] = (),
    required: Collection[RequiredProfile] = (),
    factories: Factories | None = None,
    configure_logs: bool = True,
    dev_console: bool = False,
    title: str = "API",
    version: str = "0.1.0",
    cache_control: str | None = None,
    allow_cross_origin: bool = False,
    cors_origins: Collection[str] | None = None,
    log_bodies: bool = True,
    docs_url: str | None = "/docs",
    openapi_url: str | None = "/openapi.json",
) -> FastAPI:
    """Create a FastAPI app with the shared lifespan, middleware and error handling.

    No routes are registered or mounted here: the host discovers and includes its
    own routers after this returns. Built-in documentation URLs are disabled in
    production. allow_cross_origin enables CORS for every valid origin, or
    only cors_origins when given. log_bodies=False keeps request and response
    bodies out of access logs (sizes only) even when LOG_PAYLOADS is on. The error resolver is exposed as app.state.http_error_resolver for
    host routes that must build protocol errors outside exception handling.
    Creating the app opens no connections: the lifespan opens one scope with
    the runtime (validating required profiles) and every host resource, and
    request providers borrow from it. Factories exist for isolated tests.
    """
    public_docs = settings.app_env != "production"
    app = FastAPI(
        title=title,
        version=version,
        lifespan=http_lifespan(
            settings, exception_handler, resources, required, factories
        ),
        docs_url=docs_url if public_docs else None,
        swagger_ui_parameters={"docExpansion": "none"},
        redoc_url=None,
        openapi_url=openapi_url if public_docs else None,
    )
    configure_http(
        app,
        settings,
        error_resolver=error_resolver,
        exception_handler=exception_handler,
        configure_logs=configure_logs,
        dev_console=dev_console,
        log_dir=log_dir,
        cache_control=cache_control,
        allow_cross_origin=allow_cross_origin,
        cors_origins=cors_origins,
        log_bodies=log_bodies,
    )
    for resource in resources:
        app.dependency_overrides[resource.dependency] = http_resource_provider(
            resource.dependency
        )
    app.state.http_error_resolver = error_resolver
    index_routes(app)
    return app
