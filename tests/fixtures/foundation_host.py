"""Exercise HTTP, CLI and worker integration from an independent source host."""

import argparse
import asyncio
import sys
from collections.abc import AsyncIterator
from pathlib import Path

from fastapi import Depends, FastAPI
from httpx import ASGITransport, AsyncClient
from starlette.responses import JSONResponse

from foundation.core.config.settings import Settings
from foundation.core.resources.bindings import get_runtime
from foundation.core.resources.injection import DependencyOverrides
from foundation.core.resources.runtime import Runtime
from foundation.core.resources.scope import open_scope
from foundation.entry.cli.application import run_cli
from foundation.entry.cli.command import command
from foundation.entry.worker.application import run_workers
from foundation.entry.worker.base_worker import BaseWorker, WorkerContext, serve_worker
from foundation.http.application import configure_http, http_lifespan
from foundation.http.errors import HttpExceptionHandler
from foundation.http.responses.protocol import ErrorResolver


class Handler(HttpExceptionHandler):
    def report(self, error: Exception, *, boundary: str, business: bool) -> None:
        raise AssertionError(boundary) from error

    def render(
        self, error: Exception, *, error_resolver: ErrorResolver
    ) -> JSONResponse:
        return JSONResponse({}, status_code=500)


events: list[str] = []


async def resource() -> AsyncIterator[int]:
    events.append("opened")
    try:
        yield 42
    finally:
        events.append("closed")


async def command_resource() -> int:
    raise AssertionError("Missing command resource binding")


def bind_sample(args: argparse.Namespace) -> DependencyOverrides:
    events.append("bound")
    return {command_resource: resource}


@command("sample", description="Inspect the host resource", bind=bind_sample)
async def sample(
    args: argparse.Namespace, value: int = Depends(command_resource)
) -> int:
    assert value == 42
    return 0


class SampleWorker(BaseWorker):
    name = "sample"
    description = "Inspect the host resource"

    def __init__(self) -> None:
        self.stop = asyncio.Event()

    async def run_once(
        self, context: WorkerContext, value: int = Depends(resource)
    ) -> None:
        assert value == 42
        self.stop.set()


async def verify_http_and_worker(settings: Settings, handler: Handler) -> None:
    app = FastAPI(lifespan=http_lifespan(settings, handler, (), (), None))
    configure_http(
        app,
        settings,
        error_resolver=lambda status: (-1, "Error"),
        exception_handler=handler,
        configure_logs=False,
        dev_console=False,
        log_dir=Path("host-logs"),
        cache_control=None,
        allow_cross_origin=False,
    )

    @app.get("/probe")
    async def probe(runtime: Runtime = Depends(get_runtime)) -> dict[str, str]:
        return dict(await runtime.health())

    async with (
        app.router.lifespan_context(app),
        AsyncClient(
            transport=ASGITransport(app), base_url="http://host.invalid"
        ) as client,
    ):
        response = await client.get("/probe")
        assert response.status_code == 200 and response.json() == {}

    task = SampleWorker()
    async with open_scope(settings) as scope:
        context = WorkerContext(
            settings, Path("host.env"), handler, scope.runtime, scope.overrides()
        )
        await serve_worker(task, context, task.stop)


async def worker_settings(env_file: Path) -> Settings:
    raise AssertionError("Listing workers must not load settings")


def load_settings(env_file: str | None) -> Settings:
    raise AssertionError("Commands without settings dependencies must not load them")


host = sys.modules[__name__]
settings = Settings.from_mapping({})
handler = Handler()


def run(argv: list[str], **options: object) -> int:
    """Run this host's commands and workers through the shared console entry."""
    return run_cli(
        argv,
        commands=host,
        env_file=None,
        exception_handler_factory=lambda _: handler,
        load_settings=load_settings,
        workers=lambda arguments: run_workers(
            host,
            arguments,
            env_file=Path("host.env"),
            runtime_dir=Path("state"),
            settings_factory=worker_settings,
            exception_handler_factory=lambda *_: handler,
        ),
        **options,  # type: ignore[arg-type]
    )


assert run(["list"]) == 0
assert not events
assert run(["sample"]) == 0


async def override_resource() -> int:
    events.append("host override")
    return 42


assert (
    run(
        ["sample"],
        dependency_overrides_factory=lambda _: {command_resource: override_resource},
    )
    == 0
)
assert run(["worker", "list"]) == 0
asyncio.run(verify_http_and_worker(settings, handler))
assert events == [
    "bound",
    "opened",
    "closed",
    "bound",
    "host override",
    "opened",
    "closed",
]
