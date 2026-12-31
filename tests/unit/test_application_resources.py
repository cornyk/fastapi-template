"""One asynchronous resource scope serves both requests and health probes."""

import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import Depends, FastAPI

from foundation.core.resources.bindings import get_runtime
from foundation.core.resources.scope import HostResource
from foundation.core.security.passwords import get_password_hashing
from foundation.http.application import configure_http
from foundation.services.database.provider import DATABASE
from foundation.services.redis.provider import REDIS
from src.bootstrap.application import API_REQUIRED_PROFILES, create_app
from src.bootstrap.settings import create_exception_handler
from src.common.response_policy import resolve_http_error
from tests.support import build_app, isolated_logging, settings


class ApplicationResourceTests(unittest.IsolatedAsyncioTestCase):
    async def test_configuring_existing_http_app_preserves_host_runtime_provider(self):
        app = FastAPI()

        async def host_runtime():
            return "host-runtime"

        app.dependency_overrides[get_runtime] = host_runtime
        configure_http(
            app,
            settings(),
            exception_handler=create_exception_handler(),
            error_resolver=resolve_http_error,
            configure_logs=False,
            dev_console=False,
            log_dir=".",
            cache_control=None,
            allow_cross_origin=False,
        )

        @app.get("/runtime")
        async def runtime(value=Depends(get_runtime)):
            return value

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test.invalid"
        ) as client:
            self.assertEqual((await client.get("/runtime")).json(), "host-runtime")

    async def test_project_owns_one_runtime_and_releases_state(self):
        events = []
        config = settings()
        runtime = SimpleNamespace(
            settings=config, get=lambda provider, name="default": object()
        )

        @asynccontextmanager
        async def resources(config, factories, *, required):
            self.assertEqual(required, API_REQUIRED_PROFILES)
            events.append("open")
            yield runtime
            events.append("close")

        with patch("foundation.core.resources.scope.open_runtime", resources):
            app = create_app(config, configure_logs=False)
            async with app.router.lifespan_context(app):
                scope = app.state.resource_scope
                self.assertIs(scope.runtime, runtime)
                # 项目辅助资源全部在同一作用域内打开。
                self.assertIn(get_password_hashing, scope.values)
        self.assertEqual(events, ["open", "close"])
        self.assertFalse(hasattr(app.state, "resource_scope"))

    async def test_health_probes_the_same_async_runtime(self):

        readiness = AsyncMock(return_value={"postgresql": "ok", "redis": "ok"})

        @asynccontextmanager
        async def resources(config, factories, *, required):
            yield SimpleNamespace(
                settings=config,
                readiness=readiness,
                get=lambda provider, name="default": AsyncMock(),
            )

        with patch("foundation.core.resources.scope.open_runtime", resources):
            app = create_app(settings(), configure_logs=False)
            async with (
                app.router.lifespan_context(app),
                httpx.AsyncClient(
                    transport=httpx.ASGITransport(app), base_url="http://test.invalid"
                ) as client,
            ):
                live = await client.get("/health/live")
                readiness.assert_not_awaited()
                ready = await client.get("/health/ready")
        self.assertEqual(live.status_code, 200)
        self.assertEqual(
            ready.json()["data"]["services"], {"postgresql": "ok", "redis": "ok"}
        )
        # 未设置 READINESS 时，API 就绪默认只探测数据库与 Redis。
        readiness.assert_awaited_once_with((DATABASE, REDIS))

    async def test_readiness_uses_the_host_runtime_override(self):
        app = create_app(settings(), configure_logs=False)
        readiness = AsyncMock(return_value={"custom": "unavailable"})

        async def replacement():
            return SimpleNamespace(readiness=readiness)

        app.dependency_overrides[get_runtime] = replacement
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test.invalid"
        ) as client:
            ready = await client.get("/health/ready")
        self.assertEqual(ready.status_code, 503)
        self.assertEqual(ready.json()["data"]["services"], {"custom": "unavailable"})
        readiness.assert_awaited_once()

    async def test_lifespan_failures_are_safe_and_cleanup_remains_ordered(self):

        for stage in ("runtime_start", "runtime_close", "extra_start", "extra_close"):
            with self.subTest(stage=stage), isolated_logging():
                events = []

                @asynccontextmanager
                async def resources(
                    config, factories, *, required, stage=stage, events=events
                ):
                    try:
                        if stage == "runtime_start":
                            raise RuntimeError("fixture-secret")
                        yield object()
                        if stage == "runtime_close":
                            raise RuntimeError("fixture-secret")
                    finally:
                        events.append("runtime closed")

                async def extra_dependency():
                    raise AssertionError("not requested")

                @asynccontextmanager
                async def extra(runtime, stage=stage, events=events):
                    try:
                        if stage == "extra_start":
                            raise RuntimeError("fixture-secret")
                        yield
                        if stage == "extra_close":
                            raise RuntimeError("fixture-secret")
                    finally:
                        events.append("extra closed")

                app = build_app(
                    settings(),
                    error_resolver=resolve_http_error,
                    resources=(HostResource(extra_dependency, extra),),
                    configure_logs=False,
                    exception_handler=create_exception_handler(),
                )
                with (
                    patch("foundation.core.resources.scope.open_runtime", resources),
                    self.assertRaises(RuntimeError) as caught,
                ):
                    async with app.router.lifespan_context(app):
                        pass
                self.assertNotIn("fixture-secret", str(caught.exception))
                self.assertTrue(caught.exception.__suppress_context__)
                expected = (
                    ["runtime closed"]
                    if stage == "runtime_start"
                    else ["extra closed", "runtime closed"]
                )
                self.assertEqual(events, expected)
                self.assertFalse(hasattr(app.state, "resource_scope"))
