"""Cleanup must retain both primary failure identity and its original cause."""

import asyncio
import traceback
import unittest
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

from foundation.core.lifecycle import preserve_failure
from foundation.core.resources.scope import HostResource
from foundation.http.lifespan import safe_lifecycle
from tests.foundation.support import FixtureHandler, resolve_http_error, settings
from tests.foundation.support import build_app as create_app


class ContextFailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_cleanup_preserves_its_own_driver_cause(self):
        @asynccontextmanager
        async def resource():
            try:
                yield
            finally:
                try:
                    raise OSError("cleanup driver cause")
                except OSError as error:
                    raise RuntimeError("cleanup wrapper") from error

        with self.assertRaises(ValueError) as caught:
            async with preserve_failure(resource()):
                raise ValueError("primary work error")
        diagnostic = "\n".join(caught.exception.__notes__)
        self.assertIn("cleanup driver cause", diagnostic)
        self.assertIn("cleanup wrapper", diagnostic)

    async def test_cleanup_keeps_implicit_exception_context(self):
        driver = OSError("implicit driver failure")
        primary = ValueError("work failed")

        @asynccontextmanager
        async def resource():
            try:
                yield
            finally:
                raise RuntimeError("cleanup failed")

        with self.assertRaises(ValueError):
            async with preserve_failure(resource()):
                try:
                    raise driver
                except OSError:
                    # Exercise preservation of Python's implicit exception context.
                    raise primary  # noqa: B904
        self.assertIs(primary.__context__, driver)

    async def test_web_resource_cannot_hide_host_startup_failure(self):
        original = ValueError("host startup failed")

        @asynccontextmanager
        async def runtime(config, factories=None, *, required=()):
            # A runtime that would swallow the host failure must not hide it.
            try:
                yield object()
            except ValueError:
                pass

        async def addition_dependency():
            raise AssertionError("not requested")

        @asynccontextmanager
        async def additions(runtime):
            raise original
            yield

        handler = FixtureHandler()
        app = create_app(
            settings(),
            error_resolver=resolve_http_error,
            exception_handler=handler,
            resources=(HostResource(addition_dependency, additions),),
            configure_logs=False,
        )
        with (
            patch("foundation.core.resources.scope.open_runtime", runtime),
            patch.object(
                handler, "handle_report_async", new_callable=AsyncMock
            ) as report,
            self.assertRaises(RuntimeError),
        ):
            async with app.router.lifespan_context(app):
                self.fail("Startup must fail")
        report.assert_awaited_once_with(original, boundary="lifecycle")
        self.assertFalse(hasattr(app.state, "resource_scope"))

    async def test_cleanup_keeps_original_driver_cause_and_diagnostics(self):
        driver = OSError("driver root cause")
        primary = ValueError("work failed")

        @asynccontextmanager
        async def resource():
            try:
                yield
            finally:
                raise RuntimeError("cleanup also failed")

        with self.assertRaises(ValueError) as caught:
            async with preserve_failure(resource()):
                raise primary from driver
        self.assertIs(caught.exception, primary)
        self.assertIs(primary.__cause__, driver)
        diagnostic = "".join(traceback.format_exception(primary))
        self.assertIn("driver root cause", diagnostic)
        self.assertIn("cleanup also failed", diagnostic)

    async def test_asgi_lifecycle_cannot_swallow_cancellation(self):
        @asynccontextmanager
        async def swallowing():
            try:
                yield
            except asyncio.CancelledError:
                pass

        with self.assertRaises(asyncio.CancelledError):
            async with safe_lifecycle(swallowing, exception_handler=FixtureHandler()):
                raise asyncio.CancelledError
