"""Awaited external reporting preserves boundary outcomes and cancellation."""

import asyncio
import io
import logging
import unittest
from contextlib import asynccontextmanager, redirect_stderr
from types import ModuleType
from unittest.mock import patch

import httpx
from fastapi import APIRouter
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse

from foundation.core.config.settings import ConfigurationError
from foundation.core.exceptions.business_error import BusinessError
from foundation.entry import console
from foundation.entry.cli.command import Command
from foundation.entry.console import CommandError
from foundation.http.errors import HttpExceptionHandler
from foundation.http.lifespan import safe_lifecycle
from foundation.services.queue.messages import TaskMessage
from src.common.response_policy import resolve_http_error
from tests.foundation.queue_fakes import Reservation, process_with_policy
from tests.support import build_app as create_app
from tests.support import run_commands, settings


def failing_operation(error):
    async def fail():
        raise error

    return fail


class RecordingHandler(HttpExceptionHandler):
    def __init__(self):
        super().__init__()
        self.events = []
        self.filter_calls = 0

    def should_report(self, error):
        self.filter_calls += 1
        return True

    def report(self, error, *, boundary, business):
        logging.getLogger("app").error("Boundary failure")
        self.events.append(("local", error, boundary, business))

    async def report_external(self, error, *, boundary, business):
        await asyncio.sleep(0)
        self.events.append(("external", error, boundary, business))

    def render(self, error, *, error_resolver):
        return JSONResponse({"code": -1000}, status_code=500)


class AsyncReportingTests(unittest.IsolatedAsyncioTestCase):
    async def test_reports_once_locally_then_awaits_external_hook(self):
        handler = RecordingHandler()
        error = RuntimeError("fixture failure")
        with self.assertLogs("app", level="ERROR") as logs:
            await handler.handle_report_async(error, boundary="http")
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(handler.filter_calls, 1)
        self.assertEqual(
            handler.events,
            [("local", error, "http", False), ("external", error, "http", False)],
        )

    async def test_reporting_exclusion_skips_both_hooks(self):
        class QuietHandler(RecordingHandler):
            def should_report(self, error):
                return False

        handler = QuietHandler()
        with self.assertNoLogs("app", level="ERROR"):
            await handler.handle_report_async(RuntimeError("fixture"), boundary="cli")
        self.assertEqual(handler.events, [])

    async def test_external_failure_is_noted_on_primary_error(self):
        class BrokenHandler(RecordingHandler):
            async def report_external(self, error, *, boundary, business):
                raise OSError("queue unavailable")

        error = RuntimeError("primary error")
        with self.assertLogs("app", level="ERROR") as logs:
            await BrokenHandler().handle_report_async(error, boundary="http")
        self.assertEqual(str(error), "primary error")
        self.assertEqual(len(logs.records), 1)
        self.assertIn("queue unavailable", " ".join(error.__notes__))

    async def test_local_failure_prevents_external_report(self):
        class BrokenHandler(RecordingHandler):
            def report(self, error, *, boundary, business):
                raise ValueError("local report unavailable")

        handler = BrokenHandler()
        error = RuntimeError("primary error")
        await handler.handle_report_async(error, boundary="http")
        self.assertEqual(handler.events, [])
        self.assertIn("local report unavailable", " ".join(error.__notes__))

    async def test_business_classification_and_explicit_override_reach_both_hooks(self):
        for error, override, expected in [
            (BusinessError(-1003, "Conflict"), None, True),
            (RequestValidationError([]), None, True),
            (HTTPException(404), None, True),
            (HTTPException(503), None, False),
            (RuntimeError("invalid envelope"), True, True),
            (BusinessError(-1003, "Conflict"), False, False),
        ]:
            with self.subTest(error=type(error), override=override):
                handler = RecordingHandler()
                with self.assertLogs("app", level="ERROR"):
                    await handler.handle_report_async(
                        error, boundary="worker", business=override
                    )
                self.assertEqual([event[3] for event in handler.events], [expected] * 2)

    async def test_external_cancellation_propagates_without_note(self):
        class CancelledHandler(RecordingHandler):
            async def report_external(self, error, *, boundary, business):
                raise asyncio.CancelledError

        error = RuntimeError("primary error")
        with (
            self.assertLogs("app", level="ERROR"),
            self.assertRaises(asyncio.CancelledError),
        ):
            await CancelledHandler().handle_report_async(error, boundary="http")
        self.assertFalse(hasattr(error, "__notes__"))

    async def test_http_expected_and_unexpected_errors_await_external_report(self):
        for error in (RuntimeError("fixture"), BusinessError(-1003, "Conflict")):
            handler = RecordingHandler()
            router = APIRouter()

            router.add_api_route("/failure", failing_operation(error))

            app = create_app(
                settings(),
                routers=[router],
                error_resolver=resolve_http_error,
                exception_handler=handler,
                configure_logs=False,
            )
            with self.assertLogs("app", level="ERROR") as logs:
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app), base_url="http://test.invalid"
                ) as client:
                    response = await client.get("/failure")
            self.assertEqual(response.status_code, 500)
            self.assertEqual(len(logs.records), 1)
            self.assertEqual(
                [event[0] for event in handler.events], ["local", "external"]
            )

    async def test_lifecycle_failure_awaits_external_reporting(self):
        @asynccontextmanager
        async def broken_resource():
            raise RuntimeError("startup failure")
            yield

        handler = RecordingHandler()
        with (
            self.assertLogs("app", level="ERROR"),
            self.assertRaisesRegex(RuntimeError, "resource lifecycle"),
        ):
            async with safe_lifecycle(broken_resource, exception_handler=handler):
                self.fail("Startup should fail")
        self.assertEqual([event[0] for event in handler.events], ["local", "external"])
        self.assertEqual(handler.events[-1][2], "lifecycle")

    async def test_worker_awaits_external_report_before_acknowledgment(self):
        reservation = Reservation(TaskMessage("demo", {}, task_id="fixture").encode())

        class WorkerHandler(RecordingHandler):
            async def report_external(self, error, *, boundary, business):
                self.actions_at_report = list(reservation.actions)
                await super().report_external(
                    error, boundary=boundary, business=business
                )

        async def fail(*args):
            raise RuntimeError("task failure")

        handler = WorkerHandler()
        with self.assertLogs("app", level="ERROR"):
            await process_with_policy(
                None,
                reservation,
                {"demo": fail},
                exception_handler=handler,
                max_attempts=3,
                retry_delay=1,
            )
        self.assertEqual(handler.actions_at_report, [])
        self.assertEqual(reservation.actions, ["bury"])
        self.assertEqual(handler.events[-1][0], "external")

    async def test_async_cli_guard_preserves_exit_codes_and_shows_failures(self):
        # 终端入口由运维执行，非预期异常在报告后连同调用栈直接输出，不静默退出。
        for error, expected, output in [
            (ConfigurationError("invalid setting"), 2, "Configuration error"),
            (ModuleNotFoundError(name="fixture_missing"), 2, "Missing dependency"),
            (BusinessError(-1003, "Conflict"), 1, "Conflict"),
            (CommandError("invalid input"), 1, "invalid input"),
            (RuntimeError("unexpected detail"), 1, "RuntimeError: unexpected detail"),
        ]:
            handler = RecordingHandler()
            stderr = io.StringIO()
            with self.assertLogs("app", level="ERROR") as logs, redirect_stderr(stderr):
                result = await console.guarded_async(
                    failing_operation(error), exception_handler=handler
                )
            self.assertEqual(result, expected)
            self.assertEqual(len(logs.records), 1)
            self.assertEqual(handler.events[-1][0], "external")
            self.assertIn(output, stderr.getvalue())
            if isinstance(error, RuntimeError):
                self.assertIn("Traceback (most recent call last)", stderr.getvalue())

    async def test_async_cli_guard_does_not_consume_cancellation(self):
        async def cancelled():
            raise asyncio.CancelledError

        handler = RecordingHandler()
        with self.assertRaises(asyncio.CancelledError):
            await console.guarded_async(cancelled, exception_handler=handler)
        self.assertEqual(handler.events, [])


class RunCliReportingTests(unittest.TestCase):
    def test_command_error_is_reported_once_before_event_loop_closes(self):
        loops = []

        async def fail(args):
            loops.append(asyncio.get_running_loop())
            raise RuntimeError("command failure")

        class CliHandler(RecordingHandler):
            async def report_external(self, error, *, boundary, business):
                loops.append(asyncio.get_running_loop())
                await super().report_external(
                    error, boundary=boundary, business=business
                )

        handler = CliHandler()
        with (
            patch(
                "foundation.entry.cli.discovery.discover_commands",
                return_value={
                    "fail": Command("fail", "Fail for testing", fail),
                },
            ),
            self.assertLogs("app", level="ERROR") as logs,
        ):
            result = run_commands(
                ModuleType("fixture"), ["fail"], exception_handler=handler
            )
        self.assertEqual(result, 1)
        self.assertEqual(len(logs.records), 1)
        self.assertEqual([event[0] for event in handler.events], ["local", "external"])
        self.assertEqual(len(loops), 2)
        self.assertIs(loops[0], loops[1])
        self.assertTrue(loops[0].is_closed())
