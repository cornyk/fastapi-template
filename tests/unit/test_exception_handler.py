"""One reporting policy classifies failures across execution boundaries."""

import asyncio
import unittest
from unittest.mock import patch

import httpx
from fastapi import APIRouter, HTTPException

from foundation.core.exceptions.business_error import BusinessError
from foundation.core.exceptions.server_error import ServerError
from foundation.core.logging.setup import configure_logging
from foundation.core.logging.writer import flush_logs
from foundation.entry.console import CommandError, guarded
from foundation.services.queue.messages import TaskMessage
from src.bootstrap.settings import create_exception_handler
from src.common.response_policy import resolve_http_error
from tests.foundation.queue_fakes import Reservation, process_with_policy
from tests.support import build_app as create_app
from tests.support import isolated_logging, settings


class ReportingTests(unittest.TestCase):
    def test_business_failure_logs_error_without_stack(self):
        with self.assertLogs("app", level="ERROR") as logs:
            create_exception_handler().handle_report(
                BusinessError(-1003, "Conflict"), boundary="http"
            )
        record = logs.records[0]
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(record.error_kind, "business")
        self.assertIn("-1003", record.getMessage())
        self.assertFalse(hasattr(record, "exception_text"))

    def test_system_failure_logs_original_cause_with_stack(self):
        try:
            try:
                raise OSError("fixture connection failure")
            except OSError as error:
                raise ServerError(-1005, "Storage unavailable") from error
        except ServerError as error:
            with self.assertLogs("app", level="ERROR") as logs:
                create_exception_handler().handle_report(error, boundary="worker")
        self.assertEqual(logs.records[0].error_kind, "system")
        self.assertIn("fixture connection failure", logs.records[0].exception_text)

    def test_cli_business_error_is_reported_and_rendered_without_stack(self):
        def fail():
            raise BusinessError(-1003, "Conflict")

        with self.assertLogs("app", level="ERROR") as logs, patch("sys.stderr.write"):
            self.assertEqual(
                guarded(fail, exception_handler=create_exception_handler()), 1
            )
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(logs.records[0].error_kind, "business")
        self.assertFalse(hasattr(logs.records[0], "exception_text"))

    def test_both_categories_are_written_to_error_file(self):
        with isolated_logging() as directory:
            configure_logging("INFO", log_dir=directory)
            create_exception_handler().handle_report(
                BusinessError(-1003, "Fixture conflict"), boundary="cli"
            )
            create_exception_handler().handle_report(
                ServerError(-1000, "Fixture infrastructure failure"), boundary="cli"
            )
            self.assertTrue(flush_logs())
            files = list(directory.glob("error_*.log"))
            self.assertEqual(len(files), 1)
            content = files[0].read_text()
            self.assertIn("business_error boundary=cli code=-1003", content)
            self.assertIn("system_error boundary=cli error_type=ServerError", content)
            self.assertIn("Fixture infrastructure failure", content)
            self.assertEqual(list(directory.glob("app_*.log")), [])

    def test_command_error_uses_business_reporting(self):
        def fail():
            raise CommandError("Fixture command rejected")

        with self.assertLogs("app", level="ERROR") as logs, patch("sys.stderr.write"):
            self.assertEqual(
                guarded(fail, exception_handler=create_exception_handler()), 1
            )
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(logs.records[0].error_kind, "business")
        self.assertFalse(hasattr(logs.records[0], "exception_text"))

    def test_errors_reject_invalid_codes_and_messages(self):
        for error_type in (BusinessError, ServerError):
            for code in (0, 1, True, "-1000"):
                with (
                    self.subTest(error_type=error_type, code=code),
                    self.assertRaises(ValueError),
                ):
                    error_type(code, "Invalid code")
            for message in ("", "   ", "中文", None):
                with (
                    self.subTest(message=message),
                    self.assertRaises((TypeError, ValueError)),
                ):
                    error_type(-1000, message)


class BoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def test_http_business_system_validation_and_framework_errors(self):
        router = APIRouter()

        @router.get("/business")
        async def business():
            raise BusinessError(-1003, "Conflict")

        @router.get("/system")
        async def system():
            raise ServerError(-1005, "Service temporarily unavailable") from OSError(
                "fixture-internal-detail"
            )

        @router.get("/unexpected")
        async def unexpected():
            raise ValueError("fixture-internal-detail")

        @router.get("/validation")
        async def validation(value: int):
            return value

        @router.get("/framework")
        async def framework():
            raise HTTPException(403, "private-detail", headers={"X-Fixture": "yes"})

        @router.get("/framework_system")
        async def framework_system():
            raise HTTPException(503, "private-detail")

        app = create_app(
            settings(),
            routers=[router],
            error_resolver=resolve_http_error,
            configure_logs=False,
            exception_handler=create_exception_handler(),
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test.invalid"
        ) as client:
            for path, status, code, kind in [
                ("/business", 409, -1003, "business"),
                ("/system", 503, -1005, "system"),
                ("/unexpected", 500, -1000, "system"),
                ("/validation", 422, -1001, "business"),
                ("/framework", 403, -2003, "business"),
                ("/framework_system", 503, -1005, "system"),
            ]:
                with (
                    self.subTest(path=path),
                    self.assertLogs("app", level="ERROR") as logs,
                ):
                    response = await client.get(
                        path, headers={"X-Request-ID": "fixture-request"}
                    )
                self.assertEqual(response.status_code, status)
                self.assertEqual(response.json()["code"], code)
                self.assertNotIn("internal-detail", response.text)
                self.assertNotIn("private-detail", response.text)
                self.assertEqual(len(logs.records), 1)
                self.assertEqual(logs.records[0].error_kind, kind)
                self.assertEqual(logs.records[0].request_id, "fixture-request")

    async def test_worker_classifies_before_retry_and_does_not_swallow_cancel(self):
        async def execute(error):
            async def fail(runtime, message):
                raise error

            reservation = Reservation(
                TaskMessage("demo", {}, task_id="fixture").encode()
            )
            await process_with_policy(
                None,
                reservation,
                {"demo": fail},
                max_attempts=3,
                retry_delay=1,
                exception_handler=create_exception_handler(),
                retryable_codes=frozenset({-1005}),
            )
            return reservation.actions

        cases = [
            (BusinessError(-1003, "Conflict"), ["bury"], "business"),
            (ServerError(-1005, "temporary"), [("release", 1)], "system"),
            (ServerError(-1000, "Internal error"), ["bury"], "system"),
            (RuntimeError("bug"), ["bury"], "system"),
        ]
        for error, actions, kind in cases:
            with self.subTest(kind=kind), self.assertLogs("app", level="ERROR") as logs:
                self.assertEqual(await execute(error), actions)
            self.assertEqual(logs.records[0].error_kind, kind)
        with (
            self.assertNoLogs("app", level="ERROR"),
            self.assertRaises(asyncio.CancelledError),
        ):
            await execute(asyncio.CancelledError())
