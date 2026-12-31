"""Project reporting exclusions do not change transport or task outcomes."""

import io
import unittest
from contextlib import redirect_stderr

import httpx
from fastapi import APIRouter
from fastapi.exceptions import RequestValidationError

from foundation.core.exceptions.business_error import BusinessError
from foundation.core.exceptions.server_error import ServerError
from foundation.entry.console import guarded
from foundation.services.queue.messages import TaskMessage
from src.bootstrap.settings import LOG_DIR, SERVICE_PROVIDERS
from src.common.response_policy import resolve_http_error
from src.exceptions import exception_handler as project_errors
from tests.foundation.queue_fakes import Reservation, process_with_policy
from tests.support import build_app as create_app
from tests.support import settings

# 项目处理器的宿主参数；测试子类化时显式传入，与 bootstrap 工厂一致。
_HANDLER_ARGS = {"log_dir": LOG_DIR, "providers": SERVICE_PROVIDERS}


class ReportingPolicyTests(unittest.IsolatedAsyncioTestCase):
    def handler_type(self):
        self.assertTrue(hasattr(project_errors, "ExceptionHandler"))
        return project_errors.ExceptionHandler

    async def test_ignored_types_keep_http_response_and_access_logging(self):
        class QuietHandler(self.handler_type()):
            dont_report = (BusinessError, RequestValidationError, ValueError)

        class Rejected(BusinessError):
            pass

        router = APIRouter()

        @router.get("/business")
        async def business():
            raise Rejected(-1003, "Conflict")

        @router.get("/validation")
        async def validation(value: int):
            return value

        @router.get("/unexpected")
        async def unexpected():
            raise ValueError("private fixture detail")

        app = create_app(
            settings(),
            routers=[router],
            error_resolver=resolve_http_error,
            exception_handler=QuietHandler(**_HANDLER_ARGS),
            configure_logs=False,
        )
        with (
            self.assertNoLogs("app", level="ERROR"),
            self.assertLogs("access", level="INFO") as access,
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://test.invalid"
            ) as client:
                for path, status, code in [
                    ("/business", 409, -1003),
                    ("/validation", 422, -1001),
                    ("/unexpected", 500, -1000),
                ]:
                    response = await client.get(path)
                    self.assertEqual(response.status_code, status)
                    self.assertEqual(response.json()["code"], code)
                    self.assertNotIn("private fixture detail", response.text)
        self.assertEqual(len(access.records), 3)

    def test_default_reports_business_and_custom_policy_can_filter_by_code(self):
        handler_type = self.handler_type()
        with self.assertLogs("app", level="ERROR") as logs:
            handler_type(**_HANDLER_ARGS).handle_report(
                BusinessError(-1003, "Conflict"), boundary="cli"
            )
        self.assertEqual(len(logs.records), 1)

        class CodeHandler(handler_type):
            def should_report(self, error):
                return (
                    super().should_report(error)
                    and getattr(error, "code", None) != -1003
                )

        with self.assertNoLogs("app", level="ERROR"):
            CodeHandler(**_HANDLER_ARGS).handle_report(
                BusinessError(-1003, "Conflict"), boundary="cli"
            )
        with self.assertLogs("app", level="ERROR"):
            CodeHandler(**_HANDLER_ARGS).handle_report(
                ServerError(-1005, "Unavailable"), boundary="worker"
            )

    def test_ignored_cli_failure_keeps_message_and_nonzero_exit(self):
        class QuietHandler(self.handler_type()):
            dont_report = (BusinessError,)

        def fail():
            raise BusinessError(-1003, "Conflict")

        stderr = io.StringIO()
        with self.assertNoLogs("app", level="ERROR"), redirect_stderr(stderr):
            self.assertEqual(
                guarded(fail, exception_handler=QuietHandler(**_HANDLER_ARGS)), 1
            )
        self.assertIn("Conflict", stderr.getvalue())

    async def test_ignored_worker_failure_keeps_retry_policy(self):
        class QuietHandler(self.handler_type()):
            dont_report = (ServerError,)

        async def fail(*args):
            raise ServerError(-1005, "Unavailable")

        for codes, expected in [
            (frozenset(), ["bury"]),
            (frozenset({-1005}), [("release", 1)]),
        ]:
            reservation = Reservation(
                TaskMessage("demo", {}, task_id="fixture").encode()
            )
            with self.assertNoLogs("app", level="ERROR"):
                await process_with_policy(
                    None,
                    reservation,
                    {"demo": fail},
                    max_attempts=3,
                    retry_delay=1,
                    exception_handler=QuietHandler(**_HANDLER_ARGS),
                    retryable_codes=codes,
                )
            self.assertEqual(reservation.actions, expected)

    def test_render_never_reports_and_preserves_auth_headers(self):
        handler = self.handler_type()(**_HANDLER_ARGS)
        with self.assertNoLogs("app", level="ERROR"):
            response = handler.render(
                BusinessError(-2002, "Session expired or invalid"),
                error_resolver=resolve_http_error,
            )
        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.headers["www-authenticate"], "Bearer")

    async def test_ignored_error_after_headers_still_fails_without_second_response(
        self,
    ):
        class QuietHandler(self.handler_type()):
            dont_report = (ValueError,)

        with (
            self.assertNoLogs("app", level="ERROR"),
            self.assertRaisesRegex(RuntimeError, "Response failed after headers"),
        ):
            await QuietHandler(**_HANDLER_ARGS).handle_unexpected_error(
                ValueError("private detail"),
                response_started=True,
                error_resolver=resolve_http_error,
            )

    def test_broken_filter_keeps_original_failure_and_response(self):
        class BrokenHandler(self.handler_type()):
            def should_report(self, error):
                raise ValueError("fixture policy failure")

        error = ServerError(-1005, "Unavailable")
        with self.assertNoLogs("app", level="ERROR"):
            handler = BrokenHandler(**_HANDLER_ARGS)
            handler.handle_report(error, boundary="http")
            response = handler.render(error, error_resolver=resolve_http_error)
        self.assertEqual(response.status_code, 503)
        self.assertIn("fixture policy failure", " ".join(error.__notes__))
