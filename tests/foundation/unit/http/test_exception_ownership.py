"""Framework exception mechanics delegate to independently owned host subclasses."""

import subprocess
import sys
import unittest

import httpx
from fastapi import APIRouter
from starlette.exceptions import HTTPException

from foundation.core.exceptions.business_error import BusinessError
from foundation.core.exceptions.exception_handler import BaseExceptionHandler
from foundation.core.exceptions.server_error import ServerError
from foundation.http.errors import HttpExceptionHandler
from foundation.http.responses.api_response import ApiResponse
from tests.foundation.support import BACKEND, resolve_http_error, settings
from tests.foundation.support import build_app as create_app


class RecordingHandler(HttpExceptionHandler):
    def __init__(self):
        super().__init__()
        self.reports = []

    def report(self, error, *, boundary, business):
        self.reports.append((error, boundary, business))

    def render(self, error, *, error_resolver):
        return ApiResponse.error(error.code, error.message, status_code=409)


class ExceptionOwnershipTests(unittest.IsolatedAsyncioTestCase):
    async def test_applications_have_independent_reporters_without_framework_logging(
        self,
    ):
        first, second = RecordingHandler(), RecordingHandler()
        router = APIRouter()
        failure = BusinessError(-1003, "Conflict")

        @router.get("/failure")
        async def endpoint():
            raise failure

        with self.assertNoLogs("app", level="ERROR"):
            for handler in (first, second):
                app = create_app(
                    settings(),
                    routers=[router],
                    error_resolver=resolve_http_error,
                    exception_handler=handler,
                    configure_logs=False,
                )
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app), base_url="http://test.invalid"
                ) as client:
                    response = await client.get("/failure")
                self.assertEqual(response.status_code, 409)
        self.assertEqual(first.reports, [(failure, "http", True)])
        self.assertEqual(second.reports, [(failure, "http", True)])

    def test_reporter_failure_does_not_replace_original_failure(self):
        class FailingHandler(RecordingHandler):
            def report(self, error, *, boundary, business):
                raise OSError("fixture reporter unavailable")

        error = ServerError(-1000, "original failure")
        with self.assertNoLogs("app", level="ERROR"):
            FailingHandler().handle_report(error, boundary="worker")
        self.assertIn("fixture reporter unavailable", " ".join(error.__notes__))
        self.assertEqual(str(error), "original failure")

    def test_base_requires_host_reporting_and_http_requires_rendering(self):
        with self.assertRaises(TypeError):
            BaseExceptionHandler()

        class ReportOnly(HttpExceptionHandler):
            def report(self, error, *, boundary, business):
                pass

        with self.assertRaises(TypeError):
            ReportOnly()

    def test_reporting_core_does_not_import_the_http_framework(self):
        script = (
            "import sys; import foundation.core.exceptions.exception_handler; "
            "print(sorted(name for name in ('fastapi', 'starlette') "
            "if name in sys.modules))"
        )
        result = subprocess.run(
            [sys.executable, "-c", script],
            cwd=BACKEND,
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
        self.assertEqual(result.stdout.strip(), "[]")

    def test_only_the_http_handler_treats_framework_input_errors_as_business(self):
        class Plain(BaseExceptionHandler):
            def report(self, error, *, boundary, business):
                pass

        error = HTTPException(404)
        self.assertFalse(Plain().is_business(error))
        self.assertTrue(RecordingHandler().is_business(error))
        self.assertFalse(RecordingHandler().is_business(HTTPException(503)))
        self.assertTrue(Plain().is_business(BusinessError(-1003, "Conflict")))
