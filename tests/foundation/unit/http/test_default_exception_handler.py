"""The ready HTTP exception handler: statuses, data, outages, logs and alarms."""

import json
import tempfile
import unittest
from types import MappingProxyType
from unittest.mock import AsyncMock

from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException

from foundation.core.exceptions.business_error import BusinessError
from foundation.core.exceptions.server_error import ServerError
from foundation.http.errors import DefaultHttpExceptionHandler
from tests.foundation.support import isolated_logging


def resolver(status):
    return {422: (-1001, "Invalid request"), 503: (-1005, "Unavailable")}.get(
        status, (-1000, "Internal error")
    )


class Outage(Exception):
    pass


class OutageProvider:
    """A provider stand-in that classifies Outage as temporary."""

    def is_unavailable(self, error):
        return isinstance(error, Outage)

    def describe_failure(self, error):
        return "Fixture service is down" if isinstance(error, Outage) else None


class FixtureDataError(BusinessError):
    def __init__(self):
        super().__init__(-2001, "Item rejected", data={"item": 7})


class HostHandler(DefaultHttpExceptionHandler):
    status_by_code = MappingProxyType({-2001: 409, -2002: 401, -2003: 503, -3001: 400})


def handler(**overrides):
    directory = tempfile.mkdtemp()
    return HostHandler(log_dir=directory, providers=(OutageProvider(),), **overrides)


def body(response):
    return json.loads(response.body)


class RenderTests(unittest.TestCase):
    def test_codes_map_to_statuses_with_category_safe_fallbacks(self):
        h = handler()
        for error, status in (
            (FixtureDataError(), 409),
            (BusinessError(-2002, "Login required"), 401),
            (BusinessError(-2003, "Wrong category"), 400),
            (BusinessError(-2999, "Unregistered"), 400),
            (ServerError(-3001, "Wrong category"), 500),
            (ServerError(-3999, "Unregistered"), 500),
        ):
            with self.subTest(code=error.code):
                response = h.render(error, error_resolver=resolver)
                self.assertEqual(response.status_code, status)
                self.assertEqual(body(response)["code"], error.code)
        response = h.render(BusinessError(-2002, "x"), error_resolver=resolver)
        self.assertEqual(response.headers["www-authenticate"], "Bearer")

    def test_error_data_and_framework_errors_use_safe_public_text(self):
        h = handler()
        with self.assertRaises(TypeError):
            h.render(
                BusinessError(-2001, "x", data=["not", "an", "object"]),
                error_resolver=resolver,
            )
        self.assertEqual(
            body(h.render(FixtureDataError(), error_resolver=resolver))["data"],
            {"item": 7},
        )
        response = h.render(RequestValidationError([]), error_resolver=resolver)
        self.assertEqual((response.status_code, body(response)["code"]), (422, -1001))
        response = h.render(
            HTTPException(405, "private detail", headers={"Allow": "GET"}),
            error_resolver=resolver,
        )
        self.assertEqual(response.status_code, 405)
        self.assertEqual(response.headers["allow"], "GET")
        self.assertNotIn("private detail", response.body.decode())

    def test_outages_render_503_and_other_failures_500(self):
        h = handler()
        self.assertEqual(h.render(Outage(), error_resolver=resolver).status_code, 503)
        response = h.render(RuntimeError("secret"), error_resolver=resolver)
        self.assertEqual(response.status_code, 500)
        self.assertNotIn("secret", response.body.decode())
        self.assertEqual(h.describe_failure(Outage()), "Fixture service is down")


class ReportTests(unittest.IsolatedAsyncioTestCase):
    async def test_business_line_system_chain_and_alarm_for_system_only(self):
        alarm = AsyncMock()
        h = handler(report_alarm=alarm, error_resolver=resolver)
        with isolated_logging(), self.assertLogs("app", "ERROR") as logs:
            await h.handle_report_async(
                BusinessError(-2001, "Item rejected"), boundary="http"
            )
            await h.handle_report_async(RequestValidationError([]), boundary="http")
            await h.handle_report_async(RuntimeError("boom"), boundary="cli")
        lines = "\n".join(logs.output)
        self.assertIn(
            "business_error boundary=http code=-2001 message=Item rejected", lines
        )
        self.assertIn("code=-1001 message=Invalid request", lines)
        self.assertIn("system_error boundary=cli error_type=RuntimeError", lines)
        alarm.assert_awaited_once()
        self.assertEqual(alarm.await_args.kwargs, {"boundary": "cli"})

    async def test_alarm_failures_and_excluded_types_never_replace_the_error(self):
        alarm = AsyncMock(side_effect=ConnectionError("queue down"))

        class Quiet(HostHandler):
            dont_report = (KeyError,)

        h = Quiet(log_dir=tempfile.mkdtemp(), providers=(), report_alarm=alarm)
        with isolated_logging(), self.assertLogs("app", "ERROR") as logs:
            await h.handle_report_async(RuntimeError("boom"), boundary="worker")
            await h.handle_report_async(KeyError("skip"), boundary="worker")
        self.assertIn("alarm_enqueue_failed", "\n".join(logs.output))
        self.assertEqual(alarm.await_count, 1)


if __name__ == "__main__":
    unittest.main()
