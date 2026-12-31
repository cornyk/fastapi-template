"""Health probes: liveness never probes, readiness maps failures to 503."""

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from foundation.http.health import (
    HEALTH_LIVE_OPENAPI,
    HEALTH_READY_OPENAPI,
    live_response,
    readiness_response,
)


def request():
    return SimpleNamespace(
        app=SimpleNamespace(
            state=SimpleNamespace(
                http_error_resolver=lambda status: (-1005, "Service unavailable")
            )
        )
    )


class HealthTests(unittest.IsolatedAsyncioTestCase):
    def test_live_reports_ok(self):
        self.assertEqual(live_response().data.status, "ok")

    async def test_ready_passes_defaults_and_reports_success(self):
        runtime = SimpleNamespace(readiness=AsyncMock(return_value={"redis": "ok"}))
        defaults = (object(),)
        response = await readiness_response(request(), runtime, defaults)
        runtime.readiness.assert_awaited_once_with(defaults)
        self.assertEqual(response.code, 0)
        self.assertEqual(response.data.services, {"redis": "ok"})

    async def test_ready_failure_uses_the_host_error_policy(self):
        runtime = SimpleNamespace(
            readiness=AsyncMock(return_value={"redis": "ok", "s3": "unavailable"})
        )
        response = await readiness_response(request(), runtime, ())
        self.assertEqual(response.status_code, 503)
        self.assertIn(b'"code":-1005', response.body)
        self.assertIn(b'"s3":"unavailable"', response.body)

    def test_documentation_declares_public_operations(self):
        for metadata in (HEALTH_LIVE_OPENAPI, HEALTH_READY_OPENAPI):
            self.assertEqual(metadata["openapi_extra"]["security"], [])
            self.assertTrue(metadata["summary"].isascii())
        self.assertIn(503, HEALTH_READY_OPENAPI["responses"])


if __name__ == "__main__":
    unittest.main()
