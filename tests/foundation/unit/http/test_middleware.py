"""ASGI boundaries preserve correlation and sanitize failures without a server."""

import unittest

from foundation.http.middleware.request import RequestMiddleware
from tests.foundation.support import FixtureHandler, resolve_http_error


class MiddlewareTests(unittest.IsolatedAsyncioTestCase):
    async def test_unhandled_error_is_sanitized_and_not_reraised_to_server_logger(self):

        async def app(scope, receive, send):
            raise RuntimeError("password=private-password")

        sent = []

        async def send(message):
            sent.append(message)

        async def receive():
            return {"type": "http.request", "body": b""}

        scope = {"type": "http", "headers": [(b"x-request-id", b"invalid\r\nheader")]}
        with self.assertLogs("app", level="ERROR") as logs:
            await RequestMiddleware(
                app,
                error_resolver=resolve_http_error,
                exception_handler=FixtureHandler(),
            )(scope, receive, send)
        self.assertEqual(sent[0]["status"], 500)
        self.assertNotIn("private-password", str(sent))
        self.assertNotIn("private-password", str(logs.output))
        self.assertEqual(len(scope["state"]["request_id"]), 32)
        self.assertIn(b"x-request-id", dict(sent[0]["headers"]))

    async def test_stream_failure_is_reraised_without_original_error_text(self):

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            raise RuntimeError("private-password")

        sent = []

        async def send(message):
            sent.append(message)

        with (
            self.assertLogs("app", level="ERROR"),
            self.assertRaises(RuntimeError) as result,
        ):
            await RequestMiddleware(
                app,
                error_resolver=resolve_http_error,
                exception_handler=FixtureHandler(),
            )({"type": "http", "headers": []}, None, send)
        self.assertNotIn("private-password", str(result.exception))
        self.assertEqual(len(sent), 1)


if __name__ == "__main__":
    unittest.main()
