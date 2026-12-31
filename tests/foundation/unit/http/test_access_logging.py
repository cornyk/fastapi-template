"""ASGI request/response logging must not change traffic or mix request contexts."""

import asyncio
import json
import unittest

from foundation.core.logging.context import request_id
from foundation.core.logging.formatting import LogFormatter
from foundation.http.middleware.request import RequestMiddleware
from tests.foundation.support import FixtureHandler, payload_logging, resolve_http_error


class AccessLoggingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # 这些用例核对开启 LOG_PAYLOADS 后的内容；默认关闭见 test_log_payloads。
        self.enterContext(payload_logging())

    def scope(self, correlation="req001"):
        return {
            "type": "http",
            "method": "POST",
            "path": "/items",
            "query_string": b"tag=a&tag=b&token=hidden",
            "client": ("203.0.113.7", 51234),
            "headers": [
                (b"content-type", b"application/json"),
                (b"x-request-id", correlation.encode()),
            ],
        }

    async def invoke(self, app, *, body=b'{"id":1001,"password":"hidden"}', scope=None):
        messages = []

        async def receive():
            return {"type": "http.request", "body": body, "more_body": False}

        async def send(message):
            messages.append(message)

        with self.assertLogs("access", level="INFO") as logs:
            await RequestMiddleware(
                app,
                error_resolver=resolve_http_error,
                exception_handler=FixtureHandler(),
            )(scope or self.scope(), receive, send)
        return messages, [LogFormatter().format(record) for record in logs.records]

    async def test_inputs_response_status_and_duration_are_logged_without_changing_body(
        self,
    ):
        received = []

        async def app(scope, receive, send):
            received.append(await receive())
            self.assertEqual(request_id.get(), "req001")
            await send(
                {
                    "type": "http.response.start",
                    "status": 201,
                    "headers": [(b"content-type", b"application/json")],
                }
            )
            await send(
                {
                    "type": "http.response.body",
                    "body": b'{"id":5001,"access_token":"hidden"}',
                }
            )

        sent, lines = await self.invoke(app)
        self.assertEqual(received[0]["body"], b'{"id":1001,"password":"hidden"}')
        self.assertEqual(sent[-1]["body"], b'{"id":5001,"access_token":"hidden"}')
        self.assertEqual(len(lines), 1)
        line = lines[0]
        self.assertRegex(
            line,
            r'\[INFO\]\[req001\]\[\d+\.\d{2}ms\]\[203\.0\.113\.7\]URL:"/items",'
            r'METHOD:"POST"',
        )
        self.assertIn('QUERY:{tag:["a","b"],token:', line)
        self.assertIn("BODY:{id:1001,password:", line)
        self.assertIn("STATUS:201,RESPONSE:{id:5001,access_token:", line)
        self.assertIn("hidden", line)
        self.assertNotIn(",CODE:", line)
        self.assertEqual(request_id.get(), "-")

    async def test_client_address_follows_duration_and_is_a_placeholder_when_absent(
        self,
    ):
        async def app(scope, receive, send):
            await receive()
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        ipv6 = {**self.scope(), "client": ("2001:db8::1", 443)}
        _, lines = await self.invoke(app, scope=ipv6)
        self.assertRegex(lines[0], r'ms\]\[2001:db8::1\]URL:"/items"')

        # Unix sockets and some test clients expose no client tuple at all.
        anonymous = self.scope()
        del anonymous["client"]
        _, lines = await self.invoke(app, scope=anonymous)
        self.assertRegex(lines[0], r'ms\]\[-\]URL:"/items"')

    async def test_streaming_and_oversized_payloads_are_summarized_and_forwarded(self):
        payload = json.dumps({"password": "sensitive", "value": "x" * 20000}).encode()

        async def app(scope, receive, send):
            await receive()
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", b"text/event-stream")],
                }
            )
            await send(
                {"type": "http.response.body", "body": payload, "more_body": True}
            )
            await send({"type": "http.response.body", "body": b"end"})

        sent, lines = await self.invoke(app, body=payload)
        self.assertEqual(sent[1]["body"], payload)
        self.assertIn("TRUNCATED", lines[0])
        self.assertIn("STREAM", lines[0])
        self.assertNotIn("sensitive", lines[0])
        self.assertLess(len(lines[0]), 1500)

    async def test_unhandled_error_logs_access_500_and_standard_traceback(self):
        async def app(scope, receive, send):
            raise ValueError("password=hidden")

        with self.assertLogs("app", level="ERROR") as errors:
            sent, lines = await self.invoke(app)
        self.assertIn("STATUS:500", lines[0])
        self.assertEqual(sent[0]["status"], 500)
        error = LogFormatter().format(errors.records[0])
        self.assertIn("Traceback (most recent call last):", error)
        self.assertIn("hidden", error)
        self.assertEqual(request_id.get(), "-")

    async def test_concurrent_requests_keep_sql_context_separate(self):
        both = asyncio.Event()
        seen = []

        async def app(scope, receive, send):
            seen.append(request_id.get())
            if len(seen) == 2:
                both.set()
            await both.wait()
            self.assertEqual(request_id.get(), scope["state"]["request_id"])
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        async def send(message):
            pass

        with self.assertLogs("access", level="INFO") as logs:
            await asyncio.gather(
                *(
                    RequestMiddleware(
                        app,
                        error_resolver=resolve_http_error,
                        exception_handler=FixtureHandler(),
                    )(self.scope(value), None, send)
                    for value in ("first", "second")
                )
            )
        self.assertEqual(set(seen), {"first", "second"})
        self.assertEqual({r.request_id for r in logs.records}, {"first", "second"})
        self.assertEqual(request_id.get(), "-")

    async def test_cancellation_is_not_swallowed_and_cleans_context(self):
        async def app(scope, receive, send):
            raise asyncio.CancelledError()

        with (
            self.assertLogs("access", level="INFO") as logs,
            self.assertRaises(asyncio.CancelledError),
        ):
            await RequestMiddleware(
                app,
                error_resolver=resolve_http_error,
                exception_handler=FixtureHandler(),
            )(self.scope(), None, None)
        self.assertIn("INCOMPLETE:true", logs.records[0].getMessage())
        self.assertEqual(request_id.get(), "-")

    async def test_get_without_request_body_logs_dash(self):
        async def app(scope, receive, send):
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", b"application/json")],
                }
            )
            await send({"type": "http.response.body", "body": b"{}"})

        scope = self.scope()
        scope.update(method="GET", headers=[], query_string=b"")
        _, lines = await self.invoke(app, scope=scope)
        self.assertIn("QUERY:-,BODY:-,STATUS:200", lines[0])
