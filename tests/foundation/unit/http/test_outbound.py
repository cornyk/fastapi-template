"""HTTP requests have explicit retries, bounded reads and independent daily logs."""

import asyncio
import base64
import gzip
import io
import json
import logging
import threading
import unittest
from email.parser import BytesParser
from email.policy import default
from unittest.mock import patch
from urllib.parse import parse_qs

import anyio
import httpx
from pydantic import BaseModel

from foundation.core.logging.context import request_id
from foundation.core.logging.setup import configure_logging
from foundation.core.logging.writer import flush_logs
from foundation.http.outbound import send_request
from tests.foundation.support import isolated_logging, payload_logging


class SendRequestTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # 这些用例核对开启 LOG_PAYLOADS 后的内容；默认关闭见 test_log_payloads。
        self.enterContext(payload_logging())

    async def test_certificates_load_once_and_a_failed_load_is_retried(self):
        loads = []
        tls_factory = httpx.create_ssl_context

        def load_tls():
            loads.append(None)
            if len(loads) == 1:
                raise OSError("fixture unreadable CA bundle")
            return tls_factory()

        with (
            self.assertLogs("send_request", "INFO"),
            self.client(lambda request: httpx.Response(200)),
            patch("httpx.create_ssl_context", load_tls),
            patch("foundation.http.outbound._tls_context", None),
        ):
            with self.assertRaisesRegex(OSError, "fixture unreadable"):
                await send_request("GET", "https://fixture.invalid")
            await asyncio.gather(
                *(send_request("GET", "https://fixture.invalid") for _ in range(8))
            )
        self.assertEqual(len(loads), 2)

    async def test_preparation_and_log_formatting_leave_the_event_loop(self):
        loop_thread = threading.get_ident()
        steps = []
        tls_factory = httpx.create_ssl_context

        class Payload(str):
            def encode(self, *args, **kwargs):
                steps.append(("encode", threading.get_ident()))
                return super().encode(*args, **kwargs)

        class ObserveLog(logging.Handler):
            def emit(self, record):
                self.format(record)
                steps.append(("log", threading.get_ident()))

        def load_tls():
            steps.append(("tls", threading.get_ident()))
            return tls_factory()

        def transport(request):
            self.assertEqual(threading.get_ident(), loop_thread)
            self.assertEqual(request.content, b"x" * (1024 * 1024))
            return httpx.Response(200)

        logger = logging.getLogger("send_request")
        with (
            self.assertLogs(logger, "INFO"),
            self.client(transport),
            patch("httpx.create_ssl_context", load_tls),
            patch("foundation.http.outbound._tls_context", None),
        ):
            observer = ObserveLog()
            logger.addHandler(observer)
            try:
                await send_request(
                    "POST",
                    "https://fixture.invalid",
                    content=Payload("x" * (1024 * 1024)),
                )
            finally:
                logger.removeHandler(observer)
        self.assertEqual({name for name, _ in steps}, {"encode", "tls", "log"})
        self.assertTrue(all(thread != loop_thread for _, thread in steps))

    async def test_attempt_logs_preserve_query_headers_and_encoded_body(self):
        for options in (
            {"body": {"text": "中文\nnext line"}},
            {"body": {}},
            {"form": {"tag": ["a", "b"], "text": "中文"}},
            {
                "form": {"title": "Report"},
                "files": {
                    "file": ("sample.bin", b"\x00\xff", "application/octet-stream")
                },
            },
            {"content": "<text>中文</text>"},
            {"content": b"\x00\xffbinary"},
            {},
        ):
            for outcome in (200, 503, "network"):
                requests = []

                def handler(request, requests=requests, outcome=outcome):
                    requests.append(request)
                    if outcome == "network":
                        raise httpx.ConnectError("fixture", request=request)
                    return httpx.Response(outcome)

                logger = "send_request" if outcome == 200 else "send_request_err"
                with (
                    self.subTest(options=options, outcome=outcome),
                    self.client(handler),
                    self.assertLogs(logger, "INFO") as logs,
                ):
                    try:
                        await send_request(
                            "POST",
                            "https://example.invalid/send",
                            params={"tag": ["a&b", "中文"]},
                            headers={"Authorization": "Bearer fixture"},
                            **options,
                        )
                    except httpx.HTTPError:
                        if outcome == 200:
                            raise
                message = logs.records[0].getMessage()
                self.assertNotIn("\n", message)
                self.assertTrue(
                    message.startswith(
                        'URL:"https://example.invalid/send",METHOD:"POST",'
                        'QUERY:{tag:["a&b","中文"]},HEADERS:{'
                    ),
                    message,
                )
                self.assertIn('authorization:"Bearer fixture"', message)
                # 没有响应时行尾是错误，有响应时是响应正文。
                self.assertTrue(
                    message.endswith(
                        ',ATTEMPT:1,STATUS:-,ERROR:"ConnectError: fixture"'
                        if outcome == "network"
                        else f",ATTEMPT:1,STATUS:{outcome},RESPONSE:-"
                    ),
                    message,
                )
                encoded = message.split(",BODY:", 1)[1].rsplit(",ATTEMPT:", 1)[0]
                if encoded.startswith("[BASE64 "):
                    actual = base64.b64decode(encoded.split("]", 1)[1])
                else:
                    actual = b"" if encoded == "-" else encoded.encode("utf-8")
                self.assertEqual(actual, requests[0].content)
                if "body" in options:
                    self.assertTrue(encoded.startswith("{"))
                    self.assertNotIn(r"\"", encoded)

    async def test_structured_json_query_and_headers_are_encoded(self):
        for body, expected in (
            ({"name": "中文", "count": 2}, {"name": "中文", "count": 2}),
            ([1, False, None], [1, False, None]),
            ({}, {}),
            ([], []),
        ):
            requests = []

            def handler(request, requests=requests):
                requests.append(request)
                return httpx.Response(200)

            with self.client(handler):
                await send_request(
                    "POST",
                    "https://example.invalid",
                    body=body,
                    headers={"Authorization": "Bearer fixture"},
                    params={"page": 2, "active": True, "tag": ["a&b", "中文"]},
                )
            request = requests[0]
            self.assertEqual(json.loads(request.content), expected)
            self.assertEqual(request.headers["content-type"], "application/json")
            self.assertEqual(request.headers["authorization"], "Bearer fixture")
            self.assertEqual(request.url.params.get_list("tag"), ["a&b", "中文"])
            self.assertEqual(request.url.params["page"], "2")
            self.assertEqual(request.url.params["active"], "true")

    async def test_pydantic_body_is_rejected_before_sending(self):
        class Payload(BaseModel):
            text: str

        requests = []

        def handler(request):
            requests.append(request)
            return httpx.Response(200)

        with self.client(handler), self.assertRaises(TypeError):
            await send_request(
                method="POST", url="https://example.invalid", body=Payload(text="test")
            )
        self.assertEqual(requests, [])

    async def test_form_urlencoding_preserves_repeated_fields_and_empty_form(self):
        for form, expected in (
            (
                {"text": "中文 & +", "tag": ["a", "b"], "count": 2},
                {"text": ["中文 & +"], "tag": ["a", "b"], "count": ["2"]},
            ),
            ({}, {}),
        ):
            requests = []

            def handler(request, requests=requests):
                requests.append(request)
                return httpx.Response(200)

            with self.client(handler):
                await send_request("POST", "https://example.invalid", form=form)
            self.assertEqual(
                requests[0].headers["content-type"], "application/x-www-form-urlencoded"
            )
            self.assertEqual(parse_qs(requests[0].content.decode()), expected)

    async def test_multipart_fields_and_files_replay_identical_bytes_on_retry(self):
        requests = []

        def handler(request):
            requests.append(request)
            return httpx.Response(503 if len(requests) == 1 else 200)

        with self.client(handler), self.assertLogs("send_request_err", "ERROR"):
            await send_request(
                "POST",
                "https://example.invalid",
                form={"title": "中文"},
                files={
                    "attachment": (
                        "sample.bin",
                        b"\x00\xfffixture",
                        "application/octet-stream",
                    )
                },
                retries=1,
                retry_delay=0,
            )
        self.assertEqual(len(requests), 2)
        self.assertEqual(requests[0].content, requests[1].content)
        message = BytesParser(policy=default).parsebytes(
            b"Content-Type: "
            + requests[0].headers["content-type"].encode()
            + b"\r\n\r\n"
            + requests[0].content
        )
        parts = list(message.iter_parts())
        self.assertEqual(parts[0].get_payload(decode=True).decode(), "中文")
        self.assertEqual(parts[1].get_filename(), "sample.bin")
        self.assertEqual(parts[1].get_payload(decode=True), b"\x00\xfffixture")

    async def test_invalid_body_combinations_and_headers_fail_before_sending(self):
        for options in (
            {"body": {}, "form": {}},
            {"body": {}, "content": b""},
            {"form": {}, "content": "raw"},
            {"body": {}, "files": {"f": ("f.txt", b"a", "text/plain")}},
            {"files": {}},
            {"files": {"f": ("f.txt", io.BytesIO(b"a"), "text/plain")}},
            {"body": "already serialized"},
            {"form": {"nested": {"a": 1}}},
            {"body": {}, "headers": {"content-type": "text/plain"}},
            {"form": {}, "headers": {"Content-Type": "application/json"}},
            {
                "files": {"f": ("f.txt", b"a", "text/plain")},
                "headers": {"Content-Type": "multipart/form-data"},
            },
            {"body": {}, "headers": {"Content-Length": "1"}},
            {
                "files": {"f": ("f.txt", b"a", "text/plain")},
                "headers": {"Content-Type": ""},
            },
            {"files": {"f": ("f.txt", b"a", "text/plain\r\nX-Other: injected")}},
        ):
            with (
                self.subTest(options=options),
                patch("foundation.http.outbound.httpx.AsyncClient") as client,
            ):
                with self.assertRaises((TypeError, ValueError)):
                    await send_request("POST", "https://example.invalid", **options)
                client.assert_not_called()

    async def test_body_size_limit_includes_multipart_overhead(self):
        for options in (
            {"content": b"x" * 10485761},
            {"body": {"text": "x" * 10485760}},
            {
                "files": {
                    "file": ("file.bin", b"x" * 10485760, "application/octet-stream")
                }
            },
        ):
            with (
                self.subTest(mode=next(iter(options))),
                patch("foundation.http.outbound.httpx.AsyncClient") as client,
            ):
                with self.assertRaisesRegex(ValueError, "body exceeds size limit"):
                    await send_request("POST", "https://example.invalid", **options)
                client.assert_not_called()

    async def test_raw_content_and_zero_byte_file_are_preserved(self):
        requests = []

        def handler(request):
            requests.append(request)
            return httpx.Response(200)

        with self.client(handler):
            await send_request(
                "POST",
                "https://example.invalid",
                content="<text>中文</text>",
                headers={"Content-Type": "application/xml"},
            )
            await send_request(
                "POST",
                "https://example.invalid",
                files={"file": ("empty.txt", b"", "text/plain")},
            )
        self.assertEqual(requests[0].content, "<text>中文</text>".encode())
        self.assertEqual(requests[0].headers["content-type"], "application/xml")
        message = BytesParser(policy=default).parsebytes(
            b"Content-Type: "
            + requests[1].headers["content-type"].encode()
            + b"\r\n\r\n"
            + requests[1].content
        )
        file = next(message.iter_parts())
        self.assertEqual(file.get_filename(), "empty.txt")
        self.assertEqual(file.get_payload(decode=True), b"")

    def client(self, handler):
        constructor = httpx.AsyncClient

        def create(**kwargs):
            client = constructor(transport=httpx.MockTransport(handler), **kwargs)
            self.addCleanup(lambda: self.assertTrue(client.is_closed))
            return client

        return patch("foundation.http.outbound.httpx.AsyncClient", side_effect=create)

    async def test_success_and_failure_use_separate_files_and_console(self):
        terminal = io.StringIO()
        with isolated_logging() as directory, patch("sys.stderr", terminal):
            # Outbound categories are built into the framework; no registration needed.
            configure_logging(
                "INFO",
                log_dir=directory,
                dev_console=True,
                payloads=True,
            )
            token = request_id.set("outbound-fixture")
            try:
                for status in (200, 503):
                    with self.client(
                        lambda request, status=status: httpx.Response(
                            status, json={"ok": True}
                        )
                    ):
                        if status == 200:
                            response = await send_request(
                                "POST",
                                "https://example.invalid/check",
                                params={"page": 2},
                                body={"text": "fixture"},
                            )
                            self.assertEqual(response.json(), {"ok": True})
                        else:
                            with self.assertRaises(httpx.HTTPStatusError):
                                await send_request(
                                    "POST",
                                    "https://example.invalid/check",
                                    params={"page": 2},
                                    body={"text": "fixture"},
                                )
            finally:
                request_id.reset(token)
            self.assertTrue(flush_logs(directory=directory))
            success = next(directory.glob("send_request_[0-9]*.log")).read_text()
            failure = next(directory.glob("send_request_err_[0-9]*.log")).read_text()
            for text in (success, failure):
                self.assertIn("outbound-fixture", text)
                self.assertIn("https://example.invalid/check", text)
                self.assertIn(",ATTEMPT:1,", text)
                self.assertIn("ms]", text)
                self.assertIn('QUERY:{page:"2"}', text)
                self.assertIn('BODY:{"text":"fixture"}', text)
            self.assertIn("STATUS:200", success)
            self.assertNotIn("STATUS:503", success)
            self.assertIn("STATUS:503", failure)
            self.assertIn('RESPONSE:{"ok":true}', failure)
            # 成功响应同样记录正文（HTTP 200 里的业务失败也能排查）。
            self.assertIn('RESPONSE:{"ok":true}', success)
            # 请求与响应在同一行，非 2xx 也不附异常栈。
            self.assertEqual(len(success.splitlines()), 1)
            self.assertEqual(len(failure.splitlines()), 1)
            self.assertFalse(list(directory.glob("error_*.log")))
        self.assertEqual(terminal.getvalue().count(",ATTEMPT:1,"), 2)
        self.assertEqual(terminal.getvalue().count(",RESPONSE:"), 2)

    async def test_failed_and_successful_responses_log_their_bodies(self):
        # 第三方错误详情（如 第三方 的 name、debug_id）只在响应正文里，须写入失败日志。
        error_body = b'{"name":"UNPROCESSABLE_ENTITY","debug_id":"f1x7ure"}'
        responses = [
            httpx.Response(422, content=error_body),
            httpx.Response(200, content=b'{"id":"ok"}'),
        ]
        with (
            self.client(lambda request: responses.pop(0)),
            self.assertLogs("send_request_err", "ERROR") as failures,
            self.assertLogs("send_request", "INFO") as successes,
        ):
            with self.assertRaises(httpx.HTTPStatusError) as raised:
                await send_request("POST", "https://example.invalid/orders")
            await send_request("POST", "https://example.invalid/orders")
        self.assertEqual(raised.exception.response.content, error_body)
        # 请求与响应在同一条，响应正文在行尾。
        for logs, status, body in (
            (failures, 422, error_body.decode()),
            (successes, 200, '{"id":"ok"}'),
        ):
            self.assertEqual(len(logs.records), 1)
            record = logs.records[0]
            message = record.getMessage()
            self.assertTrue(
                message.endswith(f",STATUS:{status},RESPONSE:{body}"), message
            )
            self.assertIsNone(record.exc_info)

    async def test_large_successful_bodies_are_cut_and_report_their_size(self):
        text = "é" * 40000  # 80000 bytes; the cut falls inside a character
        with (
            self.client(lambda request: httpx.Response(200, content=text.encode())),
            self.assertLogs("send_request", "INFO") as logs,
        ):
            response = await send_request("GET", "https://example.invalid/big")
        # The caller still gets the whole body.
        self.assertEqual(response.text, text)
        logged = [
            r.getMessage() for r in logs.records if ",RESPONSE:" in r.getMessage()
        ]
        self.assertEqual(len(logged), 1)
        self.assertIn("RESPONSE:[TRUNCATED bytes=80000]é", logged[0])
        self.assertTrue(logged[0].endswith("é" * 32768), logged[0][-20:])

    async def test_binary_error_body_is_logged_as_base64(self):
        with (
            self.client(lambda request: httpx.Response(500, content=b"\xff\x00")),
            self.assertLogs("send_request_err", "ERROR") as logs,
            self.assertRaises(httpx.HTTPStatusError),
        ):
            await send_request("GET", "https://example.invalid/binary")
        encoded = base64.b64encode(b"\xff\x00").decode()
        self.assertIn(
            f"RESPONSE:[BASE64 bytes=2]{encoded}",
            logs.records[0].getMessage(),
        )

    async def test_retries_are_opt_in_bounded_and_log_each_attempt(self):
        requests = []

        def handler(request):
            requests.append(request)
            return httpx.Response(503 if len(requests) < 3 else 200)

        with self.client(handler), self.assertLogs("send_request_err", "ERROR") as logs:
            with self.assertRaises(httpx.HTTPStatusError):
                await send_request("POST", "https://example.invalid/send")
            self.assertEqual(len(requests), 1)
            await send_request(
                "GET", "https://example.invalid/send", retries=2, retry_delay=0
            )
        self.assertEqual(len(requests), 3)
        # 每次失败尝试一条记录。
        messages = [record.getMessage() for record in logs.records]
        self.assertEqual(len(messages), 2)
        for message in messages:
            self.assertRegex(message, r"^URL:.*,ATTEMPT:\d,STATUS:503,RESPONSE:-$")

    async def test_permanent_status_and_redirect_are_not_retried(self):
        for status in (400, 401, 302):
            calls = []

            def handler(request, calls=calls, status=status):
                calls.append(request)
                return httpx.Response(
                    status, headers={"location": "https://other.invalid"}
                )

            with (
                self.client(handler),
                self.assertLogs("send_request_err", "ERROR"),
                self.assertRaises(httpx.HTTPStatusError),
            ):
                await send_request(
                    "GET", "https://example.invalid", retries=2, retry_delay=0
                )
            self.assertEqual(len(calls), 1)

    async def test_network_retry_exhaustion_preserves_error(self):
        calls = []

        def handler(request):
            calls.append(request)
            raise httpx.ConnectError("connection failed", request=request)

        with (
            self.client(handler),
            self.assertLogs("send_request_err", "ERROR") as logs,
            self.assertRaises(httpx.ConnectError),
        ):
            await send_request(
                "GET", "https://example.invalid", retries=2, retry_delay=0
            )
        self.assertEqual(len(calls), 3)
        self.assertEqual(len(logs.records), 3)

    async def test_retry_waits_share_total_budget(self):
        clock = [100.0]
        waits = []
        requests = []

        async def sleep(delay):
            waits.append(delay)
            clock[0] += delay

        def handler(request):
            requests.append(request)
            return httpx.Response(503)

        with (
            self.client(handler),
            patch("foundation.http.outbound.monotonic", side_effect=lambda: clock[0]),
            patch("foundation.http.outbound.asyncio.sleep", sleep),
            self.assertLogs("send_request_err", "ERROR"),
            self.assertRaises(httpx.HTTPStatusError),
        ):
            await send_request("GET", "https://example.invalid", timeout=1, retries=5)
        self.assertEqual(waits, [0.5])
        self.assertEqual(len(requests), 2)
        self.assertEqual(requests[0].extensions["timeout"]["read"], 1)
        self.assertEqual(requests[1].extensions["timeout"]["read"], 0.5)

    async def test_compressed_response_is_decoded_once_and_preserves_headers(self):
        class Stream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield gzip.compress(b'{"ok":true}')

        with self.client(
            lambda request: httpx.Response(
                200,
                headers={"content-encoding": "gzip", "x-fixture": "retained"},
                stream=Stream(),
            )
        ):
            response = await send_request("GET", "https://example.invalid")
        self.assertEqual(response.json(), {"ok": True})
        self.assertEqual(response.headers["content-encoding"], "gzip")
        self.assertEqual(response.headers["x-fixture"], "retained")

    async def test_total_timeout_and_cancellation_close_client_without_retry(self):
        calls = []

        async def wait(request):
            calls.append(request)
            await asyncio.Event().wait()

        with (
            self.client(wait),
            self.assertLogs("send_request_err", "ERROR") as logs,
            self.assertRaises(TimeoutError),
        ):
            await send_request("GET", "https://example.invalid", timeout=1, retries=3)
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(logs.records), 1)

        async def cancel(request):
            raise asyncio.CancelledError

        with (
            self.client(cancel),
            self.assertLogs("send_request_err", "ERROR") as logs,
            self.assertRaises(asyncio.CancelledError),
        ):
            await send_request("POST", "https://example.invalid", retries=3)
        self.assertEqual(len(logs.records), 1)

    async def test_requests_dropped_by_the_caller_are_logged_as_failures(self):
        async def hang(request):
            await asyncio.Event().wait()

        async def caller_timeout():
            async with asyncio.timeout(0.05):
                await send_request("POST", "https://fixture.invalid", body={"n": 1})

        async def anyio_scope():
            with anyio.fail_after(0.05):
                await send_request("POST", "https://fixture.invalid", body={"n": 1})

        async def cancelled_task():
            task = asyncio.create_task(
                send_request("POST", "https://fixture.invalid", body={"n": 1})
            )
            await asyncio.sleep(0.05)
            task.cancel()
            await task

        for drop, raised in (
            (caller_timeout, TimeoutError),
            (anyio_scope, TimeoutError),
            (cancelled_task, asyncio.CancelledError),
        ):
            with (
                self.subTest(drop.__name__),
                self.client(hang),
                self.assertLogs("send_request_err", "ERROR") as logs,
            ):
                with self.assertRaises(raised):
                    await drop()
                self.assertEqual(len(logs.records), 1)
                line = logs.records[0].getMessage()
                self.assertIn('BODY:{"n":1},ATTEMPT:1,STATUS:-,ERROR:Cancelled', line)
                self.assertIsNone(logs.records[0].exc_info)

    async def test_oversized_response_stops_reading_and_closes_stream(self):
        class Stream(httpx.AsyncByteStream):
            closed = False
            reads = 0

            async def __aiter__(self):
                for chunk in (b"1234", b"5678", b"unread"):
                    self.reads += 1
                    yield chunk

            async def aclose(self):
                self.closed = True

        stream = Stream()
        with (
            self.client(lambda request: httpx.Response(200, stream=stream)),
            self.assertLogs("send_request_err", "ERROR"),
            self.assertRaises(httpx.DecodingError),
        ):
            await send_request(
                "GET", "https://example.invalid", max_response_bytes=4, retries=2
            )
        self.assertTrue(stream.closed)
        self.assertEqual(stream.reads, 2)

    async def test_oversized_error_body_keeps_status_error_without_body(self):
        # 错误正文超限不能把状态失败变成解码失败，否则调用方的错误分类会改变。
        class Stream(httpx.AsyncByteStream):
            closed = False
            reads = 0

            async def __aiter__(self):
                for chunk in (b"1234", b"5678", b"unread"):
                    self.reads += 1
                    yield chunk

            async def aclose(self):
                self.closed = True

        stream = Stream()
        with (
            self.client(lambda request: httpx.Response(422, stream=stream)),
            self.assertLogs("send_request_err", "ERROR") as logs,
            self.assertRaises(httpx.HTTPStatusError) as raised,
        ):
            await send_request("GET", "https://example.invalid", max_response_bytes=4)
        self.assertEqual(raised.exception.response.status_code, 422)
        self.assertEqual(raised.exception.response.content, b"")
        self.assertTrue(stream.closed)
        self.assertEqual(stream.reads, 2)
        self.assertTrue(logs.records[0].getMessage().endswith(",STATUS:422,RESPONSE:-"))

    async def test_invalid_budgets_do_not_create_client(self):
        for options in (
            {"timeout": 0},
            {"timeout": float("nan")},
            {"retries": -1},
            {"retries": 1.5},
            {"retry_delay": -1},
            {"max_response_bytes": 0},
        ):
            with (
                self.subTest(options=options),
                patch("foundation.http.outbound.httpx.AsyncClient") as client,
            ):
                with self.assertRaises(ValueError):
                    await send_request("GET", "https://example.invalid", **options)
                client.assert_not_called()
