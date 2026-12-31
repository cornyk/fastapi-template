"""Feishu delivery bounds, signing, and conservative retry classification."""

import asyncio
import json
import tempfile
import unittest
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx

from foundation.core.config.settings import ConfigurationError
from foundation.core.exceptions.server_error import ServerError
from src.bootstrap.settings import load_project_settings
from src.integrations.feishu.client import (
    send_card,
    validate_webhook_url,
)
from src.integrations.feishu.settings import (
    parse_feishu_alarm_channels,
    select_feishu_alarm_channel,
)

WEBHOOK = "https://open.feishu.cn/open-apis/bot/v2/hook/example-token"


def card(text):
    return {
        "schema": "2.0",
        "body": {"elements": [{"tag": "markdown", "content": text}]},
    }


class TrackedStream(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = chunks
        self.read_count = 0
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self.chunks:
            self.read_count += 1
            yield chunk

    async def aclose(self) -> None:
        self.closed = True


class FeishuTests(unittest.IsolatedAsyncioTestCase):
    async def test_channels_use_separate_urls_and_signatures_without_fallback(self):
        requests = []
        constructor = httpx.AsyncClient

        def handler(request):
            requests.append(request)
            return httpx.Response(200, json={"code": 0})

        def client(**kwargs):
            return constructor(transport=httpx.MockTransport(handler), **kwargs)

        with tempfile.TemporaryDirectory() as directory:
            env = Path(directory) / "selected.env"
            env.write_text(
                "BEANSTALKD_ALARM_HOST=127.0.0.1\nBEANSTALKD_ALARM_TUBE=alarm\n"
                f"FEISHU_ALARM_DEVELOPER_WEBHOOK_URL={WEBHOOK}\n"
                f"FEISHU_ALARM_BUSINESS_WEBHOOK_URL={WEBHOOK}-business\n"
                "FEISHU_ALARM_BUSINESS_SIGNING_SECRET=fixture-business-secret\n"
            )
            with (
                patch.dict("os.environ", {"FEISHU_ALARM_MISSING_WEBHOOK_URL": WEBHOOK}),
                patch("foundation.http.outbound.httpx.AsyncClient", side_effect=client),
            ):
                # 渠道配置随项目配置读取一次，发送时只接收所选渠道的凭据。
                channels = load_project_settings(env).extension(
                    parse_feishu_alarm_channels
                )
                for channel, text in (
                    ("developer", "Development"),
                    ("business", "Business"),
                ):
                    selected = select_feishu_alarm_channel(channels, channel=channel)
                    await send_card(
                        card=card(text),
                        webhook_url=selected.webhook_url,
                        signing_secret=selected.signing_secret,
                    )
                for channel in (
                    "missing",
                    "dev",
                    "../developer",
                    "developer\n",
                    "DEVELOPER",
                ):
                    with (
                        self.subTest(channel=channel),
                        self.assertRaises(ConfigurationError),
                    ):
                        select_feishu_alarm_channel(channels, channel=channel)
        self.assertEqual(
            [str(request.url) for request in requests], [WEBHOOK, WEBHOOK + "-business"]
        )
        self.assertNotIn("sign", json.loads(requests[0].content))
        self.assertIn("sign", json.loads(requests[1].content))

    def make_client(
        self,
        handler,
        *,
        signing_secret="",
        clock=lambda: 1700000000.9,
    ):
        constructor = httpx.AsyncClient

        async def send(text):
            client = constructor(transport=httpx.MockTransport(handler))
            with (
                patch(
                    "foundation.http.outbound.httpx.AsyncClient", return_value=client
                ),
                patch("src.integrations.feishu.client.time.time", clock),
            ):
                await send_card(
                    card=card(text), webhook_url=WEBHOOK, signing_secret=signing_secret
                )
            self.assertTrue(client.is_closed)

        return SimpleNamespace(send_text=send)

    async def assert_delivery_error(
        self, response: httpx.Response, code: int, message: str
    ) -> None:
        adapter = self.make_client(lambda request: response)
        with self.assertRaises(ServerError) as caught:
            await adapter.send_text("Alarm")
        self.assertEqual(caught.exception.code, code)
        self.assertEqual(caught.exception.message, message)

    async def test_sends_utf8_json_with_timeout_and_closes_owned_client(self):
        requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(200, json={"code": 0, "msg": "success"})

        await self.make_client(handler).send_text("错误\nAlarm")
        self.assertEqual(len(requests), 1)
        request = requests[0]
        self.assertEqual(request.method, "POST")
        self.assertEqual(str(request.url), WEBHOOK)
        self.assertEqual(request.headers["content-type"], "application/json")
        self.assertIn("错误".encode(), request.content)
        self.assertEqual(
            json.loads(request.content),
            {"msg_type": "interactive", "card": card("错误\nAlarm")},
        )
        for timeout in request.extensions["timeout"].values():
            self.assertGreater(timeout, 0)
            self.assertLessEqual(timeout, 5)

    async def test_signs_with_documented_empty_message_hmac(self):
        def handler(request: httpx.Request) -> httpx.Response:
            payload = json.loads(request.content)
            self.assertEqual(payload["timestamp"], "1700000000")
            # Independently generated with OpenSSL HMAC-SHA256 over empty input.
            self.assertEqual(
                payload["sign"], "KgPRsX7zJ/uXIUw7QGQ1eAKPvyxsK3HNTn8xqsselcg="
            )
            return httpx.Response(200, json={"code": 0})

        adapter = self.make_client(
            handler,
            signing_secret="example-signing-secret",
            clock=lambda: 1700000000.9,
        )
        await adapter.send_text("Alarm")

    async def test_oversized_card_is_rejected_before_sending(self):
        for text in ("😀汉" * 12000, '\x00\n"\\' * 12000):
            with self.subTest(text=text[:10]):
                requests = []

                def handler(request, requests=requests):
                    requests.append(request)
                    return httpx.Response(200, json={"code": 0})

                adapter = self.make_client(handler, signing_secret="example-secret")
                with self.assertRaisesRegex(ValueError, "size limit"):
                    await adapter.send_text(text)
                self.assertEqual(requests, [])

    async def test_exact_byte_limit_includes_card_wrapper_and_signature(self):
        # Measure fixture protocol overhead independently, including the signature.
        envelope = {
            "msg_type": "interactive",
            "card": card(""),
            "timestamp": "1700000000",
            "sign": "x" * 44,
        }
        overhead = len(json.dumps(envelope, separators=(",", ":")).encode())
        requests = []

        def handler(request):
            requests.append(request)
            return httpx.Response(200, json={"code": 0})

        adapter = self.make_client(handler, signing_secret="example-secret")
        text = "x" * (20480 - overhead)
        await adapter.send_text(text)
        self.assertEqual(len(requests[0].content), 20480)
        self.assertEqual(json.loads(requests[0].content)["card"], card(text))
        with self.assertRaisesRegex(ValueError, "size limit"):
            await adapter.send_text(text + "x")
        self.assertEqual(len(requests), 1)

    async def test_only_integer_zero_is_success(self):
        for payload in ({"code": False}, {"code": "0"}, {"code": 0.0}, {}, [], None):
            with self.subTest(payload=payload):
                await self.assert_delivery_error(
                    httpx.Response(200, content=json.dumps(payload)),
                    -3003,
                    "Alarm delivery outcome unknown",
                )

    async def test_explicit_rejections_and_rate_limits_are_classified(self):
        for status, payload, code, message in (
            (200, {"code": 11232}, -3001, "Alarm delivery temporarily unavailable"),
            (429, {"code": 0}, -3001, "Alarm delivery temporarily unavailable"),
            (200, {"code": 19024}, -3002, "Alarm delivery rejected"),
            (400, {"code": 0}, -3002, "Alarm delivery rejected"),
            (403, {"code": 19024}, -3002, "Alarm delivery rejected"),
            (503, {"code": 0}, -3003, "Alarm delivery outcome unknown"),
            (503, {"code": 11232}, -3003, "Alarm delivery outcome unknown"),
        ):
            with self.subTest(status=status, payload=payload):
                await self.assert_delivery_error(
                    httpx.Response(status, json=payload), code, message
                )

    async def test_rejects_malformed_and_oversized_responses_and_closes_stream(self):
        for chunks in ([b"not-json"], [b'{"code":0}', b" " * 8192, b"unread"]):
            with self.subTest(chunks=len(chunks)):
                stream = TrackedStream(chunks)
                await self.assert_delivery_error(
                    httpx.Response(200, stream=stream),
                    -3003,
                    "Alarm delivery outcome unknown",
                )
                self.assertTrue(stream.closed)
                self.assertLessEqual(stream.read_count, 2)

    async def test_does_not_follow_redirects(self):
        requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(302, headers={"location": "https://example.com/"})

        adapter = self.make_client(handler)
        with self.assertRaises(ServerError) as caught:
            await adapter.send_text("Alarm")
        self.assertEqual(caught.exception.code, -3003)
        self.assertEqual(len(requests), 1)

    async def test_retries_only_transport_errors_that_precede_delivery(self):
        for error_type, code in (
            (httpx.ConnectError, -3001),
            (httpx.ConnectTimeout, -3001),
            (httpx.PoolTimeout, -3001),
            (httpx.ReadTimeout, -3003),
            (httpx.ReadError, -3003),
            (httpx.WriteError, -3003),
            (httpx.WriteTimeout, -3003),
            (httpx.RemoteProtocolError, -3003),
        ):
            with self.subTest(error_type=error_type):
                attempts: list[httpx.Request] = []

                def handler(
                    request: httpx.Request,
                    attempts: list[httpx.Request] = attempts,
                    error_type: type[httpx.RequestError] = error_type,
                ) -> httpx.Response:
                    attempts.append(request)
                    raise error_type("private diagnostic", request=request)

                with self.assertRaises(ServerError) as caught:
                    await self.make_client(handler).send_text("Alarm")
                self.assertEqual(caught.exception.code, code)
                self.assertNotIn("private diagnostic", str(caught.exception))
                self.assertIsInstance(caught.exception.__cause__, error_type)
                self.assertEqual(len(attempts), 1)

    async def test_cancellation_propagates(self):
        def handler(request: httpx.Request) -> httpx.Response:
            raise asyncio.CancelledError

        with self.assertRaises(asyncio.CancelledError):
            await self.make_client(handler).send_text("Alarm")

    async def test_rejects_invalid_endpoint_without_disclosing_value(self):
        for endpoint in (
            "",
            "http://open.feishu.cn/open-apis/bot/v2/hook/example-token",
            "https://example.com/open-apis/bot/v2/hook/example-token",
            "https://user:password@open.feishu.cn/open-apis/bot/v2/hook/example-token",
            WEBHOOK + "?secret=example",
            WEBHOOK + "#example",
            WEBHOOK + "/extra",
            WEBHOOK.replace("example-token", ""),
            " " + WEBHOOK,
            WEBHOOK + "\n",
        ):
            with self.subTest(endpoint=endpoint):
                with self.assertRaises(ConfigurationError) as caught:
                    validate_webhook_url(webhook_url=endpoint)
                self.assertIn("Feishu alarm webhook", str(caught.exception))
                self.assertNotIn("example", str(caught.exception))
