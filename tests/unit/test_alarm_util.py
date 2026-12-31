"""Manual and automatic alarms share one utility and explicit host bindings."""

import asyncio
import json
import logging
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from foundation.core.logging.context import request_id
from foundation.core.logging.formatting import LogFormatter
from src.services.alarm_service import AlarmService
from src.utils.alarm_util import AlarmUtil, build_alarm_card


def render_card(payload):
    return build_alarm_card(
        project=payload["project"],
        env=payload["env"],
        message=payload["message"],
        level=payload["level"],
        time=payload["time"],
        app_mode=payload["appMode"],
        trace_id=payload["traceId"],
        server_name=payload["serverName"],
    )


class AlarmUtilTests(unittest.IsolatedAsyncioTestCase):
    async def test_card_escapes_dynamic_markup_without_changing_queue_snapshot(self):
        queue = AsyncMock()
        alarms = AlarmUtil(queue, environment="test", hostname="fixture_host")
        message = '<at id="all"></at> **bold** [link](https://example.invalid)\nnext'
        await alarms.send(message=message)
        payload = queue.publish.call_args.kwargs["payload"]
        card = render_card(payload)
        rendered = card["body"]["elements"][1]["content"]
        self.assertEqual(payload["message"], message)
        self.assertIn("fixture\\_host", rendered)
        self.assertIn('&lt;at id="all"&gt;', rendered)
        self.assertNotIn("<at", rendered)
        self.assertIn(r"\*\*bold\*\*", rendered)
        self.assertIn(r"\[link\]\(https://example.invalid\)", rendered)
        self.assertTrue(rendered.endswith("\nnext"))

    def test_card_has_title_divider_and_message_last(self):
        card = build_alarm_card(
            project="Application",
            env="development",
            message="Test alarm",
            level="ERROR",
            time="2026-11-09 08:58:44",
            app_mode="cli",
            trace_id="fixture-trace",
            server_name="fixture-host",
        )
        self.assertNotIn("渠道", json.dumps(card, ensure_ascii=False))
        self.assertEqual(card["schema"], "2.0")
        self.assertEqual(
            card["header"]["title"],
            {
                "tag": "plain_text",
                "content": "🔴 ERROR · Application",
            },
        )
        self.assertEqual(
            card["body"]["elements"],
            [
                {"tag": "hr"},
                {
                    "tag": "markdown",
                    "content": (
                        "**项目环境：** development\n**运行模式：** cli\n"
                        "**告警时间：** 2026-11-09 08:58:44\n**告警实例：** fixture-host\n"
                        "**追踪 ID：** fixture-trace\n**告警内容：** Test alarm"
                    ),
                },
            ],
        )

    async def test_large_messages_preserve_all_snapshot_fields_when_delivered(self):
        for text in ("😀" * 6000, '\x00\n"\\' * 1500):
            with self.subTest(text=text[:4]):
                queue = AsyncMock()
                alarms = AlarmUtil(
                    queue,
                    environment="test",
                    project="项目" * 50,
                    hostname="主机" * 127,
                )
                token = request_id.set("链" * 128)
                try:
                    result = await alarms.send(message=text)
                finally:
                    request_id.reset(token)
                self.assertTrue(result[1])
                task = queue.publish.call_args.kwargs
                self.assertTrue(task["payload"]["message"].endswith("[truncated]"))
                self.assertTrue(
                    text.startswith(
                        task["payload"]["message"].removesuffix("\n[truncated]")
                    )
                )
                requests = []

                def receive(request, requests=requests):
                    requests.append(request)
                    return httpx.Response(200, json={"code": 0})

                http = httpx.AsyncClient(transport=httpx.MockTransport(receive))
                with patch(
                    "foundation.http.outbound.httpx.AsyncClient",
                    return_value=http,
                ):
                    await AlarmService().deliver(
                        project=task["payload"]["project"],
                        env=task["payload"]["env"],
                        message=task["payload"]["message"],
                        level=task["payload"]["level"],
                        time=task["payload"]["time"],
                        app_mode=task["payload"]["appMode"],
                        trace_id=task["payload"]["traceId"],
                        server_name=task["payload"]["serverName"],
                        webhook_url=(
                            "https://open.feishu.cn/open-apis/bot/v2/hook/fixture"
                        ),
                        signing_secret="fixture-signing-secret",
                    )
                self.assertEqual(len(requests), 1)
                self.assertLessEqual(len(requests[0].content), 20 * 1024)
                delivered = json.loads(requests[0].content)
                self.assertIn("sign", delivered)
                self.assertEqual(delivered["msg_type"], "interactive")
                self.assertEqual(delivered["card"], render_card(task["payload"]))
                self.assertEqual(len(task["payload"]), 9)
                self.assertEqual(task["payload"]["traceId"], "链" * 128)

    async def test_send_accepts_text_or_exception_and_preserves_cause(self):
        queue = AsyncMock()
        alarms = AlarmUtil(queue, environment="test")
        manual = await alarms.send(message="Manual fixture")
        self.assertTrue(manual[1])
        self.assertEqual(
            queue.publish.call_args.kwargs["payload"]["message"], "Manual fixture"
        )
        try:
            try:
                raise OSError("original cause")
            except OSError as cause:
                raise ValueError("outer failure") from cause
        except ValueError as error:
            result = await alarms.send(message=error)
        self.assertTrue(result[1])
        payload = queue.publish.call_args.kwargs["payload"]
        self.assertIn("OSError: original cause", payload["message"])
        self.assertIn("ValueError: outer failure", payload["message"])
        self.assertEqual(payload["channel"], "developer")
        self.assertEqual(payload["level"], "ERROR")

    async def test_message_is_required_and_defaults_match_automatic_alarms(self):
        queue = AsyncMock()
        alarms = AlarmUtil(queue, environment="test")
        with self.assertRaises(TypeError):
            await alarms.send()
        queue.publish.assert_not_awaited()

        result = await alarms.send(message="Fixture")
        self.assertTrue(result[1])
        manual = queue.publish.call_args.kwargs["payload"]
        self.assertEqual(manual["message"], "Fixture")
        self.assertEqual(manual["channel"], "developer")
        self.assertEqual(manual["level"], "ERROR")

        await alarms.send(message=ValueError("Fixture"))
        automatic = queue.publish.call_args.kwargs["payload"]
        self.assertEqual(automatic["channel"], "developer")
        self.assertEqual(automatic["level"], "ERROR")

    async def test_nine_field_format_is_created_by_producer(self):
        queue = AsyncMock()
        alarms = AlarmUtil(
            queue,
            environment="test",
            project="Fixture Project",
            app_mode="web",
            timezone="Asia/Shanghai",
            hostname="fixture-host",
        )
        token = request_id.set("fixture-trace")
        try:
            with patch("foundation.patterns.alarm.time.time", return_value=1700000000):
                await alarms.send(
                    message="Test alarm", channel="business", level="WARNING"
                )
        finally:
            request_id.reset(token)
        self.assertEqual(
            queue.publish.call_args.kwargs["payload"],
            {
                "project": "Fixture Project",
                "env": "test",
                "message": "Test alarm",
                "level": "WARNING",
                "channel": "business",
                "time": "2023-11-15 06:13:20",
                "appMode": "web",
                "traceId": "fixture-trace",
                "serverName": "fixture-host",
            },
        )

    async def test_manual_alarm_uses_same_envelope_without_fake_exception(self):
        queue = AsyncMock()
        alarms = AlarmUtil(queue, environment="test", hostname="fixture")
        token = request_id.set("manual-fixture")
        try:
            result = await alarms.send(
                message="Report refresh delayed",
                channel="business",
                code=-1005,
            )
        finally:
            request_id.reset(token)
        self.assertTrue(result[1])
        message = queue.publish.call_args.kwargs
        event = message["payload"]
        self.assertEqual(message["name"], "alarm.feishu")
        self.assertEqual(message["task_id"], result[0])
        self.assertEqual(event["traceId"], "manual-fixture")
        self.assertEqual(event["channel"], "business")
        self.assertEqual(event["level"], "ERROR")
        self.assertEqual(event["message"], "Code: -1005\nReport refresh delayed")
        self.assertNotIn("Traceback", event["message"])

    async def test_exception_publish_returns_confirmation_and_preserves_stack(self):
        queue = AsyncMock()
        alarms = AlarmUtil(queue, environment="test")
        try:
            raise ValueError("fixture failure")
        except ValueError as error:
            result = await alarms.send(message=error)
        self.assertTrue(result[1])
        event = queue.publish.call_args.kwargs["payload"]
        self.assertIn("fixture failure", event["message"])
        self.assertIn("ValueError", event["message"])

    async def test_enqueue_uncertainty_is_not_success_and_never_retries(self):
        queue = AsyncMock()
        queue.publish.side_effect = TimeoutError("unknown outcome")
        alarms = AlarmUtil(queue, environment="test")
        with self.assertLogs("app", level="ERROR") as logs:
            result = await alarms.send(message="Fixture", channel="cli")
        self.assertFalse(result[1])
        self.assertRegex(result[0], r"^[a-f0-9]{32}$")
        queue.publish.assert_awaited_once()
        self.assertEqual(len(logs.records), 1)

    async def test_missing_queue_is_unconfirmed_and_cancellation_propagates(self):
        alarms = AlarmUtil(None, environment="test")
        with self.assertLogs("app", level="ERROR"):
            result = await alarms.send(message="Fixture", channel="cli")
        self.assertFalse(result[1])
        queue = AsyncMock()
        queue.publish.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await AlarmUtil(queue, environment="test").send(
                message="Fixture", channel="worker"
            )

    async def test_failed_local_logger_does_not_fail_manual_business_flow(self):
        alarms = AlarmUtil(None, environment="test")
        with patch.object(
            logging.getLogger("app"), "error", side_effect=OSError("logger failed")
        ):
            result = await alarms.send(message="Fixture", channel="cli")
        self.assertFalse(result[1])

    async def test_enqueue_failure_log_renders_alarm_identity_and_source(self):
        alarms = AlarmUtil(None, environment="test")
        with self.assertLogs("app", level="ERROR") as logs:
            result = await alarms.send(message="Fixture", channel="business")
        rendered = LogFormatter().format(logs.records[0])
        self.assertIn(f"alarm_id={result[0]}", rendered)
        self.assertIn("channel=business", rendered)

    async def test_failed_local_logger_preserves_original_exception_with_note(self):
        alarms = AlarmUtil(None, environment="test")
        original = ValueError("original failure")
        with patch.object(
            logging.getLogger("app"), "error", side_effect=OSError("logger failed")
        ):
            result = await alarms.send(message=original)
        self.assertFalse(result[1])
        self.assertEqual(str(original), "original failure")
        self.assertTrue(any("OSError" in note for note in original.__notes__))

    async def test_local_logging_cancellation_still_propagates(self):
        alarms = AlarmUtil(None, environment="test")
        with (
            patch.object(
                logging.getLogger("app"), "error", side_effect=asyncio.CancelledError
            ),
            self.assertRaises(asyncio.CancelledError),
        ):
            await alarms.send(message="Fixture", channel="cli")
