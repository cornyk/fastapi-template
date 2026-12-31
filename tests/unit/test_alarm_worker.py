"""Alarm delivery preserves queue acknowledgments and isolates worker resources."""

import asyncio
import json
import tempfile
import unittest
from contextlib import asynccontextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx

import cli
from foundation.core.config.settings import ConfigurationError
from foundation.core.logging.context import request_id
from foundation.core.logging.setup import configure_logging
from foundation.core.logging.writer import flush_logs
from foundation.entry import host as entry_host
from foundation.entry.host import Entry
from foundation.entry.worker.base_worker import WorkerContext
from foundation.services.queue.beanstalk import LeaseLost
from foundation.services.queue.messages import TaskMessage
from foundation.services.queue.provider import BEANSTALKD
from src.bootstrap import host as project_host
from src.bootstrap.settings import create_exception_handler, load_project_settings
from src.integrations.feishu.settings import parse_feishu_alarm_channels
from src.services.alarm_service import AlarmService
from src.workers.alarm_worker import AlarmWorker
from tests.foundation.queue_fakes import Reservation
from tests.support import isolated_logging, patched_host, settings


def worker_context(config, handler, *, queue=None, selected=None):
    """Mirror the worker runner: the process scope owns a runtime for the context."""

    def select(name="default"):
        if selected is not None:
            selected.append(name)
        return queue

    return WorkerContext(
        config,
        Path("fixture.env"),
        handler,
        SimpleNamespace(get=lambda provider, name="default": select(name)),
    )


WEBHOOK = "https://open.feishu.cn/open-apis/bot/v2/hook/fixture-not-real"
PAYLOAD = {
    "project": "Fixture Project",
    "env": "development",
    "message": "ValueError: fixture failure",
    "level": "ERROR",
    "channel": "developer",
    "time": "2023-11-14 22:13:20",
    "appMode": "web",
    "traceId": "request-fixture",
    "serverName": "fixture-host",
}


def alarm_settings(**overrides):
    """Worker 配置携带默认渠道机器人，与入口加载的项目扩展一致。"""
    return settings(FEISHU_ALARM_DEVELOPER_WEBHOOK_URL=WEBHOOK, **overrides)


class AlarmWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_worker_expands_validated_fields_before_service_call(self):
        for aliases in (False, True):
            payload = dict(PAYLOAD)
            if aliases:
                for wire, native in (
                    ("appMode", "app_mode"),
                    ("traceId", "trace_id"),
                    ("serverName", "server_name"),
                ):
                    payload[native] = payload.pop(wire)
            reservation = Reservation(TaskMessage("alarm.feishu", payload).encode())
            service = SimpleNamespace(deliver=AsyncMock())
            context = worker_context(alarm_settings(), create_exception_handler())
            await AlarmWorker().execute(reservation, context, service)
            service.deliver.assert_awaited_once_with(
                project="Fixture Project",
                env="development",
                message="ValueError: fixture failure",
                level="ERROR",
                time="2023-11-14 22:13:20",
                app_mode="web",
                trace_id="request-fixture",
                server_name="fixture-host",
                webhook_url=WEBHOOK,
                signing_secret="",
            )
            self.assertEqual(reservation.actions, ["delete"])

    async def test_invalid_alarm_fields_are_discarded_before_business_execution(self):
        invalid_fields = [
            ("project", ""),
            ("project", "x" * 101),
            ("project", 1),
            ("env", "QA env"),
            ("env", True),
            ("message", None),
            ("message", "x" * 6001),
            ("level", "error"),
            ("level", []),
            ("channel", "../developer"),
            ("channel", "a" * 33),
            ("time", "2023-11-14"),
            ("appMode", "http"),
            ("traceId", "x" * 129),
            ("serverName", "x" * 256),
            ("extra", "unknown"),
            ("app_mode", "web"),
            ("trace_id", "request-fixture"),
            ("server_name", "fixture-host"),
        ]
        for field, value in invalid_fields:
            with self.subTest(field=field, value=value):
                reservation = Reservation(
                    TaskMessage("alarm.feishu", PAYLOAD | {field: value}).encode()
                )
                service = SimpleNamespace(deliver=AsyncMock())
                context = worker_context(alarm_settings(), create_exception_handler())
                with self.assertLogs(level="ERROR"):
                    await AlarmWorker().execute(reservation, context, service)
                service.deliver.assert_not_awaited()
                self.assertEqual(reservation.actions, ["delete"])

    async def test_handled_failure_logs_stack_without_calling_exception_handler(self):
        reservation = Reservation(
            TaskMessage("alarm.feishu", PAYLOAD, task_id="a" * 32).encode()
        )
        handler = SimpleNamespace(handle_report_async=AsyncMock())
        context = worker_context(alarm_settings(), handler)
        service = SimpleNamespace(
            deliver=AsyncMock(side_effect=RuntimeError("delivery fixture"))
        )
        with isolated_logging() as directory:
            configure_logging("INFO", log_dir=directory)
            token = request_id.set("alarm-log-fixture")
            try:
                await AlarmWorker().execute(reservation, context, service)
            finally:
                request_id.reset(token)
            self.assertTrue(flush_logs(directory=directory))
            log = next(directory.glob("error_*.log")).read_text()
            self.assertIn("alarm-log-fixture", log)
            self.assertIn(f"job_id={reservation.job.id}", log)
            self.assertIn("Traceback (most recent call last)", log)
            self.assertIn("RuntimeError: delivery fixture", log)
        self.assertEqual(reservation.actions, ["delete"])
        handler.handle_report_async.assert_not_awaited()

    async def test_cancellation_and_lease_loss_propagate_without_discarding(self):
        for error in (asyncio.CancelledError(), LeaseLost("lost lease")):
            reservation = Reservation(TaskMessage("alarm.feishu", PAYLOAD).encode())
            handler = SimpleNamespace(handle_report_async=AsyncMock())
            context = worker_context(alarm_settings(), handler)
            service = SimpleNamespace(deliver=AsyncMock(side_effect=error))
            with (
                self.subTest(error=type(error)),
                self.assertNoLogs(level="ERROR"),
                self.assertRaises(type(error)),
            ):
                await AlarmWorker().execute(reservation, context, service)
            self.assertEqual(reservation.actions, [])
            handler.handle_report_async.assert_not_awaited()

    async def consume(
        self,
        response,
        *,
        attempt=1,
        payload=None,
        name="alarm.feishu",
        body=None,
    ):
        sent = []

        async def send(request):
            sent.append(json.loads(request.content))
            return response

        http = httpx.AsyncClient(transport=httpx.MockTransport(send))
        message = TaskMessage(
            name,
            PAYLOAD if payload is None else payload,
            task_id="a" * 32,
        )
        reservation = Reservation(
            message.encode() if body is None else body,
            attempts=attempt,
        )
        handler = project_host.exception_handler(
            Entry(
                "worker",
                report_externally=AlarmWorker.reports_failures_externally,
            )
        )
        self.report = AsyncMock(wraps=handler.handle_report_async)
        handler.handle_report_async = self.report

        @asynccontextmanager
        async def connection():
            yield object()

        queue = SimpleNamespace(
            connection=connection, reserve=AsyncMock(return_value=reservation)
        )
        consumer = AlarmWorker()
        context = worker_context(alarm_settings(), handler, queue=queue)
        with (
            patch("foundation.http.errors.log_exception"),
            patch("src.workers.alarm_worker.logging.exception") as failure_log,
            patch("foundation.http.outbound.httpx.AsyncClient", return_value=http),
        ):
            async with consumer.lifespan(context):
                await consumer.run_once(context)
        self.failure_log = failure_log
        self.report.assert_not_awaited()
        return reservation.actions, sent

    async def test_success_deletes_only_after_feishu_accepts(self):
        actions, sent = await self.consume(httpx.Response(200, json={"code": 0}))
        self.assertEqual(actions, ["delete"])
        self.report.assert_not_awaited()
        self.failure_log.assert_not_called()
        self.assertEqual(sent[0]["msg_type"], "interactive")
        card = sent[0]["card"]
        self.assertEqual(card["body"]["elements"][0], {"tag": "hr"})
        text = card["body"]["elements"][1]["content"]
        self.assertIn("**告警内容：** " + PAYLOAD["message"], text)
        self.assertIn(PAYLOAD["traceId"], text)

    async def test_rate_limit_is_logged_and_discarded_without_retry(self):
        for attempt, expected in [(1, ["delete"]), (3, ["delete"])]:
            with self.subTest(attempt=attempt):
                actions, sent = await self.consume(
                    httpx.Response(200, json={"code": 11232}), attempt=attempt
                )
                self.assertEqual(actions, expected)
                self.failure_log.assert_called_once()
                self.assertEqual(len(sent), 1)

    async def test_unknown_delivery_result_is_logged_and_discarded(self):
        actions, sent = await self.consume(httpx.Response(503))
        self.assertEqual(actions, ["delete"])
        self.failure_log.assert_called_once()
        self.assertEqual(len(sent), 1)

    async def test_invalid_payload_never_sends(self):
        for payload in ({}, PAYLOAD | {"alarm_id": "b" * 32}):
            with self.subTest(payload=payload):
                actions, sent = await self.consume(
                    httpx.Response(200, json={"code": 0}),
                    payload=payload,
                )
                self.assertEqual(actions, ["delete"])
                self.assertEqual(sent, [])
                self.failure_log.assert_called_once()

    async def test_invalid_envelope_and_unknown_task_are_logged_then_discarded(self):
        for options in ({"body": b"\xff"}, {"name": "unknown.task"}):
            with self.subTest(options=options):
                actions, sent = await self.consume(
                    httpx.Response(200, json={"code": 0}), **options
                )
                self.assertEqual(actions, ["delete"])
                self.assertEqual(sent, [])
                self.failure_log.assert_called_once()


class AlarmConfigurationTests(unittest.IsolatedAsyncioTestCase):
    async def test_default_webhook_is_required_before_consuming(self):
        for config in (
            settings(),
            settings(FEISHU_ALARM_DEVELOPER_WEBHOOK_URL="   "),
            settings(FEISHU_ALARM_BUSINESS_WEBHOOK_URL=WEBHOOK),
        ):
            with self.subTest(config=config):
                context = worker_context(config, create_exception_handler())
                with self.assertRaisesRegex(
                    ConfigurationError, "FEISHU_ALARM_DEVELOPER_WEBHOOK_URL: required"
                ):
                    await AlarmWorker().validate(context)

    async def test_invalid_default_webhook_is_rejected_without_http(self):
        for url in (
            "not-a-url",
            "http://example.invalid/hook",
            "https://example.invalid/hook",
        ):
            context = worker_context(
                settings(FEISHU_ALARM_DEVELOPER_WEBHOOK_URL=url),
                create_exception_handler(),
            )
            with (
                patch("foundation.http.outbound.httpx.AsyncClient") as http,
                self.assertRaises(ConfigurationError),
            ):
                await AlarmWorker().validate(context)
            http.assert_not_called()

    async def test_valid_default_needs_no_signing_secret_or_other_channel(self):
        context = worker_context(alarm_settings(), create_exception_handler())
        with patch("foundation.http.outbound.httpx.AsyncClient") as http:
            await AlarmWorker().validate(context)
        http.assert_not_called()

    def test_start_and_restart_reject_missing_webhook_before_process_or_queue(self):
        for action in ("start", "restart"):
            with (
                self.subTest(action=action),
                isolated_logging(),
                patch.object(entry_host, "configure_entry", return_value=settings()),
                patched_host(resources=tuple),
                patch(
                    "foundation.entry.worker.application.ManagedProcess"
                ) as process_type,
                patch(
                    "foundation.services.queue.beanstalk.BeanstalkQueue.connection"
                ) as stream,
                patch("foundation.http.errors.log_exception"),
            ):
                process = process_type.return_value
                process.control.side_effect = lambda: nullcontext()
                process.read_state.return_value = {
                    "identity": "fixture-owner",
                    "env_file": str(Path("fixture.env").resolve()),
                }
                self.assertEqual(cli.main(["worker", "alarm", action]), 2)
                process.stop.assert_not_called()
                process.running.assert_not_called()
                stream.assert_not_called()

    async def test_empty_poll_does_not_invoke_a_handler(self):
        class Consumer(AlarmWorker):
            @asynccontextmanager
            async def resources(self, context):
                yield {}

        client = object()
        reserve = AsyncMock(return_value=None)

        @asynccontextmanager
        async def connection():
            yield client

        instance = Consumer()
        context = worker_context(
            alarm_settings(),
            create_exception_handler(),
            queue=SimpleNamespace(connection=connection, reserve=reserve),
        )
        with patch.object(instance, "execute", new_callable=AsyncMock) as execute:
            async with instance.lifespan(context):
                await instance.run_once(context)
        reserve.assert_awaited_once_with(client)
        execute.assert_not_awaited()

    def test_file_ignores_process_environment_and_secrets_are_not_in_repr(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory, "selected.env")
            path.write_text(
                "BEANSTALKD_ALARM_HOST=127.0.0.1\nBEANSTALKD_ALARM_TUBE=alarm\n"
                "FEISHU_ALARM_DEVELOPER_WEBHOOK_URL=file-value\nFEISHU_ALARM_DEVELOPER_SIGNING_SECRET=${SECRET}\n"
            )
            with patch.dict(
                "os.environ",
                {
                    "FEISHU_ALARM_DEVELOPER_WEBHOOK_URL": WEBHOOK,
                    "FEISHU_ALARM_DEVELOPER_SIGNING_SECRET": "env-secret",
                    "SECRET": "host-secret",
                },
            ):
                config = load_project_settings(path).extension(
                    parse_feishu_alarm_channels
                )["developer"]
        self.assertEqual(config.webhook_url, "file-value")
        self.assertEqual(config.signing_secret, "${SECRET}")
        self.assertNotIn("file-value", repr(config))
        self.assertNotIn("${SECRET}", repr(config))

    async def test_alarm_worker_opens_only_queue_and_closes_http(self):
        http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(200, json={"code": 0})
            )
        )
        events = []
        reservation = Reservation(
            TaskMessage("alarm.feishu", PAYLOAD, task_id="a" * 32).encode()
        )

        @asynccontextmanager
        async def connection():
            events.append("connection")
            try:
                yield object()
            finally:
                events.append("disconnected")

        instance = AlarmWorker()
        self.assertEqual(AlarmWorker.required_profiles(), ((BEANSTALKD, "alarm"),))
        handler = project_host.exception_handler(
            Entry(
                "worker",
                report_externally=AlarmWorker.reports_failures_externally,
            )
        )
        self.assertIsNone(handler.report_alarm)
        selected = []
        context = worker_context(
            alarm_settings(),
            handler,
            queue=SimpleNamespace(
                connection=connection, reserve=AsyncMock(return_value=reservation)
            ),
            selected=selected,
        )
        with patch("foundation.http.outbound.httpx.AsyncClient", return_value=http):
            await instance.validate(context)
            async with instance.lifespan(context):
                await instance.run_once(context)
                self.assertEqual(reservation.actions, ["delete"])
        self.assertEqual(selected, ["alarm"])
        self.assertEqual(events, ["connection", "disconnected"])
        self.assertTrue(http.is_closed)

    async def test_missing_optional_channel_is_reported_and_discarded_at_execution(
        self,
    ):
        handler = SimpleNamespace(handle_report_async=AsyncMock())
        # 默认 developer 已通过预检；未配置的可选 business 渠道沿用丢弃策略。
        reservation = Reservation(
            TaskMessage("alarm.feishu", PAYLOAD | {"channel": "business"}).encode()
        )
        context = worker_context(alarm_settings(), handler)
        await AlarmWorker().validate(context)

        with (
            patch("foundation.http.outbound.httpx.AsyncClient") as http,
            self.assertLogs(level="ERROR") as logs,
        ):
            await AlarmWorker().execute(reservation, context, AlarmService())
        http.assert_not_called()
        handler.handle_report_async.assert_not_awaited()
        self.assertEqual(len(logs.records), 1)
        self.assertIsNotNone(logs.records[0].exc_info)
        self.assertEqual(reservation.actions, ["delete"])

    def test_consumer_waits_between_messages_to_limit_robot_requests(self):
        self.assertEqual(AlarmWorker.interval_seconds, 0.65)
