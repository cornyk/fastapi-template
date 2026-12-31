"""Alarm delivery through temporary tubes and mocked Feishu HTTP."""

import json
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

from foundation.core.logging.context import request_id
from foundation.core.resources.scope import open_scope
from foundation.entry.worker.base_worker import WorkerContext
from foundation.services.queue.beanstalk import BeanstalkQueue
from foundation.services.queue.messages import TaskMessage
from foundation.services.queue.provider import BEANSTALKD
from src.bootstrap.settings import (
    create_exception_handler,
    project_settings_from_mapping,
)
from src.utils.alarm_util import AlarmUtil
from src.workers.alarm_worker import AlarmWorker
from tests.foundation.support import requires, temporary_tube


@requires("beanstalkd")
class AlarmDeliveryIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.config = project_settings_from_mapping(
            {
                "APP_ENV": "test",
                **temporary_tube(self),
                **temporary_tube(self, name="ALARM"),
                "BEANSTALKD_RESERVE_TIMEOUT_SECONDS": "1",
                "BEANSTALKD_TTR_SECONDS": "3",
                "FEISHU_ALARM_BUSINESS_WEBHOOK_URL": (
                    "https://open.feishu.cn/open-apis/bot/v2/hook/business-fixture"
                ),
                "FEISHU_ALARM_DEVELOPER_WEBHOOK_URL": (
                    "https://open.feishu.cn/open-apis/bot/v2/hook/test-fixture"
                ),
            }
        )
        self.default_queue = BeanstalkQueue(self.config.profile(BEANSTALKD))
        # 告警生产者与 Worker 都按连接名读取同一配置；Tube 不来自代码常量。
        self.alarm_queue = BeanstalkQueue(self.config.profile(BEANSTALKD, "alarm"))
        # 保持连接，Tube 及其统计在消费者断开后仍然存在。
        self.monitor = await self.enterAsyncContext(self.alarm_queue.connection())

    async def assert_alarm_deleted(self):
        """告警只入队一次并已删除，没有重试、buried 或剩余任务。"""
        tube = self.config.profile(BEANSTALKD, "alarm").tube
        stats = await self.monitor._stats(f"stats-tube {tube}".encode())
        self.assertEqual((stats["total-jobs"], stats["cmd-delete"]), ("1", "1"))
        for state in ("ready", "reserved", "delayed", "buried"):
            self.assertEqual(stats[f"current-jobs-{state}"], "0", state)

    async def publish_error(self):
        alarms = AlarmUtil.from_settings(self.config, app_mode="web")
        handler = create_exception_handler(report_alarm=alarms.report)
        token = request_id.set("alarm-integration-request")
        try:
            try:
                raise OSError("fixture storage failure")
            except OSError as error:
                with self.assertLogs("app", level="ERROR") as logs:
                    await handler.handle_report_async(error, boundary="http")
        finally:
            request_id.reset(token)
        self.assertEqual(len(logs.records), 1)
        self.assertIn("system_error", logs.records[0].getMessage())

    async def consume_once(self, http_client):
        consumer = AlarmWorker()
        async with open_scope(
            self.config, required=AlarmWorker.required_profiles()
        ) as scope:
            context = WorkerContext(
                self.config,
                Path("fixture.env"),
                create_exception_handler(),
                scope.runtime,
                scope.overrides(),
            )
            await consumer.validate(context)
            with patch(
                "foundation.http.outbound.httpx.AsyncClient",
                return_value=http_client,
            ):
                async with consumer.lifespan(context):
                    await consumer.run_once(context)

    async def test_system_error_reaches_feishu_and_deletes_only_alarm_job(self):
        sentinel = TaskMessage("business.fixture", {"id": 7}, task_id="business-job")
        sentinel_id = await self.default_queue.publish(
            name=sentinel.name,
            payload=sentinel.payload,
            task_id=sentinel.task_id,
        )
        await self.publish_error()
        requests = []

        async def deliver(request):
            requests.append(request)
            return httpx.Response(200, json={"code": 0})

        client = httpx.AsyncClient(transport=httpx.MockTransport(deliver))
        await self.consume_once(client)

        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0].method, "POST")
        payload = json.loads(requests[0].content)
        self.assertEqual(payload["msg_type"], "interactive")
        card = payload["card"]
        self.assertEqual(card["body"]["elements"][0], {"tag": "hr"})
        text = card["body"]["elements"][1]["content"]
        self.assertIn("**项目环境：** test", text)
        self.assertNotIn("**渠道：**", text)
        self.assertIn("**运行模式：** web", text)
        self.assertIn("**追踪 ID：** alarm-integration-request", text)
        self.assertIn("OSError: fixture storage failure", text)
        self.assertIn("Traceback", text)
        await self.assert_alarm_deleted()
        async with self.default_queue.connection() as client:
            reserved = await self.default_queue.reserve(client)
            self.assertIsNotNone(reserved)
            self.assertEqual(reserved.job.id, sentinel_id)
            self.assertEqual(TaskMessage.decode(reserved.body), sentinel)
            self.assertEqual(await reserved.attempts(), 1)
            await reserved.delete()

    async def test_rate_limit_is_logged_and_deleted_without_retry(self):
        await self.publish_error()
        deliveries = []

        async def rate_limited(request):
            deliveries.append(json.loads(request.content))
            return httpx.Response(429, json={"code": 11232})

        client = httpx.AsyncClient(transport=httpx.MockTransport(rate_limited))
        with self.assertLogs(level="ERROR") as logs:
            await self.consume_once(client)
        failures = [
            record
            for record in logs.records
            if record.getMessage().startswith("Alarm delivery failed;")
        ]
        self.assertEqual(len(failures), 1)
        self.assertIsNotNone(failures[0].exc_info)
        self.assertEqual(len(deliveries), 1)
        await self.assert_alarm_deleted()

    async def test_manual_alarm_uses_same_consumer_and_is_acknowledged(self):
        result = await AlarmUtil.from_settings(self.config, app_mode="cli").send(
            message="Manual integration fixture", channel="business"
        )
        self.assertTrue(result[1])
        requests = []

        async def deliver(request):
            requests.append(json.loads(request.content))
            return httpx.Response(200, json={"code": 0})

        client = httpx.AsyncClient(transport=httpx.MockTransport(deliver))
        await self.consume_once(client)
        self.assertEqual(len(requests), 1)
        card = requests[0]["card"]
        text = card["body"]["elements"][1]["content"]
        self.assertTrue(text.endswith("**告警内容：** Manual integration fixture"))
        self.assertNotIn("**渠道：**", text)
        self.assertIn("**运行模式：** cli", text)
        self.assertIn("ERROR", card["header"]["title"]["content"])
        self.assertNotIn("Traceback", text)
        await self.assert_alarm_deleted()
