"""System alarms are bounded, scoped to their configured queue and independent of the failure."""

import asyncio
import unittest
from dataclasses import replace
from unittest.mock import AsyncMock, patch

from foundation.core.exceptions.business_error import BusinessError
from foundation.core.logging.context import request_id
from foundation.services.queue.beanstalk import BeanstalkQueue
from foundation.services.queue.protocol import BeanstalkClient
from foundation.services.queue.provider import BEANSTALKD
from src.bootstrap.settings import create_exception_handler
from src.utils.alarm_util import AlarmUtil
from tests.support import settings


class AlarmReportingTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_publish_does_not_wait_for_slow_connection_close(self):
        entered = asyncio.Event()
        closing = asyncio.Event()
        client = AsyncMock(spec=BeanstalkClient)

        async def put(*args, **kwargs):
            entered.set()
            await asyncio.Event().wait()

        async def close():
            closing.set()
            await asyncio.Event().wait()

        client.put.side_effect = put
        client.close.side_effect = close
        queue = BeanstalkQueue(
            settings().profile(BEANSTALKD), connector=AsyncMock(return_value=client)
        )
        reporter = AlarmUtil(queue, environment="test", hostname="fixture")
        task = asyncio.create_task(reporter.send(message=ValueError("failure")))
        waiter = asyncio.create_task(closing.wait())
        try:
            await asyncio.wait_for(entered.wait(), 1)
            task.cancel()
            # Either cleanup started waiting (the bug), or cancellation finished.
            done, _ = await asyncio.wait(
                {task, waiter}, timeout=1, return_when=asyncio.FIRST_COMPLETED
            )
            self.assertIn(task, done, "Cancelled publication waited for slow cleanup")
            with self.assertRaises(asyncio.CancelledError):
                await task
            client.abort.assert_called_once()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)

    async def test_publish_deadline_includes_cancelled_connection_cleanup(self):
        closing = asyncio.Event()
        client = AsyncMock(spec=BeanstalkClient)

        async def stalled(*args, **kwargs):
            await asyncio.Event().wait()

        async def close():
            closing.set()
            await asyncio.Event().wait()

        client.put.side_effect = stalled
        client.close.side_effect = close
        queue = BeanstalkQueue(
            settings().profile(BEANSTALKD), connector=AsyncMock(return_value=client)
        )
        with (
            patch("src.utils.alarm_util.ALARM_ENQUEUE_TIMEOUT_SECONDS", 0.01),
            self.assertLogs("app", level="ERROR") as logs,
        ):
            # 预算在创建时由项目策略读取。
            reporter = AlarmUtil(queue, environment="test", hostname="fixture")
            task = asyncio.create_task(reporter.send(message=ValueError("failure")))
            waiter = asyncio.create_task(closing.wait())
            try:
                done, _ = await asyncio.wait(
                    {task, waiter}, timeout=1, return_when=asyncio.FIRST_COMPLETED
                )
                self.assertIn(task, done, "Deadline started a second cleanup budget")
                await task
                client.abort.assert_called_once()
            finally:
                task.cancel()
                waiter.cancel()
                await asyncio.gather(task, waiter, return_exceptions=True)
        self.assertEqual(len(logs.records), 1)
        self.assertIn("alarm_enqueue_failed", logs.records[0].getMessage())

    async def test_process_limits_concurrent_publishes_to_four(self):
        entered = asyncio.Event()
        release = asyncio.Event()
        active = 0
        maximum = 0

        async def publish(**fields):
            nonlocal active, maximum
            active += 1
            maximum = max(maximum, active)
            if active == 4:
                entered.set()
            try:
                await release.wait()
            finally:
                active -= 1

        queue = AsyncMock()
        queue.publish.side_effect = publish
        reporter = AlarmUtil(queue, environment="test", hostname="fixture")
        tasks = [
            asyncio.create_task(reporter.send(message=ValueError("failure")))
            for _ in range(5)
        ]
        try:
            await asyncio.wait_for(entered.wait(), 1)
            self.assertEqual(active, 4)
        finally:
            release.set()
            await asyncio.gather(*tasks)
        self.assertEqual(maximum, 4)
        self.assertEqual(queue.publish.await_count, 5)

    async def test_system_failure_is_logged_then_enqueued_with_correlation(self):
        queue = AsyncMock()
        reporter = AlarmUtil(queue, environment="test", hostname="fixture-host")
        handler = create_exception_handler(report_alarm=reporter.report)
        token = request_id.set("request-fixture")
        try:
            try:
                raise OSError("storage unavailable")
            except OSError as error:
                with self.assertLogs("app", level="ERROR") as logs:
                    await handler.handle_report_async(error, boundary="http")
        finally:
            request_id.reset(token)
        self.assertEqual(len(logs.records), 1)
        task = queue.publish.call_args.kwargs
        self.assertEqual(task["name"], "alarm.feishu")
        event = task["payload"]
        self.assertRegex(task["task_id"], r"^[a-f0-9]{32}$")
        self.assertEqual(event["env"], "test")
        self.assertEqual(event["traceId"], "request-fixture")
        self.assertEqual(event["serverName"], "fixture-host")
        self.assertIn("storage unavailable", event["message"])

    async def test_business_and_excluded_errors_never_enqueue(self):
        queue = AsyncMock()
        reporter = AlarmUtil(queue, environment="development", hostname="fixture")
        handler = create_exception_handler(report_alarm=reporter.report)
        with self.assertLogs("app", level="ERROR"):
            await handler.handle_report_async(
                BusinessError(-1003, "Conflict"), boundary="cli"
            )
        handler.dont_report = (ValueError,)
        with self.assertNoLogs("app", level="ERROR"):
            await handler.handle_report_async(ValueError("excluded"), boundary="http")
        queue.publish.assert_not_awaited()

    async def test_enqueue_failure_does_not_replace_or_recursively_report(self):
        queue = AsyncMock()
        queue.publish.side_effect = OSError("broker unavailable")
        reporter = AlarmUtil(queue, environment="production", hostname="fixture")
        handler = create_exception_handler(report_alarm=reporter.report)
        error = ValueError("original failure")
        with self.assertLogs("app", level="ERROR") as logs:
            await handler.handle_report_async(error, boundary="worker")
        self.assertEqual(queue.publish.await_count, 1)
        self.assertEqual(len(logs.records), 2)
        self.assertIn("alarm_enqueue_failed", logs.records[1].getMessage())
        self.assertEqual(str(error), "original failure")

    async def test_enqueue_cancellation_propagates(self):
        ready = asyncio.Event()

        async def publish(**fields):
            ready.set()
            await asyncio.Event().wait()

        queue = AsyncMock()
        queue.publish.side_effect = publish
        reporter = AlarmUtil(queue, environment="test", hostname="fixture")
        task = asyncio.create_task(reporter.send(message=ValueError("failure")))
        await asyncio.wait_for(ready.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(queue.publish.await_count, 1)

    async def test_snapshot_bounds_and_factory_selects_alarm_connection(self):
        queue = AsyncMock()
        reporter = AlarmUtil(queue, environment="staging", hostname="fixture")
        await reporter.send(message=ValueError("x" * 20000))
        event = queue.publish.call_args.kwargs["payload"]
        self.assertLessEqual(len(event["message"]), 6000)
        self.assertIn("[truncated]", event["message"])
        for environment in ("development", "test", "staging", "production"):
            with (
                self.subTest(environment=environment),
                patch("src.utils.alarm_util.BeanstalkQueue") as queue_type,
            ):
                config = settings(BEANSTALKD_ALARM_TUBE="alarm-fixture")
                AlarmUtil.from_settings(
                    replace(config, app_env=environment), app_mode="cli"
                )
                self.assertEqual(queue_type.call_args.args[0].tube, "alarm-fixture")
                self.assertEqual(config.profile(BEANSTALKD).tube, "default")
