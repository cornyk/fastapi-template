"""Opt-in native async queue checks using a disposable Beanstalkd container."""

import asyncio
import os
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from foundation.entry.worker.base_worker import WorkerContext, serve_worker
from foundation.services.queue.beanstalk import BeanstalkQueue
from foundation.services.queue.messages import TaskMessage
from foundation.services.queue.protocol import ProtocolError
from foundation.services.queue.provider import BEANSTALKD
from foundation.services.queue.worker import QueueWorker
from tests.foundation.queue_fakes import process_with_policy
from tests.foundation.support import (
    FixtureHandler,
    settings,
    start_disposable_beanstalkd,
)


@unittest.skipUnless(
    os.environ.get("RUN_QUEUE_INTEGRATION") == "1",
    "Set RUN_QUEUE_INTEGRATION=1 to launch disposable Beanstalkd",
)
class QueueIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        port = await start_disposable_beanstalkd(self)
        self.config = settings(
            BEANSTALKD_DEFAULT_PORT=str(port),
            BEANSTALKD_DEFAULT_TUBE="async-contract",
            BEANSTALKD_RESERVE_TIMEOUT_SECONDS="1",
            BEANSTALKD_TTR_SECONDS="3",
        )
        self.queue = BeanstalkQueue(self.config.profile(BEANSTALKD))
        async with asyncio.timeout(5):
            while True:
                try:
                    self.assertTrue(await self.queue.ping())
                    break
                except OSError:
                    await asyncio.sleep(0.02)

    async def test_binary_round_trip_release_attempts_bury_and_delete(self):
        body = TaskMessage(
            "demo", {"text": "文本\r\n\x00", "tenant_id": "tenant-a"}, task_id="job-1"
        )
        identifier = await self.queue.publish(
            name=body.name,
            payload=body.payload,
            task_id=body.task_id,
        )
        async with self.queue.connection() as client:
            reserved = await self.queue.reserve(client)
            self.assertEqual(reserved.job.id, identifier)
            self.assertEqual(TaskMessage.decode(reserved.body), body)
            self.assertEqual(await reserved.attempts(), 1)
            await reserved.release(0)
            reserved = await self.queue.reserve(client)
            self.assertEqual(await reserved.attempts(), 2)
            await reserved.bury()
            self.assertEqual((await client.stats_job(reserved.job))["state"], "buried")
            await client.delete(reserved.job)
            self.assertIsNone(await self.queue.reserve(client))

    async def test_smaller_priority_is_reserved_first_then_arrival_order(self):
        for name, priority in (
            ("bulk-1", 1048576),
            ("normal-1", 65536),
            ("bulk-2", 1048576),
            ("urgent", 1024),
            ("normal-2", 65536),
        ):
            await self.queue.publish(name=name, payload={}, priority=priority)
        order = []
        async with self.queue.connection() as client:
            for _ in range(5):
                reserved = await self.queue.reserve(client)
                order.append(reserved.message.name)
                await reserved.delete()
        self.assertEqual(order, ["urgent", "normal-1", "normal-2", "bulk-1", "bulk-2"])

    async def test_concurrent_worker_shares_the_tube_and_keeps_every_lease(self):
        for index in range(12):
            await self.queue.publish(name="job", payload={"index": index})
        stop, done, starts = asyncio.Event(), [], []
        active = peak = 0

        class Consumer(QueueWorker):
            name = "sample"
            description = "Sample consumer"
            concurrency = 4

            async def execute(self, job, context):
                nonlocal active, peak
                index = job.message.payload["index"]
                starts.append(index)
                active += 1
                peak = max(peak, active)
                # The first job outlives its 3-second TTR while others wait in reserve.
                await asyncio.sleep(3.5 if index == 0 else 0.05)
                active -= 1
                await job.delete()
                done.append(index)
                if len(done) == 12:
                    stop.set()

        context = WorkerContext(
            self.config,
            Path("fixture.env"),
            FixtureHandler(),
            SimpleNamespace(get=lambda provider, name="default": self.queue),
        )
        async with asyncio.timeout(20):
            await serve_worker(Consumer(), context, stop)
        self.assertEqual(sorted(done), list(range(12)))
        self.assertEqual(sorted(starts), list(range(12)))
        self.assertEqual((peak, done[-1]), (4, 0))
        async with self.queue.connection() as client:
            self.assertIsNone(await self.queue.reserve(client))

    async def test_long_handler_renews_lease_and_owns_single_event_loop(self):
        await self.queue.publish(name="long", payload={})
        loop = asyncio.get_running_loop()
        completed = []

        async def handler(runtime, message):
            self.assertIs(asyncio.get_running_loop(), loop)
            # Exceed TTR intentionally to verify actual broker lease renewal.
            await asyncio.sleep(3.5)
            completed.append(message.name)

        async with self.queue.connection() as client:
            reservation = await self.queue.reserve(client)
            await process_with_policy(
                SimpleNamespace(queue=self.queue, settings=self.config),
                reservation,
                {"long": handler},
                exception_handler=FixtureHandler(),
                # 重试策略由消费者自行声明，不再来自全局配置。
                max_attempts=3,
                retry_delay=30,
            )
        self.assertEqual(completed, ["long"])
        async with self.queue.connection() as client:
            self.assertIsNone(await self.queue.reserve(client))

    async def test_default_and_named_tubes_are_isolated(self):
        other = BeanstalkQueue(replace(self.config.profile(BEANSTALKD), tube="default"))
        await other.publish(name="other", payload={})
        async with self.queue.connection() as client:
            self.assertIsNone(await self.queue.reserve(client))
        async with other.connection() as client:
            reserved = await other.reserve(client)
            self.assertEqual(TaskMessage.decode(reserved.body).name, "other")
            await reserved.delete()

    async def test_expiry_during_reservation_setup_does_not_execute_handler(self):
        async with self.queue.connection() as first, self.queue.connection() as second:
            message = TaskMessage("demo", {}, task_id="expired-before-execution")
            identifier = await first.put(message.encode().encode(), delay=0, ttr=1)
            stats_job = first.stats_job
            replacement = None

            async def delayed_stats(job):
                nonlocal replacement
                stats = await stats_job(job)
                # Wait for actual lease expiry and transfer, without a timing sleep.
                replacement = await second.reserve(timeout=2)
                self.assertIsNotNone(replacement)
                self.assertEqual(replacement.id, identifier)
                return stats

            with patch.object(first, "stats_job", delayed_stats):
                reservation = await self.queue.reserve(first)
            effects = []

            async def handler(runtime, task):
                effects.append(task.task_id)

            with self.assertRaises(ProtocolError):
                await process_with_policy(
                    None,
                    reservation,
                    {"demo": handler},
                    exception_handler=FixtureHandler(),
                    max_attempts=3,
                    retry_delay=1,
                )
            self.assertEqual(effects, [])
            self.assertEqual((await second.stats_job(replacement))["state"], "reserved")
            await second.delete(replacement)
