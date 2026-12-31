"""Consumers own broker actions; the executor only protects their execution scope."""

import asyncio
import unittest
from unittest.mock import AsyncMock

from fastapi import Depends

from foundation.services.queue.beanstalk import LeaseLost, ReservedJob
from foundation.services.queue.executor import process_job
from foundation.services.queue.messages import TaskMessage
from foundation.services.queue.protocol import BeanstalkClient, Job


class ExplicitQueueActionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = AsyncMock(spec=BeanstalkClient)
        self.client.stats_job.return_value = {"reserves": "2"}
        self.job = ReservedJob(
            self.client, Job(42, TaskMessage("demo", {}).encode().encode()), ttr=30
        )

    async def test_execute_selects_each_native_action_without_framework_ack(self):
        for action in ("delete", "release", "bury"):
            with self.subTest(action=action):
                self.setUp()

                async def execute(job, action):
                    self.assertIs(job, self.job)
                    self.assertEqual(await job.attempts(), 2)
                    if action == "release":
                        await job.release(delay=17)
                    else:
                        await getattr(job, action)()

                await process_job(self.job, execute, action)
                for name in ("delete", "release", "bury"):
                    self.assertEqual(
                        getattr(self.client, name).await_count, name == action
                    )
                if action == "release":
                    self.client.release.assert_awaited_once_with(self.job.job, delay=17)

    async def test_return_without_action_fails_without_deleting(self):
        async def execute(job):
            pass

        with self.assertRaisesRegex(RuntimeError, "without.*action"):
            await process_job(self.job, execute)
        self.client.delete.assert_not_awaited()
        self.client.release.assert_not_awaited()
        self.client.bury.assert_not_awaited()

    async def test_unhandled_error_or_cancel_has_no_automatic_action(self):
        for error in (ValueError("fixture"), asyncio.CancelledError()):
            with self.subTest(error=type(error).__name__):
                self.setUp()

                async def execute(job, error):
                    raise error

                with self.assertRaises(type(error)) as caught:
                    await process_job(self.job, execute, error)
                self.assertIs(caught.exception, error)
                self.client.delete.assert_not_awaited()
                self.client.release.assert_not_awaited()
                self.client.bury.assert_not_awaited()

    async def test_failed_ack_cannot_be_followed_by_another_action(self):
        failure = OSError("uncertain delete")
        self.client.delete.side_effect = failure

        async def execute(job):
            await job.delete()

        with self.assertRaises(OSError) as caught:
            await process_job(self.job, execute)
        self.assertIs(caught.exception, failure)
        with self.assertRaises(LeaseLost):
            await self.job.release(delay=0)
        self.client.delete.assert_awaited_once()
        self.client.release.assert_not_awaited()
        self.client.bury.assert_not_awaited()

    async def test_cleanup_failure_after_explicit_ack_does_not_ack_again(self):
        async def resource():
            yield object()
            raise RuntimeError("cleanup failed")

        async def execute(job, value=Depends(resource)):
            await job.delete()

        with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
            await process_job(self.job, execute)
        self.client.delete.assert_awaited_once()
        self.client.release.assert_not_awaited()
        self.client.bury.assert_not_awaited()

    async def test_invalid_envelope_can_be_explicitly_discarded(self):
        self.job = ReservedJob(self.client, Job(42, b"not-json"), ttr=30)

        async def execute(job):
            self.assertEqual(job.body, b"not-json")
            await job.delete()

        await process_job(self.job, execute)
        self.client.delete.assert_awaited_once()

    async def test_second_terminal_action_is_rejected(self):
        async def execute(job):
            await job.bury()
            await job.delete()

        with self.assertRaises(LeaseLost):
            await process_job(self.job, execute)
        self.client.bury.assert_awaited_once()
        self.client.delete.assert_not_awaited()
