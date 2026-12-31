"""Task execution owns correlation without leaking it across jobs or callers."""

import asyncio
import unittest

from foundation.core.logging.context import request_id
from foundation.services.queue.messages import TaskMessage
from tests.foundation.queue_fakes import Reservation, process_with_policy
from tests.foundation.support import FixtureHandler


class WorkerContextTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        token = request_id.set("caller-context")
        self.addCleanup(request_id.reset, token)

    def job(self, task_id="job-001", name="demo"):
        return Reservation(TaskMessage(name, {}, task_id=task_id).encode())

    async def execute(self, job, handler):
        await process_with_policy(
            None,
            job,
            {"demo": handler},
            max_attempts=3,
            retry_delay=1,
            exception_handler=FixtureHandler(),
        )

    async def test_handler_and_ack_share_task_context_and_restore_caller(self):
        observed = []
        job = self.job()

        async def handler(*_):
            observed.append(request_id.get())

        delete = job.delete

        async def acknowledge():
            observed.append(request_id.get())
            await delete()

        job.delete = acknowledge
        await self.execute(job, handler)
        self.assertEqual(observed, ["job-001", "job-001"])
        self.assertEqual(request_id.get(), "caller-context")

    async def test_failed_handler_logs_task_context_and_restores_caller(self):
        async def fail(*_):
            raise ValueError("test failure")

        job = self.job()
        with self.assertLogs("app", level="ERROR") as logs:
            await self.execute(job, fail)
        self.assertEqual(logs.records[0].request_id, "job-001")
        self.assertEqual(job.actions, ["bury"])
        self.assertEqual(request_id.get(), "caller-context")

    async def test_ack_failure_restores_caller(self):
        observed = []
        job = self.job()

        async def handler(*_):
            observed.append(request_id.get())

        async def failed_ack():
            raise OSError("test transport failure")

        job.delete = failed_ack
        with self.assertRaises(OSError):
            await self.execute(job, handler)
        self.assertEqual(observed, ["job-001"])
        self.assertEqual(request_id.get(), "caller-context")

    async def test_cancel_restores_context_inside_cancelled_task(self):
        started = asyncio.Event()
        observed = []
        job = self.job()

        async def handler(*_):
            observed.append(request_id.get())
            started.set()
            await asyncio.Event().wait()

        async def run():
            try:
                await self.execute(job, handler)
            finally:
                observed.append(request_id.get())

        task = asyncio.create_task(run())
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(observed, ["job-001", "caller-context"])
        self.assertEqual(job.actions, [])

    async def test_concurrent_jobs_have_isolated_contexts(self):
        arrived = 0
        ready = asyncio.Event()
        observed = {}

        async def handler(runtime, message):
            nonlocal arrived
            arrived += 1
            if arrived == 2:
                ready.set()
            await asyncio.wait_for(ready.wait(), 1)
            observed[message.task_id] = request_id.get()

        await asyncio.gather(
            self.execute(self.job("job-a"), handler),
            self.execute(self.job("job-b"), handler),
        )
        self.assertEqual(observed, {"job-a": "job-a", "job-b": "job-b"})
        self.assertEqual(request_id.get(), "caller-context")
