"""Queue consumers share resource ownership, dependency scopes and acknowledgment."""

import asyncio
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import Depends

from foundation.core.config.settings import ConfigurationError
from foundation.core.exceptions.business_error import BusinessError
from foundation.core.logging.context import request_id
from foundation.core.resources.bindings import get_runtime
from foundation.entry.worker.base_worker import WorkerContext, serve_worker
from foundation.services.database.provider import DATABASE
from foundation.services.queue.messages import TaskMessage
from foundation.services.queue.provider import BEANSTALKD
from foundation.services.queue.worker import QueueWorker
from tests.foundation.queue_fakes import Reservation
from tests.foundation.support import FixtureHandler, settings


class SampleWorker(QueueWorker):
    name = "sample"
    description = "Sample consumer"
    queue_name = "sample"

    async def execute(self, job, context):
        if job.message.name != "sample.execute":
            await context.exception_handler.handle_report_async(
                RuntimeError("Unknown task"), boundary="worker"
            )
            await job.bury()
        else:
            await job.delete()


class QueueWorkerFixture:
    """Fake queue and process context shared by the worker test cases."""

    def setUp(self):
        self.events = []
        self.reservation = Reservation(TaskMessage("sample.execute", {}).encode())
        self.queue = SimpleNamespace(
            connection=self.connection, reserve=AsyncMock(return_value=self.reservation)
        )
        self.selected = []
        self.runtime = SimpleNamespace(
            get=lambda provider, name="default": self.select_queue(name)
        )
        self.context = self.make_context()

    def make_context(self):
        """Mirror the runner: the process scope binds the runtime for every job."""

        async def provide_runtime():
            return self.runtime

        return WorkerContext(
            settings(
                BEANSTALKD_SAMPLE_HOST="queue.test", BEANSTALKD_SAMPLE_TUBE="sample"
            ),
            Path("fixture.env"),
            FixtureHandler(),
            self.runtime,
            {get_runtime: provide_runtime},
        )

    def select_queue(self, name="default"):
        self.selected.append(name)
        return self.queue

    @asynccontextmanager
    async def connection(self):
        self.events.append("connect")
        try:
            yield object()
        finally:
            self.events.append("disconnect")


class QueueWorkerTests(QueueWorkerFixture, unittest.IsolatedAsyncioTestCase):
    async def test_execute_injects_fresh_dependencies_and_owns_ack_order(self):
        dependencies = []
        owner = self

        async def resource(runtime=Depends(get_runtime)):
            owner.assertIs(runtime, owner.runtime)
            value = object()
            dependencies.append(value)
            try:
                yield value
            finally:
                owner.assertEqual(owner.reservation.actions, ["delete"])
                owner.events.append("dependency_close")

        class Consumer(SampleWorker):
            async def execute(self, job, context, dependency=Depends(resource)):
                owner.assertIs(dependency, dependencies[-1])
                owner.events.append("execute")
                await job.delete()

        consumer = Consumer()
        await consumer.validate(self.context)
        async with consumer.lifespan(self.context):
            for _ in range(2):
                self.reservation = Reservation(
                    TaskMessage("sample.execute", {}).encode()
                )
                self.queue.reserve.return_value = self.reservation
                await consumer.run_once(self.context)
                self.assertEqual(self.reservation.actions, ["delete"])
        self.assertIsNot(dependencies[0], dependencies[1])
        self.assertEqual(self.selected, ["sample"])
        self.assertEqual(
            self.events,
            [
                "connect",
                "execute",
                "dependency_close",
                "execute",
                "dependency_close",
                "disconnect",
            ],
        )

    def test_required_profiles_add_the_consumed_queue(self):
        class Consumer(SampleWorker):
            requires = ((DATABASE, "default"),)

        self.assertEqual(
            Consumer.required_profiles(),
            ((DATABASE, "default"), (BEANSTALKD, "sample")),
        )

    async def test_empty_poll_does_not_call_execute(self):
        consumer = SampleWorker()
        self.queue.reserve.return_value = None
        with patch.object(consumer, "execute", new_callable=AsyncMock) as execute:
            async with consumer.lifespan(self.context):
                await consumer.run_once(self.context)
        execute.assert_not_awaited()

    async def test_consumer_explicitly_buries_unknown_message(self):
        consumer = SampleWorker()
        self.reservation = Reservation(TaskMessage("other.execute", {}).encode())
        self.queue.reserve.return_value = self.reservation
        with self.assertLogs("app", level="ERROR"):
            async with consumer.lifespan(self.context):
                await consumer.run_once(self.context)
        self.assertEqual(self.reservation.actions, ["bury"])

    async def test_unhandled_business_error_and_cancel_never_acknowledge(self):
        class Consumer(SampleWorker):
            async def execute(self, job, context):
                raise self.failure

        for error in (BusinessError(-1003, "Rejected"), asyncio.CancelledError()):
            with self.subTest(error=type(error).__name__):
                consumer = Consumer()
                consumer.failure = error
                self.reservation.actions.clear()
                with self.assertRaises(type(error)):
                    async with consumer.lifespan(self.context):
                        await consumer.run_once(self.context)
                self.assertEqual(self.reservation.actions, [])
                self.assertEqual(self.events[-1], "disconnect")
                with self.assertRaises(RuntimeError):
                    await consumer.run_once(self.context)

    async def test_resource_setup_failure_does_not_connect_or_consume(self):
        class Consumer(SampleWorker):
            @asynccontextmanager
            async def resources(self, context):
                raise RuntimeError("fixture setup failed")
                yield {}

        with self.assertRaisesRegex(RuntimeError, "fixture setup failed"):
            async with Consumer().lifespan(self.context):
                self.fail("must not enter")
        self.assertEqual(self.events, [])
        self.queue.reserve.assert_not_awaited()

    async def test_invalid_declarations_are_rejected(self):
        class BadName(SampleWorker):
            queue_name = "Bad Name"

        with self.assertRaises(ConfigurationError):
            BadName.required_profiles()
        consumer = SampleWorker()
        consumer.execute = lambda message: None
        with self.assertRaises(ConfigurationError):
            await consumer.validate(self.context)

    async def test_optional_resources_bind_dependencies_and_host_override_wins(self):
        owner = self

        async def provider():
            raise AssertionError("missing binding")

        async def business_provider():
            return "business"

        async def host_provider():
            return "host"

        class Consumer(SampleWorker):
            @asynccontextmanager
            async def resources(self, context):
                try:
                    yield {provider: business_provider}
                finally:
                    owner.events.append("business_close")

            async def execute(self, job, context, value=Depends(provider)):
                owner.assertEqual(value, "host")
                await job.delete()

        consumer = Consumer()
        context = WorkerContext(
            self.context.settings,
            self.context.env_file,
            self.context.exception_handler,
            self.runtime,
            {**self.context.dependency_overrides, provider: host_provider},
        )
        await consumer.validate(context)
        async with consumer.lifespan(context):
            await consumer.run_once(context)
        self.assertEqual(self.events[-2:], ["disconnect", "business_close"])
        self.assertEqual(self.reservation.actions, ["delete"])

    async def test_dependency_cleanup_failure_cannot_ack_success(self):
        async def resource():
            yield object()
            raise RuntimeError("fixture cleanup failure")

        class Consumer(SampleWorker):
            async def execute(self, job, context, value=Depends(resource)):
                pass

        consumer = Consumer()
        with self.assertRaisesRegex(RuntimeError, "fixture cleanup failure"):
            async with consumer.lifespan(self.context):
                await consumer.run_once(self.context)
        self.assertEqual(self.reservation.actions, [])

    async def test_connection_setup_failure_releases_resources_and_allows_reentry(self):
        owner = self

        class Consumer(SampleWorker):
            @asynccontextmanager
            async def resources(self, context):
                owner.events.append("business_open")
                try:
                    yield {}
                finally:
                    owner.events.append("business_close")

        @asynccontextmanager
        async def failed_connection():
            raise OSError("fixture connection failed")
            yield

        consumer = Consumer()
        self.queue.connection = failed_connection
        with self.assertRaisesRegex(OSError, "fixture connection failed"):
            async with consumer.lifespan(self.context):
                self.fail("must not enter")
        self.assertEqual(self.events, ["business_open", "business_close"])
        self.queue.reserve.assert_not_awaited()
        self.queue.connection = self.connection
        async with consumer.lifespan(self.context):
            await consumer.run_once(self.context)
        self.assertEqual(self.reservation.actions, ["delete"])
        self.assertEqual(self.events[-2:], ["disconnect", "business_close"])

    async def test_cleanup_errors_preserve_cancel_and_never_acknowledge(self):
        original = asyncio.CancelledError("fixture cancelled")

        class Consumer(SampleWorker):
            @asynccontextmanager
            async def resources(self, context):
                try:
                    yield {}
                finally:
                    raise RuntimeError("business cleanup failed")

            async def execute(self, job, context):
                raise original

        @asynccontextmanager
        async def failed_cleanup():
            try:
                yield object()
            finally:
                raise RuntimeError("connection cleanup failed")

        self.queue.connection = failed_cleanup
        consumer = Consumer()
        with self.assertRaises(asyncio.CancelledError) as caught:
            async with consumer.lifespan(self.context):
                await consumer.run_once(self.context)
        self.assertIs(caught.exception, original)
        notes = "\n".join(original.__notes__)
        self.assertIn("business cleanup failed", notes)
        self.assertIn("connection cleanup failed", notes)
        self.assertEqual(self.reservation.actions, [])

    async def test_graceful_stop_drains_execute_and_does_not_reserve_again(self):
        entered, release, stop = asyncio.Event(), asyncio.Event(), asyncio.Event()

        class Consumer(SampleWorker):
            async def execute(self, job, context):
                entered.set()
                await release.wait()
                await job.delete()

        task = asyncio.create_task(serve_worker(Consumer(), self.context, stop))
        try:
            async with asyncio.timeout(3):
                await entered.wait()
            stop.set()
            self.assertFalse(task.done())
            self.assertEqual(self.reservation.actions, [])
            release.set()
            async with asyncio.timeout(3):
                await task
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.queue.reserve.assert_awaited_once()
        self.assertEqual(self.reservation.actions, ["delete"])
        self.assertEqual(self.events[-1], "disconnect")


class ConcurrentQueueWorkerTests(QueueWorkerFixture, unittest.IsolatedAsyncioTestCase):
    """Several loops share one worker without delaying or losing each other's jobs."""

    def setUp(self):
        super().setUp()
        self.jobs: asyncio.Queue[Reservation] = asyncio.Queue()
        self.idle = asyncio.Event()

    def feed(self, count):
        jobs = [
            Reservation(TaskMessage("sample.execute", {}, task_id=f"job-{i}").encode())
            for i in range(count)
        ]
        for job in jobs:
            self.jobs.put_nowait(job)
        self.clients = []

        async def reserve(client):
            self.clients.append(client)
            try:
                return self.jobs.get_nowait()
            except asyncio.QueueEmpty:
                self.idle.set()
                await asyncio.sleep(0.01)
                return None

        self.queue.reserve = reserve
        return jobs

    async def serve(self, worker, stop):
        async with asyncio.timeout(5):
            await serve_worker(worker, self.context, stop)

    async def test_slow_job_does_not_hold_back_others_and_limit_is_kept(self):
        jobs, stop = self.feed(7), asyncio.Event()
        release = asyncio.Event()
        active: set[str] = set()
        peak, correlated = 0, []

        class Consumer(SampleWorker):
            concurrency = 3

            async def execute(self, job, context):
                nonlocal peak
                task_id = job.message.task_id
                active.add(task_id)
                peak = max(peak, len(active))
                if task_id == "job-0":
                    await release.wait()
                else:
                    await asyncio.sleep(0.01)
                correlated.append(request_id.get() == task_id)
                active.remove(task_id)
                await job.delete()

        serving = asyncio.create_task(self.serve(Consumer(), stop))
        async with asyncio.timeout(5):
            await self.idle.wait()
        # Every other job finished while the first one was still running.
        self.assertEqual([job.actions for job in jobs[1:]], [["delete"]] * 6)
        self.assertEqual(jobs[0].actions, [])
        stop.set()
        await asyncio.sleep(0.05)
        self.assertFalse(serving.done())
        release.set()
        await serving
        self.assertEqual(jobs[0].actions, ["delete"])
        self.assertEqual(peak, 3)
        self.assertTrue(all(correlated))
        self.assertEqual(self.events.count("connect"), 3)
        self.assertEqual(self.events.count("disconnect"), 3)

    async def test_failure_drains_active_jobs_then_propagates(self):
        jobs, stop = self.feed(9), asyncio.Event()
        both = asyncio.Barrier(2)

        class Consumer(SampleWorker):
            concurrency = 2

            async def execute(self, job, context):
                await both.wait()
                if job.message.task_id == "job-0":
                    raise RuntimeError("first failure")
                await asyncio.sleep(0.05)
                await job.delete()

        with self.assertRaisesRegex(RuntimeError, "first failure"):
            await self.serve(Consumer(), stop)
        # The other active job was completed, and no loop reserved another one.
        self.assertEqual(jobs[0].actions, [])
        self.assertEqual(jobs[1].actions, ["delete"])
        self.assertEqual(self.jobs.qsize(), 7)
        self.assertEqual(self.events.count("disconnect"), 2)

    async def test_later_failures_are_reported_not_lost(self):
        self.feed(2)
        reported = []
        both = asyncio.Barrier(2)

        async def report(error, *, boundary):
            reported.append((str(error), boundary))

        class Consumer(SampleWorker):
            concurrency = 2

            async def execute(self, job, context):
                await both.wait()
                if job.message.task_id == "job-1":
                    await asyncio.sleep(0.02)
                raise RuntimeError(job.message.task_id)

        with (
            patch.object(self.context.exception_handler, "handle_report_async", report),
            self.assertRaisesRegex(RuntimeError, "job-0"),
        ):
            await self.serve(Consumer(), asyncio.Event())
        self.assertEqual(reported, [("job-1", "worker")])

    async def test_cancellation_unwinds_every_job_before_connections_close(self):
        jobs = self.feed(2)
        started = asyncio.Barrier(3)
        owner = self

        class Consumer(SampleWorker):
            concurrency = 2

            async def execute(self, job, context):
                try:
                    await started.wait()
                    await asyncio.sleep(60)
                finally:
                    owner.events.append("unwound")

        serving = asyncio.create_task(self.serve(Consumer(), asyncio.Event()))
        async with asyncio.timeout(5):
            await started.wait()
        serving.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await serving
        self.assertEqual([job.actions for job in jobs], [[], []])
        self.assertEqual(
            self.events[-4:], ["unwound", "unwound", "disconnect", "disconnect"]
        )

    async def test_partial_connection_failure_closes_the_opened_ones(self):
        attempts = 0
        opened = self.connection

        @asynccontextmanager
        async def second_fails():
            nonlocal attempts
            attempts += 1
            if attempts == 2:
                raise OSError("second connection failed")
            async with opened() as client:
                yield client

        class Consumer(SampleWorker):
            concurrency = 3

        self.queue.connection = second_fails
        with self.assertRaisesRegex(OSError, "second connection failed"):
            async with Consumer().lifespan(self.context):
                self.fail("must not enter")
        self.assertEqual(self.events, ["connect", "disconnect"])
