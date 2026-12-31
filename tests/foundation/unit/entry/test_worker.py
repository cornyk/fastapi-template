"""Async worker execution, retry, cancellation and consumer ownership contracts."""

import asyncio
import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

from foundation.core.exceptions.server_error import ServerError
from foundation.services.queue.beanstalk import ReservedJob
from foundation.services.queue.messages import TaskMessage
from foundation.services.queue.protocol import BeanstalkClient, Job
from tests.foundation.queue_fakes import Reservation, process_with_policy
from tests.foundation.support import FixtureHandler


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    def message(self, name="demo"):
        return TaskMessage(name, {"id": 4}, task_id="t1").encode()

    async def test_success_acknowledges_after_awaited_handler(self):
        reservation = Reservation(self.message())
        called = []

        async def handler(runtime, message):
            await asyncio.sleep(0)
            self.assertEqual(reservation.actions, [])
            called.append(message.payload["id"])

        await process_with_policy(
            None,
            reservation,
            {"demo": handler},
            max_attempts=3,
            retry_delay=10,
            exception_handler=FixtureHandler(),
        )
        self.assertEqual(called, [4])
        self.assertEqual(reservation.actions, ["delete"])

    async def test_failure_releases_then_buries_at_retry_limit(self):
        async def fail(*_):
            raise ServerError(-1005, "private-password")

        for attempt, expected in [(1, [("release", 10)]), (3, ["bury"])]:
            with self.subTest(attempt=attempt):
                reservation = Reservation(self.message(), attempt)
                with self.assertLogs("app", level="WARNING") as logs:
                    await process_with_policy(
                        None,
                        reservation,
                        {"demo": fail},
                        max_attempts=3,
                        retry_delay=10,
                        exception_handler=FixtureHandler(),
                        retryable_codes=frozenset({-1005}),
                    )
                self.assertEqual(reservation.actions, expected)
                self.assertNotIn("private-password", "\n".join(logs.output))

    async def test_invalid_unknown_tasks_buried(self):
        for body in ["invalid", b"\xff\xfe\xff", self.message("unknown")]:
            reservation = Reservation(body)
            with self.assertLogs("app", level="WARNING"):
                await process_with_policy(
                    None,
                    reservation,
                    {},
                    max_attempts=3,
                    retry_delay=10,
                    exception_handler=FixtureHandler(),
                )
            self.assertEqual(reservation.actions, ["bury"])

    async def test_ack_failure_does_not_trigger_second_ack(self):
        reservation = Reservation(self.message())

        async def fail_delete():
            reservation.actions.append("delete-attempt")
            raise OSError("connection lost")

        async def handler(runtime, message):
            self.assertEqual(reservation.actions, [])

        reservation.delete = fail_delete
        with self.assertRaises(OSError) as caught:
            await process_with_policy(
                None,
                reservation,
                {"demo": handler},
                max_attempts=3,
                retry_delay=10,
                exception_handler=FixtureHandler(),
            )
        self.assertEqual(reservation.actions, ["delete-attempt"])

        self.assertIn(
            "task_id=t1", "\n".join(getattr(caught.exception, "__notes__", ()))
        )

    async def test_invalid_and_unknown_reporting_keeps_the_lease_alive(self):
        for body in (b"invalid", self.message("unknown").encode()):
            with self.subTest(body=body):
                renewed = asyncio.Event()
                client = AsyncMock(spec=BeanstalkClient)

                async def touch(_, client=client, renewed=renewed):
                    if client.touch.await_count > 1:
                        renewed.set()

                async def report(*args, renewed=renewed, **kwargs):
                    await asyncio.wait_for(renewed.wait(), 2)

                client.touch.side_effect = touch
                policy = FixtureHandler()
                policy.handle_report_async = report
                await process_with_policy(
                    None,
                    ReservedJob(client, Job(1, body), ttr=1),
                    {},
                    max_attempts=3,
                    retry_delay=10,
                    exception_handler=policy,
                )
                client.bury.assert_awaited_once()

    async def test_cancel_propagates_without_ack_and_closes_consumer(self):
        started = asyncio.Event()
        closed = asyncio.Event()
        reservation = Reservation(self.message())

        async def handler(*_):
            started.set()
            await asyncio.Event().wait()

        @asynccontextmanager
        async def connection():
            try:
                yield object()
            finally:
                closed.set()

        queue = SimpleNamespace(
            connection=connection, reserve=AsyncMock(return_value=reservation)
        )

        async def consume():
            async with queue.connection() as client:
                await process_with_policy(
                    None,
                    await queue.reserve(client),
                    {"demo": handler},
                    exception_handler=FixtureHandler(),
                    max_attempts=3,
                    retry_delay=10,
                )

        task = asyncio.create_task(consume())
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(closed.is_set())
        self.assertEqual(reservation.actions, [])
