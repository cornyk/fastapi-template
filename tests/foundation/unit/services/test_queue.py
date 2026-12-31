"""Async queue transport and reservation contracts against a local protocol peer."""

import asyncio
import json
import unittest
from contextlib import asynccontextmanager
from dataclasses import replace
from unittest.mock import AsyncMock, Mock, patch

from foundation.services.queue.beanstalk import BeanstalkQueue, LeaseLost, ReservedJob
from foundation.services.queue.messages import InvalidMessage, TaskMessage
from foundation.services.queue.protocol import (
    DEFAULT_PRIORITY,
    BeanstalkClient,
    Job,
    JobBuried,
    JobTooBig,
    ProtocolError,
)
from foundation.services.queue.provider import BEANSTALKD
from tests.foundation.support import settings


class MessageTests(unittest.TestCase):
    def test_envelope_preserves_identity_site_and_payload(self):
        message = TaskMessage(
            "document.index",
            {"document_id": 42, "tenant_id": "uk"},
            task_id="request-123",
        )
        self.assertEqual(
            set(json.loads(message.encode())), {"version", "name", "task_id", "payload"}
        )
        self.assertEqual(TaskMessage.decode(message.encode()), message)

    def test_legacy_positional_scope_cannot_become_a_task_id(self):
        with self.assertRaises(TypeError):
            TaskMessage("document.index", {}, "uk")

    def test_malformed_unknown_version_and_nonfinite_messages_are_rejected(self):
        for body in (
            "not-json",
            "[]",
            "{}",
            '{"version":2,"name":"x","task_id":"1","payload":{}}',
            '{"version":1,"name":"x","task_id":"1","payload":{"x":NaN}}',
            '{"version":1,"name":"x","task_id":"1","payload":{"x":1e400}}',
        ):
            with self.subTest(body=body), self.assertRaises(InvalidMessage):
                TaskMessage.decode(body)


class QueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancellation_arriving_during_heartbeat_join_propagates(self):
        client = AsyncMock(spec=BeanstalkClient)
        reserved = ReservedJob(client, Job(1, b"{}"), ttr=30)

        async def processing():
            async with reserved.keepalive():
                # Deliver cancellation precisely when the scope joins its child.
                asyncio.get_running_loop().call_soon(asyncio.current_task().cancel)

        task = asyncio.create_task(processing())
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(task.cancelled())

    async def test_connection_cleanup_preserves_body_failure_and_cause(self):
        client = AsyncMock(spec=BeanstalkClient)
        client.close.side_effect = RuntimeError("close failed")
        queue = BeanstalkQueue(
            settings().profile(BEANSTALKD), connector=AsyncMock(return_value=client)
        )
        failure = ValueError("body failed")
        cause = LookupError("original cause")
        with self.assertRaises(ValueError) as caught:
            async with queue.connection():
                raise failure from cause
        self.assertIs(caught.exception, failure)
        self.assertIs(failure.__cause__, cause)
        self.assertIn("RuntimeError: close failed", "\n".join(failure.__notes__))

    async def test_tube_selection_cleanup_preserves_initial_failure(self):
        client = AsyncMock(spec=BeanstalkClient)
        failure = ProtocolError("selection failed")
        client.select_tube.side_effect = failure
        client.close.side_effect = RuntimeError("close failed")
        with (
            patch(
                "foundation.services.queue.beanstalk.asyncio.open_connection",
                AsyncMock(return_value=(Mock(), Mock())),
            ),
            patch(
                "foundation.services.queue.beanstalk.BeanstalkClient",
                return_value=client,
            ),
            self.assertRaises(ProtocolError) as caught,
        ):
            async with BeanstalkQueue(settings().profile(BEANSTALKD)).connection():
                self.fail("Failed setup must not yield a client")
        self.assertIs(caught.exception, failure)
        self.assertIn("RuntimeError: close failed", "\n".join(failure.__notes__))

    async def test_put_replies_are_parsed_with_their_line_ending(self):
        async def put(reply):
            reader = asyncio.StreamReader()
            reader.feed_data(reply)
            writer = Mock()
            writer.drain = AsyncMock()
            writer.is_closing = Mock(return_value=False)
            client = BeanstalkClient(reader, writer, timeout=5)
            return await client.put(b"body", delay=0, ttr=60)

        self.assertEqual(await put(b"INSERTED 42\r\n"), 42)
        with self.assertRaises(JobTooBig):
            await put(b"JOB_TOO_BIG\r\n")
        with self.assertRaises(JobBuried) as caught:
            await put(b"BURIED 7\r\n")
        self.assertEqual(caught.exception.job_id, 7)
        for reply in (b"DRAINING\r\n", b"OUT_OF_MEMORY\r\n", b"INSERTED 42 junk\r\n"):
            with self.subTest(reply=reply), self.assertRaises(ProtocolError):
                await put(reply)

    async def test_cancelled_close_aborts_transport_without_swallowing_cancellation(
        self,
    ):
        closing = asyncio.Event()
        writer = Mock()

        async def wait_closed():
            closing.set()
            await asyncio.Event().wait()

        writer.wait_closed = AsyncMock(side_effect=wait_closed)
        client = BeanstalkClient(asyncio.StreamReader(), writer, timeout=30)
        task = asyncio.create_task(client.close())
        await asyncio.wait_for(closing.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        writer.transport.abort.assert_called_once()

    async def test_cancelled_tube_selection_aborts_without_graceful_close(self):
        client = AsyncMock(spec=BeanstalkClient)
        client.select_tube.side_effect = asyncio.CancelledError
        with (
            patch(
                "foundation.services.queue.beanstalk.asyncio.open_connection",
                AsyncMock(return_value=(Mock(), Mock())),
            ),
            patch(
                "foundation.services.queue.beanstalk.BeanstalkClient",
                return_value=client,
            ),
            self.assertRaises(asyncio.CancelledError),
        ):
            async with BeanstalkQueue(settings().profile(BEANSTALKD)).connection():
                self.fail("Cancelled setup must not yield a connection")
        client.abort.assert_called_once()
        client.close.assert_not_awaited()

    @asynccontextmanager
    async def peer(self, replies, *, disconnect=False):
        commands = []
        finished = asyncio.Event()

        async def serve(reader, writer):
            try:
                for reply in replies:
                    line = await reader.readline()
                    commands.append(line)
                    if line.startswith(b"put "):
                        size = int(line.split()[-1])
                        commands.append(await reader.readexactly(size + 2))
                    if reply is None:
                        continue
                    for chunk in reply if isinstance(reply, list) else [reply]:
                        writer.write(chunk)
                        await writer.drain()
                if not disconnect:
                    await reader.read()
            finally:
                writer.close()
                await writer.wait_closed()
                finished.set()

        server = await asyncio.start_server(serve, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            yield (
                settings(BEANSTALKD_DEFAULT_PORT=str(port)).profile(BEANSTALKD),
                commands,
            )
        finally:
            server.close()
            await server.wait_closed()
            await asyncio.wait_for(finished.wait(), 2)

    async def test_publication_uses_bytes_configured_ttr_and_closes(self):
        client = AsyncMock(spec=BeanstalkClient)
        client.put.return_value = 9
        queue = BeanstalkQueue(
            settings().profile(BEANSTALKD), connector=AsyncMock(return_value=client)
        )
        message = TaskMessage("document.index", {}, task_id="1")
        self.assertEqual(
            await queue.publish(
                name=message.name,
                payload=message.payload,
                task_id=message.task_id,
                delay=7,
            ),
            9,
        )
        client.put.assert_awaited_once_with(
            message.encode().encode(), delay=7, ttr=300, priority=DEFAULT_PRIORITY
        )
        client.close.assert_awaited_once()

    async def test_priority_is_bounded_and_reaches_the_put_command(self):
        async with self.peer(
            [b"USING jobs\r\n", b"INSERTED 5\r\n"],
        ) as (config, commands):
            queue = BeanstalkQueue(replace(config, tube="jobs"))
            await queue.publish(name="demo", payload={}, priority=7)
        self.assertEqual(commands[1].split()[:3], [b"put", b"7", b"0"])
        connector = AsyncMock()
        queue = BeanstalkQueue(settings().profile(BEANSTALKD), connector=connector)
        for priority in (-1, 2**32, True, "7"):
            with self.subTest(priority=priority), self.assertRaises(ValueError):
                await queue.publish(name="demo", payload={}, priority=priority)
        connector.assert_not_awaited()

    async def test_publishing_and_ping_send_only_the_commands_they_need(self):
        async with self.peer(
            [b"USING jobs\r\n", b"INSERTED 5\r\n"],
        ) as (config, commands):
            queue = BeanstalkQueue(replace(config, tube="jobs"))
            # The fixture peer reads line by line: the put body is its next line.
            self.assertEqual(await queue.publish(name="demo", payload={}), 5)
        self.assertEqual(commands[0], b"use jobs\r\n")
        self.assertTrue(commands[1].startswith(b"put "))
        stats = b"---\ncurrent-jobs-ready: 0\n"
        async with self.peer(
            [b"OK " + str(len(stats)).encode() + b"\r\n" + stats + b"\r\n"]
        ) as (config, commands):
            self.assertTrue(await BeanstalkQueue(config).ping())
        self.assertEqual(commands, [b"stats\r\n"])

    async def test_named_tube_and_partial_binary_frames(self):
        body = b"\x00\xff\r\nbody"
        stats = b"---\nttr: 9\nreserves: 2\n"
        replies = [
            b"USING jobs\r\n",
            b"WATCHING 2\r\n",
            b"WATCHING 1\r\n",
            [b"RESERVED 7 ", str(len(body)).encode() + b"\r\n", body, b"\r\n"],
            b"OK " + str(len(stats)).encode() + b"\r\n" + stats + b"\r\n",
            b"TOUCHED\r\n",
            b"DELETED\r\n",
        ]
        async with self.peer(replies) as (config, commands):
            queue = BeanstalkQueue(replace(config, tube="jobs"))
            async with queue.connection() as client:
                reserved = await queue.reserve(client)
                self.assertEqual(reserved.body, body)
                self.assertEqual(reserved.ttr, 9)
                await reserved.delete()
        self.assertEqual(
            commands[:3], [b"use jobs\r\n", b"watch jobs\r\n", b"ignore default\r\n"]
        )
        self.assertEqual(commands[-2:], [b"touch 7\r\n", b"delete 7\r\n"])

    async def test_idle_reservation_returns_none(self):
        async with self.peer(
            [b"USING default\r\n", b"WATCHING 1\r\n", b"TIMED_OUT\r\n"]
        ) as (config, _):
            queue = BeanstalkQueue(config)
            async with queue.connection() as client:
                self.assertIsNone(await queue.reserve(client))

    async def test_disconnect_during_partial_body_is_not_idle_timeout(self):
        replies = [b"USING default\r\n", b"WATCHING 1\r\n", b"RESERVED 1 5\r\nx"]
        async with self.peer(replies, disconnect=True) as (config, _):
            queue = BeanstalkQueue(config)
            async with queue.connection() as client:
                with self.assertRaises(asyncio.IncompleteReadError):
                    await queue.reserve(client)
                self.assertTrue(client.closed)

    async def test_timeout_and_cancel_close_an_incomplete_stream(self):
        for cancel in (False, True):
            async with self.peer([b"USING default\r\n", b"WATCHING 1\r\n", None]) as (
                config,
                _,
            ):
                queue = BeanstalkQueue(replace(config, io_timeout_seconds=0.02))
                async with queue.connection() as client:
                    task = asyncio.create_task(client.stats())
                    if cancel:
                        # A loop turn lets the command write before cancellation.
                        await asyncio.sleep(0)
                        task.cancel()
                    with self.assertRaises(
                        asyncio.CancelledError if cancel else TimeoutError
                    ):
                        await task
                    self.assertTrue(client.closed)

    async def test_partial_initialization_failure_closes_socket(self):
        async with self.peer([b"USING default\r\n", b"NOT_IGNORED\r\n"]) as (config, _):
            with self.assertRaises(ProtocolError):
                async with BeanstalkQueue(config).connection():
                    self.fail("Invalid watch response must reject initialization")

    async def test_bad_numeric_statistics_and_delay_rejected(self):
        client = AsyncMock(spec=BeanstalkClient)
        client.reserve.return_value = Job(1, b"{}")
        client.stats_job.return_value = {"ttr": "-1"}
        queue = BeanstalkQueue(
            settings().profile(BEANSTALKD), connector=AsyncMock(return_value=client)
        )
        with self.assertRaises(ProtocolError):
            await queue.reserve(client)
        for delay in (-1, True, 2**32):
            with self.assertRaises(ValueError):
                await queue.publish(name="demo", payload={}, delay=delay)

    async def test_malformed_or_oversized_frames_close_connection(self):
        for reply in (
            b"RESERVED x 3\r\n",
            b"RESERVED 1 999999999\r\n",
            b"RESERVED 1 1\r\nx!!",
            b"UNKNOWN private\r\n",
            b"x" * 1025 + b"\r\n",
        ):
            with self.subTest(reply=reply[:40]):
                async with self.peer(
                    [b"USING default\r\n", b"WATCHING 1\r\n", reply]
                ) as (config, _):
                    queue = BeanstalkQueue(config)
                    async with queue.connection() as client:
                        with self.assertRaises(ProtocolError):
                            await queue.reserve(client)
                        self.assertTrue(client.closed)

    async def test_reservation_finalization_is_once_only(self):
        client = AsyncMock(spec=BeanstalkClient)
        reserved = ReservedJob(client, Job(1, b"{}"), ttr=3)
        heartbeat_due = asyncio.Event()

        async def tick(_):
            heartbeat_due.set()

        with patch("foundation.services.queue.beanstalk.asyncio.sleep", tick):
            async with reserved.keepalive():
                await reserved.delete()
                await asyncio.wait_for(heartbeat_due.wait(), 1)
        with self.assertRaises(LeaseLost):
            await reserved.release(0)
        self.assertEqual(client.touch.await_count, 2)
        client.delete.assert_awaited_once()
        client.release.assert_not_awaited()

    async def test_cancellation_joins_inflight_heartbeat(self):
        started = asyncio.Event()
        stopped = asyncio.Event()

        async def touch(_):
            if client.touch.await_count == 1:
                return
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

        client = AsyncMock(spec=BeanstalkClient)
        client.touch.side_effect = touch
        reserved = ReservedJob(client, Job(1, b"{}"), ttr=1)

        async def processing():
            async with reserved.keepalive():
                await asyncio.Event().wait()

        task = asyncio.create_task(processing())
        await asyncio.wait_for(started.wait(), 2)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(stopped.is_set())
        client.delete.assert_not_awaited()

    async def test_ambiguous_ack_cannot_be_retried(self):
        client = AsyncMock(spec=BeanstalkClient)
        client.delete.side_effect = OSError("private")
        reserved = ReservedJob(client, Job(1, b"{}"), ttr=3)
        with self.assertRaises(OSError):
            await reserved.delete()
        with self.assertRaises(LeaseLost):
            await reserved.release(0)
        client.release.assert_not_awaited()

    async def test_heartbeat_loss_prevents_acknowledgment(self):
        touched = asyncio.Event()

        async def fail_touch(_):
            if client.touch.await_count == 1:
                return
            touched.set()
            raise OSError("private")

        client = AsyncMock(spec=BeanstalkClient)
        client.touch.side_effect = fail_touch
        reserved = ReservedJob(client, Job(1, b"{}"), ttr=1)
        with self.assertRaises(LeaseLost):
            async with reserved.keepalive():
                await asyncio.wait_for(touched.wait(), 2)
        with self.assertRaises(LeaseLost):
            await reserved.delete()
        client.delete.assert_not_awaited()

    async def test_initial_lease_failure_prevents_entering_execution_scope(self):
        client = AsyncMock(spec=BeanstalkClient)
        client.touch.side_effect = ProtocolError("Reservation expired")
        reserved = ReservedJob(client, Job(1, b"{}"), ttr=1)
        entered = []
        with self.assertRaises(ProtocolError):
            async with reserved.keepalive():
                entered.append(True)
        self.assertEqual(entered, [])
        with self.assertRaises(LeaseLost):
            await reserved.delete()
        client.delete.assert_not_awaited()

    async def test_initial_lease_confirmation_is_bounded(self):
        client = AsyncMock(spec=BeanstalkClient)

        async def pending_touch(_):
            await asyncio.Event().wait()

        client.touch.side_effect = pending_touch
        reserved = ReservedJob(client, Job(1, b"{}"), ttr=1)
        entered = []
        async with asyncio.timeout(2):
            with self.assertRaises(TimeoutError):
                async with reserved.keepalive():
                    entered.append(True)
        self.assertEqual(entered, [])
        with self.assertRaises(LeaseLost):
            await reserved.delete()

    async def test_cancelled_initial_lease_confirmation_propagates(self):
        started = asyncio.Event()
        client = AsyncMock(spec=BeanstalkClient)

        async def pending_touch(_):
            started.set()
            await asyncio.Event().wait()

        client.touch.side_effect = pending_touch
        reserved = ReservedJob(client, Job(1, b"{}"), ttr=3)
        entered = []

        async def processing():
            async with reserved.keepalive():
                entered.append(True)

        task = asyncio.create_task(processing())
        await asyncio.wait_for(started.wait(), 2)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(entered, [])
        with self.assertRaises(LeaseLost):
            await reserved.delete()
