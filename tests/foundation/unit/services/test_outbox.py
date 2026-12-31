"""Transactional outbox: payload validation and the relay's retry decisions.

The store and queue are fakes; real claiming and publication are covered by
the host's database integration tests and the queue integration suite.
"""

import json
import unittest
from unittest.mock import patch

from foundation.services.queue.beanstalk import QueueConnectionError
from foundation.services.queue.messages import (
    BrokerUnreachable,
    InvalidMessage,
    PublishedButHeld,
)
from foundation.services.queue.outbox import (
    OUTBOX_JOB_MAX_BYTES,
    OUTBOX_PAYLOAD_MAX_BYTES,
    OutboxMessage,
    OutboxRelay,
    encode_payload,
)
from foundation.services.queue.protocol import JobBuried, JobTooBig


def message(id_=1, *, queue="mail", payload='{"code":"123456"}', attempts=0):
    return OutboxMessage(
        id=id_,
        queue=queue,
        name="mail.send",
        task_id=f"task-{id_}",
        payload=payload,
        attempts=attempts,
        claim_token="token-1",
    )


class FakeStore:
    def __init__(self, messages):
        self.messages = messages
        self.events = []

    async def claim(self, *, limit, lease_seconds):
        self.events.append(("claim", limit, lease_seconds))
        return self.messages

    async def mark_sent(self, message, *, job_id):
        self.events.append(("sent", message.id, job_id))

    async def mark_retry(self, message, *, error, delay_seconds):
        self.events.append(("retry", message.id, delay_seconds, error))

    async def mark_failed(self, message, *, error):
        self.events.append(("failed", message.id, error))

    async def release(self, messages):
        self.events.append(("released", [message.id for message in messages]))


class FakeQueue:
    def __init__(self, error=None):
        self.error = error
        self.published = []

    async def publish(self, *, name, payload, task_id):
        if self.error is not None:
            raise self.error
        self.published.append((name, payload, task_id))
        return 100 + len(self.published)


class EncodePayloadTests(unittest.TestCase):
    def test_valid_jobs_become_compact_json_text(self):
        text = encode_payload(
            name="mail.send", task_id="task-1", payload={"to": "读者", "n": 1}
        )
        self.assertEqual(json.loads(text), {"to": "读者", "n": 1})
        self.assertNotIn(" ", text)

    def test_invalid_or_oversized_jobs_fail_at_write_time(self):
        for kwargs in (
            {"name": "Bad Name", "task_id": "t", "payload": {}},
            {"name": "mail.send", "task_id": "bad id", "payload": {}},
            {"name": "mail.send", "task_id": "t", "payload": {"x": float("nan")}},
            {"name": "mail.send", "task_id": "t", "payload": {"x": object()}},
            {
                "name": "mail.send",
                "task_id": "t",
                "payload": {"x": "a" * OUTBOX_PAYLOAD_MAX_BYTES},
            },
            {
                # Within the payload limit, but the envelope exceeds the
                # broker's default job size.
                "name": "m" * 100,
                "task_id": "t" * 128,
                "payload": {
                    "x": "é" * ((OUTBOX_PAYLOAD_MAX_BYTES - 10) // 2),
                    "y": "a" * (OUTBOX_JOB_MAX_BYTES - OUTBOX_PAYLOAD_MAX_BYTES),
                },
            },
        ):
            with (
                self.subTest(kwargs=str(kwargs)[:60]),
                self.assertRaises(InvalidMessage),
            ):
                encode_payload(**kwargs)


class OutboxRelayTests(unittest.IsolatedAsyncioTestCase):
    def relay(self, store, queue, **options):
        return OutboxRelay(store, lambda name: {"mail": queue}[name], **options)

    async def test_published_rows_are_marked_sent_with_the_job_id(self):
        store, queue = FakeStore([message(1), message(2)]), FakeQueue()
        result = await self.relay(
            store, queue, batch_size=50, lease_seconds=30
        ).relay_once()
        self.assertEqual((result.sent, result.retried, result.failed), (2, 0, ()))
        self.assertEqual(store.events[0], ("claim", 50, 30))
        self.assertEqual(store.events[1:], [("sent", 1, 101), ("sent", 2, 102)])
        # The stable task ID travels with the job for consumer deduplication.
        self.assertEqual(
            queue.published[0], ("mail.send", {"code": "123456"}, "task-1")
        )

    async def test_delivery_failures_back_off_then_fail_permanently(self):
        queue = FakeQueue(error=ConnectionRefusedError("refused"))
        store = FakeStore([message(1, attempts=0), message(2, attempts=2)])
        relay = self.relay(
            store, queue, max_attempts=3, base_delay_seconds=5, max_delay_seconds=12
        )
        self.assertEqual([relay.retry_delay(n) for n in (1, 2, 3, 4)], [5, 10, 12, 12])
        with self.assertLogs("app", "WARNING"):
            result = await relay.relay_once()
        self.assertEqual((result.sent, result.retried), (0, 1))
        self.assertEqual([m.id for m in result.failed], [2])
        self.assertEqual(store.events[1][:3], ("retry", 1, 5))
        self.assertEqual(store.events[2][:2], ("failed", 2))
        self.assertIn("ConnectionRefusedError", store.events[2][2])

    async def test_rows_that_can_never_be_published_fail_without_retry(self):
        cases = (
            message(1, queue="unknown"),
            message(2, payload="not json"),
            message(3, payload="[1, 2]"),
        )
        store = FakeStore(list(cases))
        result = await self.relay(store, FakeQueue()).relay_once()
        self.assertEqual([m.id for m in result.failed], [1, 2, 3])
        self.assertEqual([event[0] for event in store.events[1:]], ["failed"] * 3)
        # A broker-side size rejection or a buried (already stored) job is
        # permanent: retrying cannot help or would duplicate the job.
        for error in (JobTooBig("too big"), JobBuried(77)):
            with self.subTest(error=type(error).__name__):
                store = FakeStore([message(4)])
                await self.relay(store, FakeQueue(error=error)).relay_once()
                self.assertEqual(store.events[1][:2], ("failed", 4))

    async def test_unreachable_broker_releases_rows_without_counting(self):
        store = FakeStore([message(1), message(2), message(3)])
        queue = FakeQueue(error=QueueConnectionError("refused"))
        with self.assertLogs("app", "WARNING"):
            result = await self.relay(store, queue).relay_once()
        self.assertEqual(result.released, 3)
        self.assertEqual(store.events[1:], [("released", [1, 2, 3])])

    async def test_any_publisher_can_signal_unsent_or_held_jobs(self):
        # The relay depends on the TaskPublisher protocol, not on Beanstalkd.
        store = FakeStore([message(1), message(2)])
        with self.assertLogs("app", "WARNING"):
            result = await self.relay(
                store, FakeQueue(error=BrokerUnreachable("down"))
            ).relay_once()
        self.assertEqual(result.released, 2)
        store = FakeStore([message(3)])
        await self.relay(store, FakeQueue(error=PublishedButHeld("held"))).relay_once()
        self.assertEqual(store.events[1][:2], ("failed", 3))

    async def test_round_stops_before_the_lease_runs_out(self):
        store = FakeStore([message(1), message(2), message(3)])
        clock = iter([0.0, 1.0, 50.0])
        with patch(
            "foundation.services.queue.outbox.time.monotonic",
            side_effect=lambda: next(clock),
        ):
            result = await self.relay(store, FakeQueue(), lease_seconds=60).relay_once()
        # Deadline 48 s: one row sent at t=1, the rest released at t=50.
        self.assertEqual((result.sent, result.released), (1, 2))
        self.assertEqual(store.events[1:], [("sent", 1, 101), ("released", [2, 3])])

    async def test_store_failures_propagate(self):
        class BrokenStore(FakeStore):
            async def mark_sent(self, message, *, job_id):
                raise RuntimeError("database unavailable")

        with self.assertRaisesRegex(RuntimeError, "database unavailable"):
            await self.relay(BrokenStore([message(1)]), FakeQueue()).relay_once()

    def test_bounds_are_validated(self):
        for name in (
            "batch_size",
            "lease_seconds",
            "max_attempts",
            "base_delay_seconds",
            "max_delay_seconds",
        ):
            with self.subTest(name=name), self.assertRaises(ValueError):
                OutboxRelay(FakeStore([]), lambda name: FakeQueue(), **{name: 0})


if __name__ == "__main__":
    unittest.main()
