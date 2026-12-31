"""Alarm publisher: validated snapshots, bounded enqueue, local-only failures."""

import asyncio
import json
import unittest
from unittest.mock import AsyncMock, patch

from foundation.core.logging.context import request_id
from foundation.patterns.alarm import (
    ALARM_MESSAGE_MAX_CHARS,
    AlarmEvent,
    AlarmPolicy,
    AlarmPublisher,
    validate_alarm_event,
)

POLICY = AlarmPolicy(
    task_name="alarm.fixture",
    default_channel="ops",
    channel_pattern=r"[a-z]{1,10}",
    enqueue_timeout_seconds=1,
    enqueue_concurrency=2,
)


def publisher(queue, policy=POLICY):
    return AlarmPublisher(
        queue,
        policy=policy,
        environment="test",
        project="Fixture",
        app_mode="worker",
        timezone="Asia/Tokyo",
        hostname="host-1",
    )


class AlarmPublisherTests(unittest.IsolatedAsyncioTestCase):
    async def test_publishes_one_validated_snapshot(self):
        queue = AsyncMock()
        token = request_id.set("trace-1")
        try:
            with patch("foundation.patterns.alarm.time.time", return_value=0):
                alarm_id, confirmed = await publisher(queue).send(
                    message="Disk space low", code=-7, level="WARNING"
                )
        finally:
            request_id.reset(token)
        self.assertTrue(confirmed)
        queue.publish.assert_awaited_once()
        kwargs = queue.publish.await_args.kwargs
        self.assertEqual(kwargs["name"], "alarm.fixture")
        self.assertEqual(kwargs["task_id"], alarm_id)
        self.assertEqual(
            kwargs["payload"],
            {
                "project": "Fixture",
                "env": "test",
                "message": "Code: -7\nDisk space low",
                "level": "WARNING",
                "channel": "ops",
                "time": "1970-01-01 09:00:00",
                "appMode": "worker",
                "traceId": "trace-1",
                "serverName": "host-1",
            },
        )

    async def test_exceptions_keep_their_chain_and_code(self):
        queue = AsyncMock()

        class Failure(Exception):
            code = -1000

        try:
            raise Failure("database down") from KeyError("cause")
        except Failure as error:
            await publisher(queue).report(error, boundary="worker")
        message = queue.publish.await_args.kwargs["payload"]["message"]
        self.assertIn("database down", message)
        self.assertIn("KeyError", message)
        self.assertTrue(message.startswith("Code: -1000\n"))

    async def test_failures_are_logged_never_raised(self):
        failing = AsyncMock()
        failing.publish.side_effect = ConnectionError("queue down")
        for queue, channel in (
            (failing, "ops"),
            (AsyncMock(), "Bad-Channel"),
            (None, "ops"),
        ):
            with self.subTest(channel=channel), self.assertLogs("app", "ERROR") as logs:
                _, confirmed = await publisher(queue).send(message="x", channel=channel)
            self.assertFalse(confirmed)
            self.assertIn("alarm_enqueue_failed", logs.output[0])

    async def test_budget_covers_a_stalled_publish(self):
        queue = AsyncMock()

        async def stalled(**_):
            await asyncio.Event().wait()

        queue.publish.side_effect = stalled
        policy = AlarmPolicy(
            task_name="alarm.fixture",
            default_channel="ops",
            channel_pattern=r"[a-z]{1,10}",
            enqueue_timeout_seconds=0.01,
            enqueue_concurrency=1,
        )
        with self.assertLogs("app", "ERROR"):
            _, confirmed = await asyncio.wait_for(
                publisher(queue, policy).send(message="x"), timeout=1
            )
        self.assertFalse(confirmed)

    async def test_messages_are_shortened_until_the_policy_fits(self):
        queue = AsyncMock()
        limit = 200
        policy = AlarmPolicy(
            task_name="alarm.fixture",
            default_channel="ops",
            channel_pattern=r"[a-z]{1,10}",
            enqueue_timeout_seconds=1,
            enqueue_concurrency=1,
            fits=lambda event: len(json.dumps(event.payload())) <= limit,
        )
        await publisher(queue, policy).send(message="x" * ALARM_MESSAGE_MAX_CHARS * 2)
        payload = queue.publish.await_args.kwargs["payload"]
        self.assertLessEqual(len(json.dumps(payload)), limit)
        self.assertTrue(payload["message"].endswith("\n[truncated]"))
        self.assertEqual(payload["serverName"], "host-1")


class AlarmEventValidationTests(unittest.TestCase):
    def event(self, **overrides):
        values = {
            "project": "Fixture",
            "env": "production",
            "message": "m",
            "level": "ERROR",
            "channel": "ops",
            "time": "2026-01-01 00:00:00",
            "app_mode": "web",
            "trace_id": "t",
            "server_name": "h",
        }
        return AlarmEvent(**(values | overrides))

    def test_rejects_unknown_values_and_wrong_types(self):
        validate_alarm_event(self.event(), channel_pattern=r"[a-z]+")
        for overrides in (
            {"env": "QA env"},
            {"level": "FATAL"},
            {"app_mode": "batch"},
            {"channel": "OPS"},
            {"time": "2026-01-01"},
            {"project": ""},
            {"message": 1},
        ):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                validate_alarm_event(self.event(**overrides), channel_pattern=r"[a-z]+")


if __name__ == "__main__":
    unittest.main()
