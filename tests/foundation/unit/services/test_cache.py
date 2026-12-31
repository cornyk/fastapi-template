"""Redis client operations and explicit pool ownership."""

import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from redis.asyncio import Redis

from foundation.services.redis.client import RedisClient, create_redis
from foundation.services.redis.provider import REDIS
from tests.foundation.support import settings


class RedisPoolTests(unittest.IsolatedAsyncioTestCase):
    async def test_window_counter_rejects_invalid_inputs_before_redis(self):
        client = RedisClient()
        client.eval = AsyncMock()
        for key, ttl in (("", 60), (None, 60), ("key", 0), ("key", True), ("key", 1.5)):
            with self.subTest(key=key, ttl=ttl), self.assertRaises(ValueError):
                await client.counters.increment_window(key, ttl=ttl)
        client.eval.assert_not_awaited()

    async def test_window_counter_propagates_failure_and_cancellation_without_retry(
        self,
    ):
        for failure in (OSError("connection lost"), asyncio.CancelledError()):
            client = RedisClient()
            client.eval = AsyncMock(side_effect=failure)
            with (
                self.subTest(failure=type(failure)),
                self.assertRaises(type(failure)) as caught,
            ):
                await client.counters.increment_window("key", ttl=60)
            self.assertIs(caught.exception, failure)
            client.eval.assert_awaited_once()

    async def test_factory_uses_async_client_and_disables_implicit_retries(self):
        client = create_redis(settings().profile(REDIS))
        self.addAsyncCleanup(client.close)
        self.assertIsInstance(client, Redis)
        options = client.connection_pool.connection_kwargs
        self.assertTrue(options["decode_responses"])
        self.assertEqual(options["socket_timeout"], 5)
        self.assertEqual(options["retry"].get_retries(), 0)

    async def test_ping_preserves_result_and_propagates_transport_failures(self):
        client = RedisClient()
        with patch.object(
            Redis, "execute_command", new=AsyncMock(return_value=True)
        ) as execute:
            self.assertTrue(await client.ping())
            execute.side_effect = OSError("connection lost")
            with self.assertRaises(OSError):
                await client.ping()

    async def test_pool_disconnects_even_if_client_close_fails(self):
        events = []

        async def close(*, close_connection_pool):
            events.append("close")
            raise OSError("private-password")

        async def disconnect():
            events.append("disconnect")

        client = RedisClient()
        client.aclose = close
        client.connection_pool.disconnect = disconnect
        with self.assertRaises(OSError):
            await client.close()
        self.assertEqual(events, ["close", "disconnect"])
