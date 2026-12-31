"""One Redis dependency exposes SDK commands and bounded helper operations."""

import asyncio
import json
import unittest
from dataclasses import replace
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi import Depends
from redis.asyncio import Redis
from redis.asyncio.connection import Connection, SSLConnection
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import MaxConnectionsError

from foundation.core.resources.bindings import get_runtime
from foundation.core.resources.injection import invoke
from foundation.core.resources.runtime import Runtime
from foundation.services.redis.client import (
    RedisClient,
    WaitingConnectionPool,
    create_redis,
)
from foundation.services.redis.provider import REDIS, RedisProvider, get_redis
from tests.foundation.support import settings


class RedisClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_same_injected_client_supports_raw_commands_and_helpers(self):
        client = create_redis(settings().profile(REDIS))
        self.addAsyncCleanup(client.close)
        runtime = Runtime(
            settings(),
            {"redis": {"default": client}},
        )

        async def provide_runtime():
            return runtime

        async def handler(
            first=Depends(get_redis()), second=Depends(get_redis("default"))
        ):
            self.assertIs(first, second)
            self.assertIs(first, runtime.get(REDIS))
            self.assertIsInstance(first, Redis)
            await first.set("raw", "value")
            self.assertEqual(await first.get("raw"), "value")
            result = await second.cache.get_or_load(
                "options",
                ttl=60,
                decoder=json.loads,
                encoder=json.dumps,
                loader=AsyncMock(return_value=[1]),
            )
            self.assertEqual(result, [1])
            self.assertEqual(
                await first.counters.increment_window("counter", ttl=60), 1
            )

        with patch.object(
            Redis,
            "execute_command",
            new=AsyncMock(side_effect=[True, "value", None, None, True, 1]),
        ):
            await invoke(handler, dependency_overrides={get_runtime: provide_runtime})

    async def test_created_client_owns_a_waiting_pool_with_configured_bounds(self):
        config = replace(
            settings().profile(REDIS), max_connections=7, io_timeout_seconds=3
        )
        client = create_redis(config)
        pool = client.connection_pool
        self.assertIsInstance(pool, WaitingConnectionPool)
        self.assertEqual(pool.max_connections, 7)
        self.assertEqual(pool.timeout, 3)
        self.assertIs(pool.connection_class, Connection)
        self.assertEqual(pool.connection_kwargs["host"], config.host)
        self.assertEqual(pool.connection_kwargs["socket_timeout"], 3)
        self.assertEqual(pool.connection_kwargs["socket_connect_timeout"], 3)
        self.assertTrue(pool.connection_kwargs["decode_responses"])
        secure = create_redis(replace(config, ssl=True))
        self.addAsyncCleanup(secure.close)
        self.assertIs(secure.connection_pool.connection_class, SSLConnection)
        # The client created the pool, so closing the client disconnects it.
        with patch.object(pool, "disconnect", new_callable=AsyncMock) as disconnect:
            await client.close()
            disconnect.assert_awaited_once()

    async def test_full_pool_waits_for_a_release_then_reports_exhaustion(self):
        pool = WaitingConnectionPool(max_connections=1, timeout=0.2)
        self.addAsyncCleanup(pool.disconnect)
        with patch.object(pool, "ensure_connection", new_callable=AsyncMock):
            first = await pool.get_connection()
            waiting = asyncio.create_task(pool.get_connection())
            await asyncio.sleep(0.05)
            # A burst above the limit queues instead of failing immediately.
            self.assertFalse(waiting.done())
            await pool.release(first)
            self.assertIs(await waiting, first)
            # No release within the wait budget: exhaustion, not unreachable.
            with self.assertRaises(MaxConnectionsError) as raised:
                await pool.get_connection()
        provider = RedisProvider()
        self.assertTrue(provider.is_unavailable(raised.exception))
        reason = provider.describe_failure(raised.exception)
        self.assertIn("REDIS_MAX_CONNECTIONS", reason)

    async def test_waiting_pool_keeps_connect_failures_unchanged(self):
        pool = WaitingConnectionPool(max_connections=1, timeout=0.2)
        self.addAsyncCleanup(pool.disconnect)
        failure = RedisConnectionError("refused")
        with (
            patch.object(pool, "ensure_connection", new=AsyncMock(side_effect=failure)),
            self.assertRaises(RedisConnectionError) as raised,
        ):
            await pool.get_connection()
        self.assertIs(raised.exception, failure)
        # The failed connection went back, so the next borrower is not blocked.
        self.assertTrue(pool.can_get_connection())

    async def test_dedicated_client_keeps_helpers_policy_and_pool_ownership(self):
        owner = RedisClient()
        self.addAsyncCleanup(owner.close)
        child = owner.client()
        self.addAsyncCleanup(child.close)
        self.assertIsInstance(child, RedisClient)
        self.assertIs(child.command_logger, owner.command_logger)
        self.assertIs(child.cache, owner.cache)
        with patch.object(
            owner.connection_pool, "disconnect", new_callable=AsyncMock
        ) as disconnect:
            await child.close()
            disconnect.assert_not_awaited()

    async def test_bulk_cache_loads_misses_once_and_omits_vanished_records(self):
        client = RedisClient()
        self.addAsyncCleanup(client.close)
        pipe = MagicMock()
        pipe.__aenter__.return_value = pipe
        pipe.execute = AsyncMock()
        loader = AsyncMock(return_value={"b": {"id": 2}})
        with (
            patch.object(
                client,
                "mget",
                AsyncMock(side_effect=[['{"id":1}', None, "broken"], [None, None]]),
            ),
            patch.object(client, "pipeline", return_value=pipe),
        ):
            result = await client.cache.get_many_or_load(
                keys=["c", "a", "b"],
                ttl=9,
                loader=loader,
                decoder=lambda key, raw: json.loads(raw),
                encoder=json.dumps,
                max_bytes=64,
            )
        loader.assert_awaited_once_with(["b", "c"])
        self.assertEqual(result, {"a": {"id": 1}, "b": {"id": 2}})
        pipe.set.assert_called_once_with("b", json.dumps({"id": 2}), ex=9)
        self.assertFalse(client.cache._locks)

    async def test_bulk_cache_releases_locks_without_writing_invalid_payload(self):
        client = RedisClient()
        self.addAsyncCleanup(client.close)
        with (
            patch.object(client, "mget", AsyncMock(return_value=[None])),
            patch.object(client, "pipeline") as pipeline,
        ):
            with self.assertRaises(ValueError):
                await client.cache.get_many_or_load(
                    keys=["k"],
                    ttl=1,
                    max_bytes=1,
                    decoder=lambda key, raw: json.loads(raw),
                    encoder=json.dumps,
                    loader=AsyncMock(return_value={"k": "large"}),
                )
            pipeline.assert_not_called()
            self.assertFalse(client.cache._locks)

    async def test_bulk_cache_rebuilds_wrong_identity_and_skips_oversized_write(self):
        client = RedisClient()
        self.addAsyncCleanup(client.close)
        pipe = MagicMock()
        pipe.__aenter__.return_value = pipe
        pipe.execute = AsyncMock()
        loaded = {"a": "a large payload", "b": "b"}
        loader = AsyncMock(return_value=loaded)

        def decode(key, raw):
            if not raw.startswith(key):
                raise ValueError("Wrong identity")
            return raw

        with (
            patch.object(client, "mget", AsyncMock(return_value=["b", None])),
            patch.object(client, "pipeline", return_value=pipe),
        ):
            result = await client.cache.get_many_or_load(
                keys=["a", "b"],
                ttl=9,
                loader=loader,
                decoder=decode,
                encoder=str,
                max_bytes=3,
                allow_uncached_oversize=True,
            )
        loader.assert_awaited_once_with(["a", "b"])
        self.assertEqual(result, loaded)
        pipe.set.assert_called_once_with("b", "b", ex=9)

    async def test_oversized_source_can_be_returned_without_caching(self):
        client = RedisClient()
        self.addAsyncCleanup(client.close)
        with (
            patch.object(client, "get", AsyncMock(return_value=None)),
            patch.object(client, "set", AsyncMock()) as write,
        ):
            value = await client.cache.get_or_load(
                "sections",
                ttl=100,
                max_bytes=2,
                allow_uncached_oversize=True,
                loader=AsyncMock(return_value=["size"]),
                decoder=json.loads,
                encoder=json.dumps,
            )
            self.assertEqual(value, ["size"])
            write.assert_not_awaited()
