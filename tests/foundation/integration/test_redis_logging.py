"""Redis command logging under temporary keys on the configured server."""

import asyncio
import json
import unittest
from dataclasses import replace
from unittest.mock import AsyncMock

from redis.exceptions import ResponseError, WatchError

from foundation.core.logging.context import request_id
from foundation.core.logging.setup import configure_logging
from foundation.core.logging.writer import flush_logs
from foundation.services.redis.client import create_redis
from tests.foundation.support import isolated_logging, requires, temporary_keys


@requires("redis")
class RedisLoggingIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = self.enterContext(isolated_logging())
        config, self.prefix = temporary_keys(self)
        configure_logging("INFO", log_dir=self.directory, payloads=True)
        self.client = create_redis(replace(config, name="fixture", slow_log_ms=100))
        self.addAsyncCleanup(self.client.close)
        token = request_id.set("integration-request")
        self.addCleanup(request_id.reset, token)

    async def test_typed_cache_roundtrip_ttl_and_invalid_content_reload(self):
        cache = self.client
        loader = AsyncMock(return_value=["中文"])
        for _ in range(2):
            result = await cache.cache.get_or_load(
                self.prefix + "typed-options",
                ttl=86400,
                loader=loader,
                decoder=json.loads,
                encoder=json.dumps,
            )
            self.assertEqual(result, ["中文"])
        loader.assert_awaited_once()
        self.assertGreater(await self.client.ttl(self.prefix + "typed-options"), 86390)
        self.assertLessEqual(
            await self.client.ttl(self.prefix + "typed-options"), 86400
        )
        await self.client.set(self.prefix + "typed-options", "not-json")
        await cache.cache.get_or_load(
            self.prefix + "typed-options",
            ttl=86400,
            loader=loader,
            decoder=json.loads,
            encoder=json.dumps,
        )
        self.assertEqual(loader.await_count, 2)

    async def test_window_counter_is_atomic_and_does_not_extend_expiry(self):
        cache = self.client
        counts = await asyncio.gather(
            *(
                cache.counters.increment_window(self.prefix + "counter", ttl=60)
                for _ in range(20)
            )
        )
        self.assertEqual(sorted(counts), list(range(1, 21)))
        self.assertGreater(await self.client.ttl(self.prefix + "counter"), 0)
        self.assertLessEqual(await self.client.ttl(self.prefix + "counter"), 60)
        # Shorten an existing window without sleeping; another hit must not renew it.
        await self.client.expire(self.prefix + "counter", 10)
        self.assertEqual(
            await cache.counters.increment_window(self.prefix + "counter", ttl=60), 21
        )
        self.assertLessEqual(await self.client.ttl(self.prefix + "counter"), 10)
        await self.client.delete(self.prefix + "counter")
        self.assertEqual(
            await cache.counters.increment_window(self.prefix + "counter", ttl=60), 1
        )

    async def test_real_commands_script_and_error_files(self):
        self.assertTrue(
            await self.client.set(self.prefix + "token:key", "actual-value")
        )
        self.assertEqual(
            await self.client.get(self.prefix + "token:key"), "actual-value"
        )
        self.assertIsNone(await self.client.get(self.prefix + "missing"))
        script = self.client.register_script("return redis.call('GET', KEYS[1])")
        self.assertEqual(await script(keys=[self.prefix + "token:key"]), "actual-value")
        with self.assertRaises(ResponseError):
            await self.client.lpush(self.prefix + "token:key", "bad-value")
        self.assertTrue(flush_logs(directory=self.directory))
        normal = next(self.directory.glob("redis_[0-9]*.log")).read_text()
        errors = next(self.directory.glob("redis_err_*.log")).read_text()
        self.assertIn(f"SET '{self.prefix}token:key' 'actual-value'", normal)
        self.assertIn(f"GET '{self.prefix}missing' result=miss", normal)
        self.assertIn("EVALSHA", normal)
        self.assertIn(f"LPUSH '{self.prefix}token:key' 'bad-value'", errors)
        self.assertIn("[integration-request][fixture]", errors)

    async def test_pipeline_results_watch_conflicts_and_cleanup(self):
        await self.client.set(self.prefix + "number", "1")
        async with self.client.pipeline() as pipe:
            await pipe.watch(self.prefix + "number")
            self.assertEqual(await pipe.get(self.prefix + "number"), "1")
            pipe.multi()
            pipe.incr(self.prefix + "number")
            self.assertEqual(await pipe.execute(), [2])
            await pipe.watch(self.prefix + "number")
            await self.client.incr(self.prefix + "number")
            pipe.multi()
            pipe.set(self.prefix + "number", "4")
            with self.assertRaises(WatchError):
                await pipe.execute()
        async with self.client.pipeline(transaction=False) as pipe:
            pipe.get(self.prefix + "number")
            pipe.lpush(self.prefix + "number", "wrong-type")
            result = await pipe.execute(raise_on_error=False)
            self.assertEqual(result[0], "3")
            self.assertIsInstance(result[1], ResponseError)
        self.assertEqual(await self.client.get(self.prefix + "number"), "3")
        self.assertTrue(flush_logs(directory=self.directory))
        normal = next(self.directory.glob("redis_[0-9]*.log")).read_text()
        errors = next(self.directory.glob("redis_err_*.log")).read_text()
        self.assertIn(f"WATCH '{self.prefix}number'", normal)
        self.assertIn("TRANSACTION commands=1", normal)
        self.assertIn("PIPELINE commands=2", errors)
        self.assertIn("result=errors:1", errors)
        self.assertIn("WatchError", errors)
