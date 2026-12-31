"""Opt-in Redis command logging against a disposable Unix-socket server."""

import asyncio
import json
import os
import unittest
from unittest.mock import AsyncMock

from redis.exceptions import ResponseError, WatchError

from foundation.core.logging.context import request_id
from foundation.core.logging.setup import configure_logging
from foundation.core.logging.writer import flush_logs
from foundation.services.redis.client import RedisClient
from foundation.services.redis.command_log import RedisCommandLogger
from tests.foundation.support import integration_redis_socket, isolated_logging


@unittest.skipUnless(
    os.environ.get("RUN_REDIS_LOGGING_INTEGRATION") == "1",
    "Set RUN_REDIS_LOGGING_INTEGRATION=1 to use the disposable check_integration Redis",
)
class RedisLoggingIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = self.enterContext(isolated_logging())
        socket = integration_redis_socket()
        # 一次性实例只供集成测试使用；用不记日志的客户端清空数据与脚本缓存，
        # 避免清理命令写入本用例断言的命令日志。
        cleaner = RedisClient(unix_socket_path=socket, decode_responses=True)
        try:
            await cleaner.flushall()
            await cleaner.script_flush()
        finally:
            await cleaner.close()
        configure_logging("INFO", log_dir=self.directory, payloads=True)
        self.client = RedisClient(
            unix_socket_path=socket,
            decode_responses=True,
            command_logger=RedisCommandLogger(connection_name="fixture", slow_ms=100),
        )
        self.addAsyncCleanup(self.client.close)
        token = request_id.set("integration-request")
        self.addCleanup(request_id.reset, token)

    async def test_typed_cache_roundtrip_ttl_and_invalid_content_reload(self):
        cache = self.client
        loader = AsyncMock(return_value=["中文"])
        for _ in range(2):
            result = await cache.cache.get_or_load(
                "typed-options",
                ttl=86400,
                loader=loader,
                decoder=json.loads,
                encoder=json.dumps,
            )
            self.assertEqual(result, ["中文"])
        loader.assert_awaited_once()
        self.assertGreater(await self.client.ttl("typed-options"), 86390)
        self.assertLessEqual(await self.client.ttl("typed-options"), 86400)
        await self.client.set("typed-options", "not-json")
        await cache.cache.get_or_load(
            "typed-options",
            ttl=86400,
            loader=loader,
            decoder=json.loads,
            encoder=json.dumps,
        )
        self.assertEqual(loader.await_count, 2)

    async def test_window_counter_is_atomic_and_does_not_extend_expiry(self):
        cache = self.client
        counts = await asyncio.gather(
            *(cache.counters.increment_window("counter", ttl=60) for _ in range(20))
        )
        self.assertEqual(sorted(counts), list(range(1, 21)))
        self.assertGreater(await self.client.ttl("counter"), 0)
        self.assertLessEqual(await self.client.ttl("counter"), 60)
        # Shorten an existing window without sleeping; another hit must not renew it.
        await self.client.expire("counter", 10)
        self.assertEqual(await cache.counters.increment_window("counter", ttl=60), 21)
        self.assertLessEqual(await self.client.ttl("counter"), 10)
        await self.client.delete("counter")
        self.assertEqual(await cache.counters.increment_window("counter", ttl=60), 1)

    async def test_real_commands_script_and_error_files(self):
        self.assertTrue(await self.client.set("token:key", "actual-value"))
        self.assertEqual(await self.client.get("token:key"), "actual-value")
        self.assertIsNone(await self.client.get("missing"))
        script = self.client.register_script("return redis.call('GET', KEYS[1])")
        self.assertEqual(await script(keys=["token:key"]), "actual-value")
        with self.assertRaises(ResponseError):
            await self.client.lpush("token:key", "bad-value")
        self.assertTrue(flush_logs(directory=self.directory))
        normal = next(self.directory.glob("redis_[0-9]*.log")).read_text()
        errors = next(self.directory.glob("redis_err_*.log")).read_text()
        self.assertIn("SET 'token:key' 'actual-value'", normal)
        self.assertIn("GET 'missing' result=miss", normal)
        self.assertIn("EVALSHA", normal)
        self.assertIn("LPUSH 'token:key' 'bad-value'", errors)
        self.assertIn("[integration-request][fixture]", errors)

    async def test_pipeline_results_watch_conflicts_and_cleanup(self):
        await self.client.set("number", "1")
        async with self.client.pipeline() as pipe:
            await pipe.watch("number")
            self.assertEqual(await pipe.get("number"), "1")
            pipe.multi()
            pipe.incr("number")
            self.assertEqual(await pipe.execute(), [2])
            await pipe.watch("number")
            await self.client.incr("number")
            pipe.multi()
            pipe.set("number", "4")
            with self.assertRaises(WatchError):
                await pipe.execute()
        async with self.client.pipeline(transaction=False) as pipe:
            pipe.get("number")
            pipe.lpush("number", "wrong-type")
            result = await pipe.execute(raise_on_error=False)
            self.assertEqual(result[0], "3")
            self.assertIsInstance(result[1], ResponseError)
        self.assertEqual(await self.client.get("number"), "3")
        self.assertTrue(flush_logs(directory=self.directory))
        normal = next(self.directory.glob("redis_[0-9]*.log")).read_text()
        errors = next(self.directory.glob("redis_err_*.log")).read_text()
        self.assertIn("WATCH 'number'", normal)
        self.assertIn("TRANSACTION commands=1", normal)
        self.assertIn("PIPELINE commands=2", errors)
        self.assertIn("result=errors:1", errors)
        self.assertIn("WatchError", errors)
