"""Redis instrumentation preserves async behavior and routes bounded command logs."""

import asyncio
import unittest
from dataclasses import replace
from unittest.mock import AsyncMock, patch

from redis.asyncio import Redis
from redis.asyncio.client import Pipeline
from redis.exceptions import ResponseError

from foundation.core.config.settings import ConfigurationError
from foundation.core.logging.context import request_id
from foundation.core.logging.setup import configure_logging
from foundation.core.logging.writer import flush_logs
from foundation.services.redis.client import create_redis
from foundation.services.redis.provider import REDIS
from tests.foundation.support import isolated_logging, settings


class RedisLoggingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = self.enterContext(isolated_logging())
        configure_logging("INFO", log_dir=self.directory, payloads=True)
        token = request_id.set("redis-request")
        self.addCleanup(request_id.reset, token)

    def client(self, **values):
        cache = create_redis(
            replace(settings(**values).profile(REDIS), name="sessions")
        )
        self.addAsyncCleanup(cache.close)
        return cache

    async def test_success_preserves_result_and_records_actual_arguments_to_daily_file(
        self,
    ):
        client = self.client()
        with patch.object(
            Redis, "execute_command", AsyncMock(return_value="private-result")
        ):
            result = await client.get("token:actual-key")
        self.assertEqual(result, "private-result")
        self.assertTrue(flush_logs(directory=self.directory))
        output = next(self.directory.glob("redis_*.log")).read_text()
        self.assertIn("[INFO][redis-request][sessions]", output)
        self.assertIn("GET 'token:actual-key' result=hit", output)
        self.assertNotIn("private-result", output)
        self.assertFalse(list(self.directory.glob("redis_err_*.log")))

    async def test_normal_commands_follow_log_level_in_every_environment(self):
        for environment in ("development", "test", "staging", "production"):
            with self.subTest(environment=environment):
                client = self.client(APP_ENV=environment)
                with (
                    patch.object(
                        Redis, "execute_command", AsyncMock(return_value=None)
                    ),
                    self.assertLogs("redis", level="INFO") as logs,
                ):
                    await client.get("fixture-key")
                self.assertIn("result=miss", logs.output[0])

    async def test_errors_have_separate_file_and_preserve_exception(self):
        client = self.client()
        failure = ResponseError("fixture rejected")
        with (
            patch.object(Redis, "execute_command", AsyncMock(side_effect=failure)),
            self.assertRaises(ResponseError) as caught,
        ):
            await client.set("session:key", "secret-value")
        self.assertIs(caught.exception, failure)
        self.assertTrue(flush_logs(directory=self.directory))
        output = next(self.directory.glob("redis_err_*.log")).read_text()
        self.assertIn("SET 'session:key' 'secret-value'", output)
        self.assertIn("[ERROR][redis-request][sessions]", output)
        self.assertIn("ResponseError", output)
        self.assertFalse(list(self.directory.glob("redis_[0-9]*.log")))

    async def test_warning_level_filters_normal_commands_and_retains_slow_commands(
        self,
    ):
        client = self.client(REDIS_SLOW_LOG_MS="100")
        configure_logging("WARNING", log_dir=self.directory, payloads=True)
        with patch.object(Redis, "execute_command", AsyncMock(return_value=None)):
            with self.assertNoLogs("redis", level="WARNING"):
                await client.get("fast")
            self.assertTrue(flush_logs(directory=self.directory))
            self.assertFalse(list(self.directory.glob("redis_[0-9]*.log")))
            with (
                patch(
                    "foundation.services.redis.command_log.perf_counter",
                    side_effect=[1.0, 1.25],
                ),
                self.assertLogs("redis", level="WARNING") as logs,
            ):
                await client.get("slow")
        self.assertEqual(logs.records[0].duration_ms, 250)
        self.assertIn("result=miss", logs.output[0])

    async def test_large_lua_arguments_are_bounded_without_logging_result(self):
        client = self.client()
        with (
            patch.object(Redis, "execute_command", AsyncMock(return_value=999)),
            self.assertLogs("redis", level="INFO") as logs,
        ):
            await client.eval("return " + "x" * 20000, 1, "rate:key", "actual-argument")
        self.assertLessEqual(len(logs.records[0].getMessage()), 4200)
        self.assertIn("[TRUNCATED]", logs.output[0])
        self.assertNotIn("999", logs.output[0])

    async def test_cancel_propagates_without_false_success_or_failure(self):
        client = self.client()
        with (
            patch.object(
                Redis, "execute_command", AsyncMock(side_effect=asyncio.CancelledError)
            ),
            self.assertNoLogs("redis", level="INFO"),
            self.assertNoLogs("redis_err", level="ERROR"),
            self.assertRaises(asyncio.CancelledError),
        ):
            await client.get("cancelled")

    async def test_pipeline_error_results_are_logged_even_without_raising(self):
        client = self.client()
        responses = [True, ResponseError("fixture batch failure")]
        async with client.pipeline(transaction=False) as pipe:
            pipe.set("batch:key", "value")
            pipe.get("wrong-type")
            with (
                patch.object(
                    Pipeline, "execute", AsyncMock(return_value=responses)
                ) as execute,
                self.assertLogs("redis_err", level="ERROR") as logs,
            ):
                self.assertIs(await pipe.execute(raise_on_error=False), responses)
        execute.assert_awaited_once_with(raise_on_error=False)
        self.assertIn("PIPELINE", logs.output[0])
        self.assertIn("commands=2", logs.output[0])
        self.assertIn("batch:key", logs.output[0])

    async def test_pipeline_watch_commands_and_empty_batch(self):
        client = self.client()
        async with client.pipeline() as pipe:
            with (
                patch.object(
                    Pipeline, "immediate_execute_command", AsyncMock(return_value=True)
                ),
                self.assertLogs("redis", level="INFO") as logs,
            ):
                await pipe.watch("watched")
            self.assertIn("WATCH", logs.output[0])
            with self.assertNoLogs("redis", level="INFO"):
                self.assertEqual(await pipe.execute(), [])

    async def test_concurrent_commands_keep_their_own_context(self):
        client = self.client()
        entered = 0
        ready = asyncio.Event()

        async def execute(*args, **kwargs):
            nonlocal entered
            entered += 1
            if entered == 2:
                ready.set()
            await asyncio.wait_for(ready.wait(), 1)

        async def call(identifier):
            token = request_id.set(identifier)
            try:
                await client.get(identifier)
            finally:
                request_id.reset(token)

        with (
            patch.object(Redis, "execute_command", side_effect=execute),
            self.assertLogs("redis", level="INFO") as logs,
        ):
            await asyncio.gather(call("first"), call("second"))
        self.assertEqual({r.request_id for r in logs.records}, {"first", "second"})
        self.assertEqual(request_id.get(), "redis-request")

    async def test_preview_failure_does_not_change_success_or_original_error(self):
        class UnusualKey(str):
            def __getitem__(self, item):
                raise RuntimeError("fixture preview failure")

        client = self.client()
        key = UnusualKey("valid-key")
        with (
            patch.object(Redis, "execute_command", AsyncMock(return_value=True)),
            self.assertLogs("redis", level="INFO") as logs,
        ):
            self.assertTrue(await client.set(key, "value"))
        self.assertIn("[PREVIEW UNAVAILABLE]", logs.output[0])
        failure = ResponseError("fixture original failure")
        with (
            patch.object(Redis, "execute_command", AsyncMock(side_effect=failure)),
            self.assertRaises(ResponseError) as caught,
        ):
            await client.set(key, "value")
        self.assertIs(caught.exception, failure)
        self.assertEqual(client.command_logger.logging_failures, 2)

    async def test_broken_log_handler_does_not_turn_success_into_failure(self):
        client = self.client()
        with (
            patch.object(Redis, "execute_command", AsyncMock(return_value=True)),
            patch(
                "foundation.services.redis.command_log.logger.log",
                side_effect=RuntimeError("fixture handler failed"),
            ),
        ):
            self.assertTrue(await client.set("key", "value"))
        self.assertEqual(client.command_logger.logging_failures, 1)

    async def test_bytearray_preview_preserves_actual_argument(self):
        client = self.client()
        value = bytearray(b"actual-bytes")
        with (
            patch.object(
                Redis, "execute_command", AsyncMock(return_value=True)
            ) as execute,
            self.assertLogs("redis", level="INFO") as logs,
        ):
            self.assertTrue(await client.set("bytearray-key", value))
        self.assertIs(execute.call_args.args[2], value)
        self.assertIn("actual-bytes", logs.output[0])


class RedisLogSettingsTests(unittest.TestCase):
    def test_defaults_overrides_named_profiles_and_validation(self):
        self.assertEqual(settings().profile(REDIS).slow_log_ms, 100)
        config = settings(
            REDIS_SLOW_LOG_MS="25",
            REDIS_SESSIONS_HOST="fixture.invalid",
        )
        self.assertEqual(config.profile(REDIS, "sessions").slow_log_ms, 25)
        for value in ("0", "60001", "bad"):
            with self.subTest(value=value), self.assertRaises(ConfigurationError):
                settings(REDIS_SLOW_LOG_MS=value)
