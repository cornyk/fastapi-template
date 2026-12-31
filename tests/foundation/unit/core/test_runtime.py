"""Async runtime ownership and selective service assembly."""

import asyncio
import json
import subprocess
import sys
import unittest
from traceback import format_exception

import anyio
import redis.exceptions

from foundation.core.config.settings import ConfigurationError, Settings
from foundation.core.resources.runtime import Runtime, open_runtime
from foundation.services.database.provider import DATABASE
from foundation.services.meilisearch.provider import MEILISEARCH
from foundation.services.queue.provider import BEANSTALKD
from foundation.services.redis.provider import REDIS
from tests.foundation.support import BACKEND, BASE_ENV

# 框架自带的四个 provider；foundation 测试不依赖项目的启用清单。
PROVIDERS = (DATABASE, REDIS, MEILISEARCH, BEANSTALKD)


def settings(**overrides):
    """foundation 运行时测试只使用通用连接，不引入项目队列连接。"""
    return Settings.from_mapping(BASE_ENV | overrides, providers=PROVIDERS)


class Resource:
    def __init__(self, name, events, *, health_failure=False, close_failure=False):
        self.name = name
        self.events = events
        self.health_failure = health_failure
        self.close_failure = close_failure

    async def close(self):
        self.events.append("close:" + self.name)
        if self.close_failure:
            raise OSError("private-password")

    async def ping(self):
        self.events.append("ping:" + self.name)
        if self.health_failure:
            raise OSError("private-password")
        return True


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_readiness_limits_concurrency_and_uses_one_deadline_for_named_profiles(
        self,
    ):
        entered, closed = [], []

        class Slow(Resource):
            async def ping(self):
                entered.append(self.name)
                try:
                    await asyncio.Event().wait()
                finally:
                    closed.append(self.name)

        profiles = {str(i): Slow(str(i), []) for i in range(8)}
        runtime = Runtime(
            settings(IO_TIMEOUT_SECONDS="1"),
            {"redis": profiles},
        )
        with self.assertLogs("app", "WARNING"):
            report = await runtime.health()
        self.assertEqual(report, {f"redis:{name}": "unavailable" for name in profiles})
        self.assertEqual(len(entered), 4)
        self.assertCountEqual(closed, entered)

    async def test_close_finishes_under_level_cancellation(self):
        await self.assert_close_completes("level")

    async def test_close_finishes_under_repeated_task_cancellation(self):
        await self.assert_close_completes("repeated")

    async def assert_close_completes(self, mode):
        work, exiting, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
        events = []

        class Slow(Resource):
            async def close(self):
                exiting.set()
                await finish.wait()
                events.append("closed")

        async def body():
            async with open_runtime(
                settings(),
                {"redis": lambda _: Slow("redis", [])},
                required=((REDIS, "default"),),
            ):
                work.set()
                await asyncio.Event().wait()

        if mode == "level":
            async with anyio.create_task_group() as group:
                group.start_soon(body)
                await work.wait()
                group.cancel_scope.cancel()
                with anyio.CancelScope(shield=True):
                    await exiting.wait()
                    finish.set()
        else:
            task = asyncio.create_task(body())
            await work.wait()
            task.cancel("first")
            await exiting.wait()
            task.cancel("second")
            finish.set()
            with self.assertRaises(asyncio.CancelledError) as caught:
                await task
            self.assertEqual(caught.exception.args, ("first",))
        self.assertEqual(events, ["closed"])

    def factories(self, events, *, fail=None, health_fail=None, close_fail=None):
        def make(name):
            def factory(config):
                label = name + (":" + config.name if config.name != "default" else "")
                if label == fail:
                    raise RuntimeError("startup failed")
                events.append("open:" + label)
                return Resource(
                    label,
                    events,
                    health_failure=label == health_fail,
                    close_failure=label == close_fail,
                )

            return factory

        kinds = ("database", "redis", "meilisearch", "queue")
        return {name: make(name) for name in kinds}

    async def test_lifecycle_closes_every_resource_in_reverse_order(self):
        events = []
        async with open_runtime(settings(), self.factories(events)):
            self.assertEqual(
                events,
                ["open:database", "open:redis", "open:meilisearch", "open:queue"],
            )
        self.assertEqual(
            events[-4:],
            ["close:queue", "close:meilisearch", "close:redis", "close:database"],
        )

    async def test_runtime_opens_only_configured_profiles(self):
        events = []
        config = Settings.from_mapping(
            {"REDIS_DEFAULT_HOST": "redis.test"}, providers=PROVIDERS
        )
        async with open_runtime(
            config,
            self.factories(events),
            required=((REDIS, "default"),),
        ) as runtime:
            self.assertIs(runtime.get(REDIS), runtime.adapters["redis"]["default"])
            self.assertEqual(await runtime.health(), {"redis": "ok"})
            with self.assertRaises(KeyError):
                runtime.get(DATABASE)
        self.assertEqual(events, ["open:redis", "ping:redis", "close:redis"])

    async def test_health_probes_only_the_selected_kinds(self):
        events = []
        async with open_runtime(settings(), self.factories(events)) as runtime:
            report = await runtime.health((DATABASE, REDIS))
        self.assertEqual(report, {"postgresql": "ok", "redis": "ok"})
        self.assertNotIn("ping:queue", events)
        self.assertNotIn("ping:meilisearch", events)

    async def test_missing_required_connection_fails_before_any_construction(self):
        events = []
        config = Settings.from_mapping(
            {"REDIS_DEFAULT_HOST": "redis.test"}, providers=PROVIDERS
        )
        with self.assertRaises(ConfigurationError):
            async with open_runtime(
                config,
                self.factories(events),
                required=(
                    (REDIS, "default"),
                    (DATABASE, "default"),
                ),
            ):
                self.fail("Missing database must fail")
        self.assertEqual(events, [])

    async def test_named_connections_are_owned_and_checked_independently(self):
        events = []
        config = settings(
            DATABASE_ANALYTICS_DRIVER="postgresql",
            DATABASE_ANALYTICS_HOST="db.test",
            DATABASE_ANALYTICS_USERNAME="analytics-user",
            DATABASE_ANALYTICS_PASSWORD="analytics-password",
            DATABASE_ANALYTICS_NAME="analytics",
        )
        async with open_runtime(config, self.factories(events)) as runtime:
            self.assertIsNot(runtime.get(DATABASE), runtime.get(DATABASE, "analytics"))
            self.assertIn("postgresql:analytics", await runtime.health())
        self.assertEqual(events.count("close:database:analytics"), 1)

    async def test_named_only_connection_has_no_default_alias(self):
        events = []
        config = Settings.from_mapping(
            {"REDIS_SESSIONS_HOST": "redis.test"}, providers=PROVIDERS
        )
        async with open_runtime(config, self.factories(events)) as runtime:
            self.assertEqual(await runtime.health(), {"redis:sessions": "ok"})
            self.assertIsNotNone(runtime.get(REDIS, "sessions"))
            with self.assertRaises(KeyError):
                runtime.get(REDIS)

    async def test_partial_initialization_releases_already_created_resources(self):
        for fail in ("meilisearch", "database:analytics"):
            events = []
            config = settings(
                DATABASE_ANALYTICS_DRIVER="postgresql",
                DATABASE_ANALYTICS_HOST="db.test",
                DATABASE_ANALYTICS_USERNAME="analytics-user",
                DATABASE_ANALYTICS_PASSWORD="analytics-password",
                DATABASE_ANALYTICS_NAME="analytics",
            )
            with (
                self.subTest(fail=fail),
                self.assertRaisesRegex(RuntimeError, "startup failed"),
            ):
                async with open_runtime(config, self.factories(events, fail=fail)):
                    self.fail("Construction must fail")
            opened = [
                value.removeprefix("open:")
                for value in events
                if value.startswith("open:")
            ]
            closed = [
                value.removeprefix("close:")
                for value in events
                if value.startswith("close:")
            ]
            self.assertEqual(closed, opened[::-1])

    async def test_failed_probe_does_not_skip_services_or_leak_details(self):
        events = []
        async with open_runtime(
            settings(), self.factories(events, health_fail="database")
        ) as runtime:
            with self.assertLogs("app", level="WARNING") as logs:
                report = await runtime.health()
        self.assertEqual(
            report,
            {
                "postgresql": "unavailable",
                "redis": "ok",
                "meilisearch": "ok",
                "beanstalkd": "ok",
            },
        )
        self.assertNotIn("private-password", str(logs.output))

    async def test_diagnose_reports_the_provider_reason_without_values(self):
        # 回归：Key 或密码配错时 check:services 只显示 unavailable，没有原因。
        events = []

        class Rejected(Resource):
            async def ping(self):
                raise redis.exceptions.AuthenticationError("WRONGPASS redis-secret")

        class NotReady(Resource):
            async def ping(self):
                return False

        factories = self.factories(events, health_fail="database") | {
            "redis": lambda _: Rejected("redis", events),
            "meilisearch": lambda _: NotReady("meilisearch", events),
        }
        async with open_runtime(settings(), factories) as runtime:
            with self.assertLogs("app", level="WARNING") as logs:
                report = await runtime.diagnose()
            with self.assertLogs("app", level="WARNING"):
                public = await runtime.health()
        self.assertEqual(
            report,
            {
                # 不识别的异常只给类型。
                "postgresql": "unavailable: OSError during the check",
                "redis": "unavailable: Redis rejected the credentials; check "
                "REDIS_<NAME>_USERNAME and REDIS_<NAME>_PASSWORD",
                "meilisearch": "unavailable: the service reported it is not ready",
                "beanstalkd": "ok",
            },
        )
        # 公开就绪接口仍只有状态，原因只进日志。
        self.assertEqual(
            public,
            {
                "postgresql": "unavailable",
                "redis": "unavailable",
                "meilisearch": "unavailable",
                "beanstalkd": "ok",
            },
        )
        output = str(logs.output)
        self.assertIn("reason=Redis rejected the credentials", output)
        for secret in ("private-password", "redis-secret", "WRONGPASS"):
            self.assertNotIn(secret, output)
            self.assertNotIn(secret, str(report))

    async def test_diagnose_names_the_timeout_setting(self):
        class Slow(Resource):
            async def ping(self):
                await asyncio.Event().wait()

        runtime = Runtime(
            settings(IO_TIMEOUT_SECONDS="1"), {"redis": {"default": Slow("r", [])}}
        )
        with self.assertLogs("app", "WARNING"):
            report = await runtime.diagnose()
        self.assertEqual(
            report, {"redis": "unavailable: no answer within IO_TIMEOUT_SECONDS (1s)"}
        )

    async def test_cleanup_failure_preserves_original_error_and_closes_other_resources(
        self,
    ):
        events = []
        with self.assertRaisesRegex(ValueError, "original"):
            async with open_runtime(
                settings(), self.factories(events, close_fail="queue")
            ):
                raise ValueError("original")
        self.assertEqual(
            events[-4:],
            ["close:queue", "close:meilisearch", "close:redis", "close:database"],
        )

    async def test_cleanup_failure_remains_in_original_error_diagnostics(self):
        events = []
        original = ValueError("original operation failed")
        cause = RuntimeError("original operation cause")
        with self.assertRaises(ValueError) as caught:
            async with open_runtime(
                settings(), self.factories(events, close_fail="queue")
            ):
                raise original from cause
        self.assertIs(caught.exception, original)
        self.assertIs(original.__cause__, cause)
        trace = "".join(format_exception(original))
        self.assertIn("OSError: private-password", trace)
        self.assertEqual(
            events[-4:],
            ["close:queue", "close:meilisearch", "close:redis", "close:database"],
        )

    async def test_cancellation_closes_resources_and_propagates(self):
        events = []
        entered = asyncio.Event()

        async def run():
            async with open_runtime(settings(), self.factories(events)):
                entered.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(run())
        async with asyncio.timeout(1):
            await entered.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(
            events[-4:],
            ["close:queue", "close:meilisearch", "close:redis", "close:database"],
        )

    async def test_probe_timeout_is_unavailable_and_remaining_services_are_checked(
        self,
    ):
        events = []

        class SlowResource(Resource):
            async def ping(self):
                await asyncio.Event().wait()

        factories = self.factories(events) | {
            "database": lambda _: SlowResource("database", events)
        }
        async with open_runtime(settings(IO_TIMEOUT_SECONDS="1"), factories) as runtime:
            with self.assertLogs("app", level="WARNING"):
                result = await runtime.health()
        self.assertEqual(result["postgresql"], "unavailable")
        self.assertEqual(result["beanstalkd"], "ok")

    async def test_cleanup_timeout_propagates_and_other_resources_still_close(self):
        events = []

        class SlowResource(Resource):
            async def close(self):
                events.append("close:" + self.name)
                await asyncio.Event().wait()

        factories = self.factories(events) | {
            "queue": lambda _: SlowResource("queue", events)
        }
        with self.assertRaises(TimeoutError):
            async with open_runtime(settings(IO_TIMEOUT_SECONDS="1"), factories):
                pass
        self.assertEqual(
            events[-4:],
            ["close:queue", "close:meilisearch", "close:redis", "close:database"],
        )


class OptionalSdkTests(unittest.TestCase):
    def test_resource_modules_load_service_sdks_only_when_profiles_open(self):
        script = """
import asyncio, json, sys
import foundation.core.resources.runtime as runtime
import foundation.core.resources.bindings, foundation.core.resources.scope
import foundation.http.application, foundation.services.queue.worker
from foundation.core.config.settings import Settings
names = ('sqlalchemy', 'sqlmodel', 'psycopg', 'redis', 'httpx')
before = [name for name in names if name in sys.modules]

async def main():
    from foundation.services.redis.provider import REDIS
    config = Settings.from_mapping(
        {'REDIS_DEFAULT_HOST': 'redis.invalid'}, providers=(REDIS,)
    )
    async with runtime.open_runtime(config):
        pass

asyncio.run(main())
after = [name for name in names if name in sys.modules]
print(json.dumps([before, after]))
"""
        result = subprocess.run(
            [sys.executable, "-c", script],
            cwd=BACKEND,
            capture_output=True,
            text=True,
            check=True,
            timeout=20,
        )
        before, after = json.loads(result.stdout)
        self.assertEqual(before, [])
        # 只配置 Redis 时只加载 redis-py，不加载数据库与搜索的客户端库。
        self.assertEqual(after, ["redis"])
