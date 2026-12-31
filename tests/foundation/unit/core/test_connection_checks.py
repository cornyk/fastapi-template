"""Per-connection check policies: parsing, readiness selection and startup checks.

STARTUP_CHECK and READINESS are operator choices attached to configured
connections; they never declare a connection on their own, and an empty HOST
means the connection is not configured.
"""

import asyncio
import unittest
from unittest.mock import AsyncMock

import redis.exceptions

from foundation.core.config.settings import (
    ConfigurationError,
    ConnectionChecks,
    Settings,
)
from foundation.core.resources.runtime import (
    Runtime,
    StartupCheckError,
    StartupCheckWarning,
    check_startup,
)
from foundation.core.resources.scope import HostResource, open_scope
from foundation.services.database.provider import DATABASE
from foundation.services.redis.provider import REDIS
from tests.foundation.support import BASE_ENV, PROVIDERS, settings


class Probe:
    """A runtime adapter whose ping result or failure is chosen by the test."""

    def __init__(self, *, healthy=True, error=None):
        self.healthy, self.error, self.pings = healthy, error, 0

    async def ping(self):
        self.pings += 1
        if self.error is not None:
            raise self.error
        return self.healthy

    async def close(self):
        pass


class PolicyParsingTests(unittest.TestCase):
    def test_defaults_are_warn_and_entry_readiness(self):
        values = BASE_ENV | {"REDIS_DEFAULT_STARTUP_CHECK": ""}
        config = Settings.from_mapping(values, providers=PROVIDERS)
        self.assertEqual(
            config.connection_checks("redis", "default"), ConnectionChecks()
        )
        self.assertEqual(ConnectionChecks(), ConnectionChecks("warn", None))
        # Unknown connections fall back to the defaults as well.
        self.assertEqual(config.connection_checks("redis", "absent").startup, "warn")

    def test_explicit_values_per_connection(self):
        config = settings(
            REDIS_DEFAULT_STARTUP_CHECK="Strict",
            REDIS_DEFAULT_READINESS="false",
            MEILISEARCH_DEFAULT_READINESS="true",
        )
        self.assertEqual(
            config.connection_checks("redis", "default"),
            ConnectionChecks("strict", False),
        )
        self.assertTrue(config.connection_checks("meilisearch", "default").readiness)
        self.assertEqual(config.connection_checks("database", "default").startup, "off")

    def test_invalid_values_name_the_key(self):
        with self.assertRaises(ConfigurationError) as caught:
            settings(REDIS_DEFAULT_STARTUP_CHECK="maybe", REDIS_DEFAULT_READINESS="yes")
        message = str(caught.exception)
        self.assertIn(
            "REDIS_DEFAULT_STARTUP_CHECK: expected off, warn or strict", message
        )
        self.assertIn("REDIS_DEFAULT_READINESS: expected true or false", message)

    def test_policy_keys_alone_do_not_declare_a_connection(self):
        # Policies for a connection that has no fields (usually a misspelled
        # name) are rejected instead of being silently ignored.
        with self.assertRaises(ConfigurationError) as caught:
            settings(REDIS_CACHE_STARTUP_CHECK="strict", REDIS_CACHE_READINESS="true")
        self.assertIn(
            "REDIS_CACHE_STARTUP_CHECK: no such connection", str(caught.exception)
        )
        with self.assertRaises(ConfigurationError) as caught:
            settings(REDIS_STARTUP_CHECK="off")
        self.assertIn("use explicit DEFAULT connection name", str(caught.exception))

    def test_empty_host_means_not_configured(self):
        # 回归：照抄 .env.example 留空 HOST（带默认端口）曾报 HOST: required。
        others = {
            key: value
            for key, value in BASE_ENV.items()
            if not key.startswith("REDIS_")
        }
        values = others | {"REDIS_DEFAULT_HOST": " ", "REDIS_DEFAULT_PORT": "6379"}
        config = Settings.from_mapping(values, providers=PROVIDERS)
        self.assertEqual(dict(config.profiles(REDIS)), {})
        # A required connection still has to be configured.
        with self.assertRaisesRegex(ConfigurationError, "REDIS_DEFAULT_HOST: required"):
            Settings.from_mapping(
                values, providers=PROVIDERS, required=((REDIS, "default"),)
            )

    def test_missing_host_key_with_other_fields_is_still_incomplete(self):
        values = {
            key: value for key, value in BASE_ENV.items() if key != "REDIS_DEFAULT_HOST"
        }
        with self.assertRaisesRegex(ConfigurationError, "REDIS_DEFAULT_HOST: required"):
            Settings.from_mapping(values, providers=PROVIDERS)


class ReadinessSelectionTests(unittest.IsolatedAsyncioTestCase):
    def runtime(self, config):
        self.probes = {
            "database": Probe(),
            "redis": Probe(error=redis.exceptions.ConnectionError("x")),
            "meilisearch": Probe(),
            "queue": Probe(),
        }
        return Runtime(
            config, {key: {"default": probe} for key, probe in self.probes.items()}
        )

    async def test_unset_connections_follow_the_entry_defaults(self):
        runtime = self.runtime(settings())
        with self.assertLogs("app", "WARNING"):
            report = await runtime.readiness((DATABASE, REDIS))
        self.assertEqual(report, {"postgresql": "ok", "redis": "unavailable"})
        self.assertEqual(self.probes["meilisearch"].pings, 0)

    async def test_each_connection_can_opt_in_or_out(self):
        runtime = self.runtime(
            settings(
                REDIS_DEFAULT_READINESS="false", MEILISEARCH_DEFAULT_READINESS="true"
            )
        )
        report = await runtime.readiness((DATABASE, REDIS))
        self.assertEqual(report, {"postgresql": "ok", "meilisearch": "ok"})
        self.assertEqual(self.probes["redis"].pings, 0)


class StartupCheckTests(unittest.IsolatedAsyncioTestCase):
    async def run_check(self, config, adapters):
        report = AsyncMock()
        await check_startup(config, Runtime(config, adapters), report=report)
        return report

    async def test_all_off_probes_nothing(self):
        # The test environment turns every connection off; the runtime is untouched.
        report = AsyncMock()
        await check_startup(settings(), object(), report=report)
        report.assert_not_awaited()

    async def test_warn_failures_are_reported_once_and_startup_continues(self):
        config = settings(
            REDIS_DEFAULT_STARTUP_CHECK="warn", MEILISEARCH_DEFAULT_STARTUP_CHECK="warn"
        )
        rejected = Probe(error=redis.exceptions.AuthenticationError("redis-secret"))
        with self.assertLogs("app", "INFO") as logs:
            report = await self.run_check(
                config,
                {
                    "redis": {"default": rejected},
                    "meilisearch": {"default": Probe()},
                },
            )
        report.assert_awaited_once()
        (warning,) = report.await_args.args
        self.assertIsInstance(warning, StartupCheckWarning)
        self.assertIn("redis: Redis rejected the credentials", str(warning))
        self.assertNotIn("meilisearch", str(warning))
        self.assertNotIn("redis-secret", str(warning))
        self.assertIn("startup_check checked=2 failed=1", str(logs.output))

    async def test_strict_failure_refuses_to_start_and_lists_every_failure(self):
        config = settings(
            REDIS_DEFAULT_STARTUP_CHECK="strict",
            BEANSTALKD_DEFAULT_STARTUP_CHECK="warn",
        )
        with (
            self.assertLogs("app", "WARNING"),
            self.assertRaises(StartupCheckError) as caught,
        ):
            await self.run_check(
                config,
                {
                    "redis": {"default": Probe(error=redis.exceptions.TimeoutError())},
                    "queue": {"default": Probe(healthy=False)},
                },
            )
        message = str(caught.exception)
        # A configuration-class failure: commands and workers exit with status 2.
        self.assertIsInstance(caught.exception, ConfigurationError)
        self.assertIn("redis: Redis timed out", message)
        self.assertIn("beanstalkd: the service reported it is not ready", message)

    async def test_success_reports_nothing(self):
        config = settings(REDIS_DEFAULT_STARTUP_CHECK="strict")
        report = await self.run_check(config, {"redis": {"default": Probe()}})
        report.assert_not_awaited()

    async def test_open_scope_checks_before_host_resources_open(self):
        opened = []

        async def dependency():
            return None

        class Opened:
            async def __aenter__(self):
                opened.append("resource")

            async def __aexit__(self, *exc):
                return False

        config = settings(REDIS_DEFAULT_STARTUP_CHECK="strict")
        failing = Probe(error=redis.exceptions.ConnectionError("x"))
        factories = {
            "database": lambda _: Probe(),
            "redis": lambda _: failing,
            "meilisearch": lambda _: Probe(),
            "queue": lambda _: Probe(),
        }
        with self.assertLogs("app", "WARNING"), self.assertRaises(StartupCheckError):
            async with open_scope(
                config,
                (HostResource(dependency, lambda runtime: Opened()),),
                factories=factories,
                startup_report=AsyncMock(),
            ):
                self.fail("the scope must not open")
        self.assertEqual(opened, [])
        # Without a report callback (one-shot commands), nothing is probed.
        async with open_scope(config, factories=factories):
            pass
        self.assertEqual(failing.pings, 1)

    async def test_checks_share_one_deadline(self):
        class Slow(Probe):
            async def ping(self):
                await asyncio.Event().wait()

        config = settings(IO_TIMEOUT_SECONDS="1", REDIS_DEFAULT_STARTUP_CHECK="strict")
        with (
            self.assertLogs("app", "WARNING"),
            self.assertRaisesRegex(
                StartupCheckError, "no answer within IO_TIMEOUT_SECONDS"
            ),
        ):
            await self.run_check(config, {"redis": {"default": Slow()}})


if __name__ == "__main__":
    unittest.main()
