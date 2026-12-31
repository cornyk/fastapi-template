"""Provider failure reasons: each service names the settings to check, safely.

Reasons are shown on terminals and in health reports, so every case also checks
that configured values (hosts, users, keys) never appear in the text, and that
errors of other clients built on the same library are not misattributed.
"""

import unittest
from unittest.mock import AsyncMock, patch

import httpx
import psycopg
import psycopg.errors
import redis.exceptions
import sqlalchemy.exc

from foundation.core.config.service import ServiceProvider, describe_service_failure
from foundation.services.database.provider import DATABASE
from foundation.services.meilisearch.client import (
    MeilisearchClient,
    MeilisearchPoolExhaustedError,
    MeilisearchStatusError,
    MeilisearchTimeoutError,
    MeilisearchUnreachableError,
)
from foundation.services.meilisearch.provider import MEILISEARCH
from foundation.services.queue.beanstalk import BeanstalkQueue, QueueConnectionError
from foundation.services.queue.protocol import ProtocolError
from foundation.services.queue.provider import BEANSTALKD
from foundation.services.redis.provider import REDIS
from tests.foundation.support import settings

PROVIDERS = (DATABASE, REDIS, MEILISEARCH, BEANSTALKD)
# Values from the shared fixture configuration that must never be echoed.
SECRETS = ("private-password", "redis-secret", "search-secret", "127.0.0.1")


class ReasonAssertions(unittest.TestCase):
    def assert_reason(self, provider, error, *fragments):
        reason = provider.describe_failure(error)
        self.assertIsNotNone(reason, type(error).__name__)
        for fragment in fragments:
            self.assertIn(fragment, reason)
        for secret in SECRETS:
            self.assertNotIn(secret, reason)
        return reason


class DatabaseReasonTests(ReasonAssertions):
    def test_rejected_login_without_sqlstate_names_credentials_only(self):
        # libpq reports connection-time failures without SQLSTATE; the text
        # selects the category but is never echoed (it holds host and user).
        error = psycopg.OperationalError(
            'connection failed: connection to server at "10.9.8.7", port 5432 '
            'failed: FATAL:  password authentication failed for user "app_user"'
        )
        reason = self.assert_reason(
            DATABASE,
            error,
            "rejected the credentials",
            "DATABASE_<NAME>_USERNAME",
            "DATABASE_<NAME>_PASSWORD",
        )
        self.assertNotIn("10.9.8.7", reason)
        self.assertNotIn("app_user", reason)

    def test_sqlstate_categories(self):
        cases = (
            (psycopg.errors.InvalidPassword("x"), "rejected the credentials"),
            (psycopg.errors.InvalidCatalogName("x"), "DATABASE_<NAME>_NAME"),
            (psycopg.errors.TooManyConnections("x"), "DATABASE_POOL_SIZE"),
            (psycopg.errors.QueryCanceled("x"), "DATABASE_STATEMENT_TIMEOUT_MS"),
            (psycopg.errors.ConnectionFailure("x"), "DATABASE_<NAME>_HOST"),
            (psycopg.errors.ConnectionTimeout("x"), "timed out"),
            (psycopg.OperationalError("connection refused"), "connection failed"),
        )
        for error, fragment in cases:
            with self.subTest(error=type(error).__name__):
                self.assert_reason(DATABASE, error, fragment)

    def test_sqlalchemy_wrapping_and_pool_exhaustion(self):
        wrapped = sqlalchemy.exc.OperationalError(
            "SELECT 1", {}, psycopg.errors.InvalidPassword("x")
        )
        self.assert_reason(DATABASE, wrapped, "rejected the credentials")
        self.assert_reason(
            DATABASE, sqlalchemy.exc.TimeoutError("pool"), "pool is exhausted"
        )

    def test_ordinary_sql_errors_are_not_configuration_problems(self):
        self.assertIsNone(
            DATABASE.describe_failure(psycopg.errors.UniqueViolation("dup"))
        )
        self.assertIsNone(DATABASE.describe_failure(ValueError("x")))


class RedisReasonTests(ReasonAssertions):
    def test_categories(self):
        cases = (
            (redis.exceptions.AuthenticationError("x"), "REDIS_<NAME>_PASSWORD"),
            (redis.exceptions.NoPermissionError("NOPERM"), "ACL"),
            (redis.exceptions.TimeoutError("x"), "timed out"),
            (redis.exceptions.ConnectionError("x"), "REDIS_<NAME>_SSL"),
            (redis.exceptions.ResponseError("ERR invalid DB index"), "REDIS_<NAME>_DB"),
        )
        for error, fragment in cases:
            with self.subTest(error=type(error).__name__):
                self.assert_reason(REDIS, error, fragment)

    def test_authentication_is_described_but_never_temporary(self):
        # AuthenticationError subclasses ConnectionError in redis-py.
        error = redis.exceptions.AuthenticationError("x")
        self.assertIn("credentials", REDIS.describe_failure(error))
        self.assertFalse(REDIS.is_unavailable(error))

    def test_other_replies_are_unknown(self):
        self.assertIsNone(
            REDIS.describe_failure(redis.exceptions.ResponseError("WRONGTYPE"))
        )


class MeilisearchReasonTests(ReasonAssertions, unittest.IsolatedAsyncioTestCase):
    def client(self, respond):
        search = MeilisearchClient(
            settings().profile(MEILISEARCH),
            client=httpx.AsyncClient(transport=httpx.MockTransport(respond)),
        )
        self.addAsyncCleanup(search.close)
        return search

    async def failure(self, respond):
        with self.assertRaises(Exception) as caught:
            await self.client(respond).request("GET", "/indexes")
        return caught.exception

    async def test_rejected_key_is_a_configuration_error(self):
        async def respond(request):
            return httpx.Response(403, json={"code": "invalid_api_key"})

        error = await self.failure(respond)
        self.assertIsInstance(error, MeilisearchStatusError)
        # Existing handlers that catch the httpx type keep working.
        self.assertIsInstance(error, httpx.HTTPStatusError)
        self.assertEqual(error.response.status_code, 403)
        self.assert_reason(
            MEILISEARCH,
            error,
            "rejected the API key (HTTP 403 invalid_api_key)",
            "MEILISEARCH_<NAME>_API_KEY",
        )
        self.assertFalse(MEILISEARCH.is_unavailable(error))

    async def test_transport_failures_and_5xx_are_temporary(self):
        async def refused(request):
            raise httpx.ConnectError("refused", request=request)

        async def slow(request):
            raise httpx.ReadTimeout("slow", request=request)

        async def overloaded(request):
            return httpx.Response(503, json={"code": "internal"})

        async def busy(request):
            # httpx raises PoolTimeout when no pooled connection frees in time.
            raise httpx.PoolTimeout("busy", request=request)

        cases = (
            (refused, MeilisearchUnreachableError, httpx.ConnectError, "SCHEME"),
            (slow, MeilisearchTimeoutError, httpx.ReadTimeout, "timed out"),
            (
                busy,
                MeilisearchPoolExhaustedError,
                httpx.PoolTimeout,
                "MEILISEARCH_MAX_CONNECTIONS",
            ),
            (overloaded, MeilisearchStatusError, type(None), "server error"),
        )
        for respond, expected, cause, fragment in cases:
            with self.subTest(handler=respond.__name__):
                error = await self.failure(respond)
                self.assertIsInstance(error, expected)
                if cause is not type(None):
                    self.assertIsInstance(error.__cause__, cause)
                self.assertTrue(MEILISEARCH.is_unavailable(error))
                self.assert_reason(MEILISEARCH, error, fragment)

    async def test_untrusted_error_codes_are_not_echoed(self):
        async def respond(request):
            return httpx.Response(400, json={"code": "<b>search-secret</b>"})

        error = await self.failure(respond)
        self.assert_reason(MEILISEARCH, error, "HTTP 400 unknown")

    async def test_redirects_still_fail(self):
        async def respond(request):
            return httpx.Response(302, headers={"Location": "https://elsewhere"})

        self.assertIsInstance(await self.failure(respond), MeilisearchStatusError)

    def test_other_httpx_clients_are_not_attributed(self):
        request = httpx.Request("GET", "https://partner.invalid/")
        foreign = (
            httpx.HTTPStatusError(
                "x", request=request, response=httpx.Response(401, request=request)
            ),
            httpx.ConnectError("x", request=request),
        )
        for error in foreign:
            with self.subTest(error=type(error).__name__):
                self.assertIsNone(MEILISEARCH.describe_failure(error))
                self.assertFalse(MEILISEARCH.is_unavailable(error))


class QueueReasonTests(ReasonAssertions, unittest.IsolatedAsyncioTestCase):
    async def connect_failure(self, error):
        queue = BeanstalkQueue(settings().profile(BEANSTALKD))
        with (
            patch(
                "foundation.services.queue.beanstalk.asyncio.open_connection",
                AsyncMock(side_effect=error),
            ),
            self.assertRaises(QueueConnectionError) as caught,
        ):
            async with queue.connection():
                self.fail("connection must not be lent")
        return caught.exception

    async def test_connection_failures_are_wrapped_and_temporary(self):
        for cause, fragment in (
            (ConnectionRefusedError("refused"), "unreachable"),
            (TimeoutError(), "timed out"),
        ):
            with self.subTest(cause=type(cause).__name__):
                error = await self.connect_failure(cause)
                self.assertIs(error.__cause__, cause)
                # Still an OSError, so existing socket handlers keep matching.
                self.assertIsInstance(error, OSError)
                self.assertTrue(BEANSTALKD.is_unavailable(error))
                self.assert_reason(BEANSTALKD, error, fragment, "BEANSTALKD_<NAME>_")

    def test_protocol_errors_and_foreign_oserrors(self):
        self.assert_reason(
            BEANSTALKD, ProtocolError("Unexpected queue response"), "unexpected reply"
        )
        self.assertIsNone(BEANSTALKD.describe_failure(ConnectionRefusedError()))
        self.assertFalse(BEANSTALKD.is_unavailable(ConnectionRefusedError()))


class ChainTests(unittest.TestCase):
    def test_causes_and_contexts_are_searched(self):
        try:
            try:
                raise redis.exceptions.AuthenticationError("x")
            except redis.exceptions.RedisError as original:
                raise RuntimeError("wrapped") from original
        except RuntimeError as error:
            reason = describe_service_failure(error, PROVIDERS)
        self.assertIn("Redis rejected the credentials", reason)

        try:
            try:
                raise QueueConnectionError("x")
            except OSError:
                raise KeyError("implicit context") from None
        except KeyError as error:
            # ``from None`` suppresses display, but the context is still recorded.
            self.assertIsNotNone(describe_service_failure(error, PROVIDERS))

    def test_cycles_terminate_and_unknown_errors_return_none(self):
        first, second = ValueError("a"), ValueError("b")
        first.__cause__, second.__cause__ = second, first
        self.assertIsNone(describe_service_failure(first, PROVIDERS))

    def test_a_failing_provider_does_not_mask_the_others(self):
        class Broken(ServiceProvider):
            key = "broken"
            env_prefix = "BROKEN"
            profile_fields = ()

            def parse_profile(self, reader, **_):
                raise AssertionError("not parsed")

            def create(self, config):
                raise AssertionError("not created")

            def describe_failure(self, error):
                raise RuntimeError("diagnostics bug")

        reason = describe_service_failure(
            redis.exceptions.TimeoutError("x"), (Broken(), REDIS)
        )
        self.assertIn("Redis timed out", reason)


if __name__ == "__main__":
    unittest.main()
