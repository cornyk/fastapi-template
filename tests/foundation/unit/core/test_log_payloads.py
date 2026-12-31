"""默认日志不含 SQL/Redis 参数、HTTP 正文、请求头、查询串和 URL 路径中的凭据。"""

import unittest
from unittest.mock import AsyncMock, patch

import httpx
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlmodel import create_engine

from foundation.core.logging.safety import exception_text, payloads_logged
from foundation.core.logging.setup import configure_logging
from foundation.http.middleware.access_log import BodyPreview, query_value
from foundation.http.outbound import send_request
from foundation.services.database.provider import DATABASE
from foundation.services.database.sql_log import install_sql_logging
from foundation.services.redis.client import create_redis
from foundation.services.redis.provider import REDIS
from tests.foundation.support import (
    isolated_logging,
    payload_logging,
    settings,
)

SECRET = "fixture-secret"


class DefaultPayloadLoggingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(payload_logging(False))

    def test_setting_defaults_to_off_and_configures_the_process(self):
        self.assertFalse(settings().log_payloads)
        self.assertTrue(settings(LOG_PAYLOADS="true").log_payloads)
        with isolated_logging() as directory:
            configure_logging("INFO", log_dir=directory, payloads=True)
            self.assertTrue(payloads_logged())
            configure_logging("INFO", log_dir=directory)
            self.assertFalse(payloads_logged())

    def test_access_queries_and_bodies_record_sizes_only(self):
        self.assertEqual(query_value(b""), "-")
        self.assertEqual(query_value(b"token=abc"), "[OMITTED bytes=9]")
        body = BodyPreview()
        body.feed(b'{"password": "x"}', more=False)
        self.assertEqual(body.render("application/json"), "[OMITTED bytes=17]")

    def test_sql_records_keep_placeholders_once_per_batch(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        install_sql_logging(engine, "default")
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE users (password TEXT)")
            with self.assertLogs("sql", level="INFO") as logs:
                connection.execute(
                    text("INSERT INTO users\n(password) VALUES (:password)"),
                    [{"password": SECRET}, {"password": SECRET}],
                )
        (record,) = logs.records
        self.assertEqual(record.getMessage(), "INSERT INTO users (password) VALUES (?)")
        with (
            self.assertLogs("sql_err", level="ERROR") as failed,
            self.assertRaises(OperationalError) as raised,
            engine.connect() as connection,
        ):
            connection.execute(text("SELECT :v FROM missing"), {"v": SECRET})
        self.assertNotIn(SECRET, failed.records[0].getMessage())
        self.assertNotIn(SECRET, exception_text(raised.exception))

    async def test_database_errors_hide_parameters_by_default(self):
        for enabled in (False, True):
            with self.subTest(enabled=enabled), payload_logging(enabled):
                client = DATABASE.create(settings().profile(DATABASE))
                self.addAsyncCleanup(client.close)
                self.assertEqual(
                    client._engine.sync_engine.hide_parameters, not enabled
                )

    async def test_redis_records_name_the_command_only(self):
        client = create_redis(settings().profile(REDIS))
        self.addAsyncCleanup(client.close)
        with (
            patch.object(Redis, "execute_command", AsyncMock(return_value=None)),
            self.assertLogs("redis", level="INFO") as logs,
        ):
            await client.get(f"session:{SECRET}")
        self.assertEqual(logs.records[0].getMessage(), "GET [OMITTED] result=miss")

    async def test_outbound_records_and_traces_hide_url_paths_headers_and_bodies(self):
        constructor = httpx.AsyncClient

        def respond(request):
            return httpx.Response(400, json={"echo": SECRET})

        with (
            patch(
                "foundation.http.outbound.httpx.AsyncClient",
                side_effect=lambda **kwargs: constructor(
                    transport=httpx.MockTransport(respond), **kwargs
                ),
            ),
            self.assertLogs("send_request_err", level="ERROR") as logs,
            self.assertRaises(httpx.HTTPStatusError) as raised,
        ):
            await send_request(
                "POST",
                f"https://hooks.example.invalid/hook/{SECRET}",
                params={"key": SECRET},
                headers={"Authorization": SECRET},
                body={"text": SECRET},
            )
        line = logs.records[0].getMessage()
        self.assertIn('URL:"https://hooks.example.invalid/[OMITTED]"', line)
        self.assertIn("STATUS:400", line)
        self.assertNotIn(SECRET, line)
        self.assertNotIn("HEADERS", line)
        self.assertIn(SECRET, str(raised.exception))
        self.assertNotIn(SECRET, exception_text(raised.exception))

    def test_exception_text_omits_url_credentials_and_database_details(self):
        error = ValueError(
            f"failed for https://user:{SECRET}@api.example.invalid and "
            f"https://docs.example.invalid\nDETAIL:  Key (email)=({SECRET}) exists."
        )
        rendered = exception_text(error)
        self.assertNotIn(SECRET, rendered)
        self.assertIn("https://api.example.invalid and", rendered)
        self.assertIn("https://docs.example.invalid\n", rendered)
        self.assertIn("DETAIL: [OMITTED]", rendered)
        with payload_logging():
            self.assertIn(SECRET, exception_text(error))


if __name__ == "__main__":
    unittest.main()
