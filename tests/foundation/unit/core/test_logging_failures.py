"""Diagnostic failures must not change database or ASGI execution outcomes."""

import asyncio
import unittest
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError

from foundation.core.logging.context import request_id
from foundation.http.middleware.request import RequestMiddleware
from foundation.services.database.sql_log import install_sql_logging
from tests.foundation.support import FixtureHandler, resolve_http_error


class SQLObserverFailureTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        self.addCleanup(self.engine.dispose)
        install_sql_logging(self.engine, "fixture")

    def test_logging_failure_does_not_rollback_completed_write(self):
        with self.engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE fixture (id INTEGER)")
        with (
            patch(
                "foundation.services.database.sql_log.logger.isEnabledFor",
                return_value=True,
            ),
            patch(
                "foundation.services.database.sql_log.logger.info",
                side_effect=OSError("fixture logging failure"),
            ),
            self.engine.begin() as connection,
        ):
            connection.exec_driver_sql("INSERT INTO fixture VALUES (7)")
        with self.engine.connect() as connection:
            self.assertEqual(
                connection.exec_driver_sql("SELECT id FROM fixture").scalar_one(), 7
            )

    def test_broken_error_logger_preserves_original_database_error(self):
        with (
            patch(
                "foundation.services.database.sql_log.error_logger.isEnabledFor",
                return_value=True,
            ),
            patch(
                "foundation.services.database.sql_log.error_logger.error",
                side_effect=OSError("fixture logging failure"),
            ),
            self.engine.connect() as connection,
            self.assertRaises(OperationalError) as caught,
        ):
            connection.exec_driver_sql("SELECT * FROM missing_fixture_table")
        self.assertIn("missing_fixture_table", str(caught.exception.orig))

    def test_rendering_failure_does_not_reject_valid_query(self):
        with (
            patch(
                "foundation.services.database.sql_log.logger.isEnabledFor",
                return_value=True,
            ),
            patch(
                "foundation.services.database.sql_log.render_sql",
                side_effect=ValueError("fixture render failure"),
            ),
            self.engine.connect() as connection,
        ):
            self.assertEqual(connection.exec_driver_sql("SELECT 42").scalar_one(), 42)


class AccessObserverFailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_broken_access_logger_keeps_completed_response(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        sent = []

        async def send(message):
            sent.append(message)

        middleware = RequestMiddleware(
            app, error_resolver=resolve_http_error, exception_handler=FixtureHandler()
        )
        previous = request_id.get()
        with patch(
            "foundation.http.middleware.request.access_logger.info",
            side_effect=OSError("fixture handler failure"),
        ):
            await middleware({"type": "http", "headers": []}, None, send)
        self.assertEqual(sent[0]["status"], 200)
        self.assertEqual(sent[-1]["body"], b"ok")
        self.assertEqual(request_id.get(), previous)

    async def test_broken_access_formatter_does_not_replace_cancellation(self):
        cancelled = asyncio.CancelledError()

        async def app(scope, receive, send):
            raise cancelled

        middleware = RequestMiddleware(
            app, error_resolver=resolve_http_error, exception_handler=FixtureHandler()
        )
        previous = request_id.get()
        with (
            patch(
                "foundation.http.middleware.request.format_access_message",
                side_effect=ValueError("fixture format failure"),
            ),
            self.assertRaises(asyncio.CancelledError) as caught,
        ):
            await middleware({"type": "http", "headers": []}, None, None)
        self.assertIs(caught.exception, cancelled)
        self.assertEqual(request_id.get(), previous)
