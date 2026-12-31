"""Raw infrastructure failures retain diagnostics but expose only safe responses."""

import unittest
from functools import partial
from unittest.mock import AsyncMock

import httpx
import psycopg
from fastapi import APIRouter
from redis.exceptions import AuthenticationError, ResponseError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy.exc import (
    DBAPIError,
    IntegrityError,
    OperationalError,
    ProgrammingError,
)
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from src.bootstrap.settings import create_exception_handler
from src.common.response_policy import resolve_http_error
from src.utils.alarm_util import AlarmUtil
from tests.support import build_app as create_app
from tests.support import settings


class InfrastructureErrorTests(unittest.IsolatedAsyncioTestCase):
    async def test_http_classifies_known_availability_errors_and_keeps_original_report(
        self,
    ):
        cases = [
            (PoolTimeoutError("private pool detail"), 503),
            (
                OperationalError(
                    "private sql",
                    {},
                    psycopg.OperationalError("private connect detail"),
                ),
                500,
            ),
            (
                OperationalError(
                    "private sql",
                    {},
                    psycopg.OperationalError("private authentication failure"),
                ),
                500,
            ),
            (
                OperationalError(
                    "private sql",
                    {},
                    psycopg.errors.ConnectionTimeout("private timeout"),
                ),
                503,
            ),
            (
                OperationalError(
                    "private sql",
                    {},
                    psycopg.errors.ConnectionFailure("private detail"),
                ),
                503,
            ),
            (
                OperationalError(
                    "private sql", {}, psycopg.errors.AdminShutdown("private detail")
                ),
                503,
            ),
            (
                OperationalError(
                    "private sql",
                    {},
                    psycopg.errors.TooManyConnections("private detail"),
                ),
                503,
            ),
            (
                DBAPIError(
                    "private sql",
                    {},
                    Exception("private detail"),
                    connection_invalidated=True,
                ),
                503,
            ),
            (RedisConnectionError("private detail"), 503),
            (RedisTimeoutError("private detail"), 503),
            (AuthenticationError("private credential detail"), 500),
            (ResponseError("private command bug"), 500),
            (
                ProgrammingError(
                    "private sql", {}, psycopg.errors.UndefinedTable("private schema")
                ),
                500,
            ),
            (
                IntegrityError(
                    "private sql",
                    {},
                    psycopg.errors.UniqueViolation("private constraint"),
                ),
                500,
            ),
            (
                OperationalError(
                    "private sql",
                    {},
                    psycopg.errors.InvalidPassword("private credential"),
                ),
                500,
            ),
            (
                OperationalError(
                    "private sql", {}, psycopg.errors.DeadlockDetected("private detail")
                ),
                500,
            ),
            (OperationalError("private sql", {}, Exception("private unknown")), 500),
        ]
        router = APIRouter()

        @router.get("/failure/{index}")
        async def fail(index: int):
            raise cases[index][0]

        reporter = AsyncMock()
        handler = create_exception_handler(
            report_alarm=partial(AlarmUtil.report, reporter),
        )
        app = create_app(
            settings(),
            routers=[router],
            error_resolver=resolve_http_error,
            exception_handler=handler,
            configure_logs=False,
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test.invalid"
        ) as client:
            for index, (error, status) in enumerate(cases):
                with (
                    self.subTest(error=type(error).__name__, index=index),
                    self.assertLogs("app", level="ERROR") as logs,
                ):
                    reporter.reset_mock()
                    response = await client.get(f"/failure/{index}")
                    self.assertEqual(response.status_code, status)
                    self.assertEqual(
                        response.json()["code"], -1005 if status == 503 else -1000
                    )
                    self.assertNotIn("private", response.text)
                    self.assertEqual(len(logs.records), 1)
                    self.assertEqual(logs.records[0].error_kind, "system")
                    self.assertIn("private", logs.records[0].exception_text)
                    reporter.send.assert_awaited_once_with(message=error)
