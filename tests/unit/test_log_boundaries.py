"""Failure boundaries retain diagnostic stacks with actual diagnostic values."""

import io
import logging
import unittest
from contextlib import asynccontextmanager, redirect_stderr

from foundation.core.exceptions.server_error import ServerError
from foundation.core.logging.formatting import LogFormatter
from foundation.entry.console import guarded
from foundation.http.lifespan import safe_lifecycle
from foundation.services.database.provider import DATABASE
from foundation.services.queue.messages import TaskMessage
from src.bootstrap.settings import create_exception_handler
from tests.foundation.queue_fakes import Reservation, process_with_policy
from tests.support import settings


class LogBoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def test_lifecycle_retains_original_stack(self):

        @asynccontextmanager
        async def broken(config):
            raise RuntimeError(config.profile(DATABASE).password)
            yield

        with (
            self.assertLogs("app", level="ERROR") as logs,
            self.assertRaises(RuntimeError),
        ):
            async with safe_lifecycle(
                broken, settings(), exception_handler=create_exception_handler()
            ):
                pass
        text = LogFormatter().format(logs.records[0])
        self.assertIn("Traceback (most recent call last):", text)
        self.assertIn("private-password", text)

    def test_cli_failure_retains_original_stack_and_existing_exit_status(self):

        def broken():
            raise ValueError("password=secret-value")

        with (
            self.assertLogs("app", level="ERROR") as logs,
            redirect_stderr(io.StringIO()),
        ):
            self.assertEqual(
                guarded(broken, exception_handler=create_exception_handler()), 1
            )
        text = LogFormatter().format(logs.records[0])
        self.assertIn("ValueError:", text)
        self.assertIn("secret-value", text)

    def test_named_connection_values_are_preserved_in_logs(self):
        config = settings(
            DATABASE_ANALYTICS_DRIVER="postgresql",
            DATABASE_ANALYTICS_HOST="analytics.invalid",
            DATABASE_ANALYTICS_USERNAME="analytics-user",
            DATABASE_ANALYTICS_PASSWORD="analytics-password",
            DATABASE_ANALYTICS_NAME="analytics",
        )

        record = logging.LogRecord(
            "app",
            logging.ERROR,
            "",
            0,
            "failed %s %s",
            (
                config.profile(DATABASE, "analytics").host,
                config.profile(DATABASE, "analytics").password,
            ),
            None,
        )
        result = LogFormatter().format(record)
        self.assertIn("analytics.invalid", result)
        self.assertIn("analytics-password", result)

    async def test_worker_failure_logs_traceback_and_preserves_retry(self):

        async def fail(runtime, message):
            raise ServerError(-1005, "password=worker-secret")

        reservation = Reservation(TaskMessage(name="demo", payload={}).encode(), 1)
        with self.assertLogs("app", level="ERROR") as logs:
            await process_with_policy(
                None,
                reservation,
                {"demo": fail},
                max_attempts=3,
                retry_delay=10,
                exception_handler=create_exception_handler(),
                retryable_codes=frozenset({-1005}),
            )
        self.assertEqual(reservation.actions, [("release", 10)])
        rendered = LogFormatter().format(logs.records[0])
        self.assertIn("Traceback (most recent call last):", rendered)
        self.assertIn("worker-secret", rendered)
