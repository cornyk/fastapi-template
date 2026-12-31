"""Queue boundaries, context snapshots and slow/failing disk behavior."""

import asyncio
import io
import logging
import tempfile
import time
import unittest
from contextlib import redirect_stderr
from datetime import UTC, datetime
from pathlib import Path
from threading import Event
from unittest.mock import patch

from foundation.core.logging.context import request_id
from foundation.core.logging.formatting import LogFormatter
from foundation.core.logging.handlers import QueuedFileHandler
from foundation.core.logging.writer import FileWriter


class AsyncLoggingTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def writer(self, **limits):
        writer = FileWriter(self.directory, **limits)
        self.addCleanup(writer.shutdown)
        return writer

    def logger(self, writer, category="access"):
        self.enterContext(
            patch("foundation.core.logging.handlers.get_writer", return_value=writer)
        )
        handler = QueuedFileHandler(self.directory, category)
        handler.setFormatter(LogFormatter())
        # An unregistered logger keeps each fixture isolated from application handlers.
        logger = logging.Logger("test-async", logging.INFO)  # noqa: LOG001
        logger.addHandler(handler)
        self.addCleanup(handler.close)
        return logger

    def test_slow_file_write_does_not_hold_event_loop_or_producer_lock(self):
        entered, release = Event(), Event()
        writer = self.writer()
        append = writer._append

        def blocked(path, payload):
            entered.set()
            if not release.wait(3):
                raise TimeoutError("test did not release disk")
            append(path, payload)

        self.enterContext(patch.object(writer, "_append", side_effect=blocked))
        self.addCleanup(release.set)
        logger = self.logger(writer)
        logger.info("first")
        self.assertTrue(entered.wait(2))

        async def check():
            tick = asyncio.Event()
            asyncio.get_running_loop().call_soon(tick.set)
            before = time.monotonic()
            logger.info("second")
            await tick.wait()
            self.assertLess(time.monotonic() - before, 0.2)
            self.assertFalse(release.is_set())

        asyncio.run(check())
        release.set()
        self.assertTrue(writer.flush())
        self.assertIn("second", next(self.directory.glob("access_*.log")).read_text())

    def test_format_context_and_record_date_are_frozen_before_enqueue(self):
        writer = self.writer()
        logger = self.logger(writer, "sql")
        expected = []
        for day in (28, 29):
            token = request_id.set(f"req-{day}")
            try:
                record = logging.LogRecord(
                    logger.name, logging.INFO, "", 0, "SELECT %s", (day,), None
                )
                record.created = datetime(
                    2026, 10, day, 23, 59, 59, 123000, tzinfo=UTC
                ).timestamp()
                record.connection = "analytics"
                record.duration_ms = 3.21
                expected.append(LogFormatter().format(record) + "\n")
                logger.handle(record)
                record.msg = "mutated"
            finally:
                request_id.reset(token)
        self.assertTrue(writer.flush())
        for day, content in zip((28, 29), expected, strict=True):
            self.assertEqual(
                (self.directory / f"sql_202610{day}.log").read_text(), content
            )

    def test_full_queue_drops_without_waiting_and_reserves_error_capacity(self):
        entered, release = Event(), Event()
        writer = self.writer(
            max_records=4, reserve_records=1, max_bytes=1000, reserve_bytes=200
        )
        append = writer._append

        def blocked(path, payload):
            entered.set()
            release.wait(3)
            append(path, payload)

        self.enterContext(patch.object(writer, "_append", side_effect=blocked))
        self.addCleanup(release.set)
        self.assertTrue(
            writer.submit("access", time.time(), b"in-flight\n", logging.INFO)
        )
        self.assertTrue(entered.wait(2))
        for _ in range(3):
            self.assertTrue(
                writer.submit("access", time.time(), b"normal\n", logging.INFO)
            )
        self.assertFalse(writer.submit("access", time.time(), b"drop\n", logging.INFO))
        self.assertTrue(
            writer.submit("error", time.time(), b"critical\n", logging.ERROR)
        )
        self.assertFalse(
            writer.submit("error", time.time(), b"drop-error\n", logging.ERROR)
        )
        state = writer.status()
        self.assertEqual(state["queued"], 4)
        self.assertEqual(state["dropped"], 2)
        self.assertEqual(state["dropped_error"], 1)
        release.set()
        self.assertTrue(writer.flush())
        errors = next(self.directory.glob("error_*.log")).read_text()
        self.assertIn("critical", errors)
        self.assertIn("logging_delivery", errors)
        self.assertIn("dropped=2", errors)

    def test_oversized_record_is_counted_without_changing_its_format(self):
        writer = self.writer(
            max_records=4, reserve_records=1, max_bytes=100, reserve_bytes=20
        )
        self.assertFalse(writer.submit("sql", time.time(), b"x" * 101, logging.INFO))
        self.assertTrue(writer.flush())
        self.assertEqual(writer.status()["oversized"], 1)
        self.assertFalse(list(self.directory.glob("sql_*.log")))

    def test_disk_failure_is_counted_and_recovery_reports_safe_summary(self):
        writer = self.writer()
        terminal = io.StringIO()
        with (
            redirect_stderr(terminal),
            patch.object(writer, "_append", side_effect=OSError("secret-value")),
        ):
            writer.submit("access", time.time(), b"request\n", logging.INFO)
            self.assertTrue(writer.flush())
        self.assertEqual(writer.status()["write_failed"], 1)
        self.assertEqual(writer.status()["last_error"], "OSError")
        self.assertEqual(terminal.getvalue(), "")
        writer.submit("access", time.time(), b"recovered\n", logging.INFO)
        self.assertTrue(writer.flush())
        errors = next(self.directory.glob("error_*.log")).read_text()
        self.assertIn("write_failed=1", errors)
        self.assertNotIn("secret-value", errors)

    def test_shutdown_drains_and_rejects_later_records(self):
        writer = self.writer()
        for index in range(50):
            writer.submit(
                "server", time.time(), f"line-{index}\n".encode(), logging.INFO
            )
        self.assertTrue(writer.shutdown())
        content = next(self.directory.glob("server_*.log")).read_text()
        self.assertEqual(content.splitlines(), [f"line-{index}" for index in range(50)])
        self.assertFalse(writer.submit("server", time.time(), b"late\n", logging.INFO))

    def test_lock_timeout_does_not_turn_shutdown_into_an_unbounded_wait(self):
        entered, release = Event(), Event()
        writer = self.writer()
        self.addCleanup(release.set)
        with patch.object(
            writer,
            "_append",
            side_effect=lambda *args: (entered.set(), release.wait(3)),
        ):
            writer.submit("access", time.time(), b"blocked\n", logging.INFO)
            self.assertTrue(entered.wait(2))
            before = time.monotonic()
            self.assertFalse(writer.shutdown(timeout=0.05))
            self.assertLess(time.monotonic() - before, 0.3)
            again = time.monotonic()
            self.assertFalse(writer.shutdown())
            self.assertLess(time.monotonic() - again, 0.1)
            release.set()
            self.assertTrue(writer.flush())
            writer._thread.join(1)
            self.assertTrue(writer.shutdown())
