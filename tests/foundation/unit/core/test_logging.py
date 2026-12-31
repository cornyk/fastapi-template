"""Logging contracts: daily files, correlation, actual values and exception layout."""

import asyncio
import io
import logging
import logging.config
import sys
import sysconfig
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

from foundation.core.logging import setup
from foundation.core.logging.formatting import LogFormatter
from foundation.core.logging.handlers import QueuedFileHandler
from foundation.core.logging.safety import text_value
from foundation.core.logging.writer import flush_logs, shutdown_logging
from tests.foundation.support import isolated_logging


class LoggingTests(unittest.TestCase):
    def test_unknown_logger_falls_back_and_reports_without_creating_a_category(self):
        with isolated_logging() as directory:
            setup.configure_logging("INFO", log_dir=directory)
            for name in ("unexpected", "sql.unexpected"):
                logging.getLogger(name).warning("fallback message %s", name)
            logging.getLogger("unexpected").error("fallback failure")
            self.assertTrue(flush_logs(directory=directory))
            self.assertEqual(
                {path.name.split("_")[0] for path in directory.iterdir()},
                {"app", "error"},
            )
            app = next(directory.glob("app_*.log")).read_text()
            errors = next(directory.glob("error_*.log")).read_text()
            self.assertEqual(app.count("fallback message"), 2)
            self.assertNotIn("fallback failure", app)
            self.assertEqual(errors.count("fallback failure"), 1)
            self.assertEqual(errors.count("Unknown logger name"), 3)
            self.assertIn("sql.unexpected", errors)

    def test_library_loggers_are_routed_without_a_naming_error(self):
        with isolated_logging() as directory:
            setup.configure_logging("INFO", log_dir=directory)
            # The calling file decides, not a list of names: one installed package,
            # one standard library module, then the project using a foreign name.
            package = Path(sysconfig.get_path("purelib"), "fixture_sdk", "client.py")
            code = 'getLogger("fixture_sdk").info("library request")'
            exec(  # noqa: S102 - a fixed snippet that only sets its file name.
                compile(code, str(package), "exec"), {"getLogger": logging.getLogger}
            )
            loop = asyncio.new_event_loop()
            loop.call_exception_handler({"message": "library failure"})
            loop.close()
            logging.getLogger("fixture_sdk").info("project record")
            self.assertTrue(flush_logs(directory=directory))
            app = next(directory.glob("app_*.log")).read_text()
            errors = next(directory.glob("error_*.log")).read_text()
            self.assertIn("library request", app)
            self.assertIn("project record", app)
            self.assertIn("library failure", errors)
            # Only the project's own use of a foreign name is reported.
            self.assertEqual(errors.count("Unknown logger name"), 1)

    def test_httpx_info_is_filtered_and_warnings_reach_the_file(self):
        for server in (False, True):
            with self.subTest(server=server), isolated_logging() as directory:
                if server:
                    config = setup.server_logging("DEBUG", log_dir=directory)
                    config["loggers"] = {}
                    logging.config.dictConfig(config)
                else:
                    setup.configure_logging("DEBUG", log_dir=directory)
                sdk = logging.getLogger("httpx")
                sdk.setLevel(logging.DEBUG)
                sdk.info("routine request")
                sdk.getChild("transport").debug("routine connection")
                sdk.warning("SDK warning")
                logging.getLogger("httpx_proxy").info("other library")

                self.assertTrue(flush_logs(directory=directory))
                app = next(directory.glob("app_*.log")).read_text()
                errors = next(directory.glob("error_*.log")).read_text()
                self.assertNotIn("routine", app)
                self.assertIn("SDK warning", app)
                self.assertIn("other library", app)
                self.assertEqual(errors.count("Unknown logger name"), 2)

    def test_file_handler_rejects_undeclared_destinations(self):
        with tempfile.TemporaryDirectory() as directory:
            for category in ("product", "send_request.other", "../outside"):
                with (
                    self.subTest(category=category),
                    self.assertRaisesRegex(ValueError, "Unknown log category"),
                ):
                    QueuedFileHandler(directory, category)
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_default_and_named_logging_share_daily_files_without_duplicates(self):
        for server_first in (False, True):
            with (
                self.subTest(server_first=server_first),
                isolated_logging() as directory,
            ):
                if server_first:
                    config = setup.server_logging("INFO", log_dir=directory)
                    config["loggers"] = {}
                    logging.config.dictConfig(config)
                    logging.info("before-application-setup")
                setup.configure_logging("INFO", log_dir=directory)
                setup.configure_logging("INFO", log_dir=directory)
                logging.debug("filtered-debug")
                logging.info("default-info")
                logging.warning("default-warning")
                logging.error("default-error")
                logging.critical("default-critical")
                logging.getLogger("app").info("named-info")
                logging.getLogger("app").error("named-error")
                logging.getLogger("sql").info("SELECT 42")
                logging.getLogger("redis_err").error("cache-failure")
                self.assertTrue(flush_logs(directory=directory))
                app_files = list(directory.glob("app_[0-9]*.log"))
                self.assertEqual(len(app_files), 1)
                app = app_files[0].read_text()
                errors = next(directory.glob("error_[0-9]*.log")).read_text()
                for message in (
                    "default-info",
                    "default-warning",
                    "named-info",
                ):
                    self.assertEqual(app.count(message), 1)
                for message in ("default-error", "default-critical", "named-error"):
                    self.assertEqual(errors.count(message), 1)
                    self.assertNotIn(message, app)
                for message in ("filtered-debug", "SELECT 42", "cache-failure"):
                    self.assertNotIn(message, app)
                    self.assertNotIn(message, errors)
                self.assertNotIn("default-info", errors)
                self.assertNotIn("default-warning", errors)
                if server_first:
                    self.assertEqual(app.count("before-application-setup"), 1)
                self.assertEqual(
                    next(directory.glob("sql_[0-9]*.log"))
                    .read_text()
                    .count("SELECT 42"),
                    1,
                )
                self.assertIn(
                    "cache-failure",
                    next(directory.glob("redis_err_[0-9]*.log")).read_text(),
                )

    def setUp(self):
        names = (
            "",
            "app",
            "access",
            "sql",
            "sql_err",
            "redis",
            "redis_err",
            "send_request",
            "send_request_err",
            "httpx",
        )
        snapshots = [
            (
                logging.getLogger(name),
                list(logging.getLogger(name).handlers),
                logging.getLogger(name).level,
                logging.getLogger(name).propagate,
            )
            for name in names
        ]

        def restore():
            for logger, handlers, level, propagate in snapshots:
                for handler in logger.handlers[:]:
                    if handler not in handlers:
                        handler.close()
                logger.handlers = handlers
                logger.setLevel(level)
                logger.propagate = propagate

        self.addCleanup(restore)

    def test_queued_handler_routes_by_record_date_and_reopens_rotated_file(self):
        with tempfile.TemporaryDirectory() as directory:
            handler = QueuedFileHandler(directory, "access")
            handler.setFormatter(LogFormatter())
            try:
                for day, message in [(28, "first"), (29, "second")]:
                    record = logging.LogRecord("access", 20, "", 0, message, (), None)
                    record.created = datetime(
                        2026, 10, day, 23, 59, 59, 123000, tzinfo=UTC
                    ).timestamp()
                    record.request_id = "req001"
                    record.duration_ms = 3.21
                    handler.handle(record)
                self.assertTrue(flush_logs(directory=directory))
                first = Path(directory, "access_20261028.log").read_text()
                self.assertEqual(
                    first, "2026-10-28 23:59:59.123[INFO][req001][3.21ms]first\n"
                )
                path = Path(directory, "access_20261029.log")
                rotated = path.with_suffix(".old")
                path.rename(rotated)
                handler.handle(record)
                self.assertTrue(flush_logs(directory=directory))
                expected = "2026-10-29 23:59:59.123[INFO][req001][3.21ms]second\n"
                self.assertEqual(path.read_text(), expected)
                self.assertEqual(rotated.read_text(), expected)
            finally:
                handler.close()
                self.assertTrue(shutdown_logging(directory=directory))

    def test_configure_is_idempotent_and_routes_to_files_only_by_default(self):
        with tempfile.TemporaryDirectory() as directory:
            terminal = io.StringIO()
            with patch("sys.stderr", terminal):
                setup.configure_logging("INFO", log_dir=directory)
                setup.configure_logging("INFO", log_dir=directory)
                logging.getLogger("app").info("ordinary")
                logging.getLogger("app").error("problem")
                logging.getLogger("access").info("request", extra={"duration_ms": 1.0})
            self.assertTrue(flush_logs())
            files = list(Path(directory).glob("error_*.log"))
            self.assertEqual(len(files), 1)
            self.assertEqual(files[0].read_text().count("problem"), 1)
            self.assertNotIn("ordinary", files[0].read_text())
            self.assertEqual(terminal.getvalue(), "")
            self.assertEqual(
                next(Path(directory).glob("access_[0-9]*.log"))
                .read_text()
                .count("request"),
                1,
            )
            self.assertNotIn(
                "request", next(Path(directory).glob("app_[0-9]*.log")).read_text()
            )
            self.assertTrue(shutdown_logging(directory=directory))

    def test_text_format_escapes_newlines_and_preserves_nested_values(self):
        self.assertTrue(hasattr(setup, "LogFormatter"))

        self.assertEqual(
            text_value({"id": 3, "nested": {"password": "secret"}, "name": "a\nb"}),
            '{id:3,nested:{password:"secret"},name:"a\\nb"}',
        )
        record = logging.LogRecord("app", 40, "", 0, "line1\nline2", (), None)
        self.assertNotIn("\n", LogFormatter().format(record))

    def test_exception_retains_stack_and_actual_values(self):
        self.assertTrue(hasattr(setup, "LogFormatter"))

        try:
            raise ValueError("password=secret host=fake-db.internal")
        except ValueError:
            record = logging.LogRecord("app", 40, "", 0, "failed", (), sys.exc_info())
        formatted = LogFormatter().format(record)
        self.assertIn("Traceback (most recent call last):", formatted)
        self.assertIn("ValueError:", formatted)
        self.assertIn("password=secret", formatted)
        self.assertIn("fake-db.internal", formatted)

    def test_server_formatter_preserves_paths_urls_and_explicit_stack_text(self):
        message = (
            "Will watch /srv/fixture-app; Uvicorn running on http://127.0.0.1:8000"
        )
        for name in ("uvicorn.error", "app", "access", "sql", "redis"):
            with self.subTest(logger=name):
                record = logging.LogRecord(name, logging.INFO, "", 0, message, (), None)
                record.stack_info = "connection=http://fixture.invalid/path"
                formatted = LogFormatter().format(record)
                self.assertIn(message, formatted)
                self.assertIn(record.stack_info, formatted)


if __name__ == "__main__":
    unittest.main()
