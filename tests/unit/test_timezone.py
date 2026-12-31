"""Application timezone validation and consistent record-time log routing."""

import logging
import logging.config
import os
import tempfile
import time
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

from foundation.core.config.settings import ConfigurationError, load_settings
from foundation.core.logging.formatting import LogFormatter
from foundation.core.logging.handlers import QueuedFileHandler
from foundation.core.logging.setup import server_logging
from foundation.core.logging.writer import FileWriter, flush_logs, shutdown_logging
from foundation.entry.setup import configure
from src.bootstrap.application import create_app
from tests.support import ENV, isolated_logging, settings


def record_at(hour, minute=0):
    record = logging.LogRecord("access", logging.INFO, "", 0, "sample", (), None)
    record.created = datetime(2026, 10, 28, hour, minute, tzinfo=UTC).timestamp()
    record.request_id = "req001"
    return record


class TimezoneTests(unittest.TestCase):
    def test_settings_default_and_named_timezone(self):
        self.assertEqual(settings().app_timezone, "UTC")
        self.assertEqual(
            settings(APP_TIMEZONE="Asia/Shanghai").app_timezone, "Asia/Shanghai"
        )
        for value in ("", "Mars/Private", "../UTC", "/etc/localtime"):
            with (
                self.subTest(value=value),
                self.assertRaises(ConfigurationError) as raised,
            ):
                settings(APP_TIMEZONE=value)
            self.assertIn("APP_TIMEZONE", str(raised.exception))
            self.assertNotIn("Private", str(raised.exception))

    def test_dotenv_timezone_ignores_process_environment(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("APP_TIMEZONE=Asia/Shanghai\n")
            self.assertEqual(load_settings(path).app_timezone, "Asia/Shanghai")
            with patch.dict(os.environ, {"APP_TIMEZONE": "UTC"}):
                self.assertEqual(load_settings(path).app_timezone, "Asia/Shanghai")

    def test_default_formatter_ignores_host_timezone(self):
        with patch.dict(os.environ, {"TZ": "America/New_York"}):
            time.tzset()
            try:
                self.assertEqual(
                    LogFormatter().format(record_at(16)),
                    "2026-10-28 16:00:00.000[INFO][req001]sample",
                )
            finally:
                # Restore libc's timezone after the environment patch exits.
                self.addCleanup(time.tzset)

    def test_formatter_respects_daylight_saving_transition(self):
        formatter = LogFormatter(timezone="America/New_York")
        for hour, expected in ((6, "01:30"), (7, "03:30")):
            record = record_at(0)
            record.created = datetime(2026, 3, 8, hour, 30, tzinfo=UTC).timestamp()
            self.assertTrue(
                formatter.format(record).startswith(f"2026-03-08 {expected}:00.000")
            )

    def test_queued_files_follow_record_timezone(self):
        with tempfile.TemporaryDirectory() as directory:
            handler = QueuedFileHandler(directory, "access", timezone="Asia/Shanghai")
            handler.setFormatter(LogFormatter(timezone="Asia/Shanghai"))
            try:
                handler.handle(record_at(15, 59))
                handler.handle(record_at(16))
                self.assertTrue(flush_logs(directory=directory))
                for day, expected in ((28, "23:59"), (29, "00:00")):
                    content = Path(directory, f"access_202610{day}.log").read_text()
                    self.assertEqual(
                        content,
                        f"2026-10-{day} {expected}:00.000[INFO][req001]sample\n",
                    )
            finally:
                handler.close()
                self.assertTrue(shutdown_logging(directory=directory))

    def test_application_factory_applies_timezone_to_every_log_category(self):

        with isolated_logging() as directory:
            create_app(settings(APP_TIMEZONE="Asia/Shanghai"))
            for name in (
                "app",
                "access",
                "sql",
                "sql_err",
                "redis",
                "redis_err",
            ):
                record = record_at(16)
                record.name = name
                record.levelno, record.levelname = logging.ERROR, "ERROR"
                logging.getLogger(name).handle(record)
                if name == "app":
                    record.levelno, record.levelname = logging.INFO, "INFO"
                    logging.getLogger(name).handle(record)
            self.assertTrue(flush_logs(directory=directory))
            for name in (
                "app_20261029.log",
                "access_20261029.log",
                "sql_20261029.log",
                "sql_err_20261029.log",
                "redis_20261029.log",
                "redis_err_20261029.log",
                "error_20261029.log",
            ):
                self.assertTrue(
                    (directory / name).read_text().startswith("2026-10-29 00:00:00.000")
                )

    def test_server_dict_config_applies_timezone(self):
        with isolated_logging() as directory:
            config = server_logging("INFO", log_dir=directory, timezone="Asia/Shanghai")
            # Configure a disposable logger so the global server loggers remain untouched.
            config["loggers"] = {
                "timezone-test": {
                    "handlers": ["server"],
                    "level": "INFO",
                    "propagate": False,
                }
            }
            try:
                logging.config.dictConfig(config)
                logging.getLogger("timezone-test").handle(record_at(16))
                self.assertTrue(flush_logs(directory=directory))
                content = (directory / "server_20261029.log").read_text()
                self.assertTrue(content.startswith("2026-10-29 00:00:00.000"))
            finally:
                logging.getLogger("timezone-test").handlers.clear()

    def test_shared_cli_configuration_applies_timezone(self):

        with (
            isolated_logging() as directory,
            patch.dict(os.environ, ENV | {"APP_TIMEZONE": "Asia/Shanghai"}, clear=True),
        ):
            env = directory / "selected.env"
            env.write_text("APP_TIMEZONE=Asia/Shanghai\n")
            configure(env, log_dir=directory)
            logging.getLogger("access").handle(record_at(16))
            self.assertTrue(flush_logs(directory=directory))
            self.assertTrue(
                (directory / "access_20261029.log")
                .read_text()
                .startswith("2026-10-29 00:00:00.000")
            )

    def test_pending_records_keep_timezone_when_handlers_are_reconfigured(self):
        with tempfile.TemporaryDirectory() as directory:
            handlers = [
                QueuedFileHandler(directory, "access", timezone=zone)
                for zone in ("UTC", "Asia/Shanghai")
            ]
            try:
                for handler in handlers:
                    handler.handle(record_at(16))
                self.assertTrue(flush_logs(directory=directory))
                self.assertTrue(
                    (Path(directory) / "access_20261028.log")
                    .read_text()
                    .startswith("2026-10-28 16:00:00.000")
                )
                self.assertTrue(
                    (Path(directory) / "access_20261029.log")
                    .read_text()
                    .startswith("2026-10-29 00:00:00.000")
                )
            finally:
                for handler in handlers:
                    handler.close()
                shutdown_logging(directory=directory)

    def test_loss_report_uses_same_timezone_as_files(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch("time.time", return_value=record_at(16).created),
        ):
            writer = FileWriter(directory, timezone="Asia/Shanghai")
            try:
                writer.reject_format(logging.ERROR)
                self.assertTrue(writer.flush())
                content = (Path(directory) / "error_20261029.log").read_text()
                self.assertTrue(content.startswith("2026-10-29 00:00:00.000[ERROR]"))
                self.assertIn("logging_delivery dropped=1", content)
            finally:
                writer.shutdown()
