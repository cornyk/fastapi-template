"""Retention follows application calendar days and only removes owned log files."""

import logging
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from unittest.mock import patch

from foundation.core.config.settings import ConfigurationError, Settings, load_settings
from foundation.core.logging.categories import entry_prefix, validate_categories
from foundation.core.logging.setup import (
    StdoutFormatter,
    configure_logging,
    server_logging,
)
from foundation.core.logging.writer import FileWriter, get_writer
from foundation.entry.setup import configure as configure_entry
from tests.foundation.support import isolated_logging


class RetentionSettingsTests(unittest.TestCase):
    def test_file_overrides_default_and_process_environment_is_ignored(self):
        self.assertEqual(Settings().log_retention_days, 0)
        self.assertEqual(Settings.from_mapping({}).log_retention_days, 0)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("LOG_RETENTION_DAYS=7\n")
            with patch.dict("os.environ", {"LOG_RETENTION_DAYS": "1"}):
                self.assertEqual(load_settings(path).log_retention_days, 7)
            path.write_text("LOG_RETENTION_DAYS=0\n")
            self.assertEqual(load_settings(path).log_retention_days, 0)
        for value in ("-1", "1.5", "invalid", ""):
            with self.subTest(value=value), self.assertRaises(ConfigurationError):
                Settings.from_mapping({"LOG_RETENTION_DAYS": value})


class EntryRetentionSettingsTests(unittest.TestCase):
    def test_cli_and_worker_default_to_the_api_retention(self):
        settings = Settings.from_mapping({"LOG_RETENTION_DAYS": "30"})
        self.assertEqual(
            (
                settings.log_retention_days,
                settings.log_cli_retention_days,
                settings.log_worker_retention_days,
            ),
            (30, 30, 30),
        )
        settings = Settings.from_mapping(
            {
                "LOG_RETENTION_DAYS": "30",
                "LOG_CLI_RETENTION_DAYS": "7",
                "LOG_WORKER_RETENTION_DAYS": "0",
            }
        )
        self.assertEqual(
            (
                settings.log_retention_days,
                settings.log_cli_retention_days,
                settings.log_worker_retention_days,
            ),
            (30, 7, 0),
        )
        for key in ("LOG_CLI_RETENTION_DAYS", "LOG_WORKER_RETENTION_DAYS"):
            with self.subTest(key=key), self.assertRaises(ConfigurationError):
                Settings.from_mapping({key: "-1"})

    def test_configure_selects_the_entry_prefix_and_retention(self):
        values = {
            "LOG_RETENTION_DAYS": "30",
            "LOG_CLI_RETENTION_DAYS": "7",
            "LOG_WORKER_RETENTION_DAYS": "3",
        }
        for entry, prefix, days in (
            (None, "", 30),
            ("cli", "cli_", 7),
            ("worker", "worker_", 3),
        ):
            with (
                self.subTest(entry=entry),
                tempfile.TemporaryDirectory() as directory,
                patch("foundation.entry.setup.configure_logging") as configure,
            ):
                configure_entry(
                    log_dir=directory,
                    load=lambda _env: Settings.from_mapping(values),
                    log_entry=entry,
                )
                self.assertEqual(configure.call_args.kwargs["file_prefix"], prefix)
                self.assertEqual(configure.call_args.kwargs["retention_days"], days)
        with self.assertRaises(ValueError):
            configure_entry(
                log_dir=".",
                load=lambda _env: Settings.from_mapping(values),
                log_entry="api",
            )


class EntryPrefixTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def test_entry_files_are_prefixed_and_the_api_is_not(self):
        created = datetime(2026, 11, 10, 1, tzinfo=UTC).timestamp()
        for prefix in ("", "cli_", "worker_"):
            writer = FileWriter(self.directory, prefix=prefix)
            self.addCleanup(writer.shutdown)
            for category in ("app", "sql", "error"):
                self.assertTrue(
                    writer.submit(category, created, b"line\n", logging.INFO)
                )
            self.assertTrue(writer.flush())
        self.assertEqual(
            sorted(path.name for path in self.directory.iterdir()),
            sorted(
                f"{prefix}{category}_20261110.log"
                for prefix in ("", "cli_", "worker_")
                for category in ("app", "error", "sql")
            ),
        )

    def test_each_entry_only_cleans_its_own_files(self):
        names = {
            prefix: self.directory / f"{prefix}sql_20200101.log"
            for prefix in ("", "cli_", "worker_")
        }
        for path in names.values():
            path.write_text("old")
        writer = FileWriter(self.directory, prefix="cli_", retention_days=1)
        self.addCleanup(writer.shutdown)
        self.assertTrue(writer.flush())
        self.assertFalse(names["cli_"].exists())
        self.assertTrue(names[""].exists())
        self.assertTrue(names["worker_"].exists())
        api = FileWriter(self.directory, retention_days=1)
        self.addCleanup(api.shutdown)
        self.assertTrue(api.flush())
        self.assertFalse(names[""].exists())
        self.assertTrue(names["worker_"].exists())

    def test_prefixes_and_host_categories_cannot_collide(self):
        with self.assertRaises(ValueError):
            FileWriter(self.directory, prefix="api_")
        for name in ("cli_report", "worker_report"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                validate_categories((name,))
        self.assertEqual(entry_prefix(None), "")
        self.assertEqual(entry_prefix("cli"), "cli_")
        with self.assertRaises(ValueError):
            entry_prefix("api")

    def test_writers_are_separate_per_prefix(self):
        api = get_writer(self.directory)
        cli = get_writer(self.directory, prefix="cli_")
        self.assertIsNot(api, cli)
        self.assertIs(cli, get_writer(self.directory, prefix="cli_"))

    def test_stdout_labels_carry_the_entry_prefix(self):
        record = logging.LogRecord("sql", logging.INFO, __file__, 1, "x", (), None)
        self.assertTrue(
            StdoutFormatter(prefix="cli_").format(record).startswith("[cli_sql]")
        )
        self.assertTrue(StdoutFormatter().format(record).startswith("[sql]"))


class LogRetentionTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        # UTC is still November 9, but the application date in Shanghai is November 10.
        self.instant = datetime(2026, 11, 9, 16, 0, tzinfo=UTC)
        clock = self.enterContext(patch("foundation.core.logging.writer.datetime"))
        clock.now.side_effect = lambda zone: self.instant.astimezone(zone)
        clock.fromtimestamp.side_effect = datetime.fromtimestamp
        clock.strptime.side_effect = datetime.strptime

    def writer(self, **kwargs):
        writer = FileWriter(self.directory, timezone="Asia/Shanghai", **kwargs)
        self.addCleanup(writer.shutdown)
        return writer

    def touch(self, name):
        path = self.directory / name
        path.write_text("fixture")
        return path

    def test_zero_retains_everything_and_one_retains_only_current_day(self):
        old = self.touch("app_20261109.log")
        current = self.touch("error_20261110.log")
        future = self.touch("redis_20261111.log")
        writer = self.writer()
        self.assertTrue(writer.flush())
        self.assertTrue(old.exists())
        writer.set_retention_days(1)
        self.assertTrue(writer.flush())
        self.assertFalse(old.exists())
        self.assertTrue(current.exists())
        self.assertTrue(future.exists())

    def test_startup_cleanup_is_limited_to_owned_regular_daily_files(self):
        expired = [
            self.touch(f"{category}_20261108.log")
            for category in (
                "app",
                "error",
                "access",
                "server",
                "sql",
                "sql_err",
                "redis",
                "redis_err",
                "send_request",
                "send_request_err",
            )
        ]
        kept = [
            self.touch(name)
            for name in (
                # 未登记的宿主分类不属于本 writer，不被清理。
                "outbound_20261108.log",
                "app_20261109.log",
                "app_20261110.log",
                "custom_20260101.log",
                "app_20260230.log",
                "app_20261108.log.bak",
                "app.log",
            )
        ]
        nested = self.directory / "nested"
        nested.mkdir()
        (nested / "app_20200101.log").write_text("keep")
        directory = self.directory / "app_20200102.log"
        directory.mkdir()
        link = self.directory / "app_20200101.log"
        link.symlink_to(kept[0])
        writer = self.writer(retention_days=2)
        self.assertTrue(writer.flush())
        self.assertTrue(all(not path.exists() for path in expired))
        self.assertTrue(all(path.exists() for path in kept))
        self.assertTrue(link.is_symlink())
        self.assertTrue(directory.is_dir())
        self.assertTrue((nested / "app_20200101.log").exists())

    def test_registered_host_categories_are_cleaned_like_framework_ones(self):
        expired = self.touch("outbound_20261108.log")
        unknown = self.touch("custom_20261108.log")
        writer = self.writer()
        writer.allow_categories(("outbound",))
        writer.set_retention_days(2)
        self.assertTrue(writer.flush())
        self.assertFalse(expired.exists())
        self.assertTrue(unknown.exists())

    def test_delayed_expired_records_do_not_recreate_removed_files(self):
        writer = self.writer(retention_days=1)
        self.assertTrue(writer.flush())
        yesterday = datetime(2026, 11, 9, 15, 59, tzinfo=UTC).timestamp()
        writer.submit("app", yesterday, b"old\n", logging.INFO)
        writer.submit("app", self.instant.timestamp(), b"current\n", logging.INFO)
        self.assertTrue(writer.flush())
        self.assertFalse((self.directory / "app_20261109.log").exists())
        self.assertEqual((self.directory / "app_20261110.log").read_text(), "current\n")
        self.assertEqual(writer.status()["expired"], 1)

    def test_idle_writer_cleans_after_calendar_rollover(self):
        today = self.touch("app_20261110.log")
        cleaned = Event()
        cleanup = FileWriter._clean_expired_logs

        def observe(writer):
            cleanup(writer)
            if not today.exists():
                cleaned.set()

        with (
            patch("foundation.core.logging.writer._RETENTION_CHECK_SECONDS", 0.01),
            patch.object(FileWriter, "_clean_expired_logs", observe),
        ):
            writer = self.writer(retention_days=1)
            self.assertTrue(writer.flush())
            self.assertTrue(today.exists())
            self.instant += timedelta(days=1)
            self.assertTrue(cleaned.wait(2))
            self.assertEqual(writer.status()["accepted"], 0)
            self.assertTrue(writer.shutdown())

    def test_reconfiguration_to_zero_stops_cleanup_and_preserves_writer(self):
        with isolated_logging() as directory:
            configure_logging("INFO", log_dir=directory, retention_days=1)
            writer = get_writer(directory)
            self.assertTrue(writer.flush())
            configure_logging("INFO", log_dir=directory, retention_days=0)
            old = directory / "app_20000101.log"
            old.write_text("keep")
            self.assertIs(get_writer(directory), writer)
            self.assertTrue(writer.flush())
            self.assertTrue(old.exists())

    def test_concurrent_writers_can_clean_the_same_expired_files(self):
        files = [self.touch(f"app_202610{day:02d}.log") for day in range(1, 29)]
        first = self.writer(retention_days=1)
        second = self.writer(retention_days=1)
        self.assertTrue(first.flush())
        self.assertTrue(second.flush())
        self.assertTrue(all(not path.exists() for path in files))
        self.assertEqual(first.status()["cleanup_failed"], 0)
        self.assertEqual(second.status()["cleanup_failed"], 0)

    def test_cleanup_failure_does_not_stop_log_delivery(self):
        old = self.touch("app_20261109.log")
        unlink = Path.unlink

        def fail_old(path, *args, **kwargs):
            if path == old:
                raise PermissionError("fixture")
            return unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", fail_old):
            writer = self.writer(retention_days=1)
            writer.submit("app", self.instant.timestamp(), b"current\n", logging.INFO)
            self.assertTrue(writer.flush())
        self.assertTrue(old.exists())
        self.assertEqual((self.directory / "app_20261110.log").read_text(), "current\n")
        self.assertGreater(writer.status()["cleanup_failed"], 0)
        self.assertTrue(writer.status()["alive"])

    def test_application_and_server_handlers_share_retention_configuration(self):
        with isolated_logging() as directory:
            old = directory / "server_20261109.log"
            old.write_text("fixture")
            configure_logging(
                "INFO", log_dir=directory, timezone="Asia/Shanghai", retention_days=1
            )
            writer = get_writer(directory, timezone="Asia/Shanghai")
            self.assertTrue(writer.flush())
            self.assertFalse(old.exists())
            config = server_logging("INFO", log_dir=directory, retention_days=7)
            for name in ("application", "server", "errors"):
                self.assertEqual(config["handlers"][name]["retention_days"], 7)
