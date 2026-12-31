"""Host-registered log categories and the container stdout mirror."""

import io
import logging
import tempfile
import unittest
from contextlib import redirect_stdout

from foundation.core.logging.categories import BASE_CATEGORIES, validate_categories
from foundation.core.logging.setup import configure_logging, server_logging
from foundation.core.logging.writer import flush_logs
from foundation.http.outbound import SEND_REQUEST_LOG_CATEGORIES
from tests.foundation.support import isolated_logging, settings


class LogCategoryTests(unittest.TestCase):
    def test_framework_set_includes_outbound_categories(self):
        self.assertLessEqual(set(SEND_REQUEST_LOG_CATEGORIES), BASE_CATEGORIES)
        self.assertEqual(settings().log_categories, frozenset())
        for name in SEND_REQUEST_LOG_CATEGORIES:
            with self.subTest(name=name), self.assertRaises(ValueError):
                validate_categories([name])

    def test_host_names_are_validated_and_cannot_shadow_framework_files(self):
        self.assertEqual(validate_categories(["outbound"]), {"outbound"})
        for name in ("app", "error", "Bad", "../escape", "", "a" * 65):
            with self.subTest(name=name), self.assertRaises(ValueError):
                validate_categories([name])

    def test_registered_category_gets_its_own_daily_file(self):
        with isolated_logging() as directory:
            configure_logging("INFO", log_dir=directory, categories=("outbound",))
            logging.getLogger("outbound").info("registered-record")
            self.assertTrue(flush_logs(directory=directory))
            files = {path.name.split("_")[0] for path in directory.glob("*.log")}
            self.assertIn("outbound", files)
            self.assertIn(
                "registered-record",
                next(directory.glob("outbound_[0-9]*.log")).read_text(),
            )

    def test_unregistered_category_falls_back_with_a_diagnostic(self):
        with isolated_logging() as directory:
            configure_logging("INFO", log_dir=directory)
            logging.getLogger("unregistered").error("unregistered-record")
            self.assertTrue(flush_logs(directory=directory))
            self.assertFalse(list(directory.glob("unregistered_*.log")))
            errors = next(directory.glob("error_[0-9]*.log")).read_text()
            self.assertIn("unregistered-record", errors)
            self.assertIn("Unknown logger name 'unregistered'", errors)


class StdoutMirrorTests(unittest.TestCase):
    def test_stdout_mirrors_filtered_records_with_category_and_keeps_files(self):
        output = io.StringIO()
        with isolated_logging() as directory, redirect_stdout(output):
            configure_logging("INFO", log_dir=directory, stdout=True)
            logging.getLogger("sql").info("mirrored-query")
            logging.getLogger("app").debug("below-level")
            logging.info("mirrored-default")
            self.assertTrue(flush_logs(directory=directory))
            self.assertIn(
                "mirrored-query", next(directory.glob("sql_[0-9]*.log")).read_text()
            )
            # Reconfigure without the mirror so later tests do not write here.
            configure_logging("INFO", log_dir=directory)
        text = output.getvalue()
        self.assertIn("[sql]", text)
        self.assertIn("mirrored-query", text)
        self.assertIn("[app]", text)
        self.assertNotIn("below-level", text)

    def test_disabled_by_default_and_available_to_server_logging(self):
        self.assertFalse(settings().log_stdout)
        self.assertTrue(settings(LOG_STDOUT="true").log_stdout)
        with tempfile.TemporaryDirectory() as directory:
            config = server_logging("INFO", log_dir=directory, stdout=True)
            plain = server_logging("INFO", log_dir=directory)
        self.assertIn("stdout", config["handlers"])
        self.assertIn("stdout", config["root"]["handlers"])
        self.assertNotIn("stdout", plain["handlers"])


if __name__ == "__main__":
    unittest.main()
