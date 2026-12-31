"""Command feedback and dev server logs stay visible without duplicate output."""

import io
import logging
import logging.config
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

import api
from foundation.core.logging.setup import server_logging
from foundation.core.logging.writer import flush_logs, shutdown_logging
from foundation.entry import host as entry_host
from foundation.entry.process import APIProcess
from tests.support import patched_host, settings


class ConsoleTests(unittest.TestCase):
    def test_dev_server_logs_reach_terminal_with_stack_and_daily_file(
        self,
    ):
        with tempfile.TemporaryDirectory() as directory:
            terminal = io.StringIO()
            config = server_logging("INFO", dev_console=True, log_dir=directory)
            # Redirect all console destinations without changing their thresholds.
            for handler in config["handlers"].values():
                if handler.get("class") == "logging.StreamHandler":
                    handler["stream"] = terminal
            # Apply handlers only to isolated logger names; leave other tests intact.
            config["loggers"] = {
                "console-test": config["loggers"]["uvicorn.error"],
            }
            logging.config.dictConfig(config)
            logger = logging.getLogger("console-test")
            try:
                logger.info("Application startup complete.")
                logger.debug("filtered-server-debug")
                logger.warning("server-warning")
                logging.info("ordinary-app-info")
                self.assertTrue(flush_logs())
                self.assertEqual(
                    terminal.getvalue().count("Application startup complete."), 1
                )
                self.assertEqual(terminal.getvalue().count("server-warning"), 1)
                self.assertNotIn("filtered-server-debug", terminal.getvalue())
                self.assertNotIn("ordinary-app-info", terminal.getvalue())
                self.assertEqual(
                    next(Path(directory).glob("server_[0-9]*.log"))
                    .read_text()
                    .count("Application startup complete."),
                    1,
                )
                try:
                    raise RuntimeError("server failure")
                except RuntimeError:
                    logger.exception("server-failed")
                self.assertTrue(flush_logs())
                self.assertEqual(terminal.getvalue().count("server-failed"), 1)
                self.assertIn("Traceback (most recent call last):", terminal.getvalue())
                self.assertEqual(
                    next(Path(directory).glob("server_[0-9]*.log"))
                    .read_text()
                    .count("server-failed"),
                    1,
                )
            finally:
                shutdown_logging(directory=directory)
                for handler in logger.handlers[:]:
                    logger.removeHandler(handler)
                    handler.close()

    def test_start_feedback_is_still_visible(self):
        with tempfile.TemporaryDirectory() as directory:
            terminal = io.StringIO()

            def serve(host, config, **kwargs):
                self.assertIn("Starting API", terminal.getvalue())

            with (
                patch(
                    "foundation.entry.server.runner.APIProcess",
                    return_value=APIProcess(directory),
                ),
                patched_host(log_dir=Path(directory)),
                patch.object(entry_host, "configure_entry", return_value=settings()),
                patch.object(entry_host, "run_development", side_effect=serve),
                redirect_stdout(terminal),
            ):
                self.assertEqual(api.main(["dev"]), 0)
            self.assertIn("Logs:", terminal.getvalue())
            self.assertIn("API process exited.", terminal.getvalue())

    def test_stop_reports_wait_before_stopping(self):
        with tempfile.TemporaryDirectory() as directory:
            process = APIProcess(directory)
            terminal = io.StringIO()

            def stop():
                self.assertIn("Waiting for API", terminal.getvalue())
                return {"mode": "dev"}

            with (
                patch(
                    "foundation.entry.server.runner.APIProcess", return_value=process
                ),
                patch.object(process, "stop", side_effect=stop),
                redirect_stdout(terminal),
            ):
                self.assertEqual(api.main(["stop"]), 0)
            self.assertIn("API stopped.", terminal.getvalue())
