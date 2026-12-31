"""Offline command failures stop at the terminal boundary, without external alerts."""

import io
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

import cli
from src.bootstrap.settings import create_exception_handler
from tests.support import isolated_logging


class OfflineCommandFailureTests(unittest.TestCase):
    def test_local_failures_never_load_environment_or_external_alarms(self):
        cases = (
            (
                ["check:quality"],
                "foundation.entry.cli.builtin.quality.anyio.run_process",
            ),
            (
                ["dev:export_openapi", "--check"],
                "src.bootstrap.commands.create_offline_app",
            ),
        )
        for arguments, target in cases:
            for error_type in (OSError, UnicodeError, RuntimeError):
                with (
                    self.subTest(command=arguments[0], error=error_type.__name__),
                    isolated_logging() as directory,
                ):
                    handler = create_exception_handler(log_dir=directory)
                    with (
                        patch(
                            target, side_effect=error_type("fixture offline failure")
                        ),
                        patch(
                            "src.bootstrap.host.create_exception_handler",
                            return_value=handler,
                        ),
                        patch(
                            "src.bootstrap.host.load_alarm_settings",
                            side_effect=AssertionError("Must not load alarms"),
                        ) as alarm,
                        patch(
                            "foundation.entry.host.configure_entry",
                            side_effect=AssertionError("Must not read settings"),
                        ) as configure,
                        patch(
                            "foundation.core.resources.scope.open_runtime",
                            side_effect=AssertionError("Must not open resources"),
                        ) as runtime,
                        redirect_stdout(io.StringIO()),
                        redirect_stderr(io.StringIO()) as output,
                    ):
                        self.assertEqual(cli.main(arguments), 1)
                        self.assertIn(error_type.__name__, output.getvalue())
                        self.assertIn("fixture offline failure", output.getvalue())
                        alarm.assert_not_called()
                        configure.assert_not_called()
                        runtime.assert_not_called()
