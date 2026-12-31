"""CLI boundary: request IDs, run records and one alarm per failed recorded run."""

import importlib
import io
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import ClassVar
from unittest.mock import AsyncMock, patch

from foundation.entry.cli.recording import (
    CommandExitError,
    RunStatus,
    TriggerSource,
    summarize,
    truncate,
)
from tests.foundation.support import FixtureHandler, run_commands

# Module source for the fixture commands; each records the request ID it saw.
COMMANDS = """
from foundation.core.logging.context import request_id
from foundation.entry.cli.command import command

seen = []

def configure(parser):
    parser.add_argument("--code", type=int, default=0)

@command("work:ok", description="Fixture", configure=configure, record_runs=True)
async def ok(args):
    seen.append(request_id.get())
    return args.code

@command("work:boom", description="Fixture", record_runs=True)
async def boom(args):
    seen.append(request_id.get())
    raise RuntimeError("fixture failure")

@command("work:plain", description="Fixture")
async def plain(args):
    seen.append(request_id.get())
    return 0
"""


class MemoryRecorder:
    """Records calls in a class-level list; instantiated per dependency scope."""

    calls: ClassVar[list] = []
    fail_start = False

    async def start(self, run):
        if MemoryRecorder.fail_start:
            raise ConnectionError("database unavailable")
        MemoryRecorder.calls.append(("start", run))

    async def finish(self, end):
        MemoryRecorder.calls.append(("finish", end))
        return True


class CommandRecordingTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.package_name = "recording_fixture_" + Path(directory).name
        package = Path(directory) / self.package_name
        (package / "work").mkdir(parents=True)
        (package / "__init__.py").write_text("")
        (package / "work" / "__init__.py").write_text("")
        (package / "work" / "fixture_command.py").write_text(COMMANDS)
        self.enterContext(patch.object(sys, "path", [directory, *sys.path]))
        self.addCleanup(self.cleanup_modules)
        self.package = importlib.import_module(self.package_name)
        MemoryRecorder.calls = []
        MemoryRecorder.fail_start = False
        self.alarm = AsyncMock()

    def cleanup_modules(self):
        for name in list(sys.modules):
            if name.startswith(self.package_name):
                del sys.modules[name]
        importlib.invalidate_caches()

    def run_cli(self, *argv, recorder=MemoryRecorder):
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            return run_commands(
                self.package,
                list(argv),
                exception_handler=FixtureHandler(report_alarm=self.alarm),
                run_recorder=recorder,
            )

    def seen(self):
        module = importlib.import_module(self.package_name + ".work.fixture_command")
        return module.seen

    def reported(self):
        return [call.args[0] for call in self.alarm.await_args_list]

    def test_success_records_start_and_end_under_the_given_request_id(self):
        code = self.run_cli(
            "--request-id", "run-1", "--trigger", "schedule", "work:ok", "--code", "0"
        )
        self.assertEqual(code, 0)
        self.assertEqual(self.seen(), ["run-1"])
        (kind, start), (_, end) = MemoryRecorder.calls
        self.assertEqual(kind, "start")
        self.assertEqual(start.request_id, "run-1")
        self.assertEqual(start.command, "work:ok")
        self.assertEqual(start.arguments, "--code 0")
        self.assertEqual(start.trigger_source, TriggerSource.SCHEDULE)
        self.assertEqual(end.request_id, "run-1")
        self.assertEqual(end.status, RunStatus.SUCCEEDED)
        self.assertEqual(end.exit_code, 0)
        self.assertEqual(self.reported(), [])

    def test_missing_request_id_is_generated_and_trigger_defaults_to_manual(self):
        self.assertEqual(self.run_cli("work:ok"), 0)
        (_, start), _ = MemoryRecorder.calls
        self.assertRegex(start.request_id, r"^[0-9a-f]{32}$")
        self.assertEqual(self.seen(), [start.request_id])
        self.assertEqual(start.trigger_source, TriggerSource.MANUAL)

    def test_nonzero_exit_is_recorded_and_reported_once(self):
        self.assertEqual(self.run_cli("work:ok", "--code", "3"), 3)
        _, (_, end) = MemoryRecorder.calls
        self.assertEqual((end.status, end.exit_code), (RunStatus.FAILED, 3))
        (error,) = self.reported()
        self.assertIsInstance(error, CommandExitError)
        self.assertIn("command=work:ok exit_code=3", str(error))

    def test_exception_is_recorded_and_reported_once_by_the_boundary(self):
        self.assertEqual(self.run_cli("work:boom"), 1)
        _, (_, end) = MemoryRecorder.calls
        self.assertEqual(end.status, RunStatus.FAILED)
        self.assertEqual(end.exit_code, 1)
        self.assertEqual(end.error_summary, "RuntimeError: fixture failure")
        (error,) = self.reported()
        self.assertIsInstance(error, RuntimeError)

    def test_unrecorded_start_prevents_the_command_and_is_reported(self):
        MemoryRecorder.fail_start = True
        self.assertEqual(self.run_cli("work:ok"), 1)
        self.assertEqual(self.seen(), [])
        (error,) = self.reported()
        self.assertIsInstance(error, ConnectionError)

    def test_failed_end_record_is_reported_without_changing_the_exit_code(self):
        class BrokenFinish(MemoryRecorder):
            async def finish(self, end):
                raise ConnectionError("database unavailable")

        self.assertEqual(self.run_cli("work:ok", recorder=BrokenFinish), 0)
        (error,) = self.reported()
        self.assertIsInstance(error, ConnectionError)

    def test_commands_without_record_runs_are_not_recorded_but_correlated(self):
        self.assertEqual(self.run_cli("--request-id", "plain-1", "work:plain"), 0)
        self.assertEqual(MemoryRecorder.calls, [])
        self.assertEqual(self.seen(), ["plain-1"])

    def test_recorded_command_without_a_recorder_is_a_configuration_error(self):
        self.assertEqual(self.run_cli("work:ok", recorder=None), 2)
        self.assertEqual(self.seen(), [])

    def test_invalid_request_id_or_trigger_is_rejected_before_running(self):
        for argv in (
            ("--request-id", "has space", "work:ok"),
            ("--request-id", "x" * 65, "work:ok"),
            ("--trigger", "cron", "work:ok"),
        ):
            with self.subTest(argv=argv), self.assertRaises(SystemExit) as caught:
                self.run_cli(*argv)
            self.assertEqual(caught.exception.code, 2)
        self.assertEqual(self.seen(), [])


class RecordingHelpersTests(unittest.TestCase):
    def test_truncate_and_summarize_bound_stored_text(self):
        self.assertEqual(truncate("abc", 5), "abc")
        self.assertEqual(truncate("abcdefgh", 6), "abc...")
        self.assertEqual(summarize(ValueError("first\nsecond")), "ValueError: first")
        self.assertEqual(summarize(KeyboardInterrupt()), "KeyboardInterrupt")
        self.assertEqual(len(summarize(ValueError("x" * 900))), 500)
