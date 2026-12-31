"""Scheduler iterations start due commands as children and bound their lifetime.

Runs are real processes forked by a real launcher whose script stands in for
./cli.sh; it receives the console options, the command name and its arguments.
Clocks are injected, so no test waits for a real minute boundary.
"""

import asyncio
import importlib
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

from foundation.core.config.settings import ConfigurationError
from foundation.core.logging.context import request_id as log_request_id
from foundation.entry.cli.recording import RunStatus
from foundation.entry.schedule import schedule_worker
from foundation.entry.schedule.launcher import RunLauncher
from foundation.entry.schedule.schedule_file import ScheduleEntry
from foundation.entry.schedule.schedule_worker import (
    DEFAULT_TIMEOUT_SECONDS,
    BaseScheduleWorker,
    ScheduledJob,
    ScheduledRunError,
    _SchedulerState,
    tick,
)
from tests.foundation.support import BACKEND

# Stand-in for cli.py: "--request-id ID --trigger schedule <command> ..." appends
# the command and its arguments to the record file, then behaves according to the
# command name. "sleep" runs until terminated; "fail" exits 1.
ENTRY = """
import sys, time
from pathlib import Path
sys.path.insert(0, {backend!r})
from foundation.entry.schedule.launcher import control_descriptor, serve_runs

def run(argv):
    options, command = argv[:4], argv[4]
    assert options[0] == "--request-id" and options[2:] == ["--trigger", "schedule"]
    with (Path(__file__).parent / "record").open("a") as stream:
        stream.write(command + " " + " ".join(argv[5:]) + "\\n")
    if command == "sleep":
        time.sleep(60)
    return 1 if command == "fail" else 0

sys.exit(serve_runs(control_descriptor(sys.argv[1:]), load=lambda commands: None, run=run))
"""
# 2026-12-07 03:00:00 UTC, a Monday.
MONDAY_0300 = 1796612400.0


def job(command, expression="* * * * *", *, overlap=False, timeout=60, args=()):
    return ScheduledJob(
        ScheduleEntry(1, expression, command, tuple(args)),
        allow_overlap=overlap,
        timeout_seconds=timeout,
    )


class SchedulerTickTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.record = directory / "record"
        self.record.touch()
        self.entry = directory / "entry.py"
        self.entry.write_text(ENTRY.format(backend=str(BACKEND)))
        self.handler = SimpleNamespace(handle_report_async=AsyncMock())
        self.record_end = AsyncMock()

    def state(self, *jobs, timezone="UTC"):
        state = _SchedulerState(
            jobs=jobs,
            timezone=ZoneInfo(timezone),
            launcher=RunLauncher((sys.executable, str(self.entry))),
            options=(),
            exception_handler=self.handler,
            record_end=self.record_end,
        )
        self.addAsyncCleanup(state.launcher.aclose)
        self.addAsyncCleanup(schedule_worker._drain, state, 0)
        return state

    async def wait_all(self, state):
        await asyncio.wait([run.waiter for run in state.active], timeout=10)

    def started(self):
        return self.record.read_text().splitlines()

    async def test_first_iteration_waits_for_the_next_minute(self):
        state = self.state(job("cache:clean"))
        await tick(state, now=MONDAY_0300 + 30, monotonic=0)
        self.assertEqual(state.active, [])
        await tick(state, now=MONDAY_0300 + 59, monotonic=1)
        self.assertEqual(state.active, [])
        await tick(state, now=MONDAY_0300 + 60, monotonic=2)
        self.assertEqual(len(state.active), 1)
        await self.wait_all(state)
        self.assertEqual(self.started(), ["cache:clean "])

    async def test_each_minute_fires_once_and_only_due_entries_start(self):
        state = self.state(
            job("every_minute", args=("--batch-size", "5")),
            job("monday_0301", "1 3 * * 1"),
            job("tuesday_0301", "1 3 * * 2"),
        )
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=1)
        await tick(state, now=MONDAY_0300 + 61, monotonic=2)
        await self.wait_all(state)
        self.assertEqual(
            sorted(self.started()), ["every_minute --batch-size 5", "monday_0301 "]
        )

    async def test_times_use_the_configured_timezone(self):
        # 03:01 UTC is 19:01 of the previous day in Los Angeles.
        state = self.state(
            job("utc_0301", "1 3 * * *"),
            job("la_1901", "1 19 * * *"),
            timezone="America/Los_Angeles",
        )
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=1)
        await self.wait_all(state)
        self.assertEqual(self.started(), ["la_1901 "])

    async def test_missed_minutes_are_logged_and_not_replayed(self):
        state = self.state(job("every_minute"))
        await tick(state, now=MONDAY_0300, monotonic=0)
        with self.assertLogs("app", "WARNING") as logs:
            await tick(state, now=MONDAY_0300 + 4 * 60, monotonic=1)
        await self.wait_all(state)
        self.assertEqual(self.started(), ["every_minute "])
        self.assertIn("count=3", logs.output[0])

    async def test_clock_moving_back_does_not_repeat_a_minute(self):
        state = self.state(job("every_minute"))
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=1)
        await tick(state, now=MONDAY_0300 + 5, monotonic=2)
        await tick(state, now=MONDAY_0300 + 61, monotonic=3)
        await self.wait_all(state)
        self.assertEqual(self.started(), ["every_minute "])

    async def test_overlap_is_skipped_unless_the_command_allows_it(self):
        state = self.state(job("sleep"))
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=1)
        with self.assertLogs("app", "WARNING") as logs:
            await tick(state, now=MONDAY_0300 + 120, monotonic=2)
        self.assertEqual(len(state.active), 1)
        self.assertIn("previous run still active", logs.output[0])

        overlapping = self.state(job("sleep", overlap=True))
        await tick(overlapping, now=MONDAY_0300, monotonic=0)
        await tick(overlapping, now=MONDAY_0300 + 60, monotonic=1)
        await tick(overlapping, now=MONDAY_0300 + 120, monotonic=2)
        self.assertEqual(len(overlapping.active), 2)

    async def test_finished_runs_are_collected_and_exit_codes_logged(self):
        state = self.state(job("ok"), job("fail"))
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=1)
        await self.wait_all(state)
        with self.assertLogs("app", "INFO") as logs:
            await tick(state, now=MONDAY_0300 + 61, monotonic=2)
        self.assertEqual(state.active, [])
        output = "\n".join(logs.output)
        self.assertIn("INFO:app:Scheduled run finished: command=ok", output)
        self.assertIn("WARNING:app:Scheduled run finished: command=fail", output)
        self.assertIn("exit_code=1", output)
        # Commands report and record their own outcome through the CLI boundary.
        self.handler.handle_report_async.assert_not_awaited()
        self.record_end.assert_not_awaited()

    async def test_run_logs_and_reports_carry_the_run_id(self):
        seen = []

        async def report(error, **kwargs):
            seen.append(log_request_id.get())

        self.handler.handle_report_async.side_effect = report
        state = self.state(job("sleep", timeout=1))
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=0)
        (run,) = state.active
        await tick(state, now=MONDAY_0300 + 61, monotonic=1)
        await self.wait_all(state)
        await tick(state, now=MONDAY_0300 + 62, monotonic=2)
        self.assertEqual(seen, [run.run_id])
        self.assertEqual(log_request_id.get(), "-")

    async def test_timeout_terminates_the_run_and_reports_it(self):
        state = self.state(job("sleep", timeout=30))
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=100)
        (run,) = state.active
        await tick(state, now=MONDAY_0300 + 61, monotonic=129)
        self.assertIsNone(run.terminated_at)
        await tick(state, now=MONDAY_0300 + 62, monotonic=130)
        self.assertEqual(run.terminated_at, 130)
        await self.wait_all(state)
        await tick(state, now=MONDAY_0300 + 63, monotonic=131)
        self.assertEqual(state.active, [])
        (call,) = self.handler.handle_report_async.await_args_list
        error = call.args[0]
        self.assertIsInstance(error, ScheduledRunError)
        self.assertIn("timed out after 30s: command=sleep", str(error))
        self.assertEqual(call.kwargs, {"boundary": "worker"})
        (end,) = [call.args[0] for call in self.record_end.await_args_list]
        self.assertEqual(end.request_id, run.run_id)
        self.assertEqual(end.status, RunStatus.TIMED_OUT)
        self.assertEqual(end.exit_code, -15)

    async def test_run_ignoring_sigterm_is_killed_after_the_grace_period(self):
        state = self.state(job("sleep", timeout=30))
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=0)
        (run,) = state.active
        with patch.object(run.process, "send_signal"):
            await tick(state, now=MONDAY_0300 + 61, monotonic=30)
        self.assertFalse(run.killed)
        grace = schedule_worker.KILL_GRACE_SECONDS
        await tick(state, now=MONDAY_0300 + 62, monotonic=30 + grace)
        self.assertTrue(run.killed)
        self.assertEqual(await asyncio.wait_for(run.waiter, 10), -9)

    async def test_drain_stops_active_runs_without_reporting_them(self):
        state = self.state(job("sleep"))
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=1)
        (run,) = state.active
        with self.assertLogs("app", "INFO") as logs:
            await schedule_worker._drain(state, graceful_seconds=0)
        self.assertEqual(state.active, [])
        self.assertTrue(run.waiter.done())
        self.assertIn("interrupted by scheduler shutdown", "\n".join(logs.output))
        self.handler.handle_report_async.assert_not_awaited()
        (end,) = [call.args[0] for call in self.record_end.await_args_list]
        self.assertEqual((end.request_id, end.status), (run.run_id, RunStatus.KILLED))

    async def test_drain_waits_for_runs_that_finish_within_the_budget(self):
        state = self.state(job("ok"))
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=1)
        (run,) = state.active
        await schedule_worker._drain(state, graceful_seconds=30)
        self.assertEqual(run.waiter.result(), 0)
        self.assertIsNone(run.terminated_at)

    async def test_start_failure_is_reported_and_the_scheduler_continues(self):
        state = self.state(job("cache:clean"))
        state.launcher = RunLauncher(("/nonexistent/interpreter",))
        await tick(state, now=MONDAY_0300, monotonic=0)
        await tick(state, now=MONDAY_0300 + 60, monotonic=1)
        self.assertEqual(state.active, [])
        (call,) = self.handler.handle_report_async.await_args_list
        self.assertIsInstance(call.args[0], OSError)


class SchedulerLoadTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(directory)
        self.package_name = "schedule_fixture_" + self.root.name
        package = self.root / self.package_name
        package.mkdir()
        (package / "__init__.py").write_text("")
        (package / "report_command.py").write_text(
            "from foundation.entry.cli.command import command\n"
            "def configure(parser):\n"
            "    parser.add_argument('--batch-size', type=int, default=10)\n"
            "@command('report', description='Fixture', configure=configure,\n"
            "         allow_overlap=True, timeout_seconds=120, record_runs=True)\n"
            "async def handle(args):\n    return 0\n"
            "@command('plain', description='Fixture', record_runs=True)\n"
            "async def plain(args):\n    return 0\n"
            "@command('untracked', description='Fixture')\n"
            "async def untracked(args):\n    return 0\n"
        )
        self.enterContext(patch.object(sys, "path", [directory, *sys.path]))
        self.addCleanup(self.cleanup_modules)
        package_module = importlib.import_module(self.package_name)
        schedule = self.root / "schedule.cron"

        class FixtureScheduleWorker(BaseScheduleWorker):
            name = "scheduler"
            description = "Fixture scheduler"
            commands = package_module
            cli_path = self.root / "cli.py"

            def schedule_path(self, context):
                return schedule

        self.worker = FixtureScheduleWorker()
        self.schedule = schedule

    def cleanup_modules(self):
        for name in list(sys.modules):
            if name.startswith(self.package_name):
                del sys.modules[name]
        importlib.invalidate_caches()

    def load(self, text):
        self.schedule.write_text(text)
        return self.worker.load_jobs(SimpleNamespace())

    def test_jobs_carry_command_policies_and_defaults(self):
        jobs = self.load("* * * * * report --batch-size 5\n0 * * * * plain\n")
        self.assertEqual(
            [(j.entry.command, j.allow_overlap, j.timeout_seconds) for j in jobs],
            [("report", True, 120), ("plain", False, DEFAULT_TIMEOUT_SECONDS)],
        )

    def test_unknown_commands_and_invalid_arguments_reject_startup(self):
        cases = {
            "* * * * * missing\n": "unknown command missing",
            "* * * * * report --batch-size many\n": "invalid arguments for report",
            "* * * * * report --unknown\n": "invalid arguments for report",
            "* * * * * report --help\n": "invalid arguments for report",
            "* * * * * plain extra\n": "invalid arguments for plain",
            "* * * * * untracked\n": "untracked must declare record_runs=True",
        }
        for text, message in cases.items():
            with self.subTest(text=text):
                with self.assertRaises(ConfigurationError) as raised:
                    self.load(text)
                self.assertIn("schedule.cron:1:", str(raised.exception))
                self.assertIn(message, str(raised.exception))

    def test_missing_file_rejects_startup(self):
        with self.assertRaises(ConfigurationError) as raised:
            self.worker.load_jobs(SimpleNamespace())
        self.assertIn("Cannot read schedule file", str(raised.exception))
