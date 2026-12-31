"""schedule 组命令：概况、运行记录查询与发版前校验，不连接数据库。"""

import io
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from typing import ClassVar
from unittest.mock import patch

from foundation.core.config.settings import ConfigurationError
from foundation.core.resources.bindings import get_settings
from foundation.entry.cli.builtin import schedule as schedule_builtin
from foundation.entry.cli.recording import (
    RUN_STATUS_CODES,
    TRIGGER_SOURCE_CODES,
    RunStatus,
    TriggerSource,
)
from src.bootstrap.settings import create_exception_handler
from tests.fixtures import scheduled_commands
from tests.fixtures.scheduled_host import SCHEDULED_HOST
from tests.support import run_commands, settings

COMMAND_RUN_RUNNING = RUN_STATUS_CODES[RunStatus.RUNNING]
COMMAND_RUN_SUCCEEDED = RUN_STATUS_CODES[RunStatus.SUCCEEDED]
COMMAND_RUN_FAILED = RUN_STATUS_CODES[RunStatus.FAILED]
COMMAND_TRIGGER_MANUAL = TRIGGER_SOURCE_CODES[TriggerSource.MANUAL]
COMMAND_TRIGGER_SCHEDULE = TRIGGER_SOURCE_CODES[TriggerSource.SCHEDULE]

# 2026-12-07 03:00:30 UTC，周一。
NOW = 1796612430.0


def record(command, **overrides):
    values = {
        "request_id": "rid-" + command,
        "command": command,
        "arguments": "",
        "trigger_source": COMMAND_TRIGGER_SCHEDULE,
        "status": COMMAND_RUN_SUCCEEDED,
        "exit_code": 0,
        "started_at": int(NOW) - 30,
        "finished_at": int(NOW) - 20,
        "elapsed_ms": 10_000,
        "host": "worker-1",
        "pid": 42,
        "error_summary": "",
    }
    return SimpleNamespace(**(values | overrides))


class FakeRuns:
    """内存中的运行记录服务。"""

    latest: ClassVar[dict] = {}
    recent: ClassVar[list] = []
    calls: ClassVar[list] = []
    table_error: Exception | None = None

    async def latest_scheduled(self, entries):
        FakeRuns.calls.append(("latest", sorted(entries)))
        return {
            (command, arguments): FakeRuns.latest[command]
            for command, arguments in entries
            if command in FakeRuns.latest
        }

    async def get(self, request_id):
        return next((r for r in FakeRuns.recent if r.request_id == request_id), None)

    async def list_recent(self, *, command, trigger_source, status, limit):
        FakeRuns.calls.append(("list", command, trigger_source, status, limit))
        return FakeRuns.recent[:limit]

    async def check_table(self):
        FakeRuns.calls.append(("check_table",))
        if FakeRuns.table_error is not None:
            raise FakeRuns.table_error


class ScheduleCommandTests(unittest.TestCase):
    def setUp(self):
        FakeRuns.latest = {}
        FakeRuns.recent = []
        FakeRuns.calls = []
        FakeRuns.table_error = None
        self.folder = self.enterContext(tempfile.TemporaryDirectory())

    def run_cli(self, *argv):
        overrides = {
            get_settings: lambda: settings(),
            schedule_builtin.get_run_store: FakeRuns,
        }
        with (
            redirect_stdout(io.StringIO()) as out,
            redirect_stderr(io.StringIO()) as err,
        ):
            code = run_commands(
                scheduled_commands,
                list(argv),
                builtin_commands=SCHEDULED_HOST.all_commands,
                env_file=Path(self.folder, "absent.env"),
                exception_handler=create_exception_handler(log_dir=self.folder),
                dependency_overrides_factory=lambda args: overrides,
                resources=(),
            )
        return code, out.getvalue(), err.getvalue()

    def test_status_shows_each_entry_and_flags_missed_runs(self):
        FakeRuns.latest = {
            "demo:sync": record("demo:sync"),
            "demo:report": record(
                "demo:report",
                started_at=int(NOW) - 600,
                status=COMMAND_RUN_FAILED,
                exit_code=1,
            ),
        }
        with patch.object(schedule_builtin.time, "time", return_value=NOW):
            code, out, _ = self.run_cli("schedule:status")
        self.assertEqual(code, 1)
        lines = {
            line.split()[5]: line
            for line in out.splitlines()
            if line[:1] in tuple("*0123456789@")
        }
        self.assertIn("succeeded", lines["demo:sync"])
        self.assertTrue(lines["demo:sync"].endswith(" ok"))
        self.assertIn("failed (1)", lines["demo:report"])
        self.assertIn("MISSED", lines["demo:report"])
        # 从未运行过的条目没有基准，只显示 never，不算漏跑。
        self.assertIn("never", lines["demo:clean"])
        self.assertTrue(lines["demo:clean"].endswith(" ok"))
        self.assertEqual(
            FakeRuns.calls,
            [
                (
                    "latest",
                    [
                        ("demo:clean", ""),
                        ("demo:report", ""),
                        ("demo:sync", ""),
                    ],
                )
            ],
        )

    def test_status_without_any_run_is_not_a_failure(self):
        with patch.object(schedule_builtin.time, "time", return_value=NOW):
            code, out, _ = self.run_cli("schedule:status")
        self.assertEqual(code, 0, out)
        rows = [line for line in out.splitlines() if line[:1] in tuple("*0123456789@")]
        # One row per entry of the schedule file.
        self.assertEqual(len(rows), 3)
        self.assertTrue(all("never" in row and row.endswith(" ok") for row in rows))

    def test_status_does_not_flag_a_run_still_in_progress(self):
        FakeRuns.latest = {
            # Started before the last due time but still within the commands'
            # timeout (300 s) plus grace: genuinely running, not stale.
            name: record(name, started_at=int(NOW) - 200, status=COMMAND_RUN_RUNNING)
            for name in (
                "demo:sync",
                "demo:report",
                "demo:clean",
            )
        }
        with patch.object(schedule_builtin.time, "time", return_value=NOW):
            code, out, _ = self.run_cli("schedule:status")
        self.assertEqual(code, 0, out)
        self.assertNotIn("MISSED", out)

    def test_status_flags_a_run_left_running_past_its_timeout(self):
        FakeRuns.latest = {
            "demo:sync": record(
                "demo:sync",
                started_at=int(NOW) - 10_000,
                status=COMMAND_RUN_RUNNING,
            )
        }
        with patch.object(schedule_builtin.time, "time", return_value=NOW):
            code, out, _ = self.run_cli("schedule:status")
        self.assertEqual(code, 1)
        line = next(row for row in out.splitlines() if "demo:sync" in row)
        self.assertIn("(stale)", line)
        self.assertIn("MISSED", line)

    def test_runs_lists_with_filters_and_shows_one_in_detail(self):
        FakeRuns.recent = [
            record("demo:sync", trigger_source=COMMAND_TRIGGER_MANUAL),
            record("demo:clean", error_summary="RuntimeError: boom"),
        ]
        code, out, _ = self.run_cli(
            "schedule:runs", "--source", "manual", "--status", "failed", "--limit", "5"
        )
        self.assertEqual(code, 0)
        self.assertIn("REQUEST ID", out)
        self.assertIn("rid-demo:sync", out)
        self.assertEqual(
            FakeRuns.calls[-1],
            ("list", None, COMMAND_TRIGGER_MANUAL, COMMAND_RUN_FAILED, 5),
        )
        code, out, _ = self.run_cli("schedule:runs", "--show", "rid-demo:clean")
        self.assertEqual(code, 0)
        self.assertIn("Error:", out)
        self.assertIn("RuntimeError: boom", out)
        code, out, _ = self.run_cli("schedule:runs", "--show", "absent")
        self.assertEqual(code, 1)
        code, _, err = self.run_cli(
            "schedule:runs", "--show", "x", "--command", "demo:clean"
        )
        self.assertEqual(code, 1)
        self.assertIn("cannot be combined", err)

    def test_runs_limit_is_bounded(self):
        for value in ("0", "101", "x"):
            with self.subTest(value=value), self.assertRaises(SystemExit) as caught:
                self.run_cli("schedule:runs", "--limit", value)
            self.assertEqual(caught.exception.code, 2)

    def test_check_validates_the_schedule_and_the_table(self):
        code, out, _ = self.run_cli("schedule:check")
        self.assertEqual(code, 0, out)
        self.assertIn("demo:sync", out)
        self.assertIn("command_runs: ok", out)
        self.assertEqual(FakeRuns.calls, [("check_table",)])
        FakeRuns.calls = []
        code, out, _ = self.run_cli("schedule:check", "--skip-database")
        self.assertEqual(code, 0)
        self.assertIn("command_runs: skipped", out)
        self.assertEqual(FakeRuns.calls, [])

    def test_check_fails_when_the_table_is_missing(self):
        FakeRuns.table_error = ConfigurationError("Table command_runs is missing")
        code, _, err = self.run_cli("schedule:check")
        self.assertEqual(code, 2)
        self.assertIn("command_runs is missing", err)
