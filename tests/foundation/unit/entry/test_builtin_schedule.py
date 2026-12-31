"""Schedule command factory: limits are validated and codes come from recording."""

import argparse
import asyncio
import io
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace

from foundation.entry.cli.builtin.schedule import (
    ScheduleCommandHost,
    schedule_commands,
)
from foundation.entry.cli.recording import (
    RUN_STATUS_CODES as STATUS_CODES,
)
from foundation.entry.cli.recording import (
    TRIGGER_SOURCE_CODES as TRIGGER_CODES,
)
from foundation.entry.cli.recording import RunStatus, TriggerSource
from foundation.entry.console import CommandError


def host(**overrides):
    values = {
        "schedule_path": lambda settings: Path("schedule.cron"),
        "scheduler": lambda: None,
        "run_store": lambda: object(),
    }
    return ScheduleCommandHost(**(values | overrides))


class Store:
    def __init__(self, records):
        self.records = records
        self.calls = []

    async def get(self, request_id):
        return next((r for r in self.records if r.request_id == request_id), None)

    async def list_recent(self, *, command, trigger_source, status, limit):
        self.calls.append((command, trigger_source, status, limit))
        return self.records[:limit]


def record(**overrides):
    values = {
        "request_id": "rid-1",
        "command": "demo:run",
        "arguments": "--fast",
        "trigger_source": TRIGGER_CODES[TriggerSource.SCHEDULE],
        "status": STATUS_CODES[RunStatus.FAILED],
        "exit_code": 3,
        "started_at": 1_000,
        "finished_at": 1_005,
        "elapsed_ms": 5_000,
        "host": "worker-1",
        "pid": 7,
        "error_summary": "RuntimeError: boom",
    }
    return SimpleNamespace(**(values | overrides))


class ScheduleFactoryTests(unittest.TestCase):
    def test_builds_the_three_commands(self):
        names = [command.name for command in schedule_commands(host())]
        self.assertEqual(names, ["schedule:check", "schedule:status", "schedule:runs"])

    def test_list_limits_are_validated(self):
        for overrides in (
            {"list_limit_default": 0},
            {"list_limit_default": 30, "list_limit_max": 20},
        ):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                schedule_commands(host(**overrides))

    def test_runs_maps_filters_to_host_codes_and_names_in_output(self):
        runs = schedule_commands(host(list_limit_default=5))[2]
        parser = argparse.ArgumentParser()
        runs.configure(parser)
        args = parser.parse_args(["--source", "schedule", "--status", "failed"])
        store = Store([record()])
        settings = SimpleNamespace(app_timezone="UTC")
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(asyncio.run(runs.handler(args, settings, store)), 0)
        self.assertEqual(
            store.calls,
            [
                (
                    None,
                    TRIGGER_CODES[TriggerSource.SCHEDULE],
                    STATUS_CODES[RunStatus.FAILED],
                    5,
                )
            ],
        )
        self.assertIn("schedule", output.getvalue())
        self.assertIn("failed", output.getvalue())
        show = parser.parse_args(["--show", "rid-1", "--status", "failed"])
        with self.assertRaises(CommandError):
            asyncio.run(runs.handler(show, settings, store))


if __name__ == "__main__":
    unittest.main()
