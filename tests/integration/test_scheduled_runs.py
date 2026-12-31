"""调度启动进程以真实控制台入口派生命令：在临时 PostgreSQL 库上执行并写运行记录。"""

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path

from sqlmodel import text

from foundation.entry.cli.recording import RUN_STATUS_CODES, RunStatus
from foundation.entry.schedule.launcher import RunLauncher
from foundation.entry.schedule.schedule_file import parse_schedule
from tests.fixtures.scheduled_host import SCHEDULE_FILE
from tests.foundation.support import (
    connection_env,
    requires,
    service_env,
    temporary_tube,
    write_env,
)
from tests.support import BACKEND, framework_database


@requires("postgresql", "redis", "beanstalkd")
class ScheduledRunTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.database, database = await framework_database(self)
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.env_file = directory / "test.env"
        # 命令只使用数据库；其余连接取自 .env.test，不沿用 ENV 中的虚构地址。
        write_env(
            self.env_file,
            database
            | connection_env("REDIS_DEFAULT", service_env("redis"))
            | temporary_tube(self)
            | temporary_tube(self, name="ALARM"),
        )

    async def test_every_minute_commands_run_and_record_their_outcome(self):
        entries = [
            entry
            for entry in parse_schedule(
                SCHEDULE_FILE.read_text(encoding="utf-8"),
                source="schedule.cron",
            )
            if entry.expression == "* * * * *"
        ]
        self.assertGreater(len(entries), 1)
        launcher = RunLauncher(
            (sys.executable, str(BACKEND / "tests/fixtures/scheduled_host.py")),
            [(entry.command, *entry.arguments) for entry in entries],
        )
        self.addAsyncCleanup(launcher.aclose)
        await launcher.open()
        options = ("--env-file", str(self.env_file), "--trigger", "schedule")
        runs = [
            await launcher.start(
                (
                    *options,
                    "--request-id",
                    f"run-{index}",
                    entry.command,
                    *entry.arguments,
                )
            )
            for index, entry in enumerate(entries)
        ]
        async with asyncio.timeout(60):
            codes = await asyncio.gather(*(run.exited for run in runs))
        self.assertEqual(codes, [0] * len(entries))
        async with self.database.session() as session:
            rows = (
                await session.exec(
                    text("SELECT request_id, command, status, pid FROM command_runs")
                )
            ).all()
        self.assertEqual(
            {(row.request_id, row.command, row.status, row.pid) for row in rows},
            {
                (
                    f"run-{index}",
                    entry.command,
                    RUN_STATUS_CODES[RunStatus.SUCCEEDED],
                    run.pid,
                )
                for index, (entry, run) in enumerate(zip(entries, runs, strict=True))
            },
        )
