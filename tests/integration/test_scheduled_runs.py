"""调度启动进程以真实控制台入口派生命令：在一次性 PostgreSQL、Redis、Beanstalkd 上执行并写运行记录。"""

import asyncio
import os
import sys
import tempfile
import unittest
from pathlib import Path

from sqlalchemy import make_url
from sqlmodel import text

from foundation.entry.cli.builtin.integration import DATABASE_URL_ENV, REDIS_SOCKET_ENV
from foundation.entry.cli.recording import RUN_STATUS_CODES, RunStatus
from foundation.entry.schedule.launcher import RunLauncher
from foundation.entry.schedule.schedule_file import parse_schedule
from tests.fixtures.scheduled_host import SCHEDULE_FILE
from tests.support import (
    BACKEND,
    ENV,
    integration_database,
    start_disposable_beanstalkd,
)


@unittest.skipUnless(
    os.environ.get("RUN_DB_INTEGRATION") == "1",
    "Dedicated PostgreSQL/Redis environment not enabled",
)
class ScheduledRunTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine, _ = integration_database(self)
        async with self.engine.begin() as connection:
            await connection.execute(text("TRUNCATE command_runs RESTART IDENTITY"))
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        database = make_url(os.environ[DATABASE_URL_ENV])
        queue_port = str(await start_disposable_beanstalkd(self))
        values = ENV | {
            "DATABASE_DEFAULT_HOST": database.host,
            "DATABASE_DEFAULT_PORT": str(database.port),
            "DATABASE_DEFAULT_USERNAME": database.username,
            "DATABASE_DEFAULT_PASSWORD": database.password,
            "DATABASE_DEFAULT_NAME": database.database,
            "REDIS_DEFAULT_PORT": str(await self.redis_port()),
            "REDIS_DEFAULT_PASSWORD": "",
            "BEANSTALKD_DEFAULT_PORT": queue_port,
            "BEANSTALKD_ALARM_PORT": queue_port,
        }
        self.env_file = directory / "test.env"
        self.env_file.write_text("".join(f"{k}={v}\n" for k, v in values.items()))

    async def redis_port(self):
        """命令只支持 TCP 配置，把本机随机端口转发到一次性 Redis 的 Unix 套接字。"""

        async def copy(reader, writer):
            try:
                while data := await reader.read(65536):
                    writer.write(data)
                    await writer.drain()
            except ConnectionError:
                pass
            finally:
                writer.close()

        async def relay(reader, writer):
            other_reader, other_writer = await asyncio.open_unix_connection(
                os.environ[REDIS_SOCKET_ENV]
            )
            await asyncio.gather(copy(reader, other_writer), copy(other_reader, writer))

        server = await asyncio.start_server(relay, "127.0.0.1", 0)
        self.addCleanup(server.close)
        return server.sockets[0].getsockname()[1]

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
        async with self.engine.connect() as connection:
            rows = (
                await connection.execute(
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
