"""专用 PostgreSQL 中验证 framework.sql 的 command_runs 与 foundation 共享运行记录存储。"""

import os
import unittest

from sqlalchemy.exc import IntegrityError
from sqlmodel import text

from foundation.core.config.settings import ConfigurationError
from foundation.entry.cli.recording import (
    RUN_STATUS_CODES,
    TRIGGER_SOURCE_CODES,
    CommandRunEnd,
    CommandRunStart,
    RunStatus,
    TriggerSource,
)
from foundation.patterns.command_run_sql import SqlCommandRunStore
from src.models.command_run_model import CommandRunModel
from tests.support import integration_database

COMMAND_RUN_RUNNING = RUN_STATUS_CODES[RunStatus.RUNNING]
COMMAND_RUN_SUCCEEDED = RUN_STATUS_CODES[RunStatus.SUCCEEDED]
COMMAND_RUN_FAILED = RUN_STATUS_CODES[RunStatus.FAILED]
COMMAND_RUN_TIMED_OUT = RUN_STATUS_CODES[RunStatus.TIMED_OUT]
COMMAND_TRIGGER_MANUAL = TRIGGER_SOURCE_CODES[TriggerSource.MANUAL]
COMMAND_TRIGGER_SCHEDULE = TRIGGER_SOURCE_CODES[TriggerSource.SCHEDULE]


def start(request_id, command="demo:sync", *, started_at=100, trigger=None):
    return CommandRunStart(
        request_id=request_id,
        command=command,
        arguments="--batch-size 100",
        trigger_source=trigger or TriggerSource.SCHEDULE,
        started_at=started_at,
        host="worker-1",
        pid=42,
    )


def end(request_id, status=RunStatus.SUCCEEDED, exit_code=0):
    return CommandRunEnd(
        request_id=request_id,
        status=status,
        exit_code=exit_code,
        finished_at=200,
        elapsed_ms=1500,
        error_summary="" if status is RunStatus.SUCCEEDED else "RuntimeError: x",
    )


@unittest.skipUnless(
    os.environ.get("RUN_DB_INTEGRATION") == "1",
    "Dedicated command run PostgreSQL environment not enabled",
)
class CommandRunStoreTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        """只接受专用临时库；framework.sql 由统一集成入口在临时库执行。"""
        self.engine, self.sessions = integration_database(self)
        async with self.engine.begin() as connection:
            await connection.execute(text("TRUNCATE command_runs RESTART IDENTITY"))

    def service(self):
        db = self.sessions()
        self.addAsyncCleanup(db.close)
        return SqlCommandRunStore(db, CommandRunModel)

    async def list_recent(
        self, *, command=None, trigger_source=None, status=None, limit=20
    ):
        return await self.service().list_recent(
            command=command, trigger_source=trigger_source, status=status, limit=limit
        )

    async def test_start_and_finish_only_close_a_running_record_once(self):
        await self.service().start(start("rid-1"))
        record = await self.service().get("rid-1")
        self.assertEqual(record.status, COMMAND_RUN_RUNNING)
        self.assertEqual(record.trigger_source, COMMAND_TRIGGER_SCHEDULE)
        self.assertEqual((record.started_at, record.finished_at), (100, 0))
        self.assertTrue(await self.service().finish(end("rid-1")))
        # 调度器随后补写的超时结果不能覆盖命令自己写入的结果。
        self.assertFalse(
            await self.service().finish(end("rid-1", RunStatus.TIMED_OUT, -15))
        )
        record = await self.service().get("rid-1")
        self.assertEqual(record.status, COMMAND_RUN_SUCCEEDED)
        self.assertEqual((record.finished_at, record.elapsed_ms), (200, 1500))
        self.assertFalse(await self.service().finish(end("absent")))

    async def test_scheduler_closes_a_record_the_command_left_running(self):
        await self.service().start(start("rid-2"))
        self.assertTrue(
            await self.service().finish(end("rid-2", RunStatus.TIMED_OUT, -15))
        )
        record = await self.service().get("rid-2")
        self.assertEqual(
            (record.status, record.exit_code), (COMMAND_RUN_TIMED_OUT, -15)
        )

    async def test_request_id_is_unique(self):
        await self.service().start(start("rid-3"))
        with self.assertRaises(IntegrityError):
            await self.service().start(start("rid-3"))

    async def test_listing_filters_orders_and_limits(self):
        await self.service().start(start("a", started_at=100))
        await self.service().start(
            start("b", started_at=300, trigger=TriggerSource.MANUAL)
        )
        await self.service().start(start("c", "demo:clean", started_at=200))
        await self.service().finish(end("c", RunStatus.FAILED, 1))
        recent = await self.list_recent(limit=2)
        self.assertEqual([r.request_id for r in recent], ["b", "c"])
        manual = await self.list_recent(trigger_source=COMMAND_TRIGGER_MANUAL)
        self.assertEqual([r.request_id for r in manual], ["b"])
        failed = await self.list_recent(status=COMMAND_RUN_FAILED)
        self.assertEqual([r.request_id for r in failed], ["c"])
        synced = await self.list_recent(command="demo:sync")
        self.assertEqual([r.request_id for r in synced], ["b", "a"])
        with self.assertRaises(ValueError):
            await self.list_recent(limit=1001)

    async def test_latest_scheduled_is_per_command_and_arguments(self):
        await self.service().start(start("old", started_at=100))
        await self.service().start(start("new", started_at=300))
        await self.service().start(start("clean", "demo:clean", started_at=200))
        # A later manual run does not count as the schedule's run.
        await self.service().start(
            start("manual", started_at=400, trigger=TriggerSource.MANUAL)
        )
        args = "--batch-size 100"
        latest = await self.service().latest_scheduled(
            [
                ("demo:sync", args),
                ("demo:clean", args),
                ("demo:report", args),
                ("demo:sync", "--dry-run"),
            ]
        )
        self.assertEqual(
            {key: run.request_id for key, run in latest.items()},
            {("demo:sync", args): "new", ("demo:clean", args): "clean"},
        )
        self.assertEqual(await self.service().latest_scheduled([]), {})

    async def test_table_check_accepts_framework_sql_and_reports_missing(self):
        await self.service().check_table()
        async with self.engine.begin() as connection:
            await connection.execute(
                text("ALTER TABLE command_runs RENAME COLUMN host TO host_name")
            )
        try:
            with self.assertRaises(ConfigurationError) as raised:
                await self.service().check_table()
            self.assertIn("lacks columns: host", str(raised.exception))
        finally:
            async with self.engine.begin() as connection:
                await connection.execute(
                    text("ALTER TABLE command_runs RENAME COLUMN host_name TO host")
                )
