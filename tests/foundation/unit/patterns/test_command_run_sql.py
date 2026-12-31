"""Shared SQL command run store against a real SQLite file.

The host owns the table (here with an extra site column that has a default).
PostgreSQL behaviour with the project's framework.sql is covered by the
project integration suite.
"""

import tempfile
import unittest
from pathlib import Path

from fastapi import Depends
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import registry
from sqlmodel import Field, SQLModel

from foundation.core.config.settings import ConfigurationError, Settings
from foundation.core.resources.injection import invoke
from foundation.entry.cli.recording import (
    RUN_STATUS_CODES,
    TRIGGER_SOURCE_CODES,
    CommandRunEnd,
    CommandRunStart,
    RunStatus,
    TriggerSource,
)
from foundation.patterns.command_run_sql import (
    SqlCommandRunStore,
    command_run_store,
)
from foundation.services.database.provider import DATABASE, get_db


class HostBase(SQLModel, registry=registry()):
    pass


class HostRunModel(HostBase, table=True):
    """A host-defined run table with an extra column."""

    __tablename__ = "host_command_runs"
    id: int = Field(primary_key=True)
    request_id: str
    command: str
    arguments: str = ""
    trigger_source: int
    status: int
    exit_code: int = 0
    started_at: int
    finished_at: int = 0
    elapsed_ms: int = 0
    host: str
    pid: int
    error_summary: str = ""
    region: str = "eu"
    created_at: int
    updated_at: int
    deleted_at: int = 0


DDL = """CREATE TABLE host_command_runs (
    id INTEGER PRIMARY KEY,
    request_id VARCHAR(64) NOT NULL UNIQUE,
    command VARCHAR(100) NOT NULL,
    arguments VARCHAR(1000) NOT NULL DEFAULT '',
    trigger_source SMALLINT NOT NULL,
    status SMALLINT NOT NULL,
    exit_code INTEGER NOT NULL DEFAULT 0,
    started_at BIGINT NOT NULL,
    finished_at BIGINT NOT NULL DEFAULT 0,
    elapsed_ms BIGINT NOT NULL DEFAULT 0,
    host VARCHAR(255) NOT NULL,
    pid INTEGER NOT NULL,
    error_summary VARCHAR(500) NOT NULL DEFAULT '',
    region VARCHAR(8) NOT NULL DEFAULT 'eu',
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0
)"""
ARGS = "--batch-size 100"


def start(request_id, command="demo:run", *, started_at=100, trigger=None):
    return CommandRunStart(
        request_id=request_id,
        command=command,
        arguments=ARGS,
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


class SqliteRunCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        config = Settings.from_mapping(
            {
                "DATABASE_DEFAULT_DRIVER": "sqlite",
                "DATABASE_DEFAULT_PATH": str(folder / "runs.db"),
            },
            providers=(DATABASE,),
        )
        self.database = DATABASE.create(config.profile(DATABASE))
        self.addAsyncCleanup(self.database.close)
        session = await self.enterAsyncContext(self.database.session())
        # One session for several calls, as in one command execution.
        self.store = SqlCommandRunStore(session, HostRunModel, clock=lambda: 1_000)

    async def execute(self, sql):
        async with self.database.session() as session, session.begin():
            await session.exec(text(sql))


class SqlCommandRunStoreTests(SqliteRunCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.execute(DDL)

    async def test_finish_closes_only_a_running_record_once(self):
        await self.store.start(start("rid-1"))
        record = await self.store.get("rid-1")
        self.assertEqual(record.status, RUN_STATUS_CODES[RunStatus.RUNNING])
        self.assertEqual(
            record.trigger_source, TRIGGER_SOURCE_CODES[TriggerSource.SCHEDULE]
        )
        # Host columns keep their defaults; the store fills only its contract.
        self.assertEqual((record.region, record.created_at), ("eu", 1_000))
        self.assertTrue(await self.store.finish(end("rid-1")))
        # A later scheduler result never overwrites what the command wrote.
        self.assertFalse(
            await self.store.finish(end("rid-1", RunStatus.TIMED_OUT, -15))
        )
        record = await self.store.get("rid-1")
        self.assertEqual(record.status, RUN_STATUS_CODES[RunStatus.SUCCEEDED])
        self.assertEqual((record.finished_at, record.elapsed_ms), (200, 1500))
        self.assertFalse(await self.store.finish(end("absent")))
        self.assertIsNone(await self.store.get("absent"))

    async def test_duplicate_request_ids_propagate(self):
        await self.store.start(start("rid-2"))
        with self.assertRaises(IntegrityError):
            await self.store.start(start("rid-2"))

    async def test_listing_filters_orders_and_limits(self):
        store = self.store
        await store.start(start("a", started_at=100))
        await store.start(start("b", started_at=300, trigger=TriggerSource.MANUAL))
        await store.start(start("c", "cache:clean", started_at=200))
        await store.finish(end("c", RunStatus.FAILED, 1))

        async def ids(**filters):
            values = {"command": None, "trigger_source": None, "status": None}
            rows = await store.list_recent(**(values | filters))
            return [row.request_id for row in rows]

        self.assertEqual(await ids(limit=2), ["b", "c"])
        manual = TRIGGER_SOURCE_CODES[TriggerSource.MANUAL]
        self.assertEqual(await ids(trigger_source=manual, limit=20), ["b"])
        failed = RUN_STATUS_CODES[RunStatus.FAILED]
        self.assertEqual(await ids(status=failed, limit=20), ["c"])
        self.assertEqual(await ids(command="demo:run", limit=20), ["b", "a"])
        for limit in (0, 1001, True):
            with self.subTest(limit=limit), self.assertRaises(ValueError):
                await ids(limit=limit)

    async def test_latest_scheduled_is_per_command_and_arguments(self):
        store = self.store
        await store.start(start("old", started_at=100))
        await store.start(start("new", started_at=300))
        await store.start(start("media", "cache:clean", started_at=200))
        # A later manual run does not count as the schedule's run.
        await store.start(start("manual", started_at=400, trigger=TriggerSource.MANUAL))
        latest = await store.latest_scheduled(
            [
                ("demo:run", ARGS),
                ("cache:clean", ARGS),
                ("report:clean", ARGS),
                ("demo:run", "--dry-run"),
            ]
        )
        self.assertEqual(
            {key: row.request_id for key, row in latest.items()},
            {("demo:run", ARGS): "new", ("cache:clean", ARGS): "media"},
        )
        self.assertEqual(await store.latest_scheduled([]), {})

    async def test_dependency_provider_binds_the_execution_session(self):
        provider = command_run_store(HostRunModel)

        async def session():
            async with self.database.session() as db:
                yield db

        async def latest(store: SqlCommandRunStore = Depends(provider)):
            await store.start(start("rid-di"))
            return await store.get("rid-di")

        record = await invoke(latest, dependency_overrides={get_db(): session})
        self.assertEqual(record.request_id, "rid-di")


class TableCheckTests(SqliteRunCase):
    async def test_missing_table_or_columns_are_configuration_errors(self):
        with self.assertRaisesRegex(ConfigurationError, "is missing"):
            await self.store.check_table()
        await self.execute(DDL.replace("    pid INTEGER NOT NULL,\n", ""))
        with self.assertRaisesRegex(ConfigurationError, "lacks columns: pid"):
            await self.store.check_table()
        await self.execute("DROP TABLE host_command_runs")
        await self.execute(DDL)
        await self.store.check_table()

    def test_models_must_provide_the_contract_columns(self):
        class Incomplete(HostBase, table=True):
            __tablename__ = "incomplete_runs"
            id: int = Field(primary_key=True)
            request_id: str

        with self.assertRaisesRegex(ValueError, "lacks columns: command"):
            SqlCommandRunStore(object(), Incomplete)  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            command_run_store(object)  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
