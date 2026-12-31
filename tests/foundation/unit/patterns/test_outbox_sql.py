"""Shared SQL outbox store and worker against a real SQLite file.

The host owns the table: this fixture adds a tenant_id business column that the
store must leave alone. PostgreSQL and MySQL claiming with SKIP LOCKED is
covered by the opt-in integration suite.
"""

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from sqlalchemy import text
from sqlalchemy.orm import registry
from sqlmodel import Field, SQLModel

from foundation.core.config.settings import ConfigurationError, Settings
from foundation.patterns.outbox_sql import SqlOutboxStore
from foundation.patterns.outbox_worker import BaseOutboxWorker, OutboxDeliveryFailed
from foundation.services.database.provider import DATABASE
from foundation.services.queue.outbox import OUTBOX_FAILED, OUTBOX_SENT
from foundation.services.queue.provider import BEANSTALKD


class HostBase(SQLModel, registry=registry()):
    pass


class HostOutboxModel(HostBase, table=True):
    """A host-defined outbox table with an extra business column."""

    __tablename__ = "host_outbox"
    id: int = Field(primary_key=True)
    tenant_id: int
    task_id: str
    queue: str
    task_name: str
    payload: str
    status: int = 1
    attempts: int = 0
    available_at: int
    claimed_until: int = 0
    claim_token: str = ""
    job_id: int = 0
    sent_at: int = 0
    last_error: str = ""
    created_at: int
    updated_at: int
    deleted_at: int = 0


DDL = """
CREATE TABLE host_outbox (
    id INTEGER PRIMARY KEY,
    tenant_id BIGINT NOT NULL,
    task_id VARCHAR(128) NOT NULL UNIQUE,
    queue VARCHAR(64) NOT NULL,
    task_name VARCHAR(100) NOT NULL,
    payload TEXT NOT NULL,
    status SMALLINT NOT NULL DEFAULT 1,
    attempts INTEGER NOT NULL DEFAULT 0,
    available_at BIGINT NOT NULL,
    claimed_until BIGINT NOT NULL DEFAULT 0,
    claim_token VARCHAR(32) NOT NULL DEFAULT '',
    job_id BIGINT NOT NULL DEFAULT 0,
    sent_at BIGINT NOT NULL DEFAULT 0,
    last_error VARCHAR(500) NOT NULL DEFAULT '',
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0
)
"""


class Clock:
    def __init__(self, now=1_000):
        self.now = now

    def __call__(self):
        return self.now


class SqliteOutboxCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        config = Settings.from_mapping(
            {
                "DATABASE_DEFAULT_DRIVER": "sqlite",
                "DATABASE_DEFAULT_PATH": str(folder / "outbox.db"),
            },
            providers=(DATABASE,),
        )
        self.database = DATABASE.create(config.profile(DATABASE))
        self.addAsyncCleanup(self.database.close)
        self.clock = Clock()

    async def create_table(self, ddl=DDL):
        async with self.database.session() as session, session.begin():
            await session.exec(text(ddl))

    async def insert(self, task_id, *, available_at=1_000, status=1, queue="mail"):
        async with self.database.session() as session, session.begin():
            await session.exec(
                text(
                    "INSERT INTO host_outbox (tenant_id, task_id, queue, task_name, "
                    "payload, status, available_at, created_at, updated_at) VALUES "
                    "(7, :task_id, :queue, 'mail.send', :payload, :status, "
                    ":available_at, 1000, 1000)"
                ),
                params={
                    "payload": '{"n":1}',
                    "task_id": task_id,
                    "queue": queue,
                    "status": status,
                    "available_at": available_at,
                },
            )

    async def rows(self):
        async with self.database.session() as session:
            result = await session.exec(
                text(
                    "SELECT task_id, tenant_id, status, attempts, available_at, "
                    "claimed_until, job_id, sent_at, last_error FROM host_outbox "
                    "ORDER BY id"
                )
            )
            return {row.task_id: row for row in result.all()}


class SqlOutboxStoreTests(SqliteOutboxCase):
    def store(self):
        return SqlOutboxStore(self.database, HostOutboxModel, clock=self.clock)

    async def test_claim_retry_fail_and_send_only_touch_the_contract_columns(self):
        await self.create_table()
        await self.insert("a")
        await self.insert("b")
        await self.insert("later", available_at=5_000)
        await self.insert("done", status=OUTBOX_SENT)
        store = self.store()

        claimed = await store.claim(limit=10, lease_seconds=60)
        self.assertEqual([m.task_id for m in claimed], ["a", "b"])
        self.assertEqual(claimed[0].payload, '{"n":1}')
        # Leased rows are hidden from other claims until the lease ends.
        self.assertEqual(await store.claim(limit=10, lease_seconds=60), [])

        await store.mark_sent(claimed[0], job_id=55)
        await store.mark_retry(claimed[1], error="OSError: down", delay_seconds=30)
        rows = await self.rows()
        self.assertEqual(
            (rows["a"].status, rows["a"].job_id, rows["a"].sent_at),
            (OUTBOX_SENT, 55, 1_000),
        )
        self.assertEqual(
            (rows["b"].attempts, rows["b"].available_at, rows["b"].claimed_until),
            (1, 1_030, 0),
        )

        self.clock.now = 1_031
        (retry,) = await store.claim(limit=10, lease_seconds=60)
        self.assertEqual((retry.task_id, retry.attempts), ("b", 1))
        await store.mark_failed(retry, error="gave up")
        # A finished row is not changed by a late duplicate outcome.
        await store.mark_sent(retry, job_id=99)
        rows = await self.rows()
        self.assertEqual(
            (rows["b"].status, rows["b"].attempts, rows["b"].job_id),
            (OUTBOX_FAILED, 2, 0),
        )
        # The host's own business column is never written by the store.
        self.assertTrue(all(row.tenant_id == 7 for row in rows.values()))

    async def test_outcomes_from_an_expired_claim_are_ignored(self):
        await self.create_table()
        await self.insert("slow")
        store = self.store()
        (first,) = await store.claim(limit=10, lease_seconds=60)
        # The lease expires and another relay claims the row again.
        self.clock.now = 1_061
        (second,) = await store.claim(limit=10, lease_seconds=60)
        self.assertNotEqual(first.claim_token, second.claim_token)
        await store.mark_failed(first, error="late")
        await store.mark_sent(second, job_id=7)
        row = (await self.rows())["slow"]
        self.assertEqual((row.status, row.job_id, row.attempts), (OUTBOX_SENT, 7, 0))

    async def test_released_rows_are_due_again_without_an_attempt(self):
        await self.create_table()
        await self.insert("a")
        await self.insert("b")
        store = self.store()
        claimed = await store.claim(limit=10, lease_seconds=60)
        await store.release(claimed)
        again = await store.claim(limit=10, lease_seconds=60)
        self.assertEqual([m.task_id for m in again], ["a", "b"])
        self.assertTrue(all(m.attempts == 0 for m in again))

    async def test_an_expired_lease_is_claimed_again(self):
        await self.create_table()
        await self.insert("crashed")
        store = self.store()
        self.assertEqual(len(await store.claim(limit=10, lease_seconds=60)), 1)
        self.clock.now = 1_059
        self.assertEqual(await store.claim(limit=10, lease_seconds=60), [])
        self.clock.now = 1_060
        self.assertEqual(
            [m.task_id for m in await store.claim(limit=10, lease_seconds=60)],
            ["crashed"],
        )

    async def test_models_and_tables_must_provide_the_contract_columns(self):
        class Incomplete(HostBase, table=True):
            __tablename__ = "incomplete_outbox"
            id: int = Field(primary_key=True)
            task_id: str

        with self.assertRaisesRegex(ValueError, "lacks columns: queue"):
            SqlOutboxStore(self.database, Incomplete)
        with self.assertRaisesRegex(ConfigurationError, "host_outbox is missing"):
            await self.store().check_table()
        await self.create_table(
            DDL.replace("    last_error VARCHAR(500) NOT NULL DEFAULT '',\n", "")
        )
        with self.assertRaisesRegex(ConfigurationError, "lacks columns: last_error"):
            await self.store().check_table()


class FakeQueue:
    def __init__(self):
        self.published = []

    async def publish(self, *, name, payload, task_id):
        self.published.append(task_id)
        return len(self.published)


class FakeHandler:
    def __init__(self):
        self.reported = []

    async def handle_report_async(self, error, *, boundary):
        self.reported.append((error, boundary))


class HostOutboxWorker(BaseOutboxWorker):
    name = "outbox"
    description = "Relay outbox rows"
    outbox_model = HostOutboxModel


class OutboxWorkerTests(SqliteOutboxCase):
    def context(self, queue, handler):
        adapters = {(DATABASE, "default"): self.database, (BEANSTALKD, "mail"): queue}

        def get(provider, name="default"):
            return adapters[(provider, name)]

        return SimpleNamespace(
            runtime=SimpleNamespace(get=get), exception_handler=handler
        )

    async def test_round_publishes_and_reports_permanent_failures(self):
        await self.create_table()
        await self.insert("ok")
        await self.insert("lost", queue="unknown")
        queue, handler = FakeQueue(), FakeHandler()
        worker = HostOutboxWorker()
        context = self.context(queue, handler)
        await worker.validate(context)
        await worker.run_once(context)
        self.assertEqual(queue.published, ["ok"])
        ((error, boundary),) = handler.reported
        self.assertIsInstance(error, OutboxDeliveryFailed)
        self.assertIn("task_id=lost queue=unknown", str(error))
        self.assertEqual(boundary, "worker")
        rows = await self.rows()
        self.assertEqual(
            (rows["ok"].status, rows["lost"].status), (OUTBOX_SENT, OUTBOX_FAILED)
        )

    async def test_missing_table_stops_the_worker_before_it_starts(self):
        with self.assertRaises(ConfigurationError):
            await HostOutboxWorker().validate(self.context(FakeQueue(), FakeHandler()))

    def test_the_outbox_database_is_a_required_connection(self):
        self.assertIn((DATABASE, "default"), HostOutboxWorker.required_profiles())


if __name__ == "__main__":
    unittest.main()
