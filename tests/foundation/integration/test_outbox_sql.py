"""Opt-in SQL outbox claiming on PostgreSQL and MySQL: SKIP LOCKED in practice.

Rows locked by another transaction are skipped, and concurrent relays never
receive the same row. The host-style table is created and dropped by the test.
"""

import asyncio
import os
import unittest

from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from foundation.core.config.settings import Settings
from foundation.patterns.outbox_sql import SqlOutboxStore
from foundation.services.database.client import Database
from foundation.services.database.drivers import PostgresDriver
from foundation.services.database.provider import DATABASE, DatabaseConfig
from tests.foundation.support import start_disposable_mysql
from tests.foundation.unit.patterns.test_outbox_sql import HostOutboxModel

POSTGRES_DDL = """
CREATE TABLE host_outbox (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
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
MYSQL_DDL = POSTGRES_DDL.replace(
    "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY",
    "BIGINT AUTO_INCREMENT PRIMARY KEY",
)


class ClaimContract:
    """Shared checks; subclasses provide self.database with an empty table."""

    database: Database

    async def fill(self, count):
        async with self.database.session() as session, session.begin():
            for number in range(count):
                await session.exec(
                    text(
                        "INSERT INTO host_outbox (tenant_id, task_id, queue, task_name, "
                        "payload, available_at, created_at, updated_at) VALUES "
                        "(1, :task_id, 'mail', 'mail.send', '{}', 0, 0, 0)"
                    ),
                    params={"task_id": f"task-{number}"},
                )

    async def test_rows_locked_elsewhere_are_skipped(self):
        await self.fill(10)
        store = SqlOutboxStore(self.database, HostOutboxModel)
        async with self.database.session() as other, other.begin():
            locked = (
                await other.exec(
                    text("SELECT id FROM host_outbox ORDER BY id LIMIT 3 FOR UPDATE")
                )
            ).all()
            claimed = await store.claim(limit=10, lease_seconds=60)
        locked_ids = {row.id for row in locked}
        self.assertEqual(len(claimed), 7)
        self.assertFalse(locked_ids & {message.id for message in claimed})

    async def test_concurrent_relays_receive_disjoint_batches(self):
        await self.fill(20)
        stores = [SqlOutboxStore(self.database, HostOutboxModel) for _ in range(4)]
        batches = await asyncio.gather(
            *(store.claim(limit=8, lease_seconds=60) for store in stores)
        )
        ids = [message.id for batch in batches for message in batch]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertLessEqual(len(ids), 20)
        remaining = await stores[0].claim(limit=20, lease_seconds=60)
        self.assertEqual(len(ids) + len(remaining), 20)


@unittest.skipUnless(
    os.environ.get("RUN_DB_INTEGRATION") == "1",
    "Dedicated PostgreSQL environment not enabled",
)
class PostgresOutboxClaimTests(ClaimContract, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        url = make_url(os.environ["DB_INTEGRATION_DATABASE_URL"])
        if not url.database or not url.database.startswith("test_integration_"):
            raise RuntimeError(
                "Refusing a database without the test_integration_ prefix"
            )
        engine = create_async_engine(url, pool_size=6, max_overflow=0)
        self.database = Database(
            DatabaseConfig(name="default", driver="postgresql"),
            PostgresDriver(),
            engine=engine,
        )
        self.addAsyncCleanup(self.database.close)
        async with self.database.session() as session, session.begin():
            await session.exec(text("DROP TABLE IF EXISTS host_outbox"))
            await session.exec(text(POSTGRES_DDL))

        async def drop():
            async with self.database.session() as session, session.begin():
                await session.exec(text("DROP TABLE IF EXISTS host_outbox"))

        self.addAsyncCleanup(drop)


@unittest.skipUnless(
    os.environ.get("RUN_MYSQL_INTEGRATION") == "1",
    "Set RUN_MYSQL_INTEGRATION=1 to launch disposable MySQL",
)
class MySqlOutboxClaimTests(ClaimContract, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        server = await start_disposable_mysql(self)
        config = Settings.from_mapping(
            server.env() | {"DATABASE_POOL_SIZE": "6"}, providers=(DATABASE,)
        )
        self.database = DATABASE.create(config.profile(DATABASE))
        self.addAsyncCleanup(self.database.close)
        async with self.database.session() as session, session.begin():
            await session.exec(text(MYSQL_DDL))


if __name__ == "__main__":
    unittest.main()
