"""Opt-in SQL outbox claiming on PostgreSQL and MySQL: SKIP LOCKED in practice.

Rows locked by another transaction are skipped, and concurrent relays never
receive the same row. The host-style table lives in a temporary database.
"""

import asyncio
import unittest

from sqlalchemy import text

from foundation.patterns.outbox_sql import SqlOutboxStore
from foundation.services.database.client import Database
from tests.foundation.support import open_database, requires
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


@requires("postgresql")
class PostgresOutboxClaimTests(ClaimContract, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.database = await open_database(self, "postgresql", pool_size=6)
        async with self.database.session() as session, session.begin():
            await session.exec(text(POSTGRES_DDL))


@requires("mysql")
class MySqlOutboxClaimTests(ClaimContract, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.database = await open_database(self, "mysql", pool_size=6)
        async with self.database.session() as session, session.begin():
            await session.exec(text(MYSQL_DDL))


if __name__ == "__main__":
    unittest.main()
