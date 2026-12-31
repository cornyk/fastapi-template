"""Opt-in SQL idempotency store on PostgreSQL and MySQL: concurrent duplicates.

A duplicate that arrives while the first transaction is still open waits on
the unique key, then replays the committed result or proceeds when the first
transaction rolled back. The MySQL suite also checks that a duplicate whose
REPEATABLE READ snapshot predates the first commit still sees that commit.
The host-style table lives in a temporary database.
"""

import asyncio
import unittest

from sqlalchemy import text

from foundation.core.idempotency import IdempotentReplay
from foundation.patterns.idempotency_sql import SqlIdempotencyStore
from foundation.services.database.client import Database
from tests.foundation.support import open_database, requires
from tests.foundation.unit.patterns.test_idempotency_sql import (
    FIRST,
    KEY,
    SCOPE,
    HostIdempotencyModel,
)

POSTGRES_DDL = """
CREATE TABLE host_idempotency (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id BIGINT NOT NULL DEFAULT 0,
    scope VARCHAR(100) NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    fingerprint VARCHAR(64) NOT NULL,
    status SMALLINT NOT NULL DEFAULT 1,
    result_type VARCHAR(50) NOT NULL DEFAULT '',
    result_id VARCHAR(64) NOT NULL DEFAULT '',
    completed_at BIGINT NOT NULL DEFAULT 0,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT uq_host_idempotency UNIQUE (scope, idempotency_key)
)
"""
MYSQL_DDL = POSTGRES_DDL.replace(
    "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY",
    "BIGINT AUTO_INCREMENT PRIMARY KEY",
)
# How long the duplicate is observed blocking. Correctness does not depend
# on it: a duplicate that had not blocked yet resolves the same way after
# the first transaction ends.
BLOCK_OBSERVATION_SECONDS = 0.3


class ConcurrencyContract:
    """Shared checks; subclasses provide self.database with an empty table."""

    database: Database

    def setUp(self):
        self.store = SqlIdempotencyStore(HostIdempotencyModel, clock=lambda: 1_000)

    async def duplicate(self, started):
        """A second request whose transaction (and snapshot) opens early."""
        async with self.database.session() as session, session.begin():
            # Take the transaction snapshot before the first request commits.
            await session.exec(text("SELECT COUNT(*) FROM host_idempotency"))
            started.set()
            return await self.store.begin(
                session, scope=SCOPE, key=KEY, fingerprint=FIRST
            )

    async def race(self, *, commit_first):
        started = asyncio.Event()
        async with self.database.session() as first:
            await first.begin()
            self.assertIsNone(
                await self.store.begin(first, scope=SCOPE, key=KEY, fingerprint=FIRST)
            )
            waiting = asyncio.create_task(self.duplicate(started))
            await started.wait()
            done, _ = await asyncio.wait((waiting,), timeout=BLOCK_OBSERVATION_SECONDS)
            self.assertFalse(done, "the duplicate must wait for the first request")
            if commit_first:
                await self.store.complete(
                    first, scope=SCOPE, key=KEY, result_type="order", result_id="42"
                )
                await first.commit()
            else:
                await first.rollback()
        return await asyncio.wait_for(waiting, timeout=30)

    async def test_waiting_duplicate_replays_the_committed_result(self):
        self.assertEqual(
            await self.race(commit_first=True), IdempotentReplay("order", "42")
        )

    async def test_waiting_duplicate_proceeds_after_a_rollback(self):
        self.assertIsNone(await self.race(commit_first=False))

    async def test_table_check_accepts_the_host_table(self):
        async with self.database.session() as session:
            await self.store.check_table(session)


@requires("postgresql")
class PostgresIdempotencyTests(ConcurrencyContract, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.database = await open_database(self, "postgresql", pool_size=4)
        async with self.database.session() as session, session.begin():
            await session.exec(text(POSTGRES_DDL))


@requires("mysql")
class MySqlIdempotencyTests(ConcurrencyContract, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.database = await open_database(self, "mysql", pool_size=4)
        async with self.database.session() as session, session.begin():
            await session.exec(text(MYSQL_DDL))


if __name__ == "__main__":
    unittest.main()
