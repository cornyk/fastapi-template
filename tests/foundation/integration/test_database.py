"""Async SQLModel transaction contract against an explicitly disposable PostgreSQL DB."""

import asyncio
import os
import unittest
from dataclasses import replace
from unittest.mock import patch

from sqlalchemy import inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlmodel.ext.asyncio.session import AsyncSession

from foundation.services.database.client import Database
from foundation.services.database.drivers import PostgresDriver
from foundation.services.database.provider import DATABASE
from tests.foundation.support import settings


@unittest.skipUnless(
    os.environ.get("RUN_DB_INTEGRATION") == "1",
    "Dedicated PostgreSQL environment not enabled",
)
class DatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        url = make_url(os.environ["DB_INTEGRATION_DATABASE_URL"])
        if not url.database or not url.database.startswith("test_integration_"):
            raise RuntimeError(
                "Refusing a database without the test_integration_ prefix"
            )
        engine = create_async_engine(url, pool_size=1, max_overflow=0)
        self.addAsyncCleanup(engine.dispose)
        async with engine.connect() as connection:
            before = await connection.run_sync(
                lambda conn: inspect(conn).get_table_names()
            )
        self.engine = engine
        self.database = Database(
            settings().profile(DATABASE), PostgresDriver(), engine=engine
        )
        async with engine.connect() as connection:
            after = await connection.run_sync(
                lambda conn: inspect(conn).get_table_names()
            )
        self.assertEqual(before, after)
        async with engine.begin() as connection:
            await connection.execute(
                text("CREATE TABLE runtime_contract_checks (id INTEGER PRIMARY KEY)")
            )
        self.addAsyncCleanup(self.drop_checks)

    async def drop_checks(self):
        async with self.engine.begin() as connection:
            await connection.execute(text("DROP TABLE runtime_contract_checks"))

    async def rows(self):
        async with self.database.session() as session:
            result = await session.exec(
                text("SELECT id FROM runtime_contract_checks ORDER BY id")
            )
            return result.scalars().all()

    async def test_transaction_commit_rollback_and_no_implicit_commit(self):
        async with self.database.session() as session, session.begin():
            self.assertIsInstance(session, AsyncSession)
            await session.exec(text("INSERT INTO runtime_contract_checks VALUES (1)"))
        self.assertFalse(session.in_transaction())
        with self.assertRaises(RuntimeError):
            async with self.database.session() as session, session.begin():
                await session.exec(
                    text("INSERT INTO runtime_contract_checks VALUES (2)")
                )
                raise RuntimeError("abort")
        self.assertFalse(session.in_transaction())
        async with self.database.session() as session:
            await session.exec(text("INSERT INTO runtime_contract_checks VALUES (3)"))
        self.assertFalse(session.in_transaction())
        self.assertEqual(await self.rows(), [1])
        self.assertTrue(await self.database.ping())

    async def test_cancelled_transaction_rolls_back_and_releases_pool_connection(self):
        entered = asyncio.Event()

        async def write():
            async with self.database.session() as session, session.begin():
                await session.exec(
                    text("INSERT INTO runtime_contract_checks VALUES (4)")
                )
                entered.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(write())
        try:
            async with asyncio.timeout(5):
                await entered.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            async with asyncio.timeout(5):
                self.assertEqual(await self.rows(), [])
                self.assertTrue(await self.database.ping())
        finally:
            if not task.done():
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

    async def test_connection_closed_by_the_server_while_idle_is_replaced(self):
        url = make_url(os.environ["DB_INTEGRATION_DATABASE_URL"])
        driver, config = PostgresDriver(), settings().profile(DATABASE)
        with (
            patch.object(driver, "url", return_value=url),
            patch("foundation.services.database.client._CHECK_AFTER_IDLE_SECONDS", 0.0),
        ):
            # The engine is created with the driver's real connect arguments.
            database = Database(replace(config, pool_size=1, max_overflow=0), driver)
            self.addAsyncCleanup(database.close)

            async def backend():
                async with database.session() as session:
                    result = await session.exec(text("SELECT pg_backend_pid()"))
                    return result.scalar_one()

            first = await backend()
            self.assertEqual(await backend(), first)
            async with self.engine.begin() as connection:
                await connection.execute(
                    text("SELECT pg_terminate_backend(:pid)"), {"pid": first}
                )
            with self.assertLogs("sql_err", "ERROR") as logs:
                self.assertNotEqual(await backend(), first)
        self.assertEqual(logs.records[0].getMessage(), "[CONNECTION ERROR]")

    async def test_connection_closed_right_after_use_fails_once(self):
        url = make_url(os.environ["DB_INTEGRATION_DATABASE_URL"])
        driver, config = PostgresDriver(), settings().profile(DATABASE)
        with patch.object(driver, "url", return_value=url):
            database = Database(replace(config, pool_size=1, max_overflow=0), driver)
        self.addAsyncCleanup(database.close)
        async with database.session() as session:
            result = await session.exec(text("SELECT pg_backend_pid()"))
            pid = result.scalar_one()
        async with self.engine.begin() as connection:
            await connection.execute(
                text("SELECT pg_terminate_backend(:pid)"), {"pid": pid}
            )
        with self.assertRaises(OperationalError) as caught:
            await database.ping()
        self.assertTrue(caught.exception.connection_invalidated)
        self.assertTrue(await database.ping())


if __name__ == "__main__":
    unittest.main()
