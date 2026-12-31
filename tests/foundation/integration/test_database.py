"""Async SQLModel transaction contract in a temporary PostgreSQL database."""

import asyncio
import unittest
from unittest.mock import patch

from sqlalchemy import inspect, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlmodel.ext.asyncio.session import AsyncSession

from foundation.core.config.settings import Settings
from foundation.services.database.client import Database
from foundation.services.database.drivers import PostgresDriver
from foundation.services.database.provider import DATABASE
from tests.foundation.support import requires, temporary_database


@requires("postgresql")
class DatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        values = await temporary_database(self, "postgresql")
        values |= {"DATABASE_POOL_SIZE": "1", "DATABASE_MAX_OVERFLOW": "0"}
        self.config = Settings.from_mapping(values, providers=(DATABASE,)).profile(
            DATABASE
        )
        driver = PostgresDriver()
        engine = create_async_engine(
            driver.url(self.config),
            pool_size=1,
            max_overflow=0,
            connect_args=driver.connect_args(self.config),
        )
        self.addAsyncCleanup(engine.dispose)
        self.engine = engine
        self.database = Database(self.config, driver, engine=engine)
        async with engine.connect() as connection:
            tables = await connection.run_sync(
                lambda conn: inspect(conn).get_table_names()
            )
        self.assertEqual(tables, [])
        async with engine.begin() as connection:
            await connection.execute(
                text("CREATE TABLE runtime_contract_checks (id INTEGER PRIMARY KEY)")
            )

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
        with patch(
            "foundation.services.database.client._CHECK_AFTER_IDLE_SECONDS", 0.0
        ):
            # The engine is created with the driver's real connect arguments.
            database = Database(self.config, PostgresDriver())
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
        database = Database(self.config, PostgresDriver())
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
