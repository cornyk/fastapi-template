"""Async database adapter configuration and connection cleanup."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError

from foundation.services.database.client import Database, check_idle_connections
from foundation.services.database.drivers import PostgresDriver
from foundation.services.database.provider import DATABASE
from tests.foundation.support import settings


class DatabaseTests(unittest.IsolatedAsyncioTestCase):
    def database(self, sessions=None):
        engine = MagicMock()
        engine.dispose = AsyncMock()
        with (
            patch("foundation.services.database.client.install_sql_logging"),
            patch(
                "foundation.services.database.client.async_sessionmaker",
                return_value=sessions or MagicMock(),
            ),
        ):
            database = Database(
                settings().profile(DATABASE), PostgresDriver(), engine=engine
            )
        self.addAsyncCleanup(database.close)
        return database, engine

    async def test_ping_releases_connection_after_success_or_failure(self):
        database, engine = self.database()
        connection = AsyncMock()
        result = MagicMock()
        result.scalar_one.return_value = 1
        connection.execute.return_value = result
        engine.connect.return_value.__aenter__.return_value = connection
        self.assertTrue(await database.ping())
        engine.connect.return_value.__aexit__.assert_awaited_once()
        connection.execute.side_effect = OSError("connection lost")
        with self.assertRaises(OSError):
            await database.ping()
        self.assertEqual(engine.connect.return_value.__aexit__.await_count, 2)

    async def test_session_is_closed_without_implicit_commit(self):
        session = AsyncMock()
        factory = MagicMock()
        factory.return_value.__aenter__.return_value = session
        database, _ = self.database(factory)
        async with database.session() as borrowed:
            self.assertIs(borrowed, session)
        factory.return_value.__aexit__.assert_awaited_once()
        session.commit.assert_not_awaited()

    async def test_close_awaits_engine_disposal(self):
        database, engine = self.database()
        await database.close()
        engine.dispose.assert_awaited_once()


class IdleConnectionTests(unittest.TestCase):
    """Pooled connections are checked only after sitting idle."""

    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.engine = create_engine(
            f"sqlite:///{Path(directory) / 'fixture.db'}", pool_size=2
        )
        self.addCleanup(self.engine.dispose)
        check_idle_connections(self.engine, "fixture")
        self.now = 1000.0
        self.enterContext(
            patch("foundation.services.database.client.monotonic", lambda: self.now)
        )
        self.ping = self.enterContext(
            patch.object(
                self.engine.dialect, "do_ping", wraps=self.engine.dialect.do_ping
            )
        )

    def use(self):
        """Borrow a connection, run one statement and name the driver connection."""
        with self.engine.connect() as connection:
            connection.exec_driver_sql("SELECT 1")
            return id(connection.connection.dbapi_connection)

    def test_busy_connections_are_reused_without_a_ping(self):
        first = self.use()
        self.now += 4
        self.assertEqual(self.use(), first)
        self.ping.assert_not_called()

    def test_idle_connection_is_pinged_once_then_trusted_again(self):
        first = self.use()
        self.now += 60
        self.assertEqual(self.use(), first)
        self.assertEqual(self.use(), first)
        self.ping.assert_called_once()

    def test_connection_lost_while_idle_is_replaced_and_recorded(self):
        with self.engine.connect() as connection:
            lost = connection.connection.dbapi_connection
        self.now += 60
        failure = self.engine.dialect.loaded_dbapi.OperationalError("fixture lost")
        self.ping.side_effect = [failure]
        with (
            patch.object(self.engine.dialect, "is_disconnect", return_value=True),
            self.assertLogs("sql_err", "ERROR") as logs,
            self.engine.connect() as connection,
        ):
            replacement = connection.connection.dbapi_connection
            self.assertEqual(connection.exec_driver_sql("SELECT 1").scalar(), 1)
        self.assertIsNot(replacement, lost)
        (record,) = logs.records
        self.assertEqual(record.connection, "fixture")
        self.assertIn("fixture lost", record.exception_text)

    def test_other_ping_failures_propagate(self):
        self.use()
        self.now += 60
        failure = self.engine.dialect.loaded_dbapi.OperationalError("fixture denied")
        self.ping.side_effect = failure
        with (
            self.assertLogs("sql_err", "ERROR"),
            self.assertRaises((OperationalError, type(failure))),
        ):
            self.use()
