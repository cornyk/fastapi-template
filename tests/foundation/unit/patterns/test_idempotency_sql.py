"""Shared SQL idempotency store against a real SQLite file.

The host owns the table (here with an extra tenant_id column that has a
default). Waiting on a concurrent duplicate and MySQL's snapshot behaviour
are covered by the opt-in PostgreSQL and MySQL integration suites.
"""

import tempfile
import unittest
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import registry
from sqlmodel import Field, SQLModel

from foundation.core.config.settings import ConfigurationError, Settings
from foundation.core.idempotency import (
    IdempotencyInProgress,
    IdempotencyKeyReused,
    IdempotentReplay,
    request_fingerprint,
)
from foundation.patterns.idempotency_sql import SqlIdempotencyStore
from foundation.services.database.provider import DATABASE


class HostBase(SQLModel, registry=registry()):
    pass


class HostIdempotencyModel(HostBase, table=True):
    """A host-defined idempotency table with an extra business column."""

    __tablename__ = "host_idempotency"
    id: int = Field(primary_key=True)
    tenant_id: int = 0
    scope: str
    idempotency_key: str
    fingerprint: str
    status: int = 1
    result_type: str = ""
    result_id: str = ""
    completed_at: int = 0
    created_at: int
    updated_at: int
    deleted_at: int = 0


COLUMNS = """
    id INTEGER PRIMARY KEY,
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
    deleted_at BIGINT NOT NULL DEFAULT 0"""
DDL = (
    f"CREATE TABLE host_idempotency ({COLUMNS},\n    UNIQUE (scope, idempotency_key)\n)"
)

KEY = "order-key-0001"
SCOPE = "tenant:7:report.create"
FIRST = request_fingerprint({"items": [1, 2], "amount": 1200})
OTHER = request_fingerprint({"items": [1, 2], "amount": 1300})


class SqliteIdempotencyCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        config = Settings.from_mapping(
            {
                "DATABASE_DEFAULT_DRIVER": "sqlite",
                "DATABASE_DEFAULT_PATH": str(folder / "keys.db"),
            },
            providers=(DATABASE,),
        )
        self.database = DATABASE.create(config.profile(DATABASE))
        self.addAsyncCleanup(self.database.close)
        self.store = SqlIdempotencyStore(HostIdempotencyModel, clock=lambda: 1_000)

    async def execute(self, sql):
        async with self.database.session() as session, session.begin():
            await session.exec(text(sql))

    async def begin(self, fingerprint=FIRST, *, complete=True):
        """One business transaction: reserve, do work, record the result."""
        async with self.database.session() as session, session.begin():
            replay = await self.store.begin(
                session, scope=SCOPE, key=KEY, fingerprint=fingerprint
            )
            if replay is None and complete:
                await self.store.complete(
                    session, scope=SCOPE, key=KEY, result_type="order", result_id="42"
                )
            return replay


class SqlIdempotencyStoreTests(SqliteIdempotencyCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.execute(DDL)

    async def test_first_request_runs_and_duplicates_replay_its_result(self):
        self.assertIsNone(await self.begin())
        self.assertEqual(await self.begin(), IdempotentReplay("order", "42"))
        with self.assertRaises(IdempotencyKeyReused):
            await self.begin(OTHER)
        async with self.database.session() as session:
            row = (
                await session.exec(
                    text("SELECT tenant_id, status, completed_at FROM host_idempotency")
                )
            ).one()
        # Host columns keep their defaults; the store fills only its contract.
        self.assertEqual(tuple(row), (0, 2, 1_000))

    async def test_rolled_back_work_frees_the_key(self):
        with self.assertRaisesRegex(RuntimeError, "work failed"):
            async with self.database.session() as session, session.begin():
                await self.store.begin(session, scope=SCOPE, key=KEY, fingerprint=FIRST)
                raise RuntimeError("work failed")
        self.assertIsNone(await self.begin())

    async def test_a_committed_reservation_is_reported_as_in_progress(self):
        # Flows that commit the reservation before finishing (for example
        # around an external call) see the first request as still running.
        self.assertIsNone(await self.begin(complete=False))
        with self.assertRaises(IdempotencyInProgress):
            await self.begin()

    async def test_stale_reservations_can_be_taken_over_when_enabled(self):
        self.assertIsNone(await self.begin(complete=False))
        clock = {"now": 1_000}
        self.store = SqlIdempotencyStore(
            HostIdempotencyModel, clock=lambda: clock["now"], stale_after_seconds=60
        )
        clock["now"] = 1_030
        with self.assertRaises(IdempotencyInProgress):
            await self.begin()
        # Different content never takes over, even when stale.
        clock["now"] = 1_100
        with self.assertRaises(IdempotencyKeyReused):
            await self.begin(OTHER)
        self.assertIsNone(await self.begin())
        self.assertEqual(await self.begin(), IdempotentReplay("order", "42"))

    def test_lock_conflicts_are_reported_as_in_progress(self):
        import sqlite3  # noqa: PLC0415

        from sqlalchemy.exc import OperationalError  # noqa: PLC0415

        from foundation.patterns.idempotency_sql import _is_lock_conflict  # noqa: PLC0415

        class MySqlError(Exception):
            pass

        class PgError(Exception):
            sqlstate = "40P01"

        for original, expected in (
            (MySqlError(1213, "Deadlock found"), True),
            (MySqlError(1205, "Lock wait timeout"), True),
            (MySqlError(1062, "Duplicate entry"), False),
            (PgError("deadlock detected"), True),
            (sqlite3.OperationalError("database is locked"), True),
            (sqlite3.OperationalError("no such table: x"), False),
        ):
            with self.subTest(original=original):
                error = OperationalError("INSERT", {}, original)
                self.assertIs(_is_lock_conflict(error), expected)

    async def test_other_constraint_failures_are_not_mistaken_for_duplicates(self):
        # A host CHECK constraint rejects this scope; no stored key exists.
        await self.execute("DROP TABLE host_idempotency")
        await self.execute(
            DDL.replace(
                "    UNIQUE (scope, idempotency_key)",
                f"    UNIQUE (scope, idempotency_key),\n    CHECK (scope <> '{SCOPE}')",
            )
        )
        with self.assertRaises(IntegrityError):
            await self.begin()

    async def test_complete_requires_a_reserved_key_and_valid_references(self):
        async with self.database.session() as session, session.begin():
            with self.assertRaisesRegex(RuntimeError, "not reserved"):
                await self.store.complete(
                    session, scope=SCOPE, key=KEY, result_type="order", result_id="1"
                )
            for result_type, result_id in (("", "1"), ("order", ""), ("x" * 51, "1")):
                with self.assertRaises(ValueError):
                    await self.store.complete(
                        session,
                        scope=SCOPE,
                        key=KEY,
                        result_type=result_type,
                        result_id=result_id,
                    )

    async def test_inputs_are_validated_before_any_write(self):
        async with self.database.session() as session, session.begin():
            for kwargs in (
                {"scope": "Bad Scope", "key": KEY, "fingerprint": FIRST},
                {"scope": SCOPE, "key": "short", "fingerprint": FIRST},
                {"scope": SCOPE, "key": KEY, "fingerprint": "not-a-digest"},
            ):
                with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                    await self.store.begin(session, **kwargs)


class TableCheckTests(SqliteIdempotencyCase):
    async def check(self):
        async with self.database.session() as session:
            await self.store.check_table(session)

    async def test_missing_table_columns_or_uniqueness_are_configuration_errors(self):
        with self.assertRaisesRegex(ConfigurationError, "is missing"):
            await self.check()
        await self.execute(
            "CREATE TABLE host_idempotency ("
            + COLUMNS.replace("    completed_at BIGINT NOT NULL DEFAULT 0,\n", "")
            + ", UNIQUE (scope, idempotency_key))"
        )
        with self.assertRaisesRegex(ConfigurationError, "lacks columns: completed_at"):
            await self.check()
        await self.execute("DROP TABLE host_idempotency")
        await self.execute(f"CREATE TABLE host_idempotency ({COLUMNS})")
        with self.assertRaisesRegex(ConfigurationError, "unique constraint"):
            await self.check()
        # A unique index satisfies the requirement as well as a constraint.
        await self.execute(
            "CREATE UNIQUE INDEX uq_host_idempotency "
            "ON host_idempotency (scope, idempotency_key)"
        )
        await self.check()

    def test_models_must_provide_the_contract_columns(self):
        class Incomplete(HostBase, table=True):
            __tablename__ = "incomplete_idempotency"
            id: int = Field(primary_key=True)
            scope: str

        with self.assertRaisesRegex(ValueError, "lacks columns: idempotency_key"):
            SqlIdempotencyStore(Incomplete)


if __name__ == "__main__":
    unittest.main()
