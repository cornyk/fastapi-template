"""The shared SQL idempotency store over a host-defined table.

The host owns the table and its SQLModel model; this store reads and writes
only IDEMPOTENCY_REQUIRED_COLUMNS and relies on the host's unique constraint
on (scope, idempotency_key). Both calls run inside the caller's business
transaction on the caller's session; the store never commits.

``begin`` inserts the key inside a savepoint. The ORM's generic pieces keep
this identical on PostgreSQL, MySQL and SQLite: a duplicate key surfaces as
SQLAlchemy's IntegrityError on every driver, the savepoint is rolled back, and
the existing record is re-read with a shared lock (``FOR SHARE`` where
supported), which always sees the latest committed row even under MySQL's
REPEATABLE READ snapshot. An IntegrityError without such a record is a
different constraint failure and propagates unchanged.

Concurrency: on PostgreSQL and MySQL a duplicate inserted while the first
transaction is open waits on the row lock, then sees the committed record or
inserts normally if the first rolled back. Lock conflicts the database
resolves by aborting a transaction (MySQL deadlocks between several waiting
duplicates, lock wait timeouts, SQLite's "database is locked" when a deferred
transaction cannot upgrade to a write) raise IdempotencyInProgress, so the
client simply retries. On SQLite call begin() as the transaction's first
statement, so the reservation takes the write lock before any read.

Stale reservations: a record still "processing" means the first request has
not finished. When a flow commits the reservation before finishing (for
example around an external call) and then crashes, the key would stay in
progress forever; with stale_after_seconds set, a request with the same
fingerprint takes over a reservation not updated for that long.
"""

import sqlite3
import time
from collections.abc import Callable
from typing import Any, cast

from sqlalchemy import CursorResult, Table, inspect
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlmodel import SQLModel, insert, select, update
from sqlmodel.ext.asyncio.session import AsyncSession

from foundation.core.config.settings import ConfigurationError
from foundation.core.idempotency import (
    IDEMPOTENCY_REQUIRED_COLUMNS,
    IDEMPOTENCY_RESULT_ID_MAX_CHARS,
    IDEMPOTENCY_RESULT_TYPE_MAX_CHARS,
    IDEMPOTENCY_STATUS_CODES,
    IDEMPOTENCY_STATUSES,
    IDEMPOTENCY_UNIQUE_COLUMNS,
    IdempotencyInProgress,
    IdempotencyRecord,
    IdempotencyStatus,
    IdempotentReplay,
    check_fingerprint,
    check_key,
    check_scope,
    decide,
)

_PROCESSING = IDEMPOTENCY_STATUS_CODES[IdempotencyStatus.PROCESSING]
_COMPLETED = IDEMPOTENCY_STATUS_CODES[IdempotencyStatus.COMPLETED]


class SqlIdempotencyStore:
    """Reserve and complete idempotency keys in the caller's transaction."""

    def __init__(
        self,
        model: type[SQLModel],
        *,
        clock: Callable[[], float] = time.time,
        stale_after_seconds: int | None = None,
    ) -> None:
        """Bind the host's model; reject models missing required columns.

        stale_after_seconds enables taking over reservations left "processing"
        that long (see the module notes); None keeps them in progress forever.
        """
        if stale_after_seconds is not None and (
            type(stale_after_seconds) is not int or stale_after_seconds <= 0
        ):
            raise ValueError("stale_after_seconds must be a positive integer")
        self._stale_after = stale_after_seconds
        table = getattr(model, "__table__", None)
        if not isinstance(table, Table):
            raise TypeError("Idempotency model must be a SQLModel table model")
        missing = [name for name in IDEMPOTENCY_REQUIRED_COLUMNS if name not in table.c]
        if missing:
            raise ValueError("Idempotency model lacks columns: " + ", ".join(missing))
        self._table = table
        self._model = model
        self._clock = clock

    async def begin(
        self, db: AsyncSession, *, scope: str, key: str, fingerprint: str
    ) -> IdempotentReplay | None:
        """Reserve the key for this request, or resolve an existing one.

        Returns None when this request is the first (go ahead, then call
        complete in the same transaction). Returns the first result to replay
        for a completed duplicate; raises IdempotencyInProgress or
        IdempotencyKeyReused otherwise (foundation.core.idempotency.decide).
        """
        check_scope(scope)
        check_key(key)
        check_fingerprint(fingerprint)
        now = int(self._clock())
        try:
            return await self._reserve(db, scope, key, fingerprint, now)
        except DBAPIError as error:
            if not isinstance(error, IntegrityError) and _is_lock_conflict(error):
                # The database aborted the wait; the caller's transaction is
                # rolled back and the client retries like for "in progress".
                raise IdempotencyInProgress(
                    "Request with this idempotency key is running"
                ) from error
            raise

    async def _reserve(
        self, db: AsyncSession, scope: str, key: str, fingerprint: str, now: int
    ) -> IdempotentReplay | None:
        """Insert the key, or resolve (and possibly take over) the stored one."""
        try:
            async with db.begin_nested():
                await db.exec(
                    insert(self._table).values(
                        scope=scope,
                        idempotency_key=key,
                        fingerprint=fingerprint,
                        status=_PROCESSING,
                        result_type="",
                        result_id="",
                        completed_at=0,
                        created_at=now,
                        updated_at=now,
                        deleted_at=0,
                    )
                )
        except IntegrityError:
            stored = await self._read_locked(db, scope=scope, key=key)
            if stored is None:
                # Not our unique key (for example a host NOT NULL column).
                raise
            existing, updated_at = stored
            if (
                self._stale_after is not None
                and existing.status is IdempotencyStatus.PROCESSING
                and existing.fingerprint == fingerprint
                and updated_at <= now - self._stale_after
                and await self._take_over(db, scope, key, updated_at, now)
            ):
                return None
            return decide(existing, fingerprint)
        return None

    async def _take_over(
        self, db: AsyncSession, scope: str, key: str, updated_at: int, now: int
    ) -> bool:
        """Claim a stale reservation unless another request just took it over."""
        c = self._table.c
        result = await db.exec(
            update(self._table)
            .where(
                c.scope == scope,
                c.idempotency_key == key,
                c.status == _PROCESSING,
                c.updated_at == updated_at,
            )
            .values(updated_at=now)
        )
        return cast(CursorResult[Any], result).rowcount == 1

    async def complete(
        self,
        db: AsyncSession,
        *,
        scope: str,
        key: str,
        result_type: str,
        result_id: str,
    ) -> None:
        """Record the result reference for a key reserved by begin.

        Call it in the same transaction as the business change, so the key and
        its result commit or roll back together. A key that is not reserved
        and processing is a programming error and raises RuntimeError.
        """
        check_scope(scope)
        check_key(key)
        if not result_type or len(result_type) > IDEMPOTENCY_RESULT_TYPE_MAX_CHARS:
            raise ValueError("Idempotency result_type must have 1-50 characters")
        if not result_id or len(result_id) > IDEMPOTENCY_RESULT_ID_MAX_CHARS:
            raise ValueError("Idempotency result_id must have 1-64 characters")
        c = self._table.c
        now = int(self._clock())
        result = await db.exec(
            update(self._table)
            .where(
                c.scope == scope,
                c.idempotency_key == key,
                c.status == _PROCESSING,
                c.deleted_at == 0,
            )
            .values(
                status=_COMPLETED,
                result_type=result_type,
                result_id=result_id,
                completed_at=now,
                updated_at=now,
            )
        )
        # Affected-row counts work on every dialect; MySQL has no UPDATE RETURNING.
        if cast(CursorResult[Any], result).rowcount != 1:
            raise RuntimeError("Idempotency key is not reserved for completion")

    async def check_table(self, db: AsyncSession) -> None:
        """Confirm the table, its columns and the (scope, key) uniqueness exist.

        Without that unique constraint duplicates would not collide and the
        store could not detect them, so its absence is a configuration error.
        """
        name, schema = self._table.name, self._table.schema

        def describe(connection: Any) -> tuple[set[str], list[tuple[str, ...]]]:
            inspector = inspect(connection)
            if not inspector.has_table(name, schema=schema):
                return set(), []
            columns = {
                str(column["name"])
                for column in inspector.get_columns(name, schema=schema)
            }
            unique = [
                tuple(constraint["column_names"])
                for constraint in inspector.get_unique_constraints(name, schema=schema)
            ] + [
                tuple(index["column_names"])
                for index in inspector.get_indexes(name, schema=schema)
                if index.get("unique")
            ]
            return columns, unique

        connection = await db.connection()
        columns, unique = await connection.run_sync(describe)
        if not columns:
            raise ConfigurationError(
                f"Idempotency table {name} is missing; apply the host's SQL migration"
            )
        missing = [
            column for column in IDEMPOTENCY_REQUIRED_COLUMNS if column not in columns
        ]
        if missing:
            raise ConfigurationError(
                f"Idempotency table {name} lacks columns: " + ", ".join(missing)
            )
        if not any(set(item) == set(IDEMPOTENCY_UNIQUE_COLUMNS) for item in unique):
            raise ConfigurationError(
                f"Idempotency table {name} needs a unique constraint on "
                "(scope, idempotency_key)"
            )

    async def _read_locked(
        self, db: AsyncSession, *, scope: str, key: str
    ) -> tuple[IdempotencyRecord, int] | None:
        """Read the stored key and its updated_at with a shared lock.

        The lock makes the read reflect the latest commit even under MySQL's
        REPEATABLE READ snapshot.
        """
        c = self._table.c
        row = (
            await db.exec(
                # Whole host row: SQLModel's select types at most four columns.
                select(self._model)
                # No deleted_at filter: the unique constraint covers every row.
                .where(c.scope == scope, c.idempotency_key == key)
                .with_for_update(read=True)
            )
        ).one_or_none()
        if row is None:
            return None
        values = row.model_dump()
        record = IdempotencyRecord(
            fingerprint=str(values["fingerprint"]),
            status=IDEMPOTENCY_STATUSES[int(values["status"])],
            result_type=str(values["result_type"]),
            result_id=str(values["result_id"]),
        )
        return record, int(values["updated_at"])


def _is_lock_conflict(error: DBAPIError) -> bool:
    """A deadlock, lock wait timeout or busy database, on any supported driver."""
    original = error.orig
    # MySQL (PyMySQL/aiomysql): 1213 deadlock, 1205 lock wait timeout.
    if original is not None and getattr(original, "args", None):
        code = original.args[0]
        if isinstance(code, int) and code in (1205, 1213):
            return True
    # PostgreSQL: deadlock, lock not available, serialization failure.
    if getattr(original, "sqlstate", None) in ("40P01", "55P03", "40001"):
        return True
    # SQLite: a deferred transaction could not take the write lock.
    return isinstance(original, sqlite3.OperationalError) and "locked" in str(original)
