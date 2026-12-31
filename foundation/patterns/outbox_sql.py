"""The shared SQL OutboxStore over a host-defined outbox table.

The host owns the table and its SQLModel model: name, column types, indexes
and any extra business columns. This store reads and writes only the columns
listed in OUTBOX_REQUIRED_COLUMNS, so hosts can add columns such as tenant_id
or a business reference without changing foundation.

Claiming per dialect:

- PostgreSQL and MySQL 8 lock due rows with ``FOR UPDATE SKIP LOCKED``, so
  concurrent relays receive disjoint batches.
- SQLite has no row locks. Concurrent claimers cannot receive the same row
  (the second writer's lock upgrade fails with "database is locked"), but
  that round fails and is retried; run a single relay process on SQLite.

Each method runs in its own short transaction on the given Database adapter;
producers write rows in their business transaction with their own DAO.
"""

import time
from collections.abc import Callable, Sequence
from typing import Any
from uuid import uuid4

from sqlalchemy import Table, Update, inspect
from sqlmodel import SQLModel, select, update

from foundation.core.config.settings import ConfigurationError
from foundation.services.database.client import Database
from foundation.services.queue.outbox import (
    OUTBOX_FAILED,
    OUTBOX_PENDING,
    OUTBOX_REQUIRED_COLUMNS,
    OUTBOX_SENT,
    OutboxMessage,
)


class SqlOutboxStore:
    """OutboxStore backed by a host model; one short transaction per call."""

    def __init__(
        self,
        database: Database,
        model: type[SQLModel],
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """Bind the host's model; reject models missing required columns."""
        table = getattr(model, "__table__", None)
        if not isinstance(table, Table):
            raise TypeError("Outbox model must be a SQLModel table model")
        missing = [name for name in OUTBOX_REQUIRED_COLUMNS if name not in table.c]
        if missing:
            raise ValueError("Outbox model lacks columns: " + ", ".join(missing))
        self._database = database
        self._table = table
        self._model = model
        self._clock = clock

    def _now(self) -> int:
        """Current Unix second from the injectable clock."""
        return int(self._clock())

    async def check_table(self) -> None:
        """Confirm the table exists with the required columns; never alters it.

        Workers call this before starting, so a missing migration stops the
        relay with a configuration error instead of failing every round.
        """
        name, schema = self._table.name, self._table.schema

        def columns(connection: Any) -> set[str]:
            inspector = inspect(connection)
            if not inspector.has_table(name, schema=schema):
                return set()
            return {
                str(column["name"])
                for column in inspector.get_columns(name, schema=schema)
            }

        async with self._database.session() as session:
            connection = await session.connection()
            present = await connection.run_sync(columns)
        if not present:
            raise ConfigurationError(
                f"Outbox table {name} is missing; apply the host's SQL migration"
            )
        missing = [
            column for column in OUTBOX_REQUIRED_COLUMNS if column not in present
        ]
        if missing:
            raise ConfigurationError(
                f"Outbox table {name} lacks columns: " + ", ".join(missing)
            )

    async def claim(self, *, limit: int, lease_seconds: int) -> Sequence[OutboxMessage]:
        """Lease up to limit due rows, oldest first, for lease_seconds."""
        c = self._table.c
        now = self._now()
        async with self._database.session() as session, session.begin():
            ids = list(
                (
                    await session.exec(
                        select(c.id)
                        .where(
                            c.status == OUTBOX_PENDING,
                            c.deleted_at == 0,
                            c.available_at <= now,
                            c.claimed_until <= now,
                        )
                        .order_by(c.available_at, c.id)
                        .limit(limit)
                        .with_for_update(skip_locked=True)
                    )
                ).all()
            )
            if not ids:
                return []
            # A fresh token per claim: outcome updates from a relay whose lease
            # expired (and whose rows were claimed again) no longer match.
            token = uuid4().hex
            await session.exec(
                update(self._table)
                .where(
                    c.id.in_(ids),
                    c.status == OUTBOX_PENDING,
                    c.claimed_until <= now,
                )
                .values(
                    claimed_until=now + lease_seconds,
                    claim_token=token,
                    updated_at=now,
                )
            )
            # Whole host rows: SQLModel's select types at most four columns.
            rows = (
                await session.exec(
                    select(self._model)
                    .where(c.id.in_(ids), c.claim_token == token)
                    .order_by(c.available_at, c.id)
                )
            ).all()
        return [
            OutboxMessage(
                id=int(values["id"]),
                queue=str(values["queue"]),
                name=str(values["task_name"]),
                task_id=str(values["task_id"]),
                payload=str(values["payload"]),
                attempts=int(values["attempts"]),
                claim_token=str(values["claim_token"]),
            )
            for values in (row.model_dump() for row in rows)
        ]

    async def mark_sent(self, message: OutboxMessage, *, job_id: int) -> None:
        """Record publication; rows no longer claimed by this token stay unchanged."""
        now = self._now()
        await self._apply(
            self._claimed(message).values(
                status=OUTBOX_SENT,
                job_id=job_id,
                sent_at=now,
                claimed_until=0,
                claim_token="",
                updated_at=now,
            )
        )

    async def mark_retry(
        self, message: OutboxMessage, *, error: str, delay_seconds: int
    ) -> None:
        """Count the failure and make the row due again after the delay."""
        now = self._now()
        await self._apply(
            self._claimed(message).values(
                attempts=self._table.c.attempts + 1,
                last_error=error,
                available_at=now + delay_seconds,
                claimed_until=0,
                claim_token="",
                updated_at=now,
            )
        )

    async def mark_failed(self, message: OutboxMessage, *, error: str) -> None:
        """Stop delivering the row; it stays for inspection and manual replay."""
        now = self._now()
        await self._apply(
            self._claimed(message).values(
                status=OUTBOX_FAILED,
                attempts=self._table.c.attempts + 1,
                last_error=error,
                claimed_until=0,
                claim_token="",
                updated_at=now,
            )
        )

    async def release(self, messages: Sequence[OutboxMessage]) -> None:
        """Hand claimed rows back at once, without counting an attempt."""
        if not messages:
            return
        c = self._table.c
        now = self._now()
        await self._apply(
            update(self._table)
            .where(
                c.id.in_([message.id for message in messages]),
                c.status == OUTBOX_PENDING,
                c.claim_token.in_({message.claim_token for message in messages}),
            )
            .values(claimed_until=0, claim_token="", updated_at=now)
        )

    def _claimed(self, message: OutboxMessage) -> Update:
        """An update of one row still pending under this message's claim."""
        c = self._table.c
        return update(self._table).where(
            c.id == message.id,
            c.status == OUTBOX_PENDING,
            c.claim_token == message.claim_token,
        )

    async def _apply(self, statement: Update) -> None:
        """Run one outcome update in its own short transaction."""
        async with self._database.session() as session, session.begin():
            await session.exec(statement)
