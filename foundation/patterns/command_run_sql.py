"""The shared SQL store of command run records over a host-defined table.

The host owns the table and its SQLModel model; this store reads and writes
only COMMAND_RUN_REQUIRED_COLUMNS with the persisted codes of
foundation.entry.cli.recording. It implements both the CLI's
CommandRunRecorder (start, finish) and the schedule commands' RunStore
(check_table, get, list_recent, latest_scheduled). Each call runs in its own
short transaction on the execution's session; reads refresh rows already
loaded by that session (writes go through Core statements, which do not
update loaded objects). Records are never deleted.

command_run_store(model) returns the dependency provider hosts pass as their
run store, so each execution gets a store on its own session.
"""

import time
from collections.abc import Callable, Collection
from typing import Any, cast

from fastapi import Depends
from sqlalchemy import CursorResult, Table, inspect
from sqlmodel import SQLModel, func, insert, select, update
from sqlmodel.ext.asyncio.session import AsyncSession

from foundation.core.config.settings import ConfigurationError
from foundation.entry.cli.recording import (
    COMMAND_RUN_REQUIRED_COLUMNS,
    RUN_STATUS_CODES,
    TRIGGER_SOURCE_CODES,
    CommandRunEnd,
    CommandRunStart,
    RunStatus,
    TriggerSource,
)
from foundation.services.database.provider import get_db

_RUNNING = RUN_STATUS_CODES[RunStatus.RUNNING]
_SCHEDULED = TRIGGER_SOURCE_CODES[TriggerSource.SCHEDULE]
# Largest page list_recent returns.
LIST_LIMIT_MAX = 1000


class SqlCommandRunStore:
    """Run records in the host's table, on one execution's session."""

    def __init__(
        self,
        db: AsyncSession,
        model: type[SQLModel],
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """Bind the session and the host's model; reject incomplete models."""
        table = getattr(model, "__table__", None)
        if not isinstance(table, Table):
            raise TypeError("Command run model must be a SQLModel table model")
        missing = [name for name in COMMAND_RUN_REQUIRED_COLUMNS if name not in table.c]
        if missing:
            raise ValueError("Command run model lacks columns: " + ", ".join(missing))
        self._db = db
        self._model = model
        self._table = table
        self._clock = clock

    async def start(self, run: CommandRunStart) -> None:
        """Insert a running record; a duplicate request_id propagates."""
        now = int(self._clock())
        async with self._db.begin():
            await self._db.exec(
                insert(self._table).values(
                    request_id=run.request_id,
                    command=run.command,
                    arguments=run.arguments,
                    trigger_source=TRIGGER_SOURCE_CODES[run.trigger_source],
                    status=_RUNNING,
                    exit_code=0,
                    started_at=run.started_at,
                    finished_at=0,
                    elapsed_ms=0,
                    host=run.host,
                    pid=run.pid,
                    error_summary="",
                    created_at=now,
                    updated_at=now,
                    deleted_at=0,
                )
            )

    async def finish(self, end: CommandRunEnd) -> bool:
        """Close a record still running; False when another party closed it."""
        c = self._table.c
        now = int(self._clock())
        async with self._db.begin():
            result = await self._db.exec(
                update(self._table)
                .where(
                    c.request_id == end.request_id,
                    c.status == _RUNNING,
                    c.deleted_at == 0,
                )
                .values(
                    status=RUN_STATUS_CODES[end.status],
                    exit_code=end.exit_code,
                    finished_at=end.finished_at,
                    elapsed_ms=end.elapsed_ms,
                    error_summary=end.error_summary,
                    updated_at=now,
                )
            )
        # Affected-row counts work on every dialect; MySQL has no UPDATE RETURNING.
        return cast(CursorResult[Any], result).rowcount == 1

    async def get(self, request_id: str) -> Any:
        """One record by correlation ID, or None."""
        c = self._table.c
        async with self._db.begin():
            return (
                await self._db.exec(
                    select(self._model)
                    .where(c.request_id == request_id, c.deleted_at == 0)
                    .execution_options(populate_existing=True)
                )
            ).one_or_none()

    async def list_recent(
        self,
        *,
        command: str | None,
        trigger_source: int | None,
        status: int | None,
        limit: int,
    ) -> list[Any]:
        """Records newest first, optionally filtered by command and codes."""
        if type(limit) is not int or not 1 <= limit <= LIST_LIMIT_MAX:
            raise ValueError(f"limit must be 1-{LIST_LIMIT_MAX}")
        c = self._table.c
        statement = (
            select(self._model)
            .where(c.deleted_at == 0)
            .execution_options(populate_existing=True)
        )
        if command is not None:
            statement = statement.where(c.command == command)
        if trigger_source is not None:
            statement = statement.where(c.trigger_source == trigger_source)
        if status is not None:
            statement = statement.where(c.status == status)
        statement = statement.order_by(c.started_at.desc(), c.id.desc()).limit(limit)
        async with self._db.begin():
            return list((await self._db.exec(statement)).all())

    async def latest_scheduled(
        self, entries: Collection[tuple[str, str]]
    ) -> dict[tuple[str, str], Any]:
        """The newest scheduled record of each (command, arguments) pair.

        One grouped query for the latest IDs, then one batch read; manual runs
        do not count. IDs grow with insertion, so the largest is the latest.
        """
        wanted = set(entries)
        if not wanted:
            return {}
        c = self._table.c
        async with self._db.begin():
            latest_ids = list(
                (
                    await self._db.exec(
                        select(func.max(c.id))
                        .where(
                            c.command.in_(sorted({command for command, _ in wanted})),
                            c.trigger_source == _SCHEDULED,
                            c.deleted_at == 0,
                        )
                        .group_by(c.command, c.arguments)
                    )
                ).all()
            )
            if not latest_ids:
                return {}
            rows = (
                await self._db.exec(
                    select(self._model)
                    .where(c.id.in_(latest_ids))
                    .execution_options(populate_existing=True)
                )
            ).all()
        result = {}
        for row in rows:
            values = row.model_dump()
            key = (str(values["command"]), str(values["arguments"]))
            if key in wanted:
                result[key] = row
        return result

    async def check_table(self) -> None:
        """Confirm the table and its required columns exist; never alters it."""
        name, schema = self._table.name, self._table.schema

        def describe(connection: Any) -> set[str]:
            inspector = inspect(connection)
            if not inspector.has_table(name, schema=schema):
                return set()
            return {
                str(column["name"])
                for column in inspector.get_columns(name, schema=schema)
            }

        async with self._db.begin():
            connection = await self._db.connection()
            present = await connection.run_sync(describe)
        if not present:
            raise ConfigurationError(
                f"Table {name} is missing; apply the host's SQL migration"
            )
        missing = [
            column for column in COMMAND_RUN_REQUIRED_COLUMNS if column not in present
        ]
        if missing:
            raise ConfigurationError(
                f"Table {name} lacks columns: " + ", ".join(missing)
            )


def command_run_store(
    model: type[SQLModel], *, database: str = "default"
) -> Callable[..., Any]:
    """Dependency provider of a SqlCommandRunStore on the execution's session."""
    # Validate the model once, at declaration rather than per execution.
    table = getattr(model, "__table__", None)
    if not isinstance(table, Table):
        raise TypeError("Command run model must be a SQLModel table model")

    async def provide(
        db: AsyncSession = Depends(get_db(database)),
    ) -> SqlCommandRunStore:
        """A store bound to this execution's database session."""
        return SqlCommandRunStore(db, model)

    return provide
