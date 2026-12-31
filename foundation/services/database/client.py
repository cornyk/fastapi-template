"""SQLModel sessions over the configured SQL driver. No DDL is emitted by this module."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from time import monotonic
from typing import Any

from sqlalchemy import event, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import InvalidatePoolError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlmodel.ext.asyncio.session import AsyncSession

from foundation.services.database.drivers import DatabaseDriver
from foundation.services.database.provider import DatabaseConfig
from foundation.services.database.sql_log import (
    install_sql_logging,
    log_lost_connection,
)

# Reuse a pooled connection without a liveness check when it was returned within
# this many seconds; an older one is checked first, which costs a round trip.
_CHECK_AFTER_IDLE_SECONDS = 5.0
_RETURNED_AT = "foundation_returned_at"


def check_idle_connections(engine: Engine, connection_name: str) -> None:
    """Check pooled connections on checkout only after they sat idle.

    Replaces pool_pre_ping, which spends a round trip on every checkout even
    under steady traffic. A connection that died while idle is still replaced
    before use and leaves one sql_err record. One that dies within the idle
    limit fails its next statement; SQLAlchemy then discards every pooled
    connection opened before that.
    """

    def returned(_connection: Any, record: Any) -> None:
        """Remember when the connection went back to the pool."""
        record.info[_RETURNED_AT] = monotonic()

    def borrowed(connection: Any, record: Any, _proxy: Any) -> None:
        """Ping an idle connection; the pool replaces it and retries on failure."""
        returned_at = record.info.get(_RETURNED_AT)
        # New connections have no return time and were just opened.
        if returned_at is None or monotonic() - returned_at < _CHECK_AFTER_IDLE_SECONDS:
            return
        try:
            engine.dialect.do_ping(connection)
        except engine.dialect.loaded_dbapi.Error as error:
            log_lost_connection(connection_name, error)
            if engine.dialect.is_disconnect(error, connection, None):
                raise InvalidatePoolError from error
            raise

    event.listen(engine, "checkin", returned)
    event.listen(engine, "checkout", borrowed)


class Database:
    """Own an asynchronous engine and lend sessions with explicit transaction boundaries.

    This adapter never creates tables or commits implicitly on request completion.
    The runtime must close it after all borrowed sessions have finished.
    """

    def __init__(
        self,
        config: DatabaseConfig,
        driver: DatabaseDriver,
        *,
        engine: AsyncEngine | None = None,
    ) -> None:
        """Create or adopt an engine and attach SQL logging under its profile name.

        The driver supplies the URL, connect options and engine setup for its
        product. An injected engine is used as given (no driver setup) and is
        also disposed by close(); callers transfer ownership.
        """
        # Owned process-local engine; injected engines transfer disposal responsibility.
        self._engine = (
            engine
            if engine is not None
            else create_async_engine(
                driver.url(config),
                pool_size=config.pool_size,
                max_overflow=config.max_overflow,
                pool_timeout=config.io_timeout_seconds,
                echo=False,
                hide_parameters=False,
                connect_args=driver.connect_args(config),
            )
        )
        if engine is None:
            # Driver-specific engine setup, such as SQLite's explicit BEGIN.
            driver.configure_engine(self._engine.sync_engine)
            check_idle_connections(self._engine.sync_engine, config.name)
        install_sql_logging(self._engine.sync_engine, config.name)
        # Factory creates separate sessions; services still decide transaction scopes.
        self._sessions = async_sessionmaker(
            self._engine, class_=AsyncSession, expire_on_commit=False
        )

    @asynccontextmanager
    async def session(self) -> AsyncGenerator[AsyncSession, None]:
        """Lend a session and close it on scope exit without implicitly committing.

        Closing rolls back uncommitted work. The service owns transaction
        boundaries; independent concurrent tasks must not share this session.
        """
        async with self._sessions() as session:
            yield session

    async def ping(self) -> bool:
        """Execute SELECT 1 and release the connection; database errors propagate.

        This checks connectivity, not application schema or business readiness.
        The readiness caller owns the overall check deadline.
        """
        async with self._engine.connect() as connection:
            result = await connection.execute(text("SELECT 1"))
            return result.scalar_one() == 1

    async def close(self) -> None:
        """Dispose the engine's pool; callers must first finish borrowed sessions."""
        await self._engine.dispose()
