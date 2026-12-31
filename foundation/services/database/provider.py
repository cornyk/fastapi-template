"""SQL database provider: configuration, construction and dependency declarations.

Every profile declares its driver (``DATABASE_<NAME>_DRIVER``), so profiles of
different database products can coexist. The driver decides which profile
fields apply: server drivers (postgresql, mysql) use HOST, PORT, USERNAME,
PASSWORD and NAME; sqlite uses PATH. Importing this module loads no SQL SDK.
"""

import sys
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, ClassVar

from fastapi import Depends

from foundation.core.config.service import ConfigReader, ServiceProvider, blank_field
from foundation.core.resources.bindings import get_runtime, validate_profile_name
from foundation.core.resources.runtime import Runtime
from foundation.services.database.drivers import (
    DatabaseDriver,
    MySqlDriver,
    PostgresDriver,
    SqliteDriver,
)

if TYPE_CHECKING:
    from sqlmodel.ext.asyncio.session import AsyncSession

    from foundation.services.database.client import Database


@dataclass(frozen=True, slots=True)
class DatabaseConfig:
    """One SQL profile; pool limits are per process, timeouts per unit named."""

    # Lowercase profile name, also used as the SQL log connection label.
    name: str
    # Registered driver name, such as postgresql, mysql or sqlite.
    driver: str
    # Server address and identity; empty for drivers that do not use them.
    host: str = field(default="", repr=False)
    username: str = field(default="", repr=False)
    password: str = field(default="", repr=False)
    # Database selected within the configured server.
    database: str = field(default="", repr=False)
    # TCP port; 0 for file databases.
    port: int = 5432
    # Absolute database file path for file drivers such as sqlite.
    path: str = field(default="", repr=False)
    # TLS policy from the driver's ssl_modes; empty keeps the library default.
    ssl_mode: str = ""
    # Retained connections per process, not across all API workers.
    pool_size: int = 5
    # Additional transient connections allowed beyond the per-process pool.
    max_overflow: int = 5
    # Statement execution limit in milliseconds.
    statement_timeout_ms: int = 10000
    # Connect and pool-acquisition timeout in seconds.
    io_timeout_seconds: int = 5


@dataclass(frozen=True, slots=True)
class _Pool:
    """Service-wide pool settings applied to every SQL profile."""

    pool_size: int
    max_overflow: int
    statement_timeout_ms: int


class SqlDatabaseProvider(ServiceProvider[DatabaseConfig, "Database"]):
    """Async SQLAlchemy engines with SQLModel sessions, one per named profile.

    The provider owns what every SQL product shares; each driver supplies the
    differences. Construct an instance with extra drivers to support more
    products; lookups use the provider key, so shipped declarations still work.
    """

    key: ClassVar[str] = "database"
    env_prefix: ClassVar[str] = "DATABASE"
    shared_fields: ClassVar[tuple[str, ...]] = (
        "POOL_SIZE",
        "MAX_OVERFLOW",
        "STATEMENT_TIMEOUT_MS",
    )
    profile_fields: ClassVar[tuple[str, ...]] = (
        "DRIVER",
        "HOST",
        "PORT",
        "USERNAME",
        "PASSWORD",
        "NAME",
        "PATH",
        "SSL_MODE",
    )

    def __init__(
        self,
        drivers: Sequence[DatabaseDriver] = (
            PostgresDriver(),
            MySqlDriver(),
            SqliteDriver(),
        ),
    ) -> None:
        """Register the supported drivers by name."""
        self._drivers = MappingProxyType({driver.name: driver for driver in drivers})

    def is_unconfigured(
        self, values: Mapping[str, str | None], prefix: str, fields: frozenset[str]
    ) -> bool:
        """An empty address field of the selected driver (HOST or PATH) means off.

        With no recognizable driver the HOST rule applies, so template lines
        such as ``DATABASE_DEFAULT_DRIVER=`` and ``DATABASE_DEFAULT_HOST=`` stay off.
        """
        return blank_field(values, prefix, fields, self.address_field(values, prefix))

    def address_field(self, values: Mapping[str, str | None], prefix: str) -> str:
        """HOST, or the selected driver's own address field (PATH for SQLite)."""
        raw = values.get(prefix + "DRIVER")
        driver = (
            self._drivers.get(raw.strip().lower()) if isinstance(raw, str) else None
        )
        return driver.address_field if driver else "HOST"

    def parse_shared(self, reader: ConfigReader) -> _Pool:
        """Pool and statement limits shared by every profile."""
        return _Pool(
            pool_size=reader.integer("DATABASE_POOL_SIZE", 5, maximum=100),
            max_overflow=reader.integer(
                "DATABASE_MAX_OVERFLOW", 5, minimum=0, maximum=100
            ),
            statement_timeout_ms=reader.integer("DATABASE_STATEMENT_TIMEOUT_MS", 10000),
        )

    def parse_profile(
        self,
        reader: ConfigReader,
        *,
        name: str,
        prefix: str,
        fields: frozenset[str],
        shared: _Pool,
        io_timeout: int,
        required: bool,
    ) -> DatabaseConfig:
        """Require an explicit driver, then exactly the fields that driver uses.

        Fields the driver does not use must stay empty, so a profile switched to
        another driver cannot silently keep stale connection details.
        """
        driver_name = reader.string(prefix + "DRIVER", required=True).lower()
        driver = self._drivers.get(driver_name)
        if driver_name and driver is None:
            reader.errors.append(
                prefix + "DRIVER: expected " + ", ".join(sorted(self._drivers))
            )
        if driver is None:
            # Field rules depend on the driver; the DRIVER error above suffices.
            return DatabaseConfig(name=name, driver=driver_name)
        selected: DatabaseDriver = driver
        for suffix in self.profile_fields[1:]:
            if suffix not in selected.fields and reader.string(prefix + suffix):
                reader.errors.append(
                    f"{prefix}{suffix}: not used by the {selected.name} driver"
                )

        def text(suffix: str) -> str:
            """Read a field the driver uses; unused fields are empty."""
            if suffix not in selected.fields:
                return ""
            return reader.string(
                prefix + suffix, required=suffix in selected.required_fields
            )

        ssl_mode = text("SSL_MODE").lower()
        if ssl_mode and ssl_mode not in driver.ssl_modes:
            reader.errors.append(
                f"{prefix}SSL_MODE: expected " + ", ".join(driver.ssl_modes)
            )
        port = 0
        if "PORT" in driver.fields:
            port = reader.integer(
                prefix + "PORT", driver.default_port or 0, maximum=65535
            )
        config = DatabaseConfig(
            name=name,
            driver=driver_name,
            host=reader.host(prefix + "HOST") if "HOST" in driver.fields else "",
            port=port,
            username=text("USERNAME"),
            password=text("PASSWORD"),
            database=text("NAME"),
            path=text("PATH"),
            ssl_mode=ssl_mode,
            pool_size=shared.pool_size,
            max_overflow=shared.max_overflow,
            statement_timeout_ms=shared.statement_timeout_ms,
            io_timeout_seconds=io_timeout,
        )
        reader.errors.extend(prefix + problem for problem in driver.problems(config))
        return config

    def driver(self, config: DatabaseConfig) -> DatabaseDriver:
        """Return the validated driver of a parsed profile."""
        return self._drivers[config.driver]

    def create(self, config: DatabaseConfig) -> "Database":
        """Construct an engine-owning adapter; no connection is opened yet."""
        from foundation.services.database.client import Database  # noqa: PLC0415 - SQL SDK loads with the first profile.

        return Database(config, self.driver(config))

    def label(self, config: DatabaseConfig) -> str:
        """Report the product, such as postgresql, rather than a generic name."""
        return self.driver(config).label()

    def is_unavailable(self, error: BaseException) -> bool:
        """Pool exhaustion, invalidated connections or a driver-level outage."""
        if "sqlalchemy" not in sys.modules:
            # No SQLAlchemy error can exist before any engine was created.
            return False
        from sqlalchemy.exc import DBAPIError  # noqa: PLC0415 - already loaded.
        from sqlalchemy.exc import TimeoutError as PoolTimeoutError  # noqa: PLC0415

        if isinstance(error, PoolTimeoutError):
            return True
        if not isinstance(error, DBAPIError):
            return False
        if error.connection_invalidated:
            return True
        original = error.orig
        return original is not None and any(
            driver.is_unavailable(original) for driver in self._drivers.values()
        )

    def describe_failure(self, error: BaseException) -> str | None:
        """Explain pool exhaustion and driver errors, raw or wrapped by SQLAlchemy."""
        prefix = self.env_prefix + "_<NAME>_"
        if "sqlalchemy" in sys.modules:
            from sqlalchemy.exc import DBAPIError  # noqa: PLC0415 - already loaded.
            from sqlalchemy.exc import TimeoutError as PoolTimeoutError  # noqa: PLC0415

            if isinstance(error, PoolTimeoutError):
                return (
                    "Database connection pool is exhausted; check "
                    "DATABASE_POOL_SIZE, DATABASE_MAX_OVERFLOW and slow transactions"
                )
            if isinstance(error, DBAPIError) and error.orig is not None:
                error = error.orig
        for driver in self._drivers.values():
            reason = driver.describe_failure(error, prefix=prefix)
            if reason:
                return reason
        return None


# The provider shipped with the framework; hosts enable it by listing it.
DATABASE = SqlDatabaseProvider()


@dataclass(frozen=True)
class _SessionDependency:
    """Own one session per execution and selected profile; cache key is the name."""

    # Lowercase profile identifier; never populated from HTTP input.
    name: str

    def __post_init__(self) -> None:
        """Reject malformed names at declaration time without reading configuration."""
        validate_profile_name(self.name)

    async def __call__(
        self, runtime: Runtime = Depends(get_runtime)
    ) -> AsyncIterator["AsyncSession"]:
        """Close on success, error or cancellation; services own transactions."""
        database: Database = runtime.get(DATABASE, self.name)
        # Closing rolls back uncommitted work; never commit implicitly here.
        async with database.session() as session:
            yield session


def get_db(name: str = "default") -> Callable[..., AsyncIterator["AsyncSession"]]:
    """Declare an execution-scoped session with Depends(get_db(name))."""
    return _SessionDependency(name)
