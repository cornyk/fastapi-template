"""SQL drivers: the per-database differences behind one SQL provider.

Each profile names its driver, so one process can connect to several database
products at once. A driver declares which profile fields it uses, builds the
SQLAlchemy URL and connection options, and recognizes and describes its own
failures. DBAPI packages load only when an engine is created; errors are
inspected only once their package is already loaded.

Shipped drivers: postgresql (psycopg), mysql (aiomysql) and sqlite (aiosqlite).
Business tables and SQL migrations of the host may still target one product.
"""

import os
import ssl
import sys
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, ClassVar

if TYPE_CHECKING:
    from sqlalchemy.engine import URL, Engine

    from foundation.services.database.provider import DatabaseConfig


class DatabaseDriver(ABC):
    """Translate a profile into engine arguments and classify DBAPI errors."""

    # Value of <PREFIX>_<NAME>_DRIVER selecting this driver.
    name: ClassVar[str]
    # Profile fields (besides DRIVER) this driver reads; others must stay empty.
    fields: ClassVar[tuple[str, ...]] = (
        "HOST",
        "PORT",
        "USERNAME",
        "PASSWORD",
        "NAME",
        "SSL_MODE",
    )
    # Fields that must be non-empty for a declared profile of this driver.
    # PASSWORD is optional: trust/peer authentication and client
    # certificates connect without one.
    required_fields: ClassVar[tuple[str, ...]] = ("HOST", "USERNAME", "NAME")
    # Accepted SSL_MODE values; empty means the driver library's default.
    ssl_modes: ClassVar[tuple[str, ...]] = ()
    # The field whose empty value means "connection not configured".
    address_field: ClassVar[str] = "HOST"
    # TCP port used when a profile omits PORT; None for file databases.
    default_port: ClassVar[int | None] = None

    def problems(self, config: "DatabaseConfig") -> list[str]:
        """Driver-specific field errors as ``<FIELD>: <constraint>``, never values."""
        return []

    def configure_engine(self, engine: "Engine") -> None:  # noqa: B027 - optional hook.
        """Adjust a newly created engine (the async engine's sync_engine).

        Runs once per adapter-created engine, before any connection is used,
        so every driver gives services the same transaction semantics. The
        default needs no adjustment.
        """

    @abstractmethod
    def url(self, config: "DatabaseConfig") -> "URL":
        """Build the async SQLAlchemy URL from validated fields."""

    @abstractmethod
    def connect_args(self, config: "DatabaseConfig") -> dict[str, Any]:
        """DBAPI connect arguments, including connect and statement timeouts."""

    @abstractmethod
    def is_unavailable(self, error: BaseException) -> bool:
        """Whether a raw DBAPI error means the server is temporarily unreachable."""

    def describe_failure(self, error: BaseException, *, prefix: str) -> str | None:
        """A safe reason for this driver's own DBAPI error, or None.

        prefix is the profile configuration prefix shown to operators, such as
        ``DATABASE_<NAME>_``. Follow ServiceProvider.describe_failure: name the
        keys to check, never configured values or server messages.
        """
        return None

    def label(self) -> str:
        """Product name for readiness reports."""
        return self.name


# TCP keepalive of idle or waiting PostgreSQL connections: first probe after this
# many idle seconds, then this interval and this many unanswered probes. A dead
# peer is noticed within about a minute instead of the kernel's two hours.
_PG_KEEPALIVE_IDLE_SECONDS = 30
_PG_KEEPALIVE_INTERVAL_SECONDS = 10
_PG_KEEPALIVE_COUNT = 3
# Milliseconds sent data may stay unacknowledged; the same span as the probes.
_PG_UNACKNOWLEDGED_MS = 60_000


class PostgresDriver(DatabaseDriver):
    """PostgreSQL through psycopg 3 in async mode."""

    name = "postgresql"
    default_port = 5432
    # libpq sslmode values; unset keeps libpq's default (prefer, unverified).
    ssl_modes = ("disable", "allow", "prefer", "require", "verify-ca", "verify-full")

    def url(self, config: "DatabaseConfig") -> "URL":
        """Build a postgresql+psycopg URL; credentials never pass through strings."""
        from sqlalchemy.engine import URL  # noqa: PLC0415 - SQL SDK loads with the first engine.

        return URL.create(
            "postgresql+psycopg",
            username=config.username,
            password=config.password,
            host=config.host,
            port=config.port,
            database=config.database,
        )

    def connect_args(self, config: "DatabaseConfig") -> dict[str, Any]:
        """Bound connection, statement and lost-peer time.

        statement_timeout runs on the server, so it cannot end a wait on a
        connection whose peer vanished without closing it (host failure, dropped
        NAT entry). Keepalive probes end a wait for a reply; tcp_user_timeout
        ends a wait for sent data to be acknowledged, where probes do not run.
        Neither limits a slow statement: a live peer keeps acknowledging.
        """
        args: dict[str, Any] = {
            "connect_timeout": config.io_timeout_seconds,
            "options": f"-c statement_timeout={config.statement_timeout_ms}",
            "keepalives": 1,
            "keepalives_idle": _PG_KEEPALIVE_IDLE_SECONDS,
            "keepalives_interval": _PG_KEEPALIVE_INTERVAL_SECONDS,
            "keepalives_count": _PG_KEEPALIVE_COUNT,
            "tcp_user_timeout": _PG_UNACKNOWLEDGED_MS,
        }
        if config.ssl_mode:
            args["sslmode"] = config.ssl_mode
        return args

    def is_unavailable(self, error: BaseException) -> bool:
        """Connection failures, server shutdown and connection exhaustion only.

        Without a SQLSTATE a network failure cannot be told apart from bad
        credentials, so such errors stay unclassified (a server error).
        """
        if "psycopg" not in sys.modules:
            # No psycopg error can exist before the driver was ever imported.
            return False
        import psycopg  # noqa: PLC0415 - already loaded; avoids importing it eagerly.

        if isinstance(error, psycopg.errors.ConnectionTimeout):
            return True
        if not isinstance(error, psycopg.OperationalError):
            return False
        sqlstate = error.sqlstate
        if sqlstate is None:
            # Raised while connecting, without a server reply: only messages
            # that libpq uses for network failures count as an outage; other
            # connect errors (logins, TLS, unknown) stay configuration errors.
            text = str(error).lower()
            return any(marker in text for marker in _PG_NETWORK_MARKERS)
        # 08 = connection exception; 57P01-03 = shutdown or not accepting
        # connections; 53300 = too many connections.
        return sqlstate is not None and (
            sqlstate.startswith("08")
            or sqlstate in {"57P01", "57P02", "57P03", "53300"}
        )

    def describe_failure(self, error: BaseException, *, prefix: str) -> str | None:
        """Explain connection, credential and timeout failures of psycopg.

        Failures while connecting usually carry no SQLSTATE, so the libpq text
        is inspected (case-insensitively) only to choose a category; it is never
        echoed, since it contains the host and user name. Ordinary SQL errors
        (constraints, syntax) are not configuration problems and return None.
        """
        if "psycopg" not in sys.modules:
            return None
        import psycopg  # noqa: PLC0415 - already loaded; avoids importing it eagerly.

        if not isinstance(error, psycopg.Error):
            return None
        if isinstance(error, psycopg.errors.ConnectionTimeout):
            return (
                f"PostgreSQL connection timed out; check {prefix}HOST, "
                f"{prefix}PORT and the network path to the server"
            )
        sqlstate = error.sqlstate
        text = str(error).lower()
        if sqlstate in _PG_CREDENTIAL_STATES or any(
            marker in text for marker in _PG_CREDENTIAL_MARKERS
        ):
            return (
                "PostgreSQL rejected the credentials; check "
                f"{prefix}USERNAME and {prefix}PASSWORD"
            )
        if sqlstate == "3D000" or ('database "' in text and "does not exist" in text):
            return f"PostgreSQL database does not exist; check {prefix}NAME"
        if sqlstate == "53300":
            return (
                "PostgreSQL has no free connections; check DATABASE_POOL_SIZE, "
                "DATABASE_MAX_OVERFLOW and the server's max_connections"
            )
        if sqlstate == "57014":
            return (
                "PostgreSQL cancelled a statement, usually after "
                "DATABASE_STATEMENT_TIMEOUT_MS"
            )
        if sqlstate is not None and (
            sqlstate.startswith("08") or sqlstate in {"57P01", "57P02", "57P03"}
        ):
            return (
                "PostgreSQL is unreachable or not accepting connections; check "
                f"{prefix}HOST, {prefix}PORT and the server status"
            )
        if isinstance(error, psycopg.OperationalError) and sqlstate is None:
            return (
                "PostgreSQL connection failed; check "
                f"{prefix}HOST, {prefix}PORT, {prefix}USERNAME, {prefix}PASSWORD "
                f"and {prefix}NAME"
            )
        return None


# 28P01 = invalid password; 28000 = invalid authorization specification.
_PG_CREDENTIAL_STATES = frozenset({"28P01", "28000"})
# libpq messages for network failures while connecting (no SQLSTATE).
_PG_NETWORK_MARKERS = (
    "connection refused",
    "could not translate host name",
    "timeout expired",
    "connection timed out",
    "no route to host",
    "network is unreachable",
    "server closed the connection unexpectedly",
    "connection reset",
    "could not receive data from server",
    "could not send data to server",
)
# libpq connection messages for rejected logins, which arrive without SQLSTATE.
_PG_CREDENTIAL_MARKERS = (
    "password authentication failed",
    "no pg_hba.conf entry",
    "no password supplied",
)


class MySqlDriver(DatabaseDriver):
    """MySQL 8 through aiomysql (PyMySQL protocol) in async mode.

    Connections use utf8mb4. The statement limit maps to the session's
    max_execution_time, which MySQL applies to read-only SELECT statements
    only; writes and lock waits rely on the server's own timeouts.
    """

    name = "mysql"
    default_port = 3306
    # Like MySQL's --ssl-mode; unset connects without TLS (aiomysql default).
    ssl_modes = ("disabled", "required", "verify_ca", "verify_identity")

    def url(self, config: "DatabaseConfig") -> "URL":
        """Build a mysql+aiomysql URL; credentials never pass through strings."""
        from sqlalchemy.engine import URL  # noqa: PLC0415 - SQL SDK loads with the first engine.

        return URL.create(
            "mysql+aiomysql",
            username=config.username,
            password=config.password,
            host=config.host,
            port=config.port,
            database=config.database,
            query={"charset": "utf8mb4"},
        )

    def connect_args(self, config: "DatabaseConfig") -> dict[str, Any]:
        """Bound connection time in seconds and SELECT time in milliseconds."""
        args: dict[str, Any] = {
            "connect_timeout": config.io_timeout_seconds,
            "init_command": (
                f"SET SESSION max_execution_time={config.statement_timeout_ms}"
            ),
        }
        if config.ssl_mode and config.ssl_mode != "disabled":
            context = ssl.create_default_context()
            if config.ssl_mode != "verify_identity":
                context.check_hostname = False
            if config.ssl_mode == "required":
                # Encrypted but unverified, as MySQL's own REQUIRED mode.
                context.verify_mode = ssl.CERT_NONE
            args["ssl"] = context
        return args

    def is_unavailable(self, error: BaseException) -> bool:
        """Unreachable or restarting servers and exhausted connection slots."""
        code = _mysql_code(error)
        return code is not None and code in _MYSQL_UNAVAILABLE_CODES

    def describe_failure(self, error: BaseException, *, prefix: str) -> str | None:
        """Explain MySQL client and server errors by their numeric code only."""
        code = _mysql_code(error)
        if code is None:
            return None
        if code in (1044, 1045):
            return (
                "MySQL rejected the credentials or database access; check "
                f"{prefix}USERNAME, {prefix}PASSWORD and the user's grants"
            )
        if code == 1049:
            return f"MySQL database does not exist; check {prefix}NAME"
        if code == 1040:
            return (
                "MySQL has no free connections; check DATABASE_POOL_SIZE, "
                "DATABASE_MAX_OVERFLOW and the server's max_connections"
            )
        if code == 3024:
            return (
                "MySQL stopped a SELECT after max_execution_time; see "
                "DATABASE_STATEMENT_TIMEOUT_MS"
            )
        if code in _MYSQL_UNAVAILABLE_CODES:
            return (
                "MySQL is unreachable or the connection was lost; check "
                f"{prefix}HOST, {prefix}PORT and the server status"
            )
        return None


class SqliteDriver(DatabaseDriver):
    """A local SQLite file through aiosqlite.

    PATH must be an absolute file path, so the database does not depend on the
    working directory. SQLite has no server-side statement timeout; the I/O
    timeout bounds how long a statement waits for another writer's lock.
    """

    name = "sqlite"
    fields = ("PATH",)
    required_fields = ("PATH",)
    address_field = "PATH"

    def problems(self, config: "DatabaseConfig") -> list[str]:
        """Require an absolute file path; in-memory databases are not shared."""
        if config.path and (
            not os.path.isabs(config.path)
            or "\0" in config.path
            or config.path.startswith("file:")
        ):
            return ["PATH: expected an absolute file path"]
        return []

    def url(self, config: "DatabaseConfig") -> "URL":
        """Build a sqlite+aiosqlite URL for the configured file."""
        from sqlalchemy.engine import URL  # noqa: PLC0415 - SQL SDK loads with the first engine.

        return URL.create("sqlite+aiosqlite", database=config.path)

    def connect_args(self, config: "DatabaseConfig") -> dict[str, Any]:
        """Wait up to the I/O timeout (seconds) for another connection's lock."""
        return {"timeout": config.io_timeout_seconds}

    def configure_engine(self, engine: "Engine") -> None:
        """Start a real transaction when SQLAlchemy begins one.

        Python's sqlite3 module (wrapped by aiosqlite) otherwise defers BEGIN
        until the first write, so reads inside ``session.begin()`` would run
        outside the transaction. The documented SQLAlchemy recipe disables the
        driver's own transaction handling and emits BEGIN explicitly.
        """
        from sqlalchemy import event  # noqa: PLC0415 - SQL SDK loads with the first engine.

        @event.listens_for(engine, "connect")
        def _disable_driver_transactions(dbapi_connection: Any, _record: Any) -> None:
            """Let SQLAlchemy, not the sqlite3 module, decide when BEGIN runs."""
            dbapi_connection.isolation_level = None

        @event.listens_for(engine, "begin")
        def _begin(connection: Any) -> None:
            """Open the transaction immediately, before the first statement."""
            connection.exec_driver_sql("BEGIN")

    def is_unavailable(self, error: BaseException) -> bool:
        """Lock contention that outlived the busy timeout is temporary."""
        return _sqlite_message(error) in ("locked", "busy")

    def describe_failure(self, error: BaseException, *, prefix: str) -> str | None:
        """Explain file access and locking failures of the configured database."""
        category = _sqlite_message(error)
        if category == "open":
            return (
                "SQLite cannot open the database file; check "
                f"{prefix}PATH, its directory and file permissions"
            )
        if category == "readonly":
            return f"SQLite database is read-only; check permissions of {prefix}PATH"
        if category in ("locked", "busy"):
            return (
                "SQLite database stayed locked by another connection; see "
                "IO_TIMEOUT_SECONDS and long-running writers"
            )
        return None


# MySQL client/server codes for temporarily unavailable servers: cannot
# connect (2002, 2003), unknown host (2005), gone away / lost (2006, 2013),
# too many connections (1040), shutdown in progress (1053).
_MYSQL_UNAVAILABLE_CODES = frozenset({2002, 2003, 2005, 2006, 2013, 1040, 1053})


def _mysql_code(error: BaseException) -> int | None:
    """The numeric MySQL error code of a PyMySQL error, or None for other errors."""
    if "pymysql" not in sys.modules:
        return None
    import pymysql  # noqa: PLC0415 - already loaded; avoids importing it eagerly.

    if not isinstance(error, pymysql.err.MySQLError) or not error.args:
        return None
    code = error.args[0]
    return code if type(code) is int else None


def _sqlite_message(error: BaseException) -> str | None:
    """Classify a sqlite3 OperationalError by its fixed library message."""
    if "sqlite3" not in sys.modules:
        return None
    import sqlite3  # noqa: PLC0415 - already loaded; avoids importing it eagerly.

    if not isinstance(error, sqlite3.OperationalError):
        return None
    text = str(error).lower()
    if "unable to open database file" in text:
        return "open"
    if "readonly database" in text:
        return "readonly"
    if "database is locked" in text:
        return "locked"
    if "database is busy" in text:
        return "busy"
    return None
