"""SQL drivers: per-driver profile fields, URLs, failure reasons and a real SQLite.

PostgreSQL and MySQL use server fields (HOST, PORT, USERNAME, PASSWORD, NAME);
SQLite uses one absolute PATH. Fields a driver does not use must stay empty.
SQLite runs in-process on a temporary file; MySQL is covered by the opt-in
integration suite.
"""

import sqlite3
import tempfile
import unittest
from pathlib import Path

import pymysql
import sqlalchemy.exc
from sqlalchemy import text

from foundation.core.config.settings import ConfigurationError, Settings
from foundation.core.resources.runtime import open_runtime
from foundation.services.database.provider import DATABASE

SERVER = {
    "DATABASE_MAIN_HOST": "db.example.invalid",
    "DATABASE_MAIN_USERNAME": "fixture-user",
    "DATABASE_MAIN_PASSWORD": "fixture-secret",
    "DATABASE_MAIN_NAME": "fixture-db",
}


def parse(values):
    return Settings.from_mapping(values, providers=(DATABASE,))


class DriverFieldTests(unittest.TestCase):
    def test_each_driver_declares_its_fields_and_port(self):
        mysql = parse(SERVER | {"DATABASE_MAIN_DRIVER": "mysql"}).profile(
            DATABASE, "main"
        )
        self.assertEqual((mysql.driver, mysql.port, mysql.path), ("mysql", 3306, ""))
        self.assertEqual(DATABASE.label(mysql), "mysql")
        local = parse(
            {"DATABASE_LOCAL_DRIVER": "sqlite", "DATABASE_LOCAL_PATH": "/data/app.db"}
        ).profile(DATABASE, "local")
        self.assertEqual(
            (local.path, local.host, local.port, local.username),
            ("/data/app.db", "", 0, ""),
        )
        self.assertEqual(DATABASE.label(local), "sqlite")

    def test_fields_the_driver_does_not_use_must_stay_empty(self):
        with self.assertRaises(ConfigurationError) as caught:
            parse(
                {
                    "DATABASE_LOCAL_DRIVER": "sqlite",
                    "DATABASE_LOCAL_PATH": "/data/app.db",
                    "DATABASE_LOCAL_USERNAME": "stale-user",
                }
            )
        self.assertIn(
            "DATABASE_LOCAL_USERNAME: not used by the sqlite driver",
            str(caught.exception),
        )
        with self.assertRaisesRegex(ConfigurationError, "PATH: not used by the mysql"):
            parse(
                SERVER | {"DATABASE_MAIN_DRIVER": "mysql", "DATABASE_MAIN_PATH": "/x"}
            )
        # Empty template lines of unused fields are ignored.
        parse(
            {
                "DATABASE_LOCAL_DRIVER": "sqlite",
                "DATABASE_LOCAL_PATH": "/data/app.db",
                "DATABASE_LOCAL_PORT": "",
                "DATABASE_LOCAL_HOST": "",
            }
        )

    def test_sqlite_requires_an_absolute_path(self):
        # A declared SQLite profile without a PATH key is incomplete.
        with self.assertRaisesRegex(
            ConfigurationError, "DATABASE_LOCAL_PATH: required"
        ):
            parse({"DATABASE_LOCAL_DRIVER": "sqlite"})
        for path in ("app.db", "./data/app.db", "file:app.db"):
            with self.subTest(path=path), self.assertRaises(ConfigurationError) as c:
                parse({"DATABASE_LOCAL_DRIVER": "sqlite", "DATABASE_LOCAL_PATH": path})
            self.assertIn(
                "DATABASE_LOCAL_PATH: expected an absolute file path", str(c.exception)
            )
            self.assertNotIn(path, str(c.exception).split(": ", 1)[1])

    def test_unknown_driver_lists_the_registered_ones(self):
        with self.assertRaises(ConfigurationError) as caught:
            parse(SERVER | {"DATABASE_MAIN_DRIVER": "oracle"})
        self.assertIn(
            "DATABASE_MAIN_DRIVER: expected mysql, postgresql, sqlite",
            str(caught.exception),
        )

    def test_empty_address_field_of_the_driver_leaves_the_connection_off(self):
        cases = (
            # Template lines: no driver chosen and an empty HOST.
            {"DATABASE_DEFAULT_DRIVER": "", "DATABASE_DEFAULT_HOST": ""},
            {"DATABASE_DEFAULT_DRIVER": "postgresql", "DATABASE_DEFAULT_HOST": " "},
            {"DATABASE_LOCAL_DRIVER": "sqlite", "DATABASE_LOCAL_PATH": ""},
        )
        for values in cases:
            with self.subTest(values=values):
                self.assertEqual(dict(parse(values).profiles(DATABASE)), {})
        # A SQLite profile is addressed by PATH, so an empty HOST line is harmless.
        config = parse(
            {
                "DATABASE_DEFAULT_DRIVER": "sqlite",
                "DATABASE_DEFAULT_HOST": "",
                "DATABASE_DEFAULT_PATH": "/data/app.db",
            }
        )
        self.assertEqual(config.profile(DATABASE).path, "/data/app.db")

    def test_urls_and_connection_options(self):
        mysql = parse(
            SERVER
            | {
                "DATABASE_MAIN_DRIVER": "mysql",
                "DATABASE_STATEMENT_TIMEOUT_MS": "2500",
                "IO_TIMEOUT_SECONDS": "7",
            }
        ).profile(DATABASE, "main")
        driver = DATABASE.driver(mysql)
        url = driver.url(mysql)
        self.assertEqual(
            (url.drivername, url.host, url.port, url.database),
            ("mysql+aiomysql", "db.example.invalid", 3306, "fixture-db"),
        )
        self.assertEqual(url.query["charset"], "utf8mb4")
        self.assertEqual(
            driver.connect_args(mysql),
            {
                "connect_timeout": 7,
                "init_command": "SET SESSION max_execution_time=2500",
            },
        )
        self.assertNotIn("fixture-secret", repr(mysql))
        local = parse(
            {"DATABASE_LOCAL_DRIVER": "sqlite", "DATABASE_LOCAL_PATH": "/data/app.db"}
        ).profile(DATABASE, "local")
        sqlite = DATABASE.driver(local)
        self.assertEqual(
            sqlite.url(local).render_as_string(), "sqlite+aiosqlite:////data/app.db"
        )
        self.assertEqual(sqlite.connect_args(local), {"timeout": 5})


class DriverTlsAndAuthTests(unittest.TestCase):
    def test_password_is_optional_and_ssl_mode_reaches_the_driver(self):
        values = {k: v for k, v in SERVER.items() if "PASSWORD" not in k}
        postgres = parse(
            values
            | {
                "DATABASE_MAIN_DRIVER": "postgresql",
                "DATABASE_MAIN_SSL_MODE": "verify-full",
            }
        ).profile(DATABASE, "main")
        self.assertEqual(postgres.password, "")
        args = DATABASE.driver(postgres).connect_args(postgres)
        # A vanished peer must end the wait; the server-side statement timeout
        # cannot, and the kernel default keepalive starts after two hours.
        self.assertEqual(args["keepalives"], 1)
        probes = args["keepalives_idle"] + (
            args["keepalives_interval"] * args["keepalives_count"]
        )
        self.assertLessEqual(probes, 60)
        self.assertEqual(args["tcp_user_timeout"], probes * 1000)
        self.assertEqual(
            DATABASE.driver(postgres).connect_args(postgres)["sslmode"], "verify-full"
        )
        mysql = parse(
            values
            | {"DATABASE_MAIN_DRIVER": "mysql", "DATABASE_MAIN_SSL_MODE": "required"}
        ).profile(DATABASE, "main")
        context = DATABASE.driver(mysql).connect_args(mysql)["ssl"]
        self.assertFalse(context.check_hostname)
        verified = parse(
            values
            | {
                "DATABASE_MAIN_DRIVER": "mysql",
                "DATABASE_MAIN_SSL_MODE": "verify_identity",
            }
        ).profile(DATABASE, "main")
        self.assertTrue(
            DATABASE.driver(verified).connect_args(verified)["ssl"].check_hostname
        )

    def test_ssl_mode_is_validated_per_driver(self):
        for driver, mode in (("postgresql", "required"), ("mysql", "verify-full")):
            with (
                self.subTest(driver=driver),
                self.assertRaises(ConfigurationError) as caught,
            ):
                parse(
                    SERVER
                    | {"DATABASE_MAIN_DRIVER": driver, "DATABASE_MAIN_SSL_MODE": mode}
                )
            self.assertIn("DATABASE_MAIN_SSL_MODE: expected", str(caught.exception))
        with self.assertRaises(ConfigurationError):
            parse(
                {
                    "DATABASE_LOCAL_DRIVER": "sqlite",
                    "DATABASE_LOCAL_PATH": "/data/app.db",
                    "DATABASE_LOCAL_SSL_MODE": "require",
                }
            )

    def test_postgres_connect_failures_are_temporary_but_logins_are_not(self):
        import psycopg  # noqa: PLC0415

        driver = DATABASE.driver(
            parse(SERVER | {"DATABASE_MAIN_DRIVER": "postgresql"}).profile(
                DATABASE, "main"
            )
        )
        for message, temporary in (
            (
                'connection failed: connection to server at "x" failed: Connection refused',
                True,
            ),
            ("connection failed: could not translate host name", True),
            (
                'connection failed: FATAL:  password authentication failed for user "u"',
                False,
            ),
            ('connection failed: FATAL:  database "x" does not exist', False),
            ("connection failed: SSL connection is required", False),
        ):
            with self.subTest(message=message[:40]):
                self.assertIs(
                    driver.is_unavailable(psycopg.OperationalError(message)), temporary
                )


class DriverFailureTests(unittest.TestCase):
    def test_mysql_errors_by_code(self):
        cases = (
            (1045, "rejected the credentials", False),
            (1049, "DATABASE_<NAME>_NAME", False),
            (1040, "DATABASE_POOL_SIZE", True),
            (3024, "DATABASE_STATEMENT_TIMEOUT_MS", False),
            (2003, "DATABASE_<NAME>_HOST", True),
            (2013, "connection was lost", True),
        )
        for code, fragment, temporary in cases:
            error = pymysql.err.OperationalError(
                code, "Access denied for user 'fixture-user'@'10.1.2.3'"
            )
            # 运行时由 SQLAlchemy 包装驱动异常；503 判定只认包装后的数据库异常，
            # 不把来源不明的裸异常归为数据库故障。
            wrapped = sqlalchemy.exc.OperationalError("SELECT 1", {}, error)
            with self.subTest(code=code):
                reason = DATABASE.describe_failure(error)
                self.assertIn(fragment, reason)
                self.assertNotIn("fixture-user", reason)
                self.assertEqual(DATABASE.describe_failure(wrapped), reason)
                self.assertEqual(DATABASE.is_unavailable(wrapped), temporary)
                self.assertFalse(DATABASE.is_unavailable(error))
        # SQLAlchemy wraps DBAPI errors; both the reason and 503 mapping follow orig.
        wrapped = sqlalchemy.exc.OperationalError(
            "SELECT 1", {}, pymysql.err.OperationalError(2003, "x")
        )
        self.assertIn("MySQL is unreachable", DATABASE.describe_failure(wrapped))
        self.assertTrue(DATABASE.is_unavailable(wrapped))
        self.assertIsNone(
            DATABASE.describe_failure(pymysql.err.IntegrityError(1062, "dup"))
        )

    def test_sqlite_errors_by_message(self):
        cases = (
            ("unable to open database file", "DATABASE_<NAME>_PATH", False),
            ("attempt to write a readonly database", "read-only", False),
            ("database is locked", "IO_TIMEOUT_SECONDS", True),
        )
        for message, fragment, temporary in cases:
            error = sqlite3.OperationalError(message)
            wrapped = sqlalchemy.exc.OperationalError("SELECT 1", {}, error)
            with self.subTest(message=message):
                self.assertIn(fragment, DATABASE.describe_failure(error))
                self.assertEqual(DATABASE.is_unavailable(wrapped), temporary)
        self.assertIsNone(
            DATABASE.describe_failure(sqlite3.OperationalError("no such table: x"))
        )


class SqliteDatabaseTests(unittest.IsolatedAsyncioTestCase):
    def settings(self, path):
        return parse(
            {
                "DATABASE_LOCAL_DRIVER": "sqlite",
                "DATABASE_LOCAL_PATH": str(path),
                "DATABASE_LOCAL_STARTUP_CHECK": "off",
            }
        )

    async def test_sessions_and_probe_on_a_real_file(self):
        with tempfile.TemporaryDirectory() as folder:
            config = self.settings(Path(folder) / "app.db")
            async with open_runtime(config) as runtime:
                self.assertEqual(await runtime.diagnose(), {"sqlite:local": "ok"})
                database = runtime.get(DATABASE, "local")
                async with database.session() as session, session.begin():
                    await session.exec(
                        text(
                            "CREATE TABLE notes (id INTEGER PRIMARY KEY, "
                            "created_at BIGINT NOT NULL, "
                            "deleted_at BIGINT NOT NULL DEFAULT 0)"
                        )
                    )
                    await session.exec(
                        text("INSERT INTO notes (created_at) VALUES (1)")
                    )
                async with database.session() as session:
                    rows = (
                        await session.exec(
                            text("SELECT created_at, deleted_at FROM notes")
                        )
                    ).all()
                self.assertEqual([tuple(row) for row in rows], [(1, 0)])

    async def test_reads_run_inside_the_transaction_and_savepoints_roll_back(self):
        # 回归：sqlite3 模块默认推迟到首条写语句才 BEGIN，事务内的读取会落在事务之外。
        with tempfile.TemporaryDirectory() as folder:
            config = self.settings(Path(folder) / "app.db")
            async with open_runtime(config) as runtime:
                database = runtime.get(DATABASE, "local")
                async with database.session() as session, session.begin():
                    await session.exec(text("CREATE TABLE notes (v INTEGER)"))
                async with database.session() as session, session.begin():
                    await session.exec(text("SELECT 1"))
                    connection = await session.connection()
                    raw = await connection.get_raw_connection()
                    self.assertTrue(raw.driver_connection._conn.in_transaction)
                    await session.exec(text("INSERT INTO notes (v) VALUES (1)"))
                    nested = await session.begin_nested()
                    await session.exec(text("INSERT INTO notes (v) VALUES (2)"))
                    await nested.rollback()
                async with database.session() as session:
                    rows = (await session.exec(text("SELECT v FROM notes"))).all()
        self.assertEqual([tuple(row) for row in rows], [(1,)])

    async def test_missing_directory_is_reported_with_the_path_setting(self):
        with tempfile.TemporaryDirectory() as folder:
            config = self.settings(Path(folder) / "missing" / "app.db")
            async with open_runtime(config) as runtime:
                with self.assertLogs("app", "WARNING"):
                    report = await runtime.diagnose()
        self.assertEqual(
            report,
            {
                "sqlite:local": "unavailable: SQLite cannot open the database file; "
                "check DATABASE_<NAME>_PATH, its directory and file permissions"
            },
        )


if __name__ == "__main__":
    unittest.main()
