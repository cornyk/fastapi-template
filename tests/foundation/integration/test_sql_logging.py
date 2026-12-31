"""Real SQLite execution verifies logging hooks; PostgreSQL rendering is checked offline."""

import logging
import unittest

from sqlalchemy import bindparam, column, select, text
from sqlalchemy.exc import OperationalError
from sqlmodel import create_engine

from foundation.core.logging.context import request_id
from foundation.core.logging.formatting import LogFormatter
from foundation.core.logging.safety import exception_text, log_exception
from foundation.services.database.sql_log import install_sql_logging
from tests.foundation.support import payload_logging


class SQLLoggingTests(unittest.TestCase):
    def setUp(self):
        # 这些用例核对开启 LOG_PAYLOADS 后的内容；默认关闭见 test_log_payloads。
        self.enterContext(payload_logging())

    def engine(self, connection_name="default"):
        engine = create_engine("sqlite://")
        install_sql_logging(engine, connection_name)
        self.addCleanup(engine.dispose)
        return engine

    def test_executed_sql_contains_values_connection_request_and_elapsed(self):
        engine = self.engine()
        token = request_id.set("req001")
        self.addCleanup(request_id.reset, token)
        with (
            self.assertLogs("sql", level="INFO") as logs,
            engine.connect() as connection,
        ):
            value = connection.execute(
                text("SELECT :name, :n"), {"name": "O'Reilly", "n": 3}
            ).one()
        self.assertEqual(tuple(value), ("O'Reilly", 3))
        line = LogFormatter().format(logs.records[0])
        self.assertRegex(line, r"\[INFO\]\[req001\]\[default\]\[\d+\.\d{2}ms\]SELECT")
        self.assertIn("'O''Reilly', 3", line)

    def test_driver_sql_quotes_and_expanding_bindings_are_not_corrupted(self):
        engine = self.engine()
        with (
            self.assertLogs("sql", level="INFO") as logs,
            engine.connect() as connection,
        ):
            connection.exec_driver_sql("SELECT '?' AS label, ? AS value", (42,))
            connection.execute(
                select(column("id"))
                .select_from(text("(SELECT 1 AS id)"))
                .where(column("id").in_(bindparam("ids", expanding=True))),
                {"ids": [1, 2]},
            )
        self.assertIn("SELECT '?' AS label, 42 AS value", logs.records[0].getMessage())
        self.assertIn("IN (1, 2)", logs.records[1].getMessage())

    def test_batch_parameters_are_logged_in_full_without_changing_execution(self):
        engine = self.engine()
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE users (id INTEGER, password TEXT)")
            with self.assertLogs("sql", level="INFO") as logs:
                connection.execute(
                    text("INSERT INTO users (id,password) VALUES (:id,:password)"),
                    [
                        {"id": 1, "password": "hidden1"},
                        {"id": 2, "password": "hidden2"},
                    ],
                )
            self.assertEqual(len(logs.records), 2)
            self.assertIn("VALUES (1,'hidden1')", logs.records[0].getMessage())
            self.assertIn("VALUES (2,'hidden2')", logs.records[1].getMessage())
            self.assertEqual(
                connection.exec_driver_sql("SELECT password FROM users")
                .scalars()
                .all(),
                ["hidden1", "hidden2"],
            )

    def test_error_logs_sql_and_traceback_and_preserves_exception(self):
        engine = self.engine()

        with (
            self.assertLogs("sql_err", level="ERROR") as logs,
            self.assertRaises(OperationalError),
            engine.connect() as connection,
        ):
            connection.execute(text("SELECT :id FROM missing_table"), {"id": 1001})
        formatted = LogFormatter().format(logs.records[0])
        self.assertIn("SELECT 1001 FROM missing_table", formatted)
        self.assertIn("[default]", formatted)
        self.assertIn("Traceback (most recent call last):", formatted)
        self.assertIn("OperationalError:", formatted)

    def test_named_connection_is_included_in_sql_logging(self):
        engine = self.engine("analytics")
        with (
            self.assertLogs("sql", level="INFO") as logs,
            engine.connect() as connection,
        ):
            connection.execute(text("SELECT 1"))
        self.assertIn("[analytics]", LogFormatter().format(logs.records[0]))

    def test_database_error_logged_at_application_boundary_preserves_parameters(
        self,
    ):

        engine = self.engine()
        try:
            with engine.connect() as connection:
                connection.execute(
                    text("SELECT :password FROM missing_table"),
                    {"password": "do-not-log-this-value"},
                )
        except OperationalError as error:
            with self.assertLogs("app", level="ERROR") as logs:
                log_exception(logging.getLogger("app"), "query failed", error)
        formatted = LogFormatter().format(logs.records[0])
        self.assertIn("do-not-log-this-value", formatted)
        self.assertIn("OperationalError", formatted)

    def test_error_trace_preserves_inline_literals_and_escaped_parameters(self):

        engine = self.engine()
        cases = [
            (
                text("SELECT 'literal-private-value' AS password FROM missing_table"),
                {},
                "literal-private-value",
            ),
            (
                text("SELECT :password FROM missing_table"),
                {"password": "private\nvalue"},
                r"private\nvalue",
            ),
        ]
        for statement, params, secret in cases:
            with (
                self.subTest(secret=secret),
                self.assertLogs("sql_err", level="ERROR"),
            ):
                try:
                    with engine.connect() as connection:
                        connection.execute(statement, params)
                except OperationalError as error:
                    self.assertIn(secret, exception_text(error))
                else:
                    self.fail("missing table must fail")

    def test_backslash_literal_does_not_hide_following_sql_parameters(self):
        engine = self.engine()
        with (
            self.assertLogs("sql", level="INFO") as logs,
            engine.connect() as connection,
        ):
            row = connection.execute(text("SELECT '\\', :id, 'tail'"), {"id": 42}).one()
        self.assertEqual(tuple(row), ("\\", 42, "tail"))
        self.assertIn(", 42, 'tail'", logs.records[0].getMessage())
