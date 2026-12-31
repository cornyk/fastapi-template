"""Pure SQL rendering and connection-name tests; no engine or database execution."""

import logging
import unittest

from psycopg.sql import Literal
from psycopg.types.json import Jsonb
from sqlalchemy.dialects.postgresql import psycopg

from foundation.core.logging.formatting import LogFormatter
from foundation.core.logging.safety import single_line
from foundation.services.database.provider import DATABASE
from foundation.services.database.sql_rendering import render_sql
from tests.foundation.support import settings


class SQLRenderingTests(unittest.TestCase):
    def test_postgres_placeholders_casts_and_literal_percents(self):

        statement = "SELECT %(id)s::INTEGER, '%(id)s', '100%%', %(name)s"
        rendered = render_sql(
            statement, {"id": 42, "name": "O'Reilly"}, psycopg.dialect()
        )
        self.assertEqual(rendered, "SELECT 42::INTEGER, '%(id)s', '100%', 'O''Reilly'")

    def test_literal_newlines_and_dollar_quotes_preserve_parameter_boundaries(self):

        rendered = render_sql(
            "SELECT $$literal %(id)s$$, %(value)s\n",
            {"id": 42, "value": "a\nb"},
            psycopg.dialect(),
        )
        self.assertIn("$$literal %(id)s$$", rendered)
        self.assertIn(r"a\nb", rendered)
        self.assertNotIn("\n", rendered)

    def test_named_settings_keep_logical_name(self):
        configured = settings(
            DATABASE_ANALYTICS_DRIVER="postgresql",
            DATABASE_ANALYTICS_HOST="analytics.example",
            DATABASE_ANALYTICS_USERNAME="reader",
            DATABASE_ANALYTICS_PASSWORD="reader-password",
            DATABASE_ANALYTICS_NAME="analytics",
        )
        self.assertEqual(configured.profile(DATABASE, "analytics").name, "analytics")

    def test_postgres_jsonb_payload_preserves_bound_values(self):

        payload = {
            "email": "person@example.invalid",
            "data": [{"phone": "123456789", "id": 3}],
        }
        result = render_sql(
            "SELECT %(payload)s::JSONB", {"payload": Jsonb(payload)}, psycopg.dialect()
        )
        self.assertIn("person@example.invalid", result)
        self.assertIn("123456789", result)
        self.assertIn("3", result)
        self.assertEqual(payload["email"], "person@example.invalid")

    def test_account_query_keeps_tenant_email_and_deleted_values(self):

        rendered = render_sql(
            "SELECT accounts.password_hash FROM accounts "
            "WHERE tenant_id = %(tenant_id)s::BIGINT "
            "AND email = %(email)s::VARCHAR AND deleted_at = %(deleted_at)s::BIGINT",
            {"tenant_id": 7, "email": "member@example.invalid", "deleted_at": 0},
            psycopg.dialect(),
        )
        self.assertIn("tenant_id = 7::BIGINT", rendered)
        self.assertIn("email = 'member@example.invalid'::VARCHAR", rendered)
        self.assertIn("deleted_at = 0::BIGINT", rendered)
        self.assertNotIn("[REDACTED]", rendered)

    def test_all_formatters_preserve_sql_values(self):

        for name in ("sql", "sql_err", "app"):
            with self.subTest(name=name):
                record = logging.LogRecord(
                    name,
                    logging.INFO,
                    __file__,
                    1,
                    "UPDATE accounts SET password = 'fixture-value'",
                    (),
                    None,
                )
                line = LogFormatter().format(record)
                self.assertIn("'fixture-value'", line)

    def test_repeated_statements_render_each_execution_with_its_own_values(self):
        statement = "SELECT %(id)s,\n%(name)s -- 100%%\n"
        dialect = psycopg.dialect()
        for values, expected in (
            ({"id": 1, "name": "a"}, "SELECT 1, 'a' -- 100%"),
            ({"id": -2, "name": "b\\c"}, "SELECT  -2,  E'b\\\\c' -- 100%"),
            ({"id": True}, "SELECT true, '[UNAVAILABLE_PARAMETER]' -- 100%"),
            ({"id": None, "name": "x\x00"}, "SELECT NULL, '[UNSUPPORTED_VALUE]'"),
        ):
            with self.subTest(values=values):
                self.assertIn(expected, render_sql(statement, values, dialect))

    def test_plain_values_render_as_the_driver_does(self):
        for value in (0, 7, -7, 2**70, "", "a'b''", "中\u2028", "a\tb", "\\", "%s"):
            with self.subTest(value=value):
                self.assertEqual(
                    render_sql("%(v)s", {"v": value}, psycopg.dialect()),
                    single_line(Literal(value).as_string()),
                )

    def test_backslash_literal_does_not_hide_postgres_parameters(self):

        self.assertIn(
            ", 42, 'tail'",
            render_sql("SELECT '\\', %(id)s, 'tail'", {"id": 42}, psycopg.dialect()),
        )
