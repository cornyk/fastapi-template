"""make:model 按连接驱动读取表结构：SQLite 真实文件端到端、驱动配置与时间字段约束。

MySQL 的端到端生成在 tests/integration/test_make_model_mysql.py 中验证。
"""

import sqlite3
import tempfile
import unittest
from pathlib import Path

from sqlalchemy import BigInteger, Column, Integer, MetaData, Table, text
from sqlmodel import SQLModel

from src.commands.make_model_command import (
    DatabaseConfig,
    GenerationError,
    check_timestamp_columns,
    generate_model,
)
from tests.unit.test_codegen import load_generated

SQLITE_SCHEMA = """
CREATE TABLE widgets (
    id INTEGER PRIMARY KEY,
    team_id BIGINT NOT NULL,
    name VARCHAR(100) NOT NULL DEFAULT '',
    price NUMERIC(10, 2),
    is_active BOOLEAN NOT NULL DEFAULT 1,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX uq_widgets_team_name ON widgets (team_id, name)
    WHERE deleted_at = 0;
CREATE VIEW widget_names AS SELECT name FROM widgets;
CREATE TABLE legacies (id INTEGER PRIMARY KEY, created_at INTEGER);
"""


class SqliteGenerationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = folder / "local.db"
        with sqlite3.connect(self.database) as connection:
            connection.executescript(SQLITE_SCHEMA)
        connection.close()
        self.env = folder / "local.env"
        self.env.write_text(
            "DATABASE_LOCAL_DRIVER=sqlite\n"
            f"DATABASE_LOCAL_PATH={self.database}\n"
            # 其他连接即使配置不完整也不影响所选连接。
            "DATABASE_DEFAULT_HOST=db.example.invalid\n",
            encoding="utf-8",
        )
        self.output = folder / "models"

    async def generate(self, class_name, **options):
        return await generate_model(
            class_name,
            env_file=self.env,
            output_dir=self.output,
            connection="local",
            **options,
        )

    async def test_generates_a_loadable_model_from_a_sqlite_file(self):
        target = await self.generate("WidgetModel")
        source = target.read_text(encoding="utf-8")
        self.assertIn('"""根据 SQLite 元数据生成的数据库表映射。"""', source)
        # 生成代码经 Ruff 格式化，字符串使用双引号。
        self.assertIn('sqlite_where=text("deleted_at = 0")', source)
        self.assertNotIn("postgresql", source)
        self.assertNotIn('"schema"', source)
        model = load_generated(source, "WidgetModel")
        self.assertEqual(model.__tablename__, "widgets")
        row = model(id=1, team_id=2, created_at=10, updated_at=10)
        # 时间字段与其他数据库同语义：整数秒，deleted_at 默认 0。
        self.assertEqual((row.deleted_at, row.name, row.is_active), (0, "", True))
        self.assertIsNone(row.price)
        self.assertTrue(issubclass(model, SQLModel))
        # 生成过程只读，未改动数据库。
        with sqlite3.connect(self.database) as connection:
            tables = {
                name
                for (name,) in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
        connection.close()
        self.assertEqual(tables, {"widgets", "legacies"})

    async def test_views_and_tables_without_timestamps_are_rejected(self):
        with self.assertRaisesRegex(GenerationError, "Views are not supported"):
            await self.generate("WidgetNameModel", table="widget_names")
        with self.assertRaisesRegex(GenerationError, "created_at, updated_at"):
            await self.generate("LegacyModel")
        self.assertFalse(self.output.exists() and any(self.output.iterdir()))


class DriverConfigTests(unittest.TestCase):
    def test_fields_follow_the_selected_driver(self):
        config = DatabaseConfig.from_mapping(
            {"DATABASE_LOCAL_DRIVER": "sqlite", "DATABASE_LOCAL_PATH": "/data/a.db"},
            "local",
        )
        self.assertEqual(
            (config.driver, config.url.drivername), ("sqlite", "sqlite+aiosqlite")
        )
        mysql = DatabaseConfig.from_mapping(
            {
                "DATABASE_LEGACY_DRIVER": "mysql",
                "DATABASE_LEGACY_HOST": "legacy.example.invalid",
                "DATABASE_LEGACY_USERNAME": "fixture",
                "DATABASE_LEGACY_PASSWORD": "fixture-secret",
                "DATABASE_LEGACY_NAME": "legacy",
            },
            "legacy",
        )
        self.assertEqual(
            (mysql.url.drivername, mysql.url.port), ("mysql+aiomysql", 3306)
        )
        self.assertIn("init_command", mysql.connect_args)
        for values, message in (
            (
                {"DATABASE_LOCAL_DRIVER": "sqlite", "DATABASE_LOCAL_HOST": "x"},
                "DATABASE_LOCAL_HOST: not used by the sqlite driver",
            ),
            (
                {"DATABASE_LOCAL_DRIVER": "sqlite", "DATABASE_LOCAL_PATH": "a.db"},
                "DATABASE_LOCAL_PATH: expected an absolute file path",
            ),
            ({"DATABASE_LOCAL_PATH": "/data/a.db"}, "DATABASE_LOCAL_DRIVER: required"),
        ):
            with (
                self.subTest(message=message),
                self.assertRaises(GenerationError) as caught,
            ):
                DatabaseConfig.from_mapping(values, "local")
            self.assertIn(message, str(caught.exception))


def timestamp_table(**overrides):
    columns = {
        "created_at": Column("created_at", BigInteger, nullable=False),
        "updated_at": Column("updated_at", BigInteger, nullable=False),
        "deleted_at": Column(
            "deleted_at", BigInteger, nullable=False, server_default=text("0")
        ),
    } | overrides
    return Table(
        "things",
        MetaData(),
        Column("id", BigInteger, primary_key=True),
        *(column for column in columns.values() if column is not None),
    )


class TimestampColumnTests(unittest.TestCase):
    def test_every_database_needs_the_same_three_columns(self):
        for dialect in ("postgresql", "mysql", "sqlite"):
            with self.subTest(dialect=dialect):
                check_timestamp_columns(timestamp_table(), dialect)
        # MySQL 等反射的数字默认值可能带引号。
        check_timestamp_columns(
            timestamp_table(
                deleted_at=Column(
                    "deleted_at", BigInteger, nullable=False, server_default=text("'0'")
                )
            ),
            "mysql",
        )

    def test_missing_nullable_or_narrow_columns_fail(self):
        cases = (
            {"updated_at": None},
            {"created_at": Column("created_at", BigInteger, nullable=True)},
            {"created_at": Column("created_at", Integer, nullable=False)},
            {"deleted_at": Column("deleted_at", BigInteger, nullable=False)},
        )
        for overrides in cases:
            with (
                self.subTest(overrides=list(overrides)),
                self.assertRaises(GenerationError),
            ):
                check_timestamp_columns(timestamp_table(**overrides), "mysql")
        # SQLite 的 INTEGER 即 64 位整数，可承载 Unix 秒。
        check_timestamp_columns(
            timestamp_table(
                created_at=Column("created_at", Integer, nullable=False),
            ),
            "sqlite",
        )


if __name__ == "__main__":
    unittest.main()
