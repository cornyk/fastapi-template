"""make:model 读取临时 MySQL 库的表结构生成模型。"""

import tempfile
import unittest
from pathlib import Path

from sqlalchemy import text

from foundation.core.config.settings import Settings
from foundation.services.database.provider import DATABASE
from src.commands.make_model_command import GenerationError, generate_model
from tests.foundation.support import requires, temporary_database, write_env
from tests.unit.test_codegen import load_generated

MYSQL_SCHEMA = (
    (
        "CREATE TABLE widgets ("
        " id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,"
        " team_id BIGINT NOT NULL,"
        " name VARCHAR(100) NOT NULL DEFAULT '' COMMENT '名称',"
        " price DECIMAL(10, 2) NULL,"
        " is_active TINYINT(1) NOT NULL DEFAULT 1,"
        " created_at BIGINT NOT NULL,"
        " updated_at BIGINT NOT NULL,"
        " deleted_at BIGINT NOT NULL DEFAULT 0,"
        " UNIQUE KEY uq_widgets_team_name (team_id, name),"
        " KEY ix_widgets_team_id (team_id)"
        ") COMMENT='部件'"
    ),
    "CREATE TABLE legacies (id INT NOT NULL PRIMARY KEY, created_at INT NOT NULL)",
)


@requires("mysql")
class MySqlModelGenerationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        values = await temporary_database(self, "mysql", name="LEGACY")
        settings = Settings.from_mapping(values, providers=(DATABASE,))
        database = DATABASE.create(settings.profile(DATABASE, "legacy"))
        try:
            async with database.session() as session, session.begin():
                for statement in MYSQL_SCHEMA:
                    await session.exec(text(statement))
        finally:
            await database.close()
        self.password = values.get("DATABASE_LEGACY_PASSWORD")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.env = folder / "mysql.env"
        write_env(self.env, values)
        self.output = folder / "models"

    async def generate(self, class_name):
        return await generate_model(
            class_name, env_file=self.env, output_dir=self.output, connection="legacy"
        )

    async def test_generates_a_loadable_model_from_mysql(self):
        source = (await self.generate("WidgetModel")).read_text(encoding="utf-8")
        self.assertIn('"""根据 MySQL 元数据生成的数据库表映射。"""', source)
        self.assertIn("from sqlalchemy.dialects import mysql", source)
        # 生成代码经 Ruff 格式化，字符串使用双引号。
        self.assertIn('{"comment": "部件"}', source)
        self.assertNotIn('"schema"', source)
        # MySQL 的唯一键反射为唯一索引，与普通索引一起保留。
        self.assertIn(
            'Index("uq_widgets_team_name", "team_id", "name", unique=True)', source
        )
        if self.password:
            self.assertNotIn(self.password, source)
        model = load_generated(source, "WidgetModel")
        row = model(id=1, team_id=2, created_at=10, updated_at=10)
        # 时间字段与 PostgreSQL 同语义：BIGINT 整数秒，deleted_at 默认 0。
        self.assertEqual((row.deleted_at, row.name, row.is_active), (0, "", 1))
        self.assertIsNone(row.price)

    async def test_tables_without_bigint_timestamps_are_rejected(self):
        with self.assertRaisesRegex(GenerationError, "created_at, updated_at"):
            await self.generate("LegacyModel")


if __name__ == "__main__":
    unittest.main()
