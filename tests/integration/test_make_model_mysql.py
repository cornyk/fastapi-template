"""make:model 读取一次性 MySQL 的表结构生成模型（RUN_MYSQL_INTEGRATION 启用）。"""

import os
import tempfile
import unittest
from pathlib import Path

import aiomysql

from src.commands.make_model_command import GenerationError, generate_model
from tests.foundation.support import start_disposable_mysql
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


@unittest.skipUnless(
    os.environ.get("RUN_MYSQL_INTEGRATION") == "1",
    "Set RUN_MYSQL_INTEGRATION=1 to launch disposable MySQL",
)
class MySqlModelGenerationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.server = await start_disposable_mysql(self)
        connection = await aiomysql.connect(
            host="127.0.0.1",
            port=self.server.port,
            user=self.server.username,
            password=self.server.password,
            db=self.server.database,
        )
        try:
            async with connection.cursor() as cursor:
                for statement in MYSQL_SCHEMA:
                    await cursor.execute(statement)
        finally:
            connection.close()
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.env = folder / "mysql.env"
        self.env.write_text(
            "".join(
                f"{key}={value}\n" for key, value in self.server.env("LEGACY").items()
            ),
            encoding="utf-8",
        )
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
        self.assertNotIn(self.server.password, source)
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
