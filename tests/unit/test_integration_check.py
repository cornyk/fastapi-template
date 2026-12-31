"""项目的 check:integration 装配：SQL 顺序、固定镜像、测试范围与开关。

命令行为由 tests/foundation/unit/entry/test_builtin_integration.py 覆盖，这里只核对
本项目传入的参数。
"""

import argparse
import importlib.util
import subprocess
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from foundation.entry.cli.builtin import integration
from src.bootstrap import commands as module
from tests.foundation import support as foundation_support


def _command():
    return next(c for c in module.BUILTIN_COMMANDS if c.name == "check:integration")


class ProjectIntegrationCheckTests(unittest.IsolatedAsyncioTestCase):
    async def test_project_sql_images_scopes_and_flags(self):
        with (
            patch.object(integration.shutil, "which", return_value="/bin/x"),
            patch.object(
                integration, "_image_present", new_callable=AsyncMock, return_value=True
            ) as image,
            patch.object(
                integration,
                "_start_postgres",
                new_callable=AsyncMock,
                return_value=("pg", 5432, "fixture-password"),
            ) as postgres,
            patch.object(integration, "_psql", new_callable=AsyncMock) as psql,
            patch.object(
                integration,
                "_start_redis",
                new_callable=AsyncMock,
                return_value=("redis", Path("/tmp/backend-integration-x/redis.sock")),
            ) as redis,
            patch.object(integration, "_stop", new_callable=AsyncMock),
            patch.object(
                integration.anyio,
                "run_process",
                new_callable=AsyncMock,
                return_value=subprocess.CompletedProcess([], 0),
            ) as run,
            patch("sys.stdout"),
        ):
            args = argparse.Namespace(modules=[], keep_database=False, scope="all")
            self.assertEqual(await _command().handler(args), 0)
        self.assertEqual(
            [call.args[0] for call in image.await_args_list],
            [module.BEANSTALKD_IMAGE, module.MYSQL_IMAGE],
        )
        postgres.assert_awaited_once_with(module.POSTGRES_IMAGE)
        self.assertEqual(redis.await_args.args[1], module.REDIS_IMAGE)
        # 业务版本在前，framework.sql 最后执行。
        self.assertEqual(
            [call.kwargs["sql"] for call in psql.await_args_list[1:]],
            [(module.SQL_DIR / name).read_bytes() for name in module.SQL_FILES],
        )
        self.assertEqual(module.SQL_FILES[-1], "framework.sql")
        self.assertEqual(
            [call.args[0][5] for call in run.await_args_list],
            ["tests/integration", "tests/foundation/integration"],
        )
        env = run.await_args.kwargs["env"]
        for flag in (
            "RUN_DB_INTEGRATION",
            "RUN_QUEUE_INTEGRATION",
            "RUN_MYSQL_INTEGRATION",
            "RUN_REDIS_LOGGING_INTEGRATION",
        ):
            self.assertEqual(env[flag], "1")
        self.assertEqual(run.await_args.kwargs["cwd"], module.BACKEND_DIR)

    def test_default_scope_is_app(self):
        parser = argparse.ArgumentParser()
        _command().configure(parser)
        self.assertEqual(parser.parse_args([]).scope, "app")

    def test_foundation_fixture_uses_the_same_local_images(self):
        # foundation 测试夹具不能导入项目装配，镜像名在两处声明，由此核对一致。
        self.assertEqual(foundation_support.BEANSTALKD_IMAGE, module.BEANSTALKD_IMAGE)
        self.assertEqual(foundation_support.MYSQL_IMAGE, module.MYSQL_IMAGE)


class CommandsImportTests(unittest.TestCase):
    def test_module_imports_when_backend_sits_at_filesystem_top(self):
        # 生产镜像把后端放在 /app；装配模块导入失败会让 CLI 全部命令无法加载。
        spec = importlib.util.spec_from_file_location(
            "project_commands_at_app", module.__file__
        )
        loaded = importlib.util.module_from_spec(spec)
        with patch("src.bootstrap.settings.BACKEND_DIR", Path("/app")):
            spec.loader.exec_module(loaded)
        self.assertEqual(loaded.SQL_DIR, Path("/app/docs/sql"))


if __name__ == "__main__":
    unittest.main()
