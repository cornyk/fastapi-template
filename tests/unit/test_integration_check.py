"""项目的 check:integration 装配：测试范围、默认范围与集成测试使用的 SQL。

命令行为由 tests/foundation/unit/entry/test_builtin_integration.py 覆盖。
"""

import argparse
import importlib.util
import subprocess
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from foundation.entry.cli.builtin import integration
from src.bootstrap import commands as module
from tests.support import SQL_DIR, SQL_FILES


def _command():
    return next(c for c in module.BUILTIN_COMMANDS if c.name == "check:integration")


class ProjectIntegrationCheckTests(unittest.IsolatedAsyncioTestCase):
    async def test_scopes_run_from_the_project_root(self):
        with (
            patch.object(
                integration.anyio,
                "run_process",
                new_callable=AsyncMock,
                return_value=subprocess.CompletedProcess([], 0),
            ) as run,
            patch("sys.stdout"),
        ):
            args = argparse.Namespace(modules=[], scope="all")
            self.assertEqual(await _command().handler(args), 0)
        directories = [call.args[0][5] for call in run.await_args_list]
        self.assertEqual(
            directories, ["tests/integration", "tests/foundation/integration"]
        )
        self.assertEqual(run.await_args.kwargs["cwd"], module.BACKEND_DIR)
        for directory in directories:
            self.assertTrue((module.BACKEND_DIR / directory).is_dir())

    def test_default_scope_is_app(self):
        parser = argparse.ArgumentParser()
        _command().configure(parser)
        self.assertEqual(parser.parse_args([]).scope, "app")

    def test_every_sql_file_is_listed_with_the_framework_last(self):
        # 漏登记的版本文件不会进入集成测试的空库。
        self.assertEqual(
            sorted(SQL_FILES), sorted(path.name for path in SQL_DIR.glob("*.sql"))
        )
        self.assertEqual(SQL_FILES[-1], "framework.sql")


class CommandsImportTests(unittest.TestCase):
    def test_module_imports_when_backend_sits_at_filesystem_top(self):
        # 生产镜像把后端放在 /app；装配模块导入失败会让 CLI 全部命令无法加载。
        spec = importlib.util.spec_from_file_location(
            "project_commands_at_app", module.__file__
        )
        loaded = importlib.util.module_from_spec(spec)
        with patch("src.bootstrap.settings.BACKEND_DIR", Path("/app")):
            spec.loader.exec_module(loaded)
        self.assertEqual(
            loaded.CONTRACT_PATH, Path("/app/contracts/openapi/openapi.json")
        )


if __name__ == "__main__":
    unittest.main()
