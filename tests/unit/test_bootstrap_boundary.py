"""bootstrap 是总装根：只有入口文件、bootstrap 自身和命令可以导入它。

业务代码、工具、异常处理与集成适配不得反向依赖装配层；函数内导入与
TYPE_CHECKING 导入同样计入，`from src import bootstrap` 也视为导入。
"""

import ast
import unittest
from pathlib import Path

from tests.support import BACKEND

SRC = BACKEND / "src"
# 允许导入 bootstrap 的 src 子目录：总装根自身与项目命令。
_ALLOWED_PACKAGES = ("bootstrap", "commands")
_BOOTSTRAP = "src.bootstrap"


def bootstrap_imports(source: str) -> list[str]:
    """返回源码中指向 src.bootstrap 的全部绝对导入。"""
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names = [node.module] + [f"{node.module}.{a.name}" for a in node.names]
        elif isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        else:
            continue
        found.extend(
            name
            for name in names
            if name == _BOOTSTRAP or name.startswith(_BOOTSTRAP + ".")
        )
    return found


def is_allowed(path: Path) -> bool:
    """判断 src 下的文件是否属于允许导入 bootstrap 的目录。"""
    return path.relative_to(SRC).parts[0] in _ALLOWED_PACKAGES


class BootstrapBoundaryTests(unittest.TestCase):
    def test_business_code_does_not_import_bootstrap(self):
        violations = [
            f"{path.relative_to(BACKEND)} -> {name}"
            for path in sorted(SRC.rglob("*.py"))
            if not is_allowed(path)
            for name in bootstrap_imports(path.read_text())
        ]
        self.assertEqual(violations, [])

    def test_checker_detects_every_import_form(self):
        source = (
            "from src.bootstrap.settings import LOG_DIR\n"
            "from src import bootstrap\n"
            "def load():\n"
            "    import src.bootstrap.settings\n"
        )
        self.assertEqual(
            bootstrap_imports(source),
            [
                "src.bootstrap.settings",
                "src.bootstrap.settings.LOG_DIR",
                "src.bootstrap",
                "src.bootstrap.settings",
            ],
        )

    def test_checker_ignores_unrelated_and_similar_names(self):
        source = (
            "from src.bootstrapping import x\n"
            "from src.integrations.demo.settings import parse_demo_settings\n"
            "import src\n"
        )
        self.assertEqual(bootstrap_imports(source), [])

    def test_only_bootstrap_and_commands_are_allowed(self):
        self.assertTrue(is_allowed(SRC / "bootstrap" / "console.py"))
        self.assertTrue(is_allowed(SRC / "commands" / "make_dao_command.py"))
        self.assertFalse(is_allowed(SRC / "exceptions" / "exception_handler.py"))
        self.assertFalse(is_allowed(SRC / "services" / "x_service.py"))
