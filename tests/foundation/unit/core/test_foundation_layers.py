"""foundation 分层边界：目录即依赖规则，由导入语句的语法树检查。

core 不依赖其他分组；http、各 services 只依赖 core，services 之间互不依赖；
entry 可依赖 core 和 http。唯一例外是队列消费者模板 services/queue/worker.py
继承 entry/worker 的 BaseWorker，使 entry 本身不依赖任何具体服务。
patterns 是组合层，承载需要同时使用多个服务的通用机制（如事务发件箱），
可依赖 core、entry、services.database 与 services.queue；任何分组都不能依赖 patterns。
函数内导入与 TYPE_CHECKING 导入同样计入。
"""

import ast
import unittest
from pathlib import Path

from tests.foundation.support import BACKEND

FOUNDATION = BACKEND / "foundation"
FOUNDATION_TESTS = BACKEND / "tests" / "foundation"
# foundation 测试只能使用 foundation 与 tests.foundation 下的通用夹具。
_HOST_MODULES = ("src", "cli", "api")
# 每个分组允许依赖的其他分组；services.* 互不依赖，因此各自只列 core。
ALLOWED = {
    "core": set(),
    "http": {"core"},
    "entry": {"core", "http"},
    # 组合层：跨服务的通用机制；不得被其他分组依赖。
    "patterns": {"core", "entry", "services.database", "services.queue"},
}
# 已确认的单向例外：(导入方模块, 被导入的分组)。
EXCEPTIONS = {("foundation.services.queue.worker", "entry")}


def group_of(module: str) -> str | None:
    """返回 foundation 模块所属分组；services 按具体服务区分。"""
    parts = module.split(".")
    if parts[0] != "foundation" or len(parts) < 2:
        return None
    if parts[1] == "services" and len(parts) > 2:
        return "services." + parts[2]
    return parts[1]


def imported_modules(path: Path) -> list[str]:
    """收集文件中所有绝对导入的模块名，包括函数内和 TYPE_CHECKING 中的导入。"""
    names = []
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names.append(node.module)
        elif isinstance(node, ast.Import):
            names.extend(alias.name for alias in node.names)
    return names


def violations(module: str, imports: list[str]) -> list[str]:
    """返回一个模块违反分层规则的导入；导入宿主或测试包一律违规。"""
    source = group_of(module)
    found = []
    for name in imports:
        if name == "src" or name.startswith(("src.", "tests")):
            found.append(f"{module} -> {name}")
            continue
        target = group_of(name)
        if target is None or target == source:
            continue
        # services.* 只允许依赖 core，彼此之间也不允许。
        allowed = ALLOWED.get(source or "", {"core"})
        if target not in allowed and (module, target) not in EXCEPTIONS:
            found.append(f"{module} -> {name}")
    return found


class FoundationLayerTests(unittest.TestCase):
    def test_every_module_belongs_to_a_known_group(self):
        groups = {
            group_of(".".join(path.relative_to(BACKEND).with_suffix("").parts))
            for path in FOUNDATION.rglob("*.py")
            if path.parent != FOUNDATION
        }
        self.assertLessEqual(
            {group for group in groups if not group.startswith("services.")},
            set(ALLOWED),
        )

    def test_imports_follow_the_layer_rules(self):
        found = []
        for path in sorted(FOUNDATION.rglob("*.py")):
            module = ".".join(path.relative_to(BACKEND).with_suffix("").parts)
            found.extend(violations(module, imported_modules(path)))
        self.assertEqual(found, [])

    def test_checker_accepts_allowed_and_rejects_forbidden_imports(self):
        allowed = {
            "foundation.http.errors": ["foundation.core.exceptions.server_error"],
            "foundation.entry.server.runner": ["foundation.http.application"],
            "foundation.services.redis.client": ["foundation.core.logging.setup"],
            "foundation.services.queue.worker": ["foundation.entry.worker.base_worker"],
            "foundation.patterns.outbox_sql": [
                "foundation.services.database.client",
                "foundation.services.queue.outbox",
            ],
        }
        for module, imports in allowed.items():
            with self.subTest(module=module):
                self.assertEqual(violations(module, imports), [])
        forbidden = {
            "foundation.core.config.settings": ["foundation.http.errors"],
            "foundation.core.logging.setup": ["foundation.services.redis.client"],
            "foundation.http.application": ["foundation.entry.console"],
            "foundation.services.redis.cache": ["foundation.services.database.client"],
            "foundation.services.meilisearch.client": [
                "foundation.entry.worker.base_worker"
            ],
            "foundation.entry.cli.application": ["src.bootstrap.settings"],
            # 组合层只在最上层：服务和入口都不能反向依赖它。
            "foundation.services.queue.outbox": ["foundation.patterns.outbox_sql"],
            "foundation.entry.worker.base_worker": [
                "foundation.patterns.outbox_worker"
            ],
            "foundation.patterns.outbox_sql": ["foundation.services.redis.client"],
        }
        for module, imports in forbidden.items():
            with self.subTest(module=module):
                self.assertEqual(len(violations(module, imports)), 1)

    def test_foundation_tests_do_not_depend_on_the_host(self):
        found = []
        for path in sorted(FOUNDATION_TESTS.rglob("*.py")):
            for name in imported_modules(path):
                root = name.split(".")[0]
                host_support = name.startswith("tests.") and not name.startswith(
                    "tests.foundation"
                )
                if root in _HOST_MODULES or name == "tests" or host_support:
                    found.append(f"{path.relative_to(BACKEND)} -> {name}")
        self.assertEqual(found, [])


if __name__ == "__main__":
    unittest.main()
