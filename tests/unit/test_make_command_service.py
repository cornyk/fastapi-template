"""make:command 与 make:service：名称校验、拒绝覆盖与生成产物的静态检查及运行。"""

import importlib
import io
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from functools import partial
from pathlib import Path
from unittest.mock import patch

import anyio

from src.commands import make_command_command as make_command
from src.commands import make_service_command as make_service
from tests.foundation.support import FixtureHandler
from tests.support import BACKEND, RECORDED_RUNS, run_commands


def static_checks(*paths, root=BACKEND):
    """生成产物须通过项目 Ruff 格式、Lint 与 mypy；root 为解析项目导入的目录。"""
    config = str(BACKEND / "pyproject.toml")
    failures = []
    for arguments in (
        ("ruff", "format", "--check", "--config", config),
        ("ruff", "check", "--config", config),
        ("mypy", "--config-file", config, "--cache-dir", str(root / ".mypy_cache")),
    ):
        result = subprocess.run(
            [sys.executable, "-m", *arguments, *map(str, paths)],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        if result.returncode:
            failures.append(result.stdout + result.stderr)
    return failures


class MakeCommandTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))

    async def generate(self, name, **options):
        return await make_command.generate_command(
            name,
            description=options.pop("description", "Fixture command"),
            output_dir=self.root,
            **options,
        )

    def test_names_must_be_grouped_snake_case(self):
        self.assertEqual(make_command.command_file("demo:sync"), "demo_sync_command.py")
        for name in ("sync", "Demo:sync", "demo-sync:x", "a:b:c", "class:x", "demo:"):
            with (
                self.subTest(name=name),
                self.assertRaises(make_command.GenerationError),
            ):
                make_command.command_file(name)

    def test_descriptions_are_one_line_ascii(self):
        for text in ("", "  ", "中文说明", "line\nbreak", "x" * 121):
            with (
                self.subTest(text=text),
                self.assertRaises(make_command.GenerationError),
            ):
                make_command.check_description(text)

    async def test_existing_and_reserved_names_are_refused_even_with_force(self):
        with (
            patch.object(
                make_command,
                "_existing_files",
                return_value={"demo:other": "legacy_command.py"},
            ),
            self.assertRaises(make_command.GenerationError) as raised,
        ):
            await self.generate("demo:other", force=True)
        self.assertIn("already exists in legacy_command.py", str(raised.exception))
        with self.assertRaises(make_command.GenerationError):
            await self.generate("demo:sync")
            await self.generate("demo:sync")
        self.assertEqual(
            (await self.generate("demo:sync", force=True)).name, "demo_sync_command.py"
        )


class GeneratedCommandRunTests(unittest.TestCase):
    """CLI 自行持有事件循环，因此在同步用例中运行生成的命令。"""

    def test_generated_command_passes_checks_and_runs_with_a_record(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        package = root / "generated_commands"
        package.mkdir()
        (package / "__init__.py").touch()
        target = anyio.run(
            partial(
                make_command.generate_command,
                "demo:sync",
                description="Sync demo data",
                output_dir=package,
                record_runs=True,
            )
        )
        self.assertEqual(static_checks(target), [])
        self.enterContext(patch.object(sys, "path", [str(root), *sys.path]))
        self.addCleanup(sys.modules.pop, "generated_commands", None)
        self.addCleanup(sys.modules.pop, "generated_commands.demo_sync_command", None)
        RECORDED_RUNS.clear()
        with redirect_stdout(io.StringIO()):
            code = run_commands(
                importlib.import_module("generated_commands"),
                ["demo:sync"],
                exception_handler=FixtureHandler(),
            )
        self.assertEqual(code, 0)
        self.assertEqual([kind for kind, _ in RECORDED_RUNS], ["start", "finish"])
        self.assertEqual(RECORDED_RUNS[0][1].command, "demo:sync")


class MakeServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.daos = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for name in ("team", "member_account"):
            (self.daos / f"{name}_dao.py").touch()

    def project_with_daos(self):
        """含示例 DAO 的临时项目：模板本身没有业务 DAO，供 mypy 解析生成代码的导入。"""
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (root / "foundation").symlink_to(BACKEND / "foundation")
        shutil.copytree(
            BACKEND / "src", root / "src", ignore=shutil.ignore_patterns("__pycache__")
        )
        for name, class_name in (
            ("team", "TeamDAO"),
            ("member_account", "MemberAccountDAO"),
        ):
            (root / f"src/daos/{name}_dao.py").write_text(
                f"class {class_name}:\n    pass\n"
            )
        return root

    async def generate(self, class_name="DemoService", **options):
        return await make_service.generate_service(
            class_name,
            services_dir=self.root,
            daos_dir=self.daos,
            **options,
        )

    async def test_generated_service_injects_daos_and_passes_checks(self):
        target = await self.generate(daos=["TeamDAO", "MemberAccountDAO"])
        self.assertEqual(target, self.root / "demo_service.py")
        self.assertEqual(static_checks(target, root=self.project_with_daos()), [])
        source = target.read_text()
        self.assertIn("team_dao: TeamDAO = Depends(TeamDAO)", source)
        self.assertIn("db: AsyncSession = Depends(get_db())", source)

    async def test_service_without_daos_passes_checks(self):
        target = await self.generate("DemoSharedService")
        self.assertEqual(target, self.root / "demo_shared_service.py")
        self.assertEqual(static_checks(target), [])

    async def test_invalid_inputs_are_refused_before_writing(self):
        cases = (
            ({"class_name": "demo_service"}, "PascalCase"),
            ({"class_name": "Service"}, "PascalCase"),
            ({"daos": ["MissingDAO"]}, "make:dao"),
            ({"daos": ["TeamDAO", "TeamDAO"]}, "only once"),
        )
        for options, message in cases:
            with self.subTest(options=options):
                with self.assertRaises(make_service.GenerationError) as raised:
                    await self.generate(**options)
                self.assertIn(message, str(raised.exception))
        self.assertEqual(list(self.root.iterdir()), [])

    async def test_existing_file_needs_force(self):
        await self.generate()
        with self.assertRaises(make_service.GenerationError):
            await self.generate()
        await self.generate(force=True)
