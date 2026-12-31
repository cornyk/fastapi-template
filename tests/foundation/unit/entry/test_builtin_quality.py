"""The aggregate check streams tools, stops on failure and never fixes sources."""

import argparse
import io
import subprocess
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, patch

from foundation.entry.cli.builtin import quality as module

ROOT = Path("/fixture/backend")
SCOPES = {
    "app": ("tests/unit",),
    "foundation": ("tests/foundation/unit",),
    "all": ("tests/unit", "tests/foundation/unit"),
}
COMMAND = module.check_quality_command(
    root=ROOT,
    test_scopes=SCOPES,
    default_scope="app",
    extra_steps=(("Contract", ("cli.py", "dev:export_openapi", "--check")),),
)


class QualityCheckTests(unittest.IsolatedAsyncioTestCase):
    async def test_runs_all_required_checks_with_project_interpreter(self):
        completed = subprocess.CompletedProcess([], 0)
        with patch.object(module.anyio, "run_process", new_callable=AsyncMock) as run:
            run.return_value = completed
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    await COMMAND.handler(argparse.Namespace(scope="app")), 0
                )
            commands = [call.args[0] for call in run.await_args_list]
            expected = [
                ["-m", "pip", "check"],
                ["-m", "ruff", "check", "."],
                ["-m", "ruff", "format", "--check", "."],
                ["-m", "mypy"],
                ["-m", "unittest", "discover", "-s", "tests/unit", "-t", "."],
                ["cli.py", "dev:export_openapi", "--check"],
            ]
            self.assertEqual(commands, [[sys.executable, *args] for args in expected])
            for call in run.await_args_list:
                self.assertEqual(call.kwargs["cwd"], ROOT)
                self.assertFalse(call.kwargs["check"])
                self.assertIsNone(call.kwargs["stdout"])
                self.assertIsNone(call.kwargs["stderr"])

    async def test_scope_selects_which_unit_tests_run(self):
        for scope, directories in (
            ("app", ["tests/unit"]),
            ("foundation", ["tests/foundation/unit"]),
            ("all", ["tests/unit", "tests/foundation/unit"]),
        ):
            with (
                self.subTest(scope=scope),
                patch.object(
                    module.anyio, "run_process", new_callable=AsyncMock
                ) as run,
                redirect_stdout(io.StringIO()),
            ):
                run.return_value = subprocess.CompletedProcess([], 0)
                self.assertEqual(
                    await COMMAND.handler(argparse.Namespace(scope=scope)), 0
                )
                unit = [
                    call.args[0][5]
                    for call in run.await_args_list
                    if call.args[0][1:3] == ["-m", "unittest"]
                ]
                self.assertEqual(unit, directories)

    def test_default_scope_is_app_and_unknown_scope_is_rejected(self):
        parser = argparse.ArgumentParser()
        COMMAND.configure(parser)
        self.assertEqual(parser.parse_args([]).scope, "app")
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parser.parse_args(["--scope", "everything"])

    async def test_stops_on_failure_and_preserves_nonzero_status(self):
        for code in (1, 7, -15):
            with (
                self.subTest(code=code),
                patch.object(
                    module.anyio, "run_process", new_callable=AsyncMock
                ) as run,
                redirect_stdout(io.StringIO()) as output,
            ):
                run.side_effect = [
                    subprocess.CompletedProcess([], 0),
                    subprocess.CompletedProcess([], code),
                ]
                self.assertEqual(
                    await COMMAND.handler(argparse.Namespace(scope="app")),
                    code if code > 0 else 1,
                )
                self.assertEqual(run.await_count, 2)
                self.assertIn("failed", output.getvalue())

    async def test_missing_tool_does_not_report_success(self):
        with patch.object(module.anyio, "run_process", new_callable=AsyncMock) as run:
            run.side_effect = FileNotFoundError("fixture tool missing")
            with (
                redirect_stdout(io.StringIO()),
                redirect_stderr(io.StringIO()) as output,
            ):
                self.assertEqual(
                    await COMMAND.handler(argparse.Namespace(scope="app")), 1
                )
            self.assertIn("FileNotFoundError", output.getvalue())
            self.assertIn("fixture tool missing", output.getvalue())


class QualityFactoryTests(unittest.TestCase):
    def test_default_scope_must_exist(self):
        with self.assertRaises(ValueError):
            module.check_quality_command(
                root=ROOT, test_scopes=SCOPES, default_scope="everything"
            )


class ReplaceableToolchainTests(unittest.IsolatedAsyncioTestCase):
    async def test_base_steps_can_be_replaced(self):
        command = module.check_quality_command(
            root=ROOT,
            test_scopes={"app": ("tests",)},
            default_scope="app",
            base_steps=(("Lint", ("-m", "flake8")),),
        )
        with patch.object(module.anyio, "run_process", new_callable=AsyncMock) as run:
            run.return_value = subprocess.CompletedProcess([], 0)
            with redirect_stdout(io.StringIO()):
                await command.handler(argparse.Namespace(scope="app"))
        commands = [call.args[0][1:] for call in run.await_args_list]
        self.assertEqual(commands[0], ["-m", "flake8"])
        self.assertNotIn(["-m", "mypy"], commands)
