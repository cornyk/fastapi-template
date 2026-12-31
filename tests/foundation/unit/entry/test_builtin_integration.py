"""check:integration runs the selected suites and propagates their failures.

The project wiring is checked in tests/unit/test_integration_check.py.
"""

import argparse
import io
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, patch

from foundation.entry.cli.builtin import integration as module

SCOPES = {
    "app": ("tests/integration",),
    "foundation": ("tests/foundation/integration",),
    "all": ("tests/integration", "tests/foundation/integration"),
}


def discover(directory):
    return [
        sys.executable,
        "-m",
        "unittest",
        "discover",
        "-s",
        directory,
        "-t",
        ".",
    ]


class IntegrationCheckTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.command = module.check_integration_command(
            root=self.root, test_scopes=SCOPES, default_scope="app"
        )
        self.run_process = self.enterContext(
            patch.object(module.anyio, "run_process", new_callable=AsyncMock)
        )
        self.run_process.return_value = subprocess.CompletedProcess([], 0)

    async def execute(self, *arguments):
        parser = argparse.ArgumentParser()
        self.command.configure(parser)
        output, errors = io.StringIO(), io.StringIO()
        with redirect_stdout(output), redirect_stderr(errors):
            code = await self.command.handler(parser.parse_args(arguments))
        return code, output.getvalue(), errors.getvalue()

    def commands(self):
        return [call.args[0] for call in self.run_process.await_args_list]

    async def test_scopes_and_modules_select_the_suites(self):
        for arguments, expected in (
            ((), [discover("tests/integration")]),
            (("--scope", "all"), [discover(path) for path in SCOPES["all"]]),
            (
                ("tests.a", "tests.b"),
                [[sys.executable, "-m", "unittest", "tests.a", "tests.b"]],
            ),
        ):
            with self.subTest(arguments=arguments):
                self.run_process.reset_mock()
                code, _, _ = await self.execute(*arguments)
                self.assertEqual(code, 0)
                self.assertEqual(self.commands(), expected)
        self.assertEqual(self.run_process.await_args.kwargs["cwd"], self.root)

    async def test_a_failure_stops_the_run_and_is_returned(self):
        for returncode, expected in ((5, 5), (-9, 1)):
            with self.subTest(returncode=returncode):
                self.run_process.reset_mock()
                self.run_process.return_value = subprocess.CompletedProcess(
                    [], returncode
                )
                code, output, _ = await self.execute("--scope", "all")
                self.assertEqual(code, expected)
                self.assertEqual(len(self.commands()), 1)
                self.assertNotIn("passed", output)
        self.run_process.side_effect = OSError("no interpreter")
        code, _, errors = await self.execute()
        self.assertEqual(code, 1)
        self.assertIn("OSError: no interpreter", errors)

    async def test_configured_services_are_listed_without_values(self):
        _, output, _ = await self.execute()
        self.assertIn("Services in .env.test: none", output)
        (self.root / ".env.test").write_text(
            "API_HOST=0.0.0.0\nREDIS_DEFAULT_HOST=cache.internal\n"
            "REDIS_DEFAULT_PASSWORD=hunter2\nDATABASE_DEFAULT_HOST=\n"
            "S3_DEFAULT_ENDPOINT=https://s3.internal\n"
        )
        _, output, _ = await self.execute()
        self.assertIn("Services in .env.test: REDIS_DEFAULT, S3_DEFAULT\n", output)
        self.assertNotIn("internal", output)
        self.assertNotIn("hunter2", output)

    def test_default_scope_must_exist(self):
        with self.assertRaises(ValueError):
            module.check_integration_command(
                root=self.root, test_scopes=SCOPES, default_scope="missing"
            )


if __name__ == "__main__":
    unittest.main()
