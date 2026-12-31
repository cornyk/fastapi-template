"""One-shot commands share a CLI without loading unrelated service resources."""

import io
import os
import re
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import ModuleType
from unittest.mock import patch

import cli
from tests.support import ENV
from tests.unit.test_codegen import load_generated, member_table


class CLITests(unittest.TestCase):
    def test_list_and_help_do_not_need_connection_settings(self):
        for arguments in (
            [],
            ["list"],
            ["list", "--help"],
            ["dev:clean", "--help"],
            ["make:model", "--help"],
            ["make:dao", "--help"],
            ["dev:export_openapi", "--help"],
        ):
            output = io.StringIO()
            with patch.dict(os.environ, {}, clear=True), redirect_stdout(output):
                if "--help" in arguments:
                    with self.assertRaises(SystemExit) as caught:
                        cli.main(arguments)
                    self.assertEqual(caught.exception.code, 0)
                    if arguments[0] != "list":
                        self.assertIn("Example:", output.getvalue())
                else:
                    self.assertEqual(cli.main(arguments), 0)
                    for name, description in (
                        ("list", "List commands, optionally one group"),
                        ("check:services", "Check configured services"),
                        ("dev:clean", "Remove project Python bytecode caches"),
                        ("make:model", "Generate a SQLModel from a database table"),
                        ("make:dao", "Generate a DAO from a SQLModel"),
                    ):
                        self.assertRegex(output.getvalue(), name + r"\s+" + description)
                    self.assertNotIn("Example:", output.getvalue())

    def test_list_groups_commands_and_filters_one_group(self):
        def rows(text):
            """Command rows start with exactly two spaces; wrapped text is deeper."""
            return re.findall(r"^    (\S+)  ", text, flags=re.MULTILINE)

        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(["list"]), 0)
        text = output.getvalue()
        self.assertTrue(text.startswith("Usage:\n  ./cli.sh [--env-file FILE]"))
        for group in (
            "check",
            "dev",
            "make",
            "schedule",
        ):
            self.assertRegex(text, rf"(?m)^  {group}$")
        # Every project command belongs to a group; only built-ins are bare.
        self.assertEqual(
            [r for r in rows(text) if ":" not in r], ["help", "list", "worker"]
        )
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(["list", "make"]), 0)
        self.assertEqual(
            rows(output.getvalue()),
            ["make:command", "make:dao", "make:model", "make:service"],
        )
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as caught:
            cli.main(["list", "unknown"])
        self.assertEqual(caught.exception.code, 2)

    def test_no_arguments_show_the_same_list_as_explicit_list(self):
        default_output, list_output = io.StringIO(), io.StringIO()
        with redirect_stdout(default_output):
            self.assertEqual(cli.main([]), 0)
        with redirect_stdout(list_output):
            self.assertEqual(cli.main(["list"]), 0)
        self.assertEqual(default_output.getvalue(), list_output.getvalue())

    def test_old_list_option_is_rejected(self):
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as caught:
            cli.main(["--list"])
        self.assertEqual(caught.exception.code, 2)

    def test_unknown_command_exits_before_configuration(self):
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as caught:
            cli.main(["missing-command"])
        self.assertEqual(caught.exception.code, 2)

    def test_model_failure_is_safe_and_does_not_open_application_runtime(self):
        output = io.StringIO()
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {}, clear=True),
            redirect_stderr(output),
            patch(
                "foundation.core.resources.runtime.open_runtime",
                side_effect=AssertionError("unrelated services"),
            ),
        ):
            result = cli.main(
                [
                    "make:model",
                    "TeamModel",
                    "--env-file",
                    "/nonexistent/.env",
                    "--output-dir",
                    directory,
                ]
            )
        self.assertEqual(result, 1)
        self.assertIn("DATABASE_DEFAULT_HOST", output.getvalue())
        self.assertNotIn("Traceback", output.getvalue())

    def test_generate_model_then_dao_through_cli_and_preserve_existing_file(self):

        async def reflect(config, name, schema):
            self.assertEqual((name, schema), ("member_accounts", "public"))
            return member_table()

        with tempfile.TemporaryDirectory() as directory:
            env = Path(directory) / "selected.env"
            env.write_text("\n".join(f"{key}={value}" for key, value in ENV.items()))
            args = [
                "make:model",
                "MemberAccountModel",
                "--output-dir",
                directory,
                "--env-file",
                str(env),
            ]
            with (
                patch.dict(os.environ, ENV, clear=True),
                redirect_stdout(io.StringIO()),
                patch(
                    "src.commands.make_model_command.read_table", side_effect=reflect
                ),
            ):
                self.assertEqual(cli.main(args), 0)
            path = Path(directory) / "member_account_model.py"
            before = path.read_text()
            model = load_generated(before, "MemberAccountModel")
            module = ModuleType("src.models.member_account_model")
            module.MemberAccountModel = model
            with (
                patch.dict(sys.modules, {module.__name__: module}),
                patch.dict(os.environ, {}, clear=True),
                redirect_stdout(io.StringIO()),
            ):
                self.assertEqual(
                    cli.main(
                        ["make:dao", "MemberAccountDAO", "--output-dir", directory]
                    ),
                    0,
                )
            self.assertTrue((Path(directory) / "member_account_dao.py").exists())
            with redirect_stderr(io.StringIO()), patch.dict(os.environ, {}, clear=True):
                # The existing-file check must happen before database configuration/connection.
                self.assertEqual(cli.main(args), 1)
            self.assertEqual(path.read_text(), before)
