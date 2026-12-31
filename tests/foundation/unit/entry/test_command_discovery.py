"""Commands are discovered from their own declarations without a central list."""

import asyncio
import importlib
import io
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from foundation.entry.cli.command import Command
from foundation.entry.cli.discovery import CommandDiscoveryError, discover_commands
from tests.foundation.support import FixtureHandler, run_commands


class DiscoveryTests(unittest.TestCase):
    def test_command_declarations_enforce_snake_case_and_async_execution(self):
        async def handler(args):
            return 0

        with self.assertRaises(ValueError):
            Command("bad-name", "Fixture command", handler)
        with self.assertRaises(ValueError):
            Command("fixture", "Fixture command", lambda args: 0)

    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.package_name = "command_fixture_" + Path(directory).name
        self.directory = Path(directory) / self.package_name
        self.directory.mkdir()
        (self.directory / "__init__.py").write_text("")
        self.enterContext(patch.object(sys, "path", [directory, *sys.path]))
        self.package = importlib.import_module(self.package_name)
        self.addCleanup(self.cleanup_modules)

    def cleanup_modules(self):
        for name in list(sys.modules):
            if name == self.package_name or name.startswith(self.package_name + "."):
                del sys.modules[name]
        importlib.invalidate_caches()

    def add_command(self, module, name, *, body="return 0"):
        path = self.directory / (module + "_command.py")
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.parent != self.directory:
            (path.parent / "__init__.py").touch()
        path.write_text(
            "from foundation.entry.cli.command import command\n"
            f'@command({name!r}, description="Fixture command")\n'
            f"async def handle(args):\n    {body}\n"
        )
        importlib.invalidate_caches()

    def test_new_module_is_listed_and_runs_without_editing_registry(self):
        self.add_command("alpha", "alpha")
        self.assertEqual(list(discover_commands(self.package)), ["alpha"])
        self.add_command("nested/beta", "nested:beta", body="return 7")
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(
                run_commands(
                    self.package, ["list"], exception_handler=FixtureHandler()
                ),
                0,
            )
        self.assertRegex(output.getvalue(), r"alpha\s+Fixture command")
        self.assertRegex(output.getvalue(), r"(?m)^  nested$")
        self.assertRegex(output.getvalue(), r"nested:beta\s+Fixture command")
        self.assertEqual(
            run_commands(
                self.package, ["nested:beta"], exception_handler=FixtureHandler()
            ),
            7,
        )
        self.assertEqual(
            list(discover_commands(self.package)), ["alpha", "nested:beta"]
        )

    def test_execution_and_cleanup_share_one_owned_loop(self):
        (self.directory / "loop_command.py").write_text("""
import asyncio
from contextlib import asynccontextmanager
from foundation.entry.cli.command import command
from foundation.entry.console import CommandError

observed = []

@asynccontextmanager
async def resource():
    observed.append(("open", asyncio.get_running_loop()))
    try:
        yield
    finally:
        observed.append(("close", asyncio.get_running_loop()))

@command("loop", description="Loop ownership fixture")
async def handle(args):
    async with resource():
        await asyncio.sleep(0)
        observed.append(("execute", asyncio.get_running_loop()))
        raise CommandError("Expected fixture failure")
""")
        with (
            patch(
                "foundation.entry.cli.application.asyncio.run", wraps=asyncio.run
            ) as run,
            redirect_stderr(io.StringIO()),
        ):
            self.assertEqual(
                run_commands(
                    self.package, ["loop"], exception_handler=FixtureHandler()
                ),
                1,
            )
        run.assert_called_once()
        module = importlib.import_module(self.package_name + ".loop_command")
        self.assertEqual(
            [step for step, _ in module.observed], ["open", "execute", "close"]
        )
        loops = [loop for _, loop in module.observed]
        self.assertTrue(all(loop is loops[0] for loop in loops))
        self.assertTrue(loops[0].is_closed())

    def test_group_comes_from_the_name_not_the_file_location(self):
        self.add_command("make_model", "make:model")
        self.add_command("other/report", "report:daily")
        self.add_command("plain", "plain")
        commands = discover_commands(self.package)
        self.assertEqual(
            {name: command.group for name, command in commands.items()},
            {"make:model": "make", "plain": "", "report:daily": "report"},
        )

    def test_command_names_allow_one_group_level(self):
        async def handler(args):
            return 0

        self.assertEqual(Command("make:model", "Fixture", handler).group, "make")
        self.assertEqual(Command("list", "Fixture", handler).group, "")
        for name in ("make:", ":model", "a:b:c", "Make:model", "make-model"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                Command(name, "Fixture", handler)

    def test_list_filters_one_group_and_wraps_long_descriptions(self):
        self.add_command("make/model", "make:model")
        self.add_command("make/dao", "make:dao")
        self.add_command("check/quality", "check:quality")
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(
                run_commands(
                    self.package,
                    ["list", "make"],
                    exception_handler=FixtureHandler(),
                ),
                0,
            )
        self.assertIn("make:dao", output.getvalue())
        self.assertNotIn("check:quality", output.getvalue())
        self.assertNotIn("  list ", output.getvalue())
        (self.directory / "long_command.py").write_text(
            "from foundation.entry.cli.command import command\n"
            f'@command("long", description={"word " * 40!r}.strip())\n'
            "async def handle(args):\n    return 0\n"
        )
        narrow = os.terminal_size((60, 24))
        with (
            patch("shutil.get_terminal_size", return_value=narrow),
            redirect_stdout(io.StringIO()) as output,
        ):
            run_commands(self.package, ["list"], exception_handler=FixtureHandler())
        lines = output.getvalue().split("Available commands:\n", 1)[1].splitlines()
        self.assertGreater(len(lines), 8)
        # Command rows wrap to the terminal; the fixed usage lines above do not.
        self.assertTrue(all(len(line) <= 60 for line in lines))

    def test_help_shows_the_list_or_one_command(self):
        self.add_command("make/model", "make:model")
        for argv in ([], ["list"], ["help"], ["--help"], ["-h"]):
            with self.subTest(argv=argv), redirect_stdout(io.StringIO()) as output:
                self.assertEqual(
                    run_commands(
                        self.package, argv, exception_handler=FixtureHandler()
                    ),
                    0,
                )
            self.assertIn("Available commands:", output.getvalue())
            self.assertIn("make:model", output.getvalue())
        for name, expected in (
            ("make:model", "usage: ./cli.sh make:model"),
            ("list", "usage: ./cli.sh list"),
            ("help", "usage: ./cli.sh help"),
        ):
            with self.subTest(name=name), redirect_stdout(io.StringIO()) as output:
                self.assertEqual(
                    run_commands(
                        self.package,
                        ["help", name],
                        exception_handler=FixtureHandler(),
                    ),
                    0,
                )
            self.assertIn(expected, output.getvalue())
        with (
            redirect_stderr(io.StringIO()) as error,
            self.assertRaises(SystemExit) as caught,
        ):
            run_commands(
                self.package, ["help", "nope"], exception_handler=FixtureHandler()
            )
        self.assertEqual(caught.exception.code, 2)
        self.assertIn("unknown command 'nope'", error.getvalue())

    def test_list_colors_only_an_interactive_terminal(self):
        self.add_command("make/model", "make:model")

        class Terminal(io.StringIO):
            def isatty(self):
                return True

        for environ, colored in (({}, True), ({"NO_COLOR": "1"}, False)):
            with (
                self.subTest(environ=environ),
                patch.dict(os.environ, environ),
                redirect_stdout(Terminal()) as output,
            ):
                if not environ:
                    os.environ.pop("NO_COLOR", None)
                run_commands(self.package, ["list"], exception_handler=FixtureHandler())
            text = output.getvalue()
            self.assertEqual(
                "\033[33m  make" in text or "  \033[33mmake" in text, colored
            )
            self.assertEqual("\033[32mmake:model" in text, colored)
        with redirect_stdout(io.StringIO()) as output:
            run_commands(self.package, ["list"], exception_handler=FixtureHandler())
        self.assertNotIn("\033[", output.getvalue())

    def test_imported_command_is_not_registered_twice(self):
        self.add_command("first", "first")
        (self.directory / "second_command.py").write_text(
            "from .first_command import handle\n"
        )
        self.assertEqual(list(discover_commands(self.package)), ["first"])

    def test_list_is_available_without_application_commands(self):
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(
                run_commands(
                    self.package, ["list"], exception_handler=FixtureHandler()
                ),
                0,
            )
        self.assertEqual(
            output.getvalue(),
            "Usage:\n"
            "  ./cli.sh [--env-file FILE] [--request-id ID] <command> [arguments]\n"
            "  ./cli.sh help <command>\n"
            "  ./cli.sh list [group]\n"
            "\n"
            "Available commands:\n"
            "    help  Show arguments and an example of one command\n"
            "    list  List commands, optionally one group\n",
        )

    def test_application_cannot_replace_builtin_list(self):
        self.add_command("custom_list", "list")
        with redirect_stderr(io.StringIO()) as output:
            self.assertEqual(
                run_commands(
                    self.package, ["list"], exception_handler=FixtureHandler()
                ),
                2,
            )
        self.assertIn("reserved", output.getvalue())

    def test_duplicate_name_fails_instead_of_overwriting(self):
        self.add_command("first", "duplicate")
        self.add_command("second", "duplicate")
        with self.assertRaises(CommandDiscoveryError):
            discover_commands(self.package)
        with redirect_stderr(io.StringIO()) as output:
            self.assertEqual(
                run_commands(
                    self.package, ["list"], exception_handler=FixtureHandler()
                ),
                2,
            )
        self.assertIn("Duplicate command", output.getvalue())

    def test_broken_module_is_reported_without_exception_secrets(self):
        (self.directory / "broken_command.py").write_text(
            'raise RuntimeError("fixture-secret")\n'
        )
        with redirect_stderr(io.StringIO()) as output:
            self.assertEqual(
                run_commands(
                    self.package, ["list"], exception_handler=FixtureHandler()
                ),
                2,
            )
        self.assertIn("broken", output.getvalue())
        self.assertNotIn("fixture-secret", output.getvalue())
        self.assertNotIn("Traceback", output.getvalue())

    def test_private_modules_are_not_discovered(self):
        (self.directory / "_private_command.py").write_text(
            'raise RuntimeError("must not import")\n'
        )
        self.assertEqual(discover_commands(self.package), {})

    def test_non_command_files_are_not_imported(self):
        (self.directory / "notes.py").write_text(
            'raise RuntimeError("must not import")\n'
        )
        self.assertEqual(discover_commands(self.package), {})

    def test_file_metadata_is_used_for_discovery_and_help(self):
        (self.directory / "example_command.py").write_text("""
from foundation.entry.cli.command import command

COMMAND_NAME = "example"
COMMAND_DESCRIPTION = "Example command description"
COMMAND_EXAMPLE = "./cli.sh example"

@command(COMMAND_NAME, description=COMMAND_DESCRIPTION, example=COMMAND_EXAMPLE)
async def run(args):
    return 0
""")
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(
                run_commands(
                    self.package, ["list"], exception_handler=FixtureHandler()
                ),
                0,
            )
        self.assertRegex(output.getvalue(), r"example\s+Example command description")
        self.assertNotIn("Example:", output.getvalue())
        with (
            redirect_stdout(io.StringIO()) as output,
            self.assertRaises(SystemExit) as caught,
        ):
            run_commands(
                self.package,
                ["example", "--help"],
                exception_handler=FixtureHandler(),
            )
        self.assertEqual(caught.exception.code, 0)
        self.assertIn("Example command description", output.getvalue())
        self.assertIn("./cli.sh example", output.getvalue())

    def test_arguments_and_expected_command_errors_use_shared_runner(self):
        (
            self.directory / "arguments_command.py"
        ).write_text("""from foundation.entry.cli.command import command
from foundation.entry.console import CommandError

def configure(parser):
    parser.add_argument("value", type=int)

@command("arguments", description="Fixture", configure=configure)
async def handle(args):
    if args.value < 0:
        raise CommandError("Value must be nonnegative")
    return args.value
""")
        self.assertEqual(
            run_commands(
                self.package,
                ["arguments", "3"],
                exception_handler=FixtureHandler(),
            ),
            3,
        )
        with redirect_stderr(io.StringIO()) as output:
            self.assertEqual(
                run_commands(
                    self.package,
                    ["arguments", "-1"],
                    exception_handler=FixtureHandler(),
                ),
                1,
            )
        self.assertIn("Value must be nonnegative", output.getvalue())

    def test_parameter_configuration_failure_is_sanitized(self):
        (
            self.directory / "broken_arguments_command.py"
        ).write_text("""from foundation.entry.cli.command import command

def configure(parser):
    raise RuntimeError("fixture-secret")

@command("broken_arguments", description="Fixture", configure=configure)
async def handle(args):
    return 0
""")
        with redirect_stderr(io.StringIO()) as output:
            self.assertEqual(
                run_commands(
                    self.package, ["list"], exception_handler=FixtureHandler()
                ),
                2,
            )
        self.assertIn("broken_arguments", output.getvalue())
        self.assertNotIn("fixture-secret", output.getvalue())
        self.assertNotIn("Traceback", output.getvalue())

    def test_builtin_commands_are_listed_and_run_beside_discovered_ones(self):
        self.add_command("first", "first")

        async def builtin(args):
            print("builtin ran")
            return 0

        extra = (Command("dev:fixture", "Fixture built-in command", builtin),)
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(
                run_commands(
                    self.package,
                    ["list"],
                    exception_handler=FixtureHandler(),
                    builtin_commands=extra,
                ),
                0,
            )
            self.assertEqual(
                run_commands(
                    self.package,
                    ["dev:fixture"],
                    exception_handler=FixtureHandler(),
                    builtin_commands=extra,
                ),
                0,
            )
        self.assertIn("dev:fixture", output.getvalue())
        self.assertIn("first", output.getvalue())
        self.assertIn("builtin ran", output.getvalue())

    def test_builtin_names_must_not_clash(self):
        self.add_command("first", "first")

        async def builtin(args):
            return 0

        for name in ("first", "list"):
            with (
                self.subTest(name=name),
                redirect_stdout(io.StringIO()),
                redirect_stderr(io.StringIO()) as errors,
            ):
                self.assertNotEqual(
                    run_commands(
                        self.package,
                        ["list"],
                        exception_handler=FixtureHandler(),
                        builtin_commands=(Command(name, "Clashing command", builtin),),
                    ),
                    0,
                )
            self.assertIn(name, errors.getvalue())
