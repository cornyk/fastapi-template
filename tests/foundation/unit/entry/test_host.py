"""Host descriptor: optional scheduling, per-entry handlers and lazy imports."""

import types
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from foundation.entry import host as entry_host
from foundation.entry.cli.command import Command
from foundation.entry.cli.recording import CommandRunEnd, RunStatus
from foundation.entry.host import Entry, Host, create_dev_app
from foundation.entry.schedule.schedule_worker import BaseScheduleWorker
from foundation.entry.worker.base_worker import BaseWorker


def package(name):
    """An empty package for command and worker discovery."""
    module = types.ModuleType(name)
    module.__path__ = []
    return module


async def no_op(args):
    return 0


EXTRA = Command(name="demo:extra", description="Extra", handler=no_op)


async def run_store():
    raise AssertionError("bound per execution")


def make_host(**changes):
    root = Path("/srv/app")
    values = {
        "import_path": "tests.foundation.unit.entry.test_host:HOST",
        "backend_dir": root,
        "runtime_dir": root / "runtime",
        "log_dir": root / "runtime" / "logs",
        "env_file": root / ".env",
        "load_settings": lambda env_file: SimpleNamespace(),
        "exception_handler": lambda entry: SimpleNamespace(entry=entry),
        "app_factory": "tests.foundation.unit.entry.test_host:not_callable",
        "commands": package("host_commands"),
        "workers": package("host_workers"),
        "builtin_commands": (EXTRA,),
    }
    return Host(**(values | changes))


HOST = make_host()
not_callable = 42


class SchedulingTests(unittest.TestCase):
    def test_scheduling_is_off_without_store_and_file(self):
        for changes in ({}, {"run_store": run_store}, {"schedule_file": Path}):
            host = make_host(**changes)
            with self.subTest(changes=changes):
                self.assertEqual(host.all_commands, (EXTRA,))
                self.assertEqual(host.builtin_workers, ())
                with self.assertRaises(RuntimeError):
                    host.schedule_worker()

    def test_scheduling_adds_commands_and_one_scheduler_class(self):
        host = make_host(
            run_store=run_store,
            schedule_file=lambda settings: Path("/srv/app/schedule.cron"),
            cli_name="./run",
        )
        names = [command.name for command in host.all_commands]
        self.assertEqual(
            names,
            ["demo:extra", "schedule:check", "schedule:status", "schedule:runs"],
        )
        (scheduler,) = host.builtin_workers
        self.assertTrue(issubclass(scheduler, BaseScheduleWorker))
        self.assertIs(type(host.schedule_worker()), scheduler)
        self.assertEqual(scheduler.name, "schedule")
        self.assertEqual(
            scheduler.example, "./run worker schedule start|stop|restart|status"
        )
        self.assertEqual(scheduler.cli_path, Path("/srv/app/cli.py"))
        # The scheduler validates against the same command set as the console.
        self.assertEqual(scheduler.builtin_commands, host.all_commands)
        context = SimpleNamespace(settings=SimpleNamespace())
        self.assertEqual(
            host.schedule_worker().schedule_path(context),
            Path("/srv/app/schedule.cron"),
        )


class SchedulerRecordTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.host = make_host(
            run_store=run_store,
            schedule_file=lambda settings: Path("schedule.cron"),
            cli_path=Path("/opt/cli.py"),
        )

    def context(self, store):
        return SimpleNamespace(
            settings=SimpleNamespace(), dependency_overrides={run_store: lambda: store}
        )

    async def test_validate_checks_the_table_after_the_schedule(self):
        store = SimpleNamespace(check_table=AsyncMock())
        worker = self.host.schedule_worker()
        self.assertEqual(worker.cli_path, Path("/opt/cli.py"))
        with patch.object(BaseScheduleWorker, "validate", AsyncMock()) as base:
            await worker.validate(self.context(store))
        base.assert_awaited_once()
        store.check_table.assert_awaited_once_with()

    async def test_record_end_closes_through_the_same_store(self):
        store = SimpleNamespace(finish=AsyncMock(return_value=True))
        end = CommandRunEnd("rid", RunStatus.KILLED, -9, 1, 2)
        await self.host.schedule_worker().record_end(self.context(store), end)
        store.finish.assert_awaited_once_with(end)


class EntryWiringTests(unittest.TestCase):
    def test_cli_main_builds_handlers_and_overrides_per_entry(self):
        seen = []

        def overrides(entry):
            seen.append(entry)
            return {}

        host = make_host(dependency_overrides=overrides)
        with patch.object(entry_host, "run_cli", return_value=0) as run_cli:
            self.assertEqual(entry_host.cli_main(host, ["list"]), 0)
        kwargs = run_cli.call_args.kwargs
        self.assertEqual(kwargs["prog"], "./cli.sh")
        self.assertEqual(kwargs["builtin_commands"], (EXTRA,))
        self.assertEqual(
            kwargs["exception_handler_factory"]("/x.env").entry,
            Entry("cli", Path("/x.env")),
        )
        workers = kwargs["workers"].keywords

        class Delivering(BaseWorker):
            reports_failures_externally = False

        handler = workers["exception_handler_factory"]
        self.assertEqual(
            handler(Delivering, Path("/w.env")).entry,
            Entry("worker", Path("/w.env"), report_externally=False),
        )
        self.assertTrue(handler(None, Path("/w.env")).entry.report_externally)
        workers["dependency_overrides_factory"](Path("/w.env"))
        kwargs["dependency_overrides_factory"](SimpleNamespace(env_file=None))
        self.assertEqual(seen, [Entry("worker", Path("/w.env")), Entry("cli", None)])

    def test_cli_main_serves_the_launcher_and_returns_here_for_each_run(self):
        host = make_host()
        with (
            patch.object(entry_host, "serve_runs", return_value=7) as serve,
            patch.object(entry_host, "run_cli", return_value=3) as run_cli,
        ):
            self.assertEqual(entry_host.cli_main(host, ["--launch-runs", "9"]), 7)
            run_cli.assert_not_called()
            self.assertEqual(serve.call_args.args, (9,))
            # A forked run re-enters the console with its own arguments.
            self.assertEqual(serve.call_args.kwargs["run"](["demo:extra"]), 3)
            run_cli.assert_called_once()

    def test_loading_ahead_skips_a_broken_command_and_opens_nothing(self):
        loaded = []

        def broken(args):
            raise ImportError("missing dependency")

        def configure(parser):
            parser.add_argument("--limit", type=int)

        host = make_host(
            schedule_modules=("json",),
            builtin_commands=(
                Command("demo:broken", "Broken", no_op, bind=broken),
                Command(
                    "demo:works",
                    "Works",
                    no_op,
                    configure=configure,
                    bind=lambda args: loaded.append(args.limit) or {},
                ),
            ),
        )
        with patch("traceback.print_exc") as reported:
            entry_host._load_commands(
                host,
                [["demo:broken"], ["demo:gone"], ["demo:works", "--limit", "5"]],
            )
        self.assertEqual(loaded, [5])
        self.assertEqual(reported.call_count, 2)

    def test_dev_factory_requires_a_host_and_a_callable_app_factory(self):
        with self.assertRaises(TypeError):
            create_dev_app(host="tests.foundation.unit.entry.test_host:not_callable")
        reports = []
        host = replace(
            HOST,
            exception_handler=lambda entry: SimpleNamespace(
                handle_report=lambda error, boundary: reports.append(
                    (type(error), boundary)
                )
            ),
        )
        with (
            patch.object(entry_host, "_import", side_effect=[host, not_callable]),
            patch.object(entry_host, "configure_entry", return_value=object()),
            self.assertRaises(SystemExit),
        ):
            create_dev_app(host=HOST.import_path)
        self.assertEqual(reports, [(TypeError, "api_startup")])

    def test_import_paths_need_module_and_attribute(self):
        with self.assertRaises(ValueError):
            entry_host._import("no_attribute")


if __name__ == "__main__":
    unittest.main()
