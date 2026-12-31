"""Named resident entry points and framework-owned graceful draining."""

import asyncio
import importlib
import io
import sys
import tempfile
import unittest
from contextlib import asynccontextmanager, redirect_stdout
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import Depends

import cli
from foundation.core.resources.scope import HostResource
from foundation.entry import host as entry_host
from foundation.entry.process import ManagedProcess
from foundation.entry.worker.application import run_workers
from foundation.entry.worker.base_worker import BaseWorker, WorkerContext, serve_worker
from foundation.entry.worker.discovery import WorkerDiscoveryError, discover_workers
from src.bootstrap.settings import create_exception_handler
from tests.support import patched_host, settings


class ResidentEntryTests(unittest.TestCase):
    def test_stop_bypasses_discovery_for_every_environment_option_position(self):
        for args in (
            ["--env-file", "fixture.env", "alarm", "stop"],
            ["alarm", "--env-file", "fixture.env", "stop"],
            ["alarm", "stop", "--env-file", "fixture.env"],
        ):
            with (
                self.subTest(args=args),
                tempfile.TemporaryDirectory() as directory,
                patched_host(runtime_dir=Path(directory)),
                patch(
                    "foundation.entry.worker.discovery.discover_workers",
                    side_effect=WorkerDiscoveryError("broken module"),
                ),
                patch(
                    "foundation.entry.cli.discovery.discover_commands",
                    side_effect=AssertionError("commands must not be discovered"),
                ),
            ):
                self.assertEqual(cli.main(["worker", *args]), 0)

    def test_removed_flags_are_rejected(self):
        for args in (["--tube", "alarm"], ["--list"], ["alarm"], ["alarm", "--once"]):
            with self.subTest(args=args), self.assertRaises(SystemExit) as error:
                cli.main(["worker", *args])
            self.assertEqual(error.exception.code, 2)

    def test_stop_needs_no_environment_or_external_connections(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patched_host(runtime_dir=Path(directory)),
            patch.object(
                entry_host, "configure_entry", side_effect=AssertionError("config")
            ),
        ):
            self.assertEqual(cli.main(["worker", "alarm", "stop"]), 0)

    def test_list_is_default_and_does_not_load_configuration(self):
        for args in ([], ["list"]):
            output = io.StringIO()
            with (
                patch.object(
                    entry_host, "configure_entry", side_effect=AssertionError("config")
                ),
                redirect_stdout(output),
            ):
                self.assertEqual(cli.main(["worker", *args]), 0)
            self.assertIn("Available workers:", output.getvalue())
            self.assertRegex(
                output.getvalue(), r"(?m)^    alarm\s+Deliver system alarms"
            )
            self.assertIn(
                "  ./cli.sh worker <name> start|stop|restart|status",
                output.getvalue(),
            )

    def test_host_overrides_own_resources_until_drained_before_lock_release(self):
        events = []

        async def resource():
            raise AssertionError("Host binding missing")

        class FixtureWorker(BaseWorker):
            name = "fixture"
            description = "Host resource fixture"

            async def validate(self, context):
                events.append("validate")

            async def run_once(self, context, value=Depends(resource)):
                events.append(("run", value))
                raise ValueError("Stop fixture")

        with tempfile.TemporaryDirectory() as directory:
            process = ManagedProcess(
                directory, name="worker.fixture", label="Worker fixture"
            )

            @asynccontextmanager
            async def open_resource(runtime):
                events.append("open")
                try:
                    yield "host-resource"
                finally:
                    # 资源先于运行锁释放，替换进程不会与仍在关闭的资源重叠。
                    events.append(("close", process.status().status))

            package = ModuleType("fixture_workers")
            with (
                patch(
                    "foundation.entry.worker.discovery.discover_workers",
                    return_value={"fixture": FixtureWorker},
                ),
                patch("foundation.http.errors.log_exception"),
                redirect_stdout(io.StringIO()),
            ):
                status = run_workers(
                    package,
                    ["fixture", "start"],
                    env_file=Path(directory, "fixture.env"),
                    runtime_dir=directory,
                    settings_factory=AsyncMock(return_value=settings()),
                    exception_handler_factory=lambda *args: create_exception_handler(
                        log_dir=directory
                    ),
                    load_resources=lambda: (HostResource(resource, open_resource),),
                )
            self.assertEqual(status, 1)
            self.assertEqual(process.status().status, "stopped")
        self.assertEqual(
            events,
            ["open", "validate", ("run", "host-resource"), ("close", "running")],
        )

    def test_process_names_have_independent_locks(self):
        with tempfile.TemporaryDirectory() as directory:
            alarm = ManagedProcess(directory, name="worker.alarm", label="Worker alarm")
            other = ManagedProcess(directory, name="worker.other", label="Worker other")
            with alarm.control(), other.control():
                self.assertNotEqual(alarm.state_path, other.state_path)


class ResidentLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_lifespan_cannot_suppress_or_replace_cancellation(self):
        class BrokenCleanupWorker(BaseWorker):
            name = "broken"
            description = "Cleanup fixture"

            def __init__(self, error, suppress):
                self.error = error
                self.suppress = suppress

            @asynccontextmanager
            async def lifespan(self, context):
                try:
                    yield
                except asyncio.CancelledError:
                    if not self.suppress:
                        raise RuntimeError("cleanup failed") from None

            async def run_once(self, context):
                raise self.error

        for suppress in (False, True):
            original = asyncio.CancelledError("cancelled work")
            with self.subTest(suppress=suppress):
                with self.assertRaises(asyncio.CancelledError) as caught:
                    await serve_worker(
                        BrokenCleanupWorker(original, suppress),
                        WorkerContext(
                            settings(),
                            Path("fixture.env"),
                            create_exception_handler(),
                            SimpleNamespace(),
                        ),
                        asyncio.Event(),
                    )
                self.assertIs(caught.exception, original)
                if not suppress:
                    self.assertIn(
                        "RuntimeError: cleanup failed",
                        "\n".join(caught.exception.__notes__),
                    )

    async def test_external_cancellation_closes_lifespan_and_propagates(self):
        entered = asyncio.Event()
        closed = asyncio.Event()

        class CancellableWorker(BaseWorker):
            name = "cancellable"
            description = "Cancellation fixture"

            @asynccontextmanager
            async def lifespan(self, context):
                try:
                    yield
                finally:
                    closed.set()

            async def run_once(self, context):
                entered.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(
            serve_worker(
                CancellableWorker(),
                WorkerContext(
                    settings(),
                    Path("fixture.env"),
                    create_exception_handler(),
                    SimpleNamespace(),
                ),
                asyncio.Event(),
            )
        )
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(closed.is_set())

    async def test_dependency_cleanup_precedes_lifespan_cleanup_on_failure(self):
        events = []

        async def resource():
            events.append("dependency_open")
            try:
                yield "value"
            finally:
                events.append("dependency_close")

        class FailedWorker(BaseWorker):
            name = "failed"
            description = "Fail during a unit of work"

            @asynccontextmanager
            async def lifespan(self, context):
                try:
                    yield
                finally:
                    events.append("lifespan_close")

            async def run_once(self, context, value: str = Depends(resource)):
                self.received = value
                raise ValueError("fixture")

        instance = FailedWorker()
        with self.assertRaisesRegex(ValueError, "fixture"):
            await serve_worker(
                instance,
                WorkerContext(
                    settings(),
                    Path("fixture.env"),
                    create_exception_handler(),
                    SimpleNamespace(),
                ),
                asyncio.Event(),
            )
        self.assertEqual(instance.received, "value")
        self.assertEqual(
            events, ["dependency_open", "dependency_close", "lifespan_close"]
        )

    async def test_stop_drains_current_iteration_before_closing_without_next_iteration(
        self,
    ):
        entered = asyncio.Event()
        release = asyncio.Event()
        stop = asyncio.Event()
        events = []
        loops = []

        class SampleWorker(BaseWorker):
            name = "sample"
            description = "Sample resident task"

            @asynccontextmanager
            async def lifespan(self, context):
                loops.append(asyncio.get_running_loop())
                events.append("open")
                try:
                    yield
                finally:
                    loops.append(asyncio.get_running_loop())
                    events.append("close")

            async def run_once(self, context):
                loops.append(asyncio.get_running_loop())
                events.append("started")
                entered.set()
                await release.wait()
                events.append("finished")

        context = WorkerContext(
            settings(),
            Path("fixture.env"),
            create_exception_handler(),
            SimpleNamespace(),
        )
        task = asyncio.create_task(serve_worker(SampleWorker(), context, stop))
        await asyncio.wait_for(entered.wait(), 1)
        stop.set()
        await asyncio.sleep(0)
        self.assertFalse(task.done())
        self.assertEqual(events, ["open", "started"])
        release.set()
        await asyncio.wait_for(task, 1)
        self.assertEqual(events, ["open", "started", "finished", "close"])
        self.assertTrue(all(loop is loops[0] for loop in loops))

    async def test_stop_interrupts_idle_delay(self):
        stop = asyncio.Event()

        class IdleWorker(BaseWorker):
            name = "idle"
            description = "Idle task"
            interval_seconds = 3600

            async def run_once(self, context):
                stop.set()

        await asyncio.wait_for(
            serve_worker(
                IdleWorker(),
                WorkerContext(
                    settings(),
                    Path("fixture.env"),
                    create_exception_handler(),
                    SimpleNamespace(),
                ),
                stop,
            ),
            1,
        )


class WorkerDiscoveryTests(unittest.TestCase):
    def test_discovers_only_named_modules_and_rejects_duplicate_names(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "fixture_workers"
            package.mkdir()
            (package / "__init__.py").touch()
            (package / "ignored.py").write_text(
                "raise AssertionError('Must not import')\n"
            )
            (package / "sample_worker.py").write_text(
                "from foundation.entry.worker.base_worker import BaseWorker\n"
                "class SampleWorker(BaseWorker):\n"
                "    name = 'sample'\n"
                "    description = 'Sample worker'\n"
                "    async def run_once(self, context): pass\n"
            )
            with patch.object(sys, "path", [directory, *sys.path]):
                try:
                    module = importlib.import_module("fixture_workers")
                    self.assertEqual(list(discover_workers(module)), ["sample"])
                    (package / "duplicate_worker.py").write_text(
                        "from fixture_workers.sample_worker import SampleWorker\n"
                        "class DuplicateWorker(SampleWorker): pass\n"
                    )
                    importlib.invalidate_caches()
                    with self.assertRaisesRegex(
                        WorkerDiscoveryError, "Duplicate worker"
                    ):
                        discover_workers(module)
                finally:
                    for name in list(sys.modules):
                        if name == "fixture_workers" or name.startswith(
                            "fixture_workers."
                        ):
                            del sys.modules[name]

    def test_rejects_reserved_names_sync_handlers_and_unbounded_poll_intervals(self):
        class SampleWorker(BaseWorker):
            name = "sample"
            description = "Sample worker"

            async def run_once(self, context):
                pass

        module = ModuleType("fixture_declaration")
        SampleWorker.__module__ = module.__name__
        module.SampleWorker = SampleWorker
        for attribute, value in (
            ("name", "list"),
            ("name", "bad-name"),
            ("interval_seconds", float("inf")),
            ("interval_seconds", True),
            ("interval_seconds", 10**400),
            ("concurrency", 0),
            ("concurrency", True),
            ("concurrency", 2.0),
            ("description", None),
            ("run_once", lambda *_: None),
        ):
            with (
                self.subTest(attribute=attribute),
                patch.object(SampleWorker, attribute, value),
                self.assertRaises(WorkerDiscoveryError),
            ):
                discover_workers(module)
