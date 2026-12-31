"""Real Unix worker processes; no queue, database, Redis or HTTP services needed."""

import fcntl
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from tests.support import BACKEND

WORKER_SOURCE = """
import asyncio
import os
from contextlib import asynccontextmanager
from foundation.core.config.settings import ConfigurationError
from foundation.entry.worker.base_worker import BaseWorker

class SampleWorker(BaseWorker):
    name = "sample"
    description = "Test resident work"
    interval_seconds = 0

    async def validate(self, context):
        self.root = context.env_file.parent
        if (self.root / "invalid").exists():
            raise ConfigurationError("Fixture configuration rejected")
        if (self.root / "idle").exists():
            self.interval_seconds = 3600

    def record(self, event):
        with (self.root / "events").open("a") as stream:
            stream.write(f"{os.getpid()} {event}\\n")

    @asynccontextmanager
    async def lifespan(self, context):
        self.record("open")
        try:
            yield
        finally:
            self.record("close")

    async def run_once(self, context):
        self.record("begin")
        if self.interval_seconds == 3600:
            asyncio.get_running_loop().call_later(0.05, self.record, "idle_ready")
            return
        async with asyncio.timeout(10):
            while not (self.root / "release").exists():
                await asyncio.sleep(0.02)
        self.record("finished")
        await asyncio.sleep(0.05)
"""

ENTRY_SOURCE = """
import sys
from pathlib import Path
import fixture_workers
from foundation.core.config.settings import Settings
from foundation.core.exceptions.exception_handler import BaseExceptionHandler
from foundation.entry.worker.application import run_workers

class Handler(BaseExceptionHandler):
    def report(self, error, **kwargs):
        print(type(error).__name__, flush=True)
    def render(self, error, **kwargs):
        raise AssertionError("No HTTP")

async def settings(path):
    return Settings.from_mapping({"WORKER_GRACEFUL_TIMEOUT_SECONDS": "2"})

root = Path(__file__).parent
raise SystemExit(run_workers(fixture_workers, sys.argv[1:], env_file=root / "fixture.env", runtime_dir=root / "runtime", settings_factory=settings, exception_handler_factory=lambda *args: Handler()))
"""


class ResidentProcessIntegrationTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        package = self.root / "fixture_workers"
        package.mkdir()
        (package / "__init__.py").touch()
        (package / "sample_worker.py").write_text(WORKER_SOURCE)
        (self.root / "entry.py").write_text(ENTRY_SOURCE)
        self.env = {
            "PATH": os.environ["PATH"],
            "PYTHONPATH": str(BACKEND),
            "PYTHONDONTWRITEBYTECODE": "1",
        }

    def command(self, action):
        return [sys.executable, str(self.root / "entry.py"), "sample", action]

    def launch(self, action="start"):
        output = (self.root / f"{action}.output").open("a+")
        child = subprocess.Popen(
            self.command(action),
            cwd=self.root,
            env=self.env,
            stdout=output,
            stderr=subprocess.STDOUT,
        )

        def cleanup():
            (self.root / "release").touch()
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=5)
            output.close()

        self.addCleanup(cleanup)
        return child

    def events(self):
        path = self.root / "events"
        return path.read_text().splitlines() if path.exists() else []

    def wait_until(self, predicate):
        deadline = time.monotonic() + 8
        while not predicate():
            if time.monotonic() >= deadline:
                self.fail(f"Worker condition timed out: {self.events()}")
            time.sleep(0.02)

    def control_busy(self):
        with (self.root / "runtime/worker.sample.control.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return False
            except BlockingIOError:
                return True

    def run_control(self, action):
        return subprocess.run(
            self.command(action),
            cwd=self.root,
            env=self.env,
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )

    def test_stop_drains_active_work_before_releasing_ownership(self):
        child = self.launch()
        self.wait_until(lambda: f"{child.pid} begin" in self.events())
        duplicate = self.run_control("start")
        self.assertEqual(duplicate.returncode, 1, duplicate.stdout)
        self.assertIn("already running", duplicate.stdout)
        stopper = self.launch("stop")
        self.wait_until(self.control_busy)
        self.assertIsNone(stopper.poll())
        snapshot = self.run_control("status")
        self.assertEqual(snapshot.returncode, 1, snapshot.stdout + snapshot.stderr)
        self.assertIn("Worker sample: unknown", snapshot.stdout)
        self.assertNotIn(f"{child.pid} close", self.events())
        (self.root / "release").touch()
        self.assertEqual(stopper.wait(timeout=15), 0)
        self.assertEqual(child.wait(timeout=5), 0)
        events = self.events()
        self.assertLess(
            events.index(f"{child.pid} finished"), events.index(f"{child.pid} close")
        )
        self.assertFalse((self.root / "runtime/worker.sample.pid").exists())

    def test_status_tracks_owner_without_discovery_or_mutating_runtime(self):
        before = self.run_control("status")
        self.assertEqual(before.returncode, 3, before.stdout + before.stderr)
        self.assertFalse((self.root / "runtime").exists())
        child = self.launch()
        self.wait_until(lambda: f"{child.pid} begin" in self.events())
        (self.root / "fixture_workers/broken_worker.py").write_text(
            "raise RuntimeError('broken deployment')\n"
        )
        state = self.root / "runtime/worker.sample.pid"
        saved = state.read_bytes()
        result = self.run_control("status")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Worker sample: running", result.stdout)
        self.assertIn(f"PID: {child.pid}", result.stdout)
        self.assertEqual(state.read_bytes(), saved)
        self.assertIsNone(child.poll())
        (self.root / "release").touch()
        self.assertEqual(self.run_control("stop").returncode, 0)
        self.assertEqual(child.wait(timeout=5), 0)
        after = self.run_control("status")
        self.assertEqual(after.returncode, 3, after.stdout + after.stderr)
        self.assertIn("Worker sample: stopped", after.stdout)

    def test_sigterm_wakes_an_idle_worker_without_waiting_for_poll_interval(self):
        (self.root / "idle").touch()
        child = self.launch()
        self.wait_until(lambda: f"{child.pid} idle_ready" in self.events())
        child.send_signal(signal.SIGTERM)
        self.assertEqual(child.wait(timeout=2), 0)
        self.assertIn(f"{child.pid} close", self.events())

    def test_stop_does_not_import_broken_worker_definitions(self):
        child = self.launch()
        self.wait_until(lambda: f"{child.pid} begin" in self.events())
        (self.root / "fixture_workers/broken_worker.py").write_text(
            "raise RuntimeError('broken deployment')\n"
        )
        (self.root / "release").touch()
        result = self.run_control("stop")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(child.wait(timeout=5), 0)
        self.assertIn(f"{child.pid} close", self.events())

    def test_restart_validates_then_closes_old_owner_before_opening_new_owner(self):
        child = self.launch()
        self.wait_until(lambda: f"{child.pid} begin" in self.events())
        (self.root / "invalid").touch()
        rejected = self.run_control("restart")
        self.assertEqual(rejected.returncode, 2, rejected.stdout + rejected.stderr)
        self.assertIsNone(child.poll())
        self.assertNotIn(f"{child.pid} close", self.events())
        (self.root / "invalid").unlink()
        replacement = self.launch("restart")
        (self.root / "release").touch()
        self.wait_until(lambda: f"{replacement.pid} open" in self.events())
        self.assertEqual(child.wait(timeout=5), 0)
        events = self.events()
        self.assertLess(
            events.index(f"{child.pid} close"), events.index(f"{replacement.pid} open")
        )
        state = json.loads((self.root / "runtime/worker.sample.pid").read_text())
        self.assertEqual(state["pid"], replacement.pid)
        replacement.send_signal(signal.SIGTERM)
        self.assertEqual(replacement.wait(timeout=5), 0)
        self.assertIn(f"{replacement.pid} close", self.events())
