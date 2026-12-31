"""Exercise dev reload and process control in a disposable backend with fake resources."""

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from tests.support import BACKEND, ENV

RUNTIME = """
import os
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

@asynccontextmanager
async def open_runtime(settings, factories=None, *, required=()):
    try:
        # Host resources borrow settings from the runtime.
        yield SimpleNamespace(
            marker=settings.app_env,
            settings=settings,
            get=lambda provider, name="default": None,
        )
    finally:
        path = Path(__file__).resolve().parents[3] / 'runtime' / 'cleaned'
        with path.open('a') as stream:
            stream.write(str(os.getpid()) + '\\n')
"""

ROUTES = """
import logging
import os
from fastapi import Request
from foundation.http.routing.controller import BaseController, route
from probe_code import VERSION

class ReloadProbeController(BaseController):
    prefix = '/probe'

    @staticmethod
    @route('GET', '/reload-probe', public=True)
    async def probe(request: Request):
        logging.getLogger('sql').info('SELECT reload_probe')
        return {'version': VERSION, 'pid': os.getpid(), 'marker': request.app.state.resource_scope.runtime.marker}
"""


class DevReloadTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(directory)
        self.backend = self.root / "backend"
        self.backend.mkdir()
        for name in ("foundation", "src"):
            shutil.copytree(
                BACKEND / name,
                self.backend / name,
                ignore=shutil.ignore_patterns("__pycache__"),
            )
        shutil.copyfile(BACKEND / "api.py", self.backend / "api.py")
        # Keep the real runtime types for controller injection and stub resource
        # startup so this process test can run without external services.
        runtime_module = self.backend / "foundation/core/resources/runtime.py"
        runtime_module.write_text(runtime_module.read_text() + RUNTIME)
        (self.backend / "src/controllers/reload_probe_controller.py").write_text(ROUTES)
        self.source = self.backend / "probe_code.py"
        self.source.write_text("VERSION = 'first'\n")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.port = sock.getsockname()[1]
        self.env_file = self.root / "selected.env"
        values = ENV | {
            "API_HOST": "127.0.0.1",
            "API_PORT": str(self.port),
            "APP_ENV": "test",
            "API_GRACEFUL_TIMEOUT_SECONDS": "2",
        }
        self.env_file.write_text(
            "\n".join(f"{key}={value}" for key, value in values.items())
        )
        self.environment = {"PATH": os.environ["PATH"], "PYTHONDONTWRITEBYTECODE": "1"}
        self.output = self.enterContext((self.root / "console.txt").open("w+"))
        self.children = []
        self.addCleanup(self.cleanup_processes)

    def launch(self, mode):
        child = subprocess.Popen(
            [
                sys.executable,
                "-B",
                str(self.backend / "api.py"),
                "--env-file",
                str(self.env_file),
                mode,
            ],
            cwd=self.root,
            env=self.environment,
            stdout=self.output,
            stderr=self.output,
            start_new_session=True,
        )
        self.children.append(child)
        return child

    def cleanup_processes(self):
        for child in self.children:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    # Kill only the disposable process group owned by this test.

                    os.killpg(child.pid, signal.SIGKILL)
                    child.wait(timeout=3)

    # 副本没有字节码缓存，每次启动都要重新编译全部源码，约需 12～14 秒。
    def wait_for(self, predicate, message, timeout=60):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            result = predicate()
            if result:
                return result
            time.sleep(0.05)
        self.fail(message + "\n" + (self.root / "console.txt").read_text())

    def response(self, version):
        try:
            with urlopen(
                f"http://127.0.0.1:{self.port}/probe/reload-probe", timeout=0.3
            ) as result:
                data = json.load(result)
                return data if data["version"] == version else None
        except (URLError, TimeoutError, ConnectionError):
            return None

    def state(self):
        return json.loads((self.backend / "runtime/api.pid").read_text())

    def cleaned(self, pid):
        path = self.backend / "runtime/cleaned"
        return path.exists() and str(pid) in path.read_text().splitlines()

    def test_production_stop_waits_for_forked_workers(self):
        with self.env_file.open("a") as stream:
            stream.write("\nAPI_WORKERS=2\n")
        parent = self.launch("start")
        served = self.wait_for(
            lambda: self.response("first"), "production did not start"
        )
        self.assertNotEqual(served["pid"], parent.pid)
        self.assertEqual(self.state()["pid"], parent.pid)
        stopped = self.launch("stop")
        self.assertEqual(stopped.wait(timeout=10), 0)
        self.assertEqual(parent.wait(timeout=10), 0)
        self.assertTrue(self.cleaned(served["pid"]))
        with self.assertRaises(ProcessLookupError):
            os.kill(served["pid"], 0)
        self.assertFalse((self.backend / "runtime/api.pid").exists())
        self.assertFalse((self.backend / "runtime/api.stop").exists())

    def test_changes_reload_child_and_restart_and_stop_keep_process_ownership(self):
        parent = self.launch("dev")
        first = self.wait_for(lambda: self.response("first"), "dev did not start")
        self.assertEqual(first["marker"], "test")
        self.assertEqual(self.state()["pid"], parent.pid)
        self.source.write_text("VERSION = 'second'\n")
        second = self.wait_for(
            lambda: self.response("second"), "code change did not reload"
        )
        self.assertNotEqual(first["pid"], second["pid"])
        self.assertEqual(self.state()["pid"], parent.pid)
        self.assertTrue(self.cleaned(first["pid"]))
        with self.assertRaises(ProcessLookupError):
            os.kill(first["pid"], 0)

        self.source.write_text("VERSION = (\n")
        self.wait_for(
            lambda: "SyntaxError" in (self.root / "console.txt").read_text(),
            "syntax error was not reported",
        )
        self.assertIsNone(parent.poll())

        def error_text():
            paths = list((self.backend / "runtime/logs").glob("error_*.log"))
            return paths[0].read_text() if paths else ""

        self.wait_for(
            lambda: "SyntaxError" in error_text(),
            "startup error was not drained to disk",
        )
        errors = error_text()
        self.assertIn("SyntaxError", errors)
        self.source.write_text("VERSION = 'recovered'\n")
        recovered = self.wait_for(
            lambda: self.response("recovered"), "syntax repair did not reload"
        )

        replacement = self.launch("restart")
        self.wait_for(
            lambda: parent.poll() is not None, "restart did not stop old supervisor"
        )
        current = self.wait_for(
            lambda: (
                data
                if (data := self.response("recovered"))
                and data["pid"] != recovered["pid"]
                else None
            ),
            "restart did not serve a new child",
        )
        self.assertEqual(self.state()["pid"], replacement.pid)
        self.assertEqual(self.state()["mode"], "dev")
        self.assertTrue(self.cleaned(recovered["pid"]))
        self.source.write_text("VERSION = 'after-restart'\n")
        final = self.wait_for(
            lambda: self.response("after-restart"), "restart lost reload mode"
        )
        self.assertTrue(self.cleaned(current["pid"]))
        stopped = self.launch("stop")
        self.assertEqual(stopped.wait(timeout=10), 0)
        self.assertEqual(replacement.wait(timeout=10), 0)
        self.assertTrue(self.cleaned(final["pid"]))
        with self.assertRaises(ProcessLookupError):
            os.kill(final["pid"], 0)
        self.assertFalse((self.backend / "runtime/api.pid").exists())
        console = (self.root / "console.txt").read_text()
        self.assertIn("SELECT reload_probe", console)
        self.assertNotIn('URL:"/probe/reload-probe"', console)
        self.assertIn("Application startup complete", console)
        self.assertIn(f"http://127.0.0.1:{self.port}", console)
        self.assertNotIn("[REDACTED", console)
        logs = self.backend / "runtime/logs"
        self.assertIn("Reloading", next(logs.glob("server_[0-9]*.log")).read_text())
        self.assertFalse((logs / "server.log").exists())
        self.assertIn("/reload-probe", next(logs.glob("access_*.log")).read_text())
