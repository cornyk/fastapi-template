"""Real subprocess checks for graceful shutdown and process ownership."""

import fcntl
import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import ANY, patch

import api
from foundation.core.config.settings import ConfigurationError
from foundation.entry.process import APIProcess, ProcessError
from src.bootstrap.settings import load_project_settings
from tests.support import QUEUE_ENV, isolated_logging, settings

CHILD = """
import signal
import sys
import time
from pathlib import Path
from unittest.mock import patch
from foundation.entry.process import APIProcess
root = Path(sys.argv[1])
if sys.argv[2] == 'portable':
    original_read = Path.read_text
    def read_text(path, *args, **kwargs):
        if str(path).startswith('/proc/'):
            raise AssertionError('Linux procfs must not be required')
        return original_read(path, *args, **kwargs)
    Path.read_text = read_text
    for name in ('pidfd_open',):
        patch('os.' + name, side_effect=AssertionError('Linux-only API'), create=True).start()
stopping = False
def stop(*args):
    global stopping
    stopping = True
signal.signal(signal.SIGTERM, stop)
p = APIProcess(root)
with p.control():
    context = p.running('dev', root / '.env', 2)
    context.__enter__()
print('ready', flush=True)
while not stopping:
    time.sleep(0.01)
time.sleep(0.1)
(root / 'cleanup').write_text('complete')
context.__exit__(None, None, None)
"""
from foundation.entry import host as entry_host


class ProcessTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.process = APIProcess(self.root)

    def launch(self, *, portable=False):
        child = subprocess.Popen(
            [
                sys.executable,
                "-c",
                CHILD,
                str(self.root),
                "portable" if portable else "native",
            ],
            stdout=subprocess.PIPE,
            text=True,
        )

        def cleanup():
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=5)
            child.stdout.close()

        self.addCleanup(cleanup)
        self.assertEqual(child.stdout.readline().strip(), "ready")
        return child

    def test_process_control_without_linux_procfs_or_pidfds(self):
        child = self.launch(portable=True)
        with (
            self.process.control(),
            patch.object(
                os,
                "pidfd_open",
                side_effect=AssertionError("Linux-only API"),
                create=True,
            ),
            patch.object(
                signal,
                "pidfd_send_signal",
                side_effect=AssertionError("Linux-only API"),
                create=True,
            ),
        ):
            self.process.stop()
        self.assertEqual(child.wait(timeout=2), 0)
        self.assertEqual((self.root / "cleanup").read_text(), "complete")

    def test_stop_waits_for_cleanup_and_removes_pid(self):
        child = self.launch()
        snapshot = self.process.status()
        self.assertEqual(snapshot.status, "running")
        self.assertEqual(snapshot.state["pid"], child.pid)
        with self.process.control():
            state = self.process.stop()
        self.assertEqual(state["mode"], "dev")
        self.assertEqual(child.wait(timeout=2), 0)
        self.assertEqual((self.root / "cleanup").read_text(), "complete")
        self.assertFalse(self.process.state_path.exists())
        self.assertEqual(self.process.status().status, "stopped")

    def test_duplicate_start_is_rejected(self):
        self.launch()
        with (
            self.process.control(),
            self.assertRaises(ProcessError),
            self.process.running("start", ".env", 2),
        ):
            self.fail("duplicate API started")

    def test_identity_mismatch_never_signals_process(self):
        child = self.launch()
        state = json.loads(self.process.state_path.read_text())
        state["identity"] = "stale"
        self.process.state_path.write_text(json.dumps(state))
        with (
            self.process.control(),
            patch("os.kill") as send,
            self.assertRaises(ProcessError),
        ):
            self.process.stop()
        send.assert_not_called()
        self.assertIsNone(child.poll())

    def test_stale_pid_is_removed_without_signalling(self):
        self.process.state_path.write_text('{"pid": 1}')
        with self.process.control(), patch("os.kill") as send:
            self.assertIsNone(self.process.stop())
        send.assert_not_called()
        self.assertFalse(self.process.state_path.exists())

    def test_stop_timeout_does_not_force_kill(self):
        child = self.launch()
        state = json.loads(self.process.state_path.read_text())
        # A well-formed but stale token must not stop the current supervisor.
        state["identity"] = "0" * 32
        self.process.state_path.write_text(json.dumps(state))
        with (
            self.process.control(),
            patch("os.kill") as send,
            patch("foundation.entry.process.time.monotonic", side_effect=[0, 100]),
            self.assertRaisesRegex(ProcessError, "timed out"),
        ):
            self.process.stop()
        send.assert_not_called()
        self.assertIsNone(child.poll())

    def test_invalid_metadata_never_requests_shutdown(self):
        child = self.launch()
        original = json.loads(self.process.state_path.read_text())
        for field, value in (
            ("pid", True),
            ("timeout", -1),
            ("timeout", "30"),
            ("mode", "other"),
        ):
            with self.subTest(field=field, value=value):
                self.process.state_path.write_text(
                    json.dumps(original | {field: value})
                )
                with self.process.control(), self.assertRaises(ProcessError):
                    self.process.stop()
                self.assertIsNone(child.poll())
        self.process.state_path.write_text(json.dumps(original))
        with self.process.control():
            self.process.stop()
        self.assertEqual(child.wait(timeout=2), 0)

    def test_running_failure_cleans_control_channel_and_state(self):
        with self.process.control():
            with (
                self.assertRaisesRegex(RuntimeError, "startup failed"),
                self.process.running("dev", ".env", 2),
            ):
                raise RuntimeError("startup failed")
            self.assertFalse(self.process.state_path.exists())
            self.assertFalse(self.process.channel_path.exists())
            with self.process.running("dev", ".env", 2):
                self.assertTrue(self.process.channel_path.is_fifo())

    def test_stop_refuses_regular_file_as_control_channel(self):
        child = self.launch()
        self.process.channel_path.unlink()
        self.process.channel_path.write_text("keep this content")
        with self.process.control(), self.assertRaisesRegex(ProcessError, "not a FIFO"):
            self.process.stop()
        self.assertEqual(self.process.channel_path.read_text(), "keep this content")
        self.assertIsNone(child.poll())

    def test_stop_cannot_succeed_while_only_an_inherited_worker_holds_lease(self):
        # Transfer the real flock descriptor to a child, then close the parent's
        # copy. This isolates orphan-worker ownership from Gunicorn's own joining.
        with (self.root / "api.lock").open("a") as lease:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            child = subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    (
                        "import os, sys; print('ready', flush=True); "
                        "os.read(0, 1); os.close(int(sys.argv[1]))"
                    ),
                    str(lease.fileno()),
                ],
                pass_fds=(lease.fileno(),),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )

            def cleanup():
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=3)
                child.stdin.close()
                child.stdout.close()

            self.addCleanup(cleanup)
            self.assertEqual(child.stdout.readline().strip(), "ready")

        self.process.state_path.write_text(
            json.dumps(
                {
                    "pid": 12345,
                    "identity": "a" * 32,
                    "mode": "dev",
                    "env_file": ".env",
                    "timeout": 1,
                }
            )
        )
        os.mkfifo(self.process.channel_path, mode=0o600)
        reader = os.open(self.process.channel_path, os.O_RDONLY | os.O_NONBLOCK)
        try:
            with (
                self.process.control(),
                patch("foundation.entry.process.time.monotonic", side_effect=[0, 100]),
                self.assertRaisesRegex(ProcessError, "timed out"),
            ):
                self.process.stop()
            self.assertIsNone(child.poll())
            child.communicate("x", timeout=3)
            self.assertEqual(child.returncode, 0)
            with self.process.control():
                self.assertIsNone(self.process.stop())
        finally:
            os.close(reader)

    def test_stop_does_not_require_service_configuration(self):

        with (
            patch(
                "foundation.entry.server.runner.APIProcess", return_value=self.process
            ),
            patch.object(entry_host, "configure_entry") as configure,
        ):
            self.assertEqual(api.main(["stop"]), 0)
        configure.assert_not_called()

    def test_restart_rejects_invalid_project_extension_before_stop(self):
        # 回归：S3 等项目配置段须随配置加载校验，不能等新进程生命周期才发现。
        env_file = self.root / "restart.env"
        # 业务队列等基础配置完整，只让 S3 扩展段不完整。
        env_file.write_text(
            "".join(f"{key}={value}\n" for key, value in QUEUE_ENV.items())
            + "S3_DEFAULT_BUCKET=media-fixture\n"
        )
        state = {
            "pid": os.getpid(),
            "identity": "a" * 32,
            "env_file": str(env_file),
            "mode": "start",
            "timeout": 30,
        }
        self.process.state_path.write_text(json.dumps(state))
        with (
            isolated_logging(),
            patch(
                "foundation.entry.server.runner.APIProcess", return_value=self.process
            ),
            patch.object(self.process, "stop") as stop,
            patch.object(entry_host, "run_production") as serve,
            redirect_stdout(io.StringIO()),
            self.assertLogs("app", level="ERROR") as logs,
        ):
            self.assertNotEqual(api.main(["restart"]), 0)
        stop.assert_not_called()
        serve.assert_not_called()
        self.assertIn("error_type=ConfigurationError", "\n".join(logs.output))
        with self.assertRaises(ConfigurationError) as caught:
            load_project_settings(env_file)
        self.assertIn("S3_DEFAULT_ENDPOINT", str(caught.exception))
        self.assertNotIn("media-fixture", str(caught.exception))

    def test_restart_preserves_mode_and_validates_before_stop(self):

        state = {
            "pid": os.getpid(),
            "identity": "a" * 32,
            "env_file": str(self.root / ".env"),
            "mode": "dev",
            "timeout": 30,
        }
        self.process.state_path.write_text(json.dumps(state))
        events = []

        with (
            patch(
                "foundation.entry.server.runner.APIProcess", return_value=self.process
            ),
            patch.object(
                entry_host,
                "configure_entry",
                side_effect=lambda host, env_file, **kwargs: (
                    events.append("configure") or settings()
                ),
            ) as configure,
            patch.object(
                self.process, "stop", side_effect=lambda: events.append("stop") or state
            ),
            patch.object(
                entry_host,
                "run_development",
                side_effect=lambda host, config, **kwargs: events.append("dev"),
            ),
        ):
            self.assertEqual(api.main(["restart"]), 0)
        self.assertEqual(events, ["configure", "stop", "dev"])
        configure.assert_called_once_with(
            ANY, state["env_file"], kind="api", dev_console=True
        )


if __name__ == "__main__":
    unittest.main()
