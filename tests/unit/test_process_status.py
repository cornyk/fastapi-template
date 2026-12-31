"""Read-only process snapshots and offline API/worker status entry points."""

import io
import os
import tempfile
import unittest
from contextlib import ExitStack, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

import api
import cli
from foundation.entry import host as entry_host
from foundation.entry.process import APIProcess, ManagedProcess
from src.exceptions.exception_handler import ExceptionHandler
from tests.support import patched_host


class ProcessStatusTests(unittest.TestCase):
    def setUp(self):
        self.resources = ExitStack()
        self.addCleanup(self.resources.close)
        self.root = Path(self.resources.enter_context(tempfile.TemporaryDirectory()))
        self.process = APIProcess(self.root)

    def start(self):
        with self.process.control():
            self.resources.enter_context(self.process.running("dev", "missing.env", 2))

    def test_missing_runtime_is_stopped_without_creating_files(self):
        root = self.root / "absent"
        self.assertEqual(APIProcess(root).status().status, "stopped")
        self.assertFalse(root.exists())

    def test_stale_metadata_is_not_running_and_is_not_removed(self):
        self.process.state_path.write_text("stale metadata")
        (self.root / "api.lock").touch()
        before = self.process.state_path.read_bytes()
        with patch("os.kill", side_effect=AssertionError("must not signal")):
            self.assertEqual(self.process.status().status, "stopped")
        self.assertEqual(self.process.state_path.read_bytes(), before)

    def test_running_snapshot_preserves_files_and_names_are_independent(self):
        self.start()
        before = {p.name: p.stat().st_mtime_ns for p in self.root.iterdir()}
        with patch("os.kill", side_effect=AssertionError("must not signal")):
            result = self.process.status()
        self.assertEqual(result.status, "running")
        self.assertEqual(result.state["pid"], os.getpid())
        self.assertEqual(result.state["mode"], "dev")
        self.assertEqual(
            before, {p.name: p.stat().st_mtime_ns for p in self.root.iterdir()}
        )
        other = ManagedProcess(self.root, name="worker.alarm", label="Worker alarm")
        self.assertEqual(other.status().status, "stopped")

    def test_control_transition_is_unknown_without_waiting(self):
        with self.process.control():
            result = self.process.status()
        self.assertEqual(result.status, "unknown")
        self.assertIn("control", result.reason)

    def test_missing_or_invalid_metadata_with_held_lease_is_unknown(self):
        self.start()
        self.process.state_path.unlink()
        self.assertEqual(self.process.status().status, "unknown")
        self.process.state_path.write_text("invalid")
        self.assertEqual(self.process.status().status, "unknown")

    def test_nonregular_metadata_does_not_block(self):
        self.start()
        self.process.state_path.unlink()
        os.mkfifo(self.process.state_path)
        self.assertEqual(self.process.status().status, "unknown")

    def test_oversized_or_deeply_nested_metadata_is_unknown(self):
        self.start()
        for content in (" " * 65537, "[" * 2000 + "0" + "]" * 2000):
            with self.subTest(length=len(content)):
                self.process.state_path.write_text(content)
                self.assertEqual(self.process.status().status, "unknown")

    def test_missing_or_invalid_channel_is_unknown(self):
        self.start()
        self.process.channel_path.unlink()
        self.assertEqual(self.process.status().status, "unknown")
        self.process.channel_path.write_text("invalid channel")
        self.assertEqual(self.process.status().status, "unknown")

    def test_unreadable_lock_is_unknown(self):
        with patch("os.open", side_effect=PermissionError("private path")):
            result = self.process.status()
        self.assertEqual(result.status, "unknown")
        self.assertTrue(result.reason)
        self.assertNotIn("private path", result.reason)

    def test_symlink_and_fifo_lock_are_unknown_and_left_untouched(self):
        lock = self.root / "api.lock"
        target = self.root / "target"
        target.touch()
        lock.symlink_to(target)
        self.assertEqual(self.process.status().status, "unknown")
        self.assertTrue(lock.is_symlink())
        lock.unlink()
        os.mkfifo(lock)
        self.assertEqual(self.process.status().status, "unknown")
        self.assertTrue(lock.is_fifo())

    def test_api_status_renders_all_exit_codes_without_loading_config(self):
        with (
            patched_host(runtime_dir=self.root),
            patch.object(
                entry_host, "configure_entry", side_effect=AssertionError("config")
            ),
            patched_host(load_settings=Mock(side_effect=AssertionError("config"))),
        ):
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(api.main(["status"]), 3)
            self.assertIn("API: stopped", output.getvalue())
            self.start()
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(api.main(["status"]), 0)
            self.assertIn(f"PID: {os.getpid()}", output.getvalue())
            self.assertIn("Mode: dev", output.getvalue())
            self.assertNotIn("missing.env", output.getvalue())
            self.process.state_path.unlink()
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(api.main(["status"]), 1)
            self.assertIn("API: unknown", output.getvalue())
            self.assertIn("Reason:", output.getvalue())

    def test_worker_status_skips_broken_discovery_and_config_at_any_option_position(
        self,
    ):
        for args in (
            ["--env-file", "missing.env", "alarm", "status"],
            ["alarm", "--env-file", "missing.env", "status"],
            ["alarm", "status", "--env-file", "missing.env"],
        ):
            with (
                self.subTest(args=args),
                patched_host(runtime_dir=self.root / "absent"),
                patch.object(
                    entry_host, "configure_entry", side_effect=AssertionError("config")
                ),
                patch(
                    "foundation.entry.worker.discovery.discover_workers",
                    side_effect=AssertionError("discovery"),
                ),
                redirect_stdout(io.StringIO()) as output,
            ):
                self.assertEqual(cli.main(["worker", *args]), 3)
                self.assertIn("Worker alarm: stopped", output.getvalue())
        self.assertFalse((self.root / "absent").exists())

    def test_worker_status_does_not_resolve_environment_paths(self):
        env_file = self.root / "loop.env"
        env_file.symlink_to(env_file)
        with (
            patched_host(runtime_dir=self.root / "absent"),
            patch.object(
                entry_host, "configure_entry", side_effect=AssertionError("config")
            ),
            patch.object(ExceptionHandler, "handle_report") as report,
            redirect_stdout(io.StringIO()) as output,
        ):
            self.assertEqual(
                cli.main(["worker", "alarm", "status", "--env-file", str(env_file)]),
                3,
            )
        self.assertIn("Worker alarm: stopped", output.getvalue())
        report.assert_not_called()
