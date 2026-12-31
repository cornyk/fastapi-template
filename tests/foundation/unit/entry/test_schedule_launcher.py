"""The launcher forks independent console runs from code it has loaded once.

Every test drives a real launcher process through a small entry script; the
command name selects what a run does and reports through files in a directory.
"""

import asyncio
import json
import os
import signal
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from foundation.entry.schedule import launcher
from foundation.entry.schedule.launcher import RunLauncher, control_descriptor
from tests.foundation.support import BACKEND

ENTRY = """
import json, os, signal, sys, threading, time
from pathlib import Path
ROOT = Path(__file__).parent
sys.path.insert(0, {backend!r})
from foundation.entry.schedule import launcher
launcher.RUNS_REUSE_LOADED_CODE = {reuse}
with (ROOT / "imported").open("a") as stream:
    stream.write("x")

def load(commands):
    (ROOT / "loaded").write_text(json.dumps([commands, os.getpid()]))
    if commands == [["broken"]]:
        os._exit(3)

def run(argv):
    command = argv[0]
    if command == "report":
        (ROOT / argv[1]).write_text(json.dumps(dict(
            argv=argv, pid=os.getpid(), sid=os.getsid(0),
            descriptors=len(os.listdir("/proc/self/fd")) if os.path.isdir("/proc/self/fd") else None,
            stdin=sys.stdin.read(),
            wakeup=signal.set_wakeup_fd(-1),
            child_signal=signal.getsignal(signal.SIGCHLD) == signal.SIG_DFL,
            terminate=signal.getsignal(signal.SIGTERM) == signal.SIG_DFL,
        )))
    if command == "print":
        print("printed once", flush=True)
    if command == "sleep":
        time.sleep(60)
    if command == "stubborn":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        (ROOT / "stubborn").touch()
        time.sleep(60)
    if command == "crash":
        raise RuntimeError("fixture crash")
    if command == "exit":
        sys.exit(int(argv[1]))
    return 0

control = launcher.control_descriptor(sys.argv[1:])
if control is None:
    sys.exit(run(sys.argv[1:]))
print("buffered by the launcher")
sys.exit(launcher.serve_runs(control, load=load, run=run))
"""


class LauncherTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def launcher(self, *commands, reuse=True):
        entry = self.root / "entry.py"
        entry.write_text(ENTRY.format(backend=str(BACKEND), reuse=reuse))
        started = RunLauncher((sys.executable, str(entry)), commands)
        self.addAsyncCleanup(started.aclose)
        return started

    async def finish(self, run):
        return await asyncio.wait_for(run.exited, 10)

    def alive(self, pid):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        stat = Path(f"/proc/{pid}/stat")
        try:
            return stat.read_text().rpartition(")")[2][1] != "Z"
        except FileNotFoundError:
            # No procfs entry on this platform: the signal above already answered.
            return True
        except ProcessLookupError:
            # The process ended between the two checks.
            return False

    async def gone(self, pid):
        async with asyncio.timeout(10):
            while self.alive(pid):
                await asyncio.sleep(0.01)

    async def test_runs_share_the_loaded_code_and_nothing_else(self):
        started = self.launcher(("report", "--size", "5"), ("sleep",))
        await started.open()
        commands, launcher_pid = json.loads((self.root / "loaded").read_text())
        self.assertEqual(commands, [["report", "--size", "5"], ["sleep"]])
        reports = []
        for name in ("one", "two"):
            run = await started.start(("report", name))
            self.assertEqual(await self.finish(run), 0)
            report = json.loads((self.root / name).read_text())
            self.assertEqual(report["argv"], ["report", name])
            self.assertEqual(report["pid"], run.pid)
            # Its own session: terminal signals never reach a run.
            self.assertEqual(report["sid"], run.pid)
            self.assertEqual(report["stdin"], "")
            self.assertEqual(report["wakeup"], -1)
            self.assertTrue(report["child_signal"])
            self.assertTrue(report["terminate"])
            reports.append(report)
        self.assertEqual(len({launcher_pid, *(r["pid"] for r in reports)}), 3)
        # Neither the control socket nor earlier runs leak descriptors.
        self.assertIn(reports[0]["descriptors"], (None, 4))
        self.assertEqual(reports[0]["descriptors"], reports[1]["descriptors"])
        self.assertEqual((self.root / "imported").read_text(), "x")

    async def test_a_platform_without_safe_forks_starts_new_interpreters(self):
        started = self.launcher(reuse=False)
        run = await started.start(("report", "one"))
        self.assertEqual(await self.finish(run), 0)
        report = json.loads((self.root / "one").read_text())
        self.assertEqual((report["pid"], report["sid"]), (run.pid, run.pid))
        self.assertIn(report["descriptors"], (None, 4))
        self.assertEqual((self.root / "imported").read_text(), "xx")
        failed = await started.start(("exit", "7"))
        self.assertEqual(await self.finish(failed), 7)

    async def test_exit_codes_and_signals_match_a_subprocess(self):
        started = self.launcher()
        for arguments, code in (
            (("exit", "0"), 0),
            (("exit", "7"), 7),
            (("crash",), 1),
        ):
            with self.subTest(arguments=arguments):
                run = await started.start(arguments)
                self.assertEqual(await self.finish(run), code)
        run = await started.start(("sleep",))
        run.send_signal(signal.SIGTERM)
        self.assertEqual(await self.finish(run), -signal.SIGTERM)
        # The process ID may belong to someone else by now.
        with self.assertRaises(ProcessLookupError):
            run.send_signal(signal.SIGTERM)

    async def test_a_run_ignoring_sigterm_can_be_killed(self):
        started = self.launcher()
        run = await started.start(("stubborn",))
        async with asyncio.timeout(10):
            while not (self.root / "stubborn").exists():
                await asyncio.sleep(0.01)
        run.send_signal(signal.SIGTERM)
        other = await started.start(("exit", "0"))
        await self.finish(other)
        self.assertFalse(run.exited.done())
        run.kill()
        self.assertEqual(await self.finish(run), -signal.SIGKILL)

    async def test_many_runs_at_once_report_their_own_exit_codes(self):
        started = self.launcher()
        await started.open()
        runs = await asyncio.gather(
            *(started.start(("exit", str(code))) for code in range(40))
        )
        codes = await asyncio.gather(*(self.finish(run) for run in runs))
        self.assertEqual(codes, list(range(40)))

    async def test_buffered_launcher_output_is_written_once(self):
        output = self.root / "output"
        with output.open("w") as stream:
            real = asyncio.create_subprocess_exec
            with patch.object(
                asyncio,
                "create_subprocess_exec",
                lambda *args, **options: real(*args, stdout=stream, **options),
            ):
                started = self.launcher()
                await started.open()
            for _ in range(2):
                await self.finish(await started.start(("print",)))
            await started.aclose()
        lines = output.read_text().splitlines()
        self.assertEqual(lines.count("buffered by the launcher"), 1)
        self.assertEqual(lines.count("printed once"), 2)

    async def test_losing_the_launcher_ends_its_runs_and_the_next_start_recovers(self):
        started = self.launcher()
        run = await started.start(("sleep",))
        _, launcher_pid = json.loads((self.root / "loaded").read_text())
        os.kill(launcher_pid, signal.SIGKILL)
        self.assertEqual(await self.finish(run), -signal.SIGKILL)
        await self.gone(run.pid)
        again = await started.start(("exit", "5"))
        self.assertEqual(await self.finish(again), 5)
        self.assertNotEqual(
            json.loads((self.root / "loaded").read_text())[1], launcher_pid
        )

    async def test_a_launcher_that_cannot_load_is_an_os_error(self):
        started = self.launcher(("broken",))
        with self.assertRaisesRegex(OSError, "while loading commands"):
            await started.open()
        with self.assertRaises(OSError):
            await RunLauncher(("/nonexistent/interpreter",)).open()

    async def test_an_unanswered_start_replaces_the_launcher(self):
        started = self.launcher()
        await started.open()
        _, launcher_pid = json.loads((self.root / "loaded").read_text())
        os.kill(launcher_pid, signal.SIGSTOP)
        with (
            patch.object(launcher, "START_TIMEOUT_SECONDS", 0.05),
            patch.object(launcher, "_CLOSE_TIMEOUT_SECONDS", 0.05),
            self.assertRaises(OSError),
        ):
            await started.start(("report", "late"))
        await self.gone(launcher_pid)
        run = await started.start(("exit", "0"))
        self.assertEqual(await self.finish(run), 0)
        self.assertFalse((self.root / "late").exists())

    async def test_a_failed_fork_is_reported_and_the_launcher_keeps_serving(self):
        entry = self.root / "entry.py"
        entry.write_text(
            ENTRY.format(backend=str(BACKEND), reuse=True).replace(
                "control = launcher.control_descriptor",
                "real = os.fork\n"
                "def fork():\n"
                "    os.fork = real\n"
                "    raise BlockingIOError(11, 'no processes left')\n"
                "os.fork = fork\n"
                "control = launcher.control_descriptor",
            )
        )
        started = RunLauncher((sys.executable, str(entry)))
        self.addAsyncCleanup(started.aclose)
        with self.assertRaisesRegex(OSError, "no processes left"):
            await started.start(("exit", "0"))
        self.assertEqual(await self.finish(await started.start(("exit", "4"))), 4)

    async def test_closing_ends_the_launcher(self):
        started = self.launcher()
        await started.open()
        _, launcher_pid = json.loads((self.root / "loaded").read_text())
        await started.aclose()
        self.assertFalse(self.alive(launcher_pid))
        await started.aclose()


class ControlDescriptorTests(unittest.TestCase):
    def test_only_the_exact_internal_arguments_select_the_launcher(self):
        self.assertEqual(control_descriptor(["--launch-runs", "7"]), 7)
        for argv in (
            [],
            ["--launch-runs"],
            ["--launch-runs", "x"],
            ["--launch-runs", "7", "list"],
            ["list", "7"],
        ):
            with self.subTest(argv=argv):
                self.assertIsNone(control_descriptor(argv))
