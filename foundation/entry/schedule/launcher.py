"""Start scheduled commands by forking one process that has already loaded them.

A new interpreter spends one to three seconds of CPU importing the framework and
services before a command does any work, once per run. The scheduler therefore
keeps one launcher process: the console entry script started with LAUNCH_OPTION.
It imports what the scheduled commands need, opens nothing, and forks itself for
every run. The fork returns into the console entry with the run's arguments, so a
run keeps its own process, session, event loop, configuration and connections.

The launcher stays single-threaded and holds no loop, client or log writer, which
is what makes forking it safe. The two sides exchange JSON lines over a socket
pair. The launcher is the parent of the runs: it reports their exit codes and
delivers signals, so a signal never reaches a process ID that was reused.
"""

import asyncio
import gc
import json
import os
import select
import signal
import socket
import sys
from collections.abc import Callable, Sequence
from itertools import count
from typing import Any, TypeVar

_Value = TypeVar("_Value")

# Internal console option that turns the entry script into the launcher; followed
# by the inherited descriptor of the control socket.
LAUNCH_OPTION = "--launch-runs"
# Whether a forked run continues with the code the launcher has loaded. macOS
# system libraries do not support that, so there a run starts a new interpreter.
RUNS_REUSE_LOADED_CODE = sys.platform != "darwin"
# Seconds to import the scheduled commands, including on a busy small host.
LOAD_TIMEOUT_SECONDS = 120.0
# Seconds to answer a start request, which only forks.
START_TIMEOUT_SECONDS = 30.0
# Seconds the launcher may take to exit after its control socket closes.
_CLOSE_TIMEOUT_SECONDS = 5.0


def control_descriptor(argv: Sequence[str]) -> int | None:
    """The control socket when these console arguments ask for the launcher."""
    if len(argv) == 2 and argv[0] == LAUNCH_OPTION and argv[1].isdecimal():
        return int(argv[1])
    return None


def serve_runs(
    descriptor: int,
    *,
    load: Callable[[list[list[str]]], None],
    run: Callable[[list[str]], int],
) -> int:
    """Serve start requests until the scheduler closes the control socket.

    load imports what the given commands (name and arguments) need; run is the
    console entry. This function also returns in every forked child, with the
    exit code of its run, so a child ends like any other console process.
    """
    with socket.socket(fileno=descriptor) as control:
        control.set_inheritable(False)
        arguments = _serve(control, load)
    if arguments is None:
        return 0
    if not RUNS_REUSE_LOADED_CODE:
        os.execv(sys.executable, [sys.executable, sys.argv[0], *arguments])
    return run(arguments)


def _serve(
    control: socket.socket, load: Callable[[list[list[str]]], None]
) -> list[str] | None:
    """Handle requests; the arguments to run in a child, None in the launcher."""
    wake_reader, wake_writer = os.pipe()
    os.set_blocking(wake_reader, False)
    os.set_blocking(wake_writer, False)
    # An installed handler is what makes SIGCHLD reach the wakeup descriptor.
    signal.signal(signal.SIGCHLD, lambda *_: None)
    signal.set_wakeup_fd(wake_writer, warn_on_full_buffer=False)
    # Unlike epoll, poll keeps no kernel state that a child would share.
    poller = select.poll()
    poller.register(control, select.POLLIN)
    poller.register(wake_reader, select.POLLIN)
    running: dict[int, int] = {}
    pending = b""

    def reply(**message: object) -> None:
        """Send one message to the scheduler."""
        control.sendall(_encode(message))

    try:
        while True:
            ready = {descriptor for descriptor, _ in poller.poll()}
            if wake_reader in ready:
                os.read(wake_reader, 65536)
                for run_id, pid in list(running.items()):
                    reaped, status = os.waitpid(pid, os.WNOHANG)
                    if reaped:
                        del running[run_id]
                        code = os.waitstatus_to_exitcode(status)
                        reply(event="exited", run=run_id, code=code)
            if control.fileno() not in ready:
                continue
            received = control.recv(65536)
            if not received:
                return None
            *lines, pending = (pending + received).split(b"\n")
            for line in lines:
                request = json.loads(line)
                if request["event"] == "load":
                    load(request["commands"])
                    # Keep loaded objects out of collections, which would copy
                    # the memory pages children share with the launcher.
                    gc.collect()
                    gc.freeze()
                    reply(event="loaded")
                elif request["event"] == "signal":
                    # A finished run was reaped above and is no longer listed.
                    if request["run"] in running:
                        os.kill(running[request["run"]], request["number"])
                elif request["event"] == "start":
                    # Buffered output would be written by both processes.
                    sys.stdout.flush()
                    sys.stderr.flush()
                    try:
                        pid = os.fork()
                    except OSError as error:
                        reply(event="failed", run=request["run"], reason=str(error))
                        continue
                    if pid == 0:
                        os.setsid()
                        arguments: list[str] = request["arguments"]
                        return arguments
                    running[request["run"]] = pid
                    reply(event="started", run=request["run"], pid=pid)
    except (BrokenPipeError, ConnectionResetError):
        # The scheduler is gone; runs already started finish on their own.
        return None
    finally:
        signal.set_wakeup_fd(-1)
        signal.signal(signal.SIGCHLD, signal.SIG_DFL)
        os.close(wake_reader)
        os.close(wake_writer)


def _encode(message: object) -> bytes:
    """One JSON line; json escapes newlines inside values."""
    return json.dumps(message).encode() + b"\n"


class LaunchedRun:
    """One run started by the launcher, as seen by the scheduler."""

    def __init__(self, send_signal: Callable[[int], None]) -> None:
        """Created before the start request, so no reply can arrive unobserved."""
        loop = asyncio.get_running_loop()
        self._send_signal = send_signal
        # Process ID once the launcher has forked, or why it could not.
        self.started: asyncio.Future[int] = loop.create_future()
        # Exit code, negative for a signal like subprocess return codes.
        self.exited: asyncio.Future[int] = loop.create_future()

    @property
    def pid(self) -> int:
        """Process ID; available once start() has returned this run."""
        return self.started.result()

    def send_signal(self, number: int) -> None:
        """Ask the launcher to signal the run unless it has already exited."""
        if self.exited.done():
            raise ProcessLookupError("The run has already exited")
        self._send_signal(number)

    def kill(self) -> None:
        """Force the run to stop."""
        self.send_signal(signal.SIGKILL)


class RunLauncher:
    """The scheduler's side: owns the launcher process and its control socket.

    A launcher that exits on its own takes its runs with it: their exit codes are
    lost, so they are killed and end as killed runs instead of staying active or
    overlapping the next one. The next start opens a new launcher.
    """

    def __init__(
        self, entry: Sequence[str], commands: Sequence[Sequence[str]] = ()
    ) -> None:
        """entry starts the console script; commands are loaded before any run."""
        self._entry = tuple(entry)
        self._commands = [list(command) for command in commands]
        self._ids = count(1)
        self._runs: dict[int, LaunchedRun] = {}
        self._process: asyncio.subprocess.Process | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._receiver: asyncio.Task[None] | None = None
        self._loaded: asyncio.Future[None] | None = None

    async def open(self) -> None:
        """Start the launcher and wait until it has loaded the commands.

        Raises OSError (including TimeoutError) when it does not get there.
        """
        await self.aclose()
        ours, theirs = socket.socketpair()
        try:
            with theirs:
                self._process = await asyncio.create_subprocess_exec(
                    *self._entry,
                    LAUNCH_OPTION,
                    str(theirs.fileno()),
                    stdin=asyncio.subprocess.DEVNULL,
                    pass_fds=(theirs.fileno(),),
                    # Terminal signals reach only the scheduler, which stops
                    # runs itself.
                    start_new_session=True,
                )
            reader, self._writer = await asyncio.open_connection(sock=ours)
        except BaseException:
            ours.close()
            raise
        self._loaded = asyncio.get_running_loop().create_future()
        self._receiver = asyncio.create_task(self._receive(reader, self._loaded))
        try:
            self._send(event="load", commands=self._commands)
            async with asyncio.timeout(LOAD_TIMEOUT_SECONDS):
                await self._loaded
        except BaseException:
            await self.aclose()
            raise

    async def start(self, arguments: Sequence[str]) -> LaunchedRun:
        """Fork one run of the console entry; OSError when it cannot start."""
        if self._receiver is None or self._receiver.done():
            await self.open()
        run_id = next(self._ids)
        run = LaunchedRun(
            lambda number: self._send(event="signal", run=run_id, number=number)
        )
        self._runs[run_id] = run
        self._send(event="start", run=run_id, arguments=list(arguments))
        try:
            async with asyncio.timeout(START_TIMEOUT_SECONDS):
                await run.started
        except TimeoutError:
            # The request may still be carried out later; only a new launcher
            # guarantees that no unobserved run is started.
            await self.aclose()
            raise
        return run

    async def aclose(self) -> None:
        """Close the control socket and wait for the launcher to exit."""
        process, self._process = self._process, None
        writer, self._writer = self._writer, None
        receiver, self._receiver = self._receiver, None
        if writer is not None:
            writer.close()
        if process is not None:
            try:
                async with asyncio.timeout(_CLOSE_TIMEOUT_SECONDS):
                    await process.wait()
            except TimeoutError:
                process.kill()
                await process.wait()
        if receiver is not None:
            await receiver

    def _send(self, **message: object) -> None:
        """Queue one message; a closed socket surfaces through the receiver."""
        if self._writer is not None:
            self._writer.write(_encode(message))

    async def _receive(
        self, reader: asyncio.StreamReader, loaded: "asyncio.Future[None]"
    ) -> None:
        """Resolve runs from launcher messages until the control socket closes."""
        try:
            while line := await reader.readline():
                self._handle(json.loads(line), loaded)
        except ConnectionError:
            pass
        finally:
            self._lose_runs(loaded)

    def _handle(self, message: dict[str, Any], loaded: "asyncio.Future[None]") -> None:
        """Apply one launcher message."""
        event = message["event"]
        if event == "loaded":
            _resolve(loaded, None)
        elif event == "started":
            _resolve(self._runs[message["run"]].started, message["pid"])
        elif event == "exited":
            _resolve(self._runs.pop(message["run"]).exited, message["code"])
        elif event == "failed":
            _reject(self._runs.pop(message["run"]).started, message["reason"])

    def _lose_runs(self, loaded: "asyncio.Future[None]") -> None:
        """Settle everything still waiting for a launcher that has gone away."""
        _reject(loaded, "Run launcher exited while loading commands")
        runs, self._runs = self._runs, {}
        for run in runs.values():
            if not run.started.done():
                _reject(run.started, "Run launcher exited before starting the run")
                continue
            if run.started.cancelled() or run.started.exception() is not None:
                continue
            try:
                os.kill(run.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            _resolve(run.exited, -signal.SIGKILL)


def _resolve(future: "asyncio.Future[_Value]", value: _Value) -> None:
    """Set a result unless the waiting side gave up."""
    if not future.done():
        future.set_result(value)


def _reject(future: "asyncio.Future[_Value]", reason: str) -> None:
    """Fail a pending future as an operating system error."""
    if not future.done():
        future.set_exception(ChildProcessError(reason))
        # Nobody may be waiting any more; that is not worth a loop warning.
        future.exception()
