"""Unix named process ownership and cooperative graceful shutdown.

A private FIFO carries requests to the lease owner. Only that owner signals
itself, so stale PID metadata cannot target another process. No procfs or pidfd
is required; macOS and Linux share the same lifecycle.
"""

import asyncio
import fcntl
import json
import os
import re
import signal
import stat
import threading
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, TypedDict, cast
from uuid import uuid4


class ProcessError(RuntimeError):
    """Safe operator-facing process control error."""


class ProcessState(TypedDict):
    """One supervisor's metadata; identity is a per-run control token."""

    # Supervisor PID for diagnostics only; never used to signal a saved process.
    pid: int
    # Per-start token accepted by the owning supervisor's FIFO listener.
    identity: str
    # Launch mode retained for status and restart preparation.
    mode: Literal["dev", "start"]
    # Absolute configuration-file path reused when restarting this owner.
    env_file: str
    # Graceful shutdown budget in seconds, excluding the stop command margin.
    timeout: int


@dataclass(frozen=True, slots=True)
class ProcessStatus:
    """A local ownership snapshot, not a readiness or dependency health check."""

    # Ownership classification derived from locks, not metadata alone.
    status: Literal["running", "stopped", "unknown"]
    # Validated metadata available only for a confirmed running owner.
    state: ProcessState | None = None
    # Safe operator explanation when ownership cannot be determined.
    reason: str | None = None


@contextmanager
def _existing_regular_file(path: Path) -> Iterator[int | None]:
    """Open existing metadata/locks read-only without following links or blocking.

    A missing file is distinct from inaccessible or unexpected filesystem objects.
    O_NONBLOCK prevents a damaged FIFO path from hanging an operator command.
    """
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except FileNotFoundError:
        yield None
        return
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise ProcessError("Process metadata and lock paths must be regular files.")
        yield descriptor
    finally:
        os.close(descriptor)


@contextmanager
def _shutdown_channel(path: Path, identity: str, label: str = "API") -> Iterator[None]:
    """Own a bounded FIFO listener under the supervisor's lifetime lease.

    Separate nonblocking read/write descriptors avoid EOF spinning without
    relying on platform-specific O_RDWR FIFO semantics. The listener stops after
    one matching request. Forked children never remove the parent's channel.
    """
    owner = os.getpid()
    expected = identity.encode("ascii")
    stopped = threading.Event()
    errors: list[OSError] = []
    failure: BaseException | None = None
    if path.exists():
        if not path.is_fifo():
            raise ProcessError(f"{label} control path is not a FIFO.")
        path.unlink()
    os.mkfifo(path, mode=0o600)
    try:
        with ExitStack() as resources:
            reader = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
            resources.callback(os.close, reader)
            writer = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
            resources.callback(os.close, writer)

            def listen() -> None:
                """Read bounded token lines and signal only this scope's supervisor."""
                pending = b""
                try:
                    while not stopped.wait(0.05):
                        try:
                            chunk = os.read(reader, 256)
                        except BlockingIOError:
                            continue
                        pending += chunk
                        commands = pending.split(b"\n")
                        pending = commands.pop()
                        if len(pending) > 256:
                            pending = b""
                        if expected in commands and os.getpid() == owner:
                            os.kill(owner, signal.SIGTERM)
                            return
                except OSError as error:
                    # Surface listener failure at the owning lifecycle boundary.
                    errors.append(error)

            thread = threading.Thread(
                target=listen, name=f"{label.lower()}-control", daemon=True
            )
            thread.start()
            try:
                yield
            except BaseException as error:
                failure = error
                raise
            finally:
                if os.getpid() == owner:
                    stopped.set()
                    thread.join()
    finally:
        if os.getpid() == owner:
            path.unlink(missing_ok=True)
            if errors:
                if failure is not None:
                    failure.add_note(f"{label} control listener failed: {errors[0]}")
                else:
                    raise ProcessError(f"{label} control listener failed.") from errors[
                        0
                    ]


class ManagedProcess:
    """Serialize named process commands and own an exclusive supervisor lifetime lease.

    The command lock covers start/stop/restart transitions. The lifetime lease
    includes inherited workers, so stop waits for their cleanup as well.
    """

    def __init__(self, directory: str | Path, *, name: str, label: str) -> None:
        """Select paths without creating files or acquiring a process lock."""
        if not re.fullmatch(r"[a-z][a-z0-9_.-]*", name):
            raise ValueError("Invalid process name")
        # Filesystem-safe namespace shared by control and lifetime locks.
        self._name = name
        # Human-readable process label used in operator messages.
        self.label = label
        # Host-selected directory; construction does not create it.
        self.directory = Path(directory)
        # Atomically published supervisor metadata, not evidence of liveness.
        self.state_path = self.directory / f"{name}.pid"
        # Per-run FIFO carrying cooperative stop requests to the lease owner.
        self.channel_path = self.directory / f"{name}.stop"

    def status(self) -> ProcessStatus:
        """Inspect existing ownership locks without creating files or sending signals.

        A shared command lock stabilizes metadata against start/stop/restart.
        An exclusive lifetime lease indicates ownership, including inherited
        workers. Metadata alone never proves liveness. Concurrent transitions,
        malformed metadata and inaccessible paths yield unknown, never stopped.
        All locks are nonblocking and released before returning this snapshot.
        """
        try:
            with _existing_regular_file(
                self.directory / f"{self._name}.control.lock"
            ) as control:
                if control is not None:
                    try:
                        fcntl.flock(control, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    except BlockingIOError:
                        return ProcessStatus(
                            "unknown", reason="Process control is in progress."
                        )
                with _existing_regular_file(
                    self.directory / f"{self._name}.lock"
                ) as lease:
                    if lease is None:
                        return ProcessStatus("stopped")
                    try:
                        fcntl.flock(lease, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    except BlockingIOError:
                        pass
                    else:
                        return ProcessStatus("stopped")
                    if control is None:
                        return ProcessStatus(
                            "unknown", reason="Process control lock is missing."
                        )
                    state = self.read_state()
                    if not stat.S_ISFIFO(self.channel_path.lstat().st_mode):
                        return ProcessStatus(
                            "unknown", reason="Process control channel is invalid."
                        )
                    # Natural exit does not acquire the command lock. Recheck
                    # ownership after reading metadata to catch that transition.
                    try:
                        fcntl.flock(lease, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    except BlockingIOError:
                        return ProcessStatus("running", state=state)
                    return ProcessStatus(
                        "unknown", reason="Process exited during inspection."
                    )
        except ProcessError as error:
            return ProcessStatus("unknown", reason=str(error))
        except OSError:
            return ProcessStatus(
                "unknown", reason="Cannot inspect process files or locks."
            )

    @contextmanager
    def control(self) -> Iterator[None]:
        """Acquire the named command lock or reject a concurrent control command."""
        self.directory.mkdir(parents=True, exist_ok=True)
        with (self.directory / f"{self._name}.control.lock").open("a") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ProcessError(
                    f"Another {self.label} control command is running."
                ) from None
            yield

    @contextmanager
    def running(
        self, mode: Literal["dev", "start"], env_file: str | Path, timeout: int
    ) -> Iterator[None]:
        """Hold the lease and publish metadata after the control channel is ready.

        Call under control(). Timeout is measured in seconds. Startup failures
        and normal shutdown remove owned state; workers must finish before exit.
        """
        if (
            mode not in ("dev", "start")
            or type(timeout) is not int
            or not 1 <= timeout <= 3600
        ):
            raise ProcessError(
                f"Invalid {self.label} process mode or graceful timeout."
            )
        with (self.directory / f"{self._name}.lock").open("a") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ProcessError(f"{self.label} is already running.") from None
            pid = os.getpid()
            state: ProcessState = {
                "pid": pid,
                "identity": uuid4().hex,
                "mode": mode,
                "env_file": str(Path(env_file).resolve()),
                "timeout": timeout,
            }
            temporary = self.state_path.with_suffix(".tmp")
            try:
                with _shutdown_channel(
                    self.channel_path, state["identity"], self.label
                ):
                    temporary.write_text(json.dumps(state))
                    temporary.replace(self.state_path)
                    yield
            finally:
                if os.getpid() == pid:
                    temporary.unlink(missing_ok=True)
                    self.state_path.unlink(missing_ok=True)

    def stop(self) -> ProcessState | None:
        """Request owner shutdown and wait for all holders to release the lease.

        Call under control(). Invalid metadata, unavailable channels and timeouts
        raise ProcessError; never force-kill or authorize a replacement on failure.
        """
        with (self.directory / f"{self._name}.lock").open("a") as lease:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                self.state_path.unlink(missing_ok=True)
                if self.channel_path.is_fifo():
                    self.channel_path.unlink()
                return None
        state = self.read_state()

        try:
            descriptor = os.open(
                self.channel_path, os.O_WRONLY | os.O_NONBLOCK | os.O_NOFOLLOW
            )
            try:
                if not stat.S_ISFIFO(os.fstat(descriptor).st_mode):
                    raise ProcessError(f"{self.label} control path is not a FIFO.")
                # One small write is atomic, including concurrent local senders.
                os.write(descriptor, (state["identity"] + "\n").encode("ascii"))
            finally:
                os.close(descriptor)
        except OSError as error:
            raise ProcessError(
                f"Cannot request {self.label} shutdown; inspect the supervisor."
            ) from error

        deadline = time.monotonic() + state["timeout"] + 10
        with (self.directory / f"{self._name}.lock").open("a") as lease:
            while True:
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise ProcessError(
                            f"Graceful stop timed out; {self.label} was not force-killed."
                        ) from None
                    time.sleep(0.05)
            self.state_path.unlink(missing_ok=True)
            if self.channel_path.is_fifo():
                self.channel_path.unlink()
        return state

    def read_state(self) -> ProcessState:
        """Validate saved metadata before any stop request or restart preparation."""
        try:
            with _existing_regular_file(self.state_path) as descriptor:
                if descriptor is None:
                    raise ValueError("Missing supervisor metadata")
                # Bound reads even if a damaged file is unexpectedly large.
                encoded = os.read(descriptor, 65537)
                if len(encoded) > 65536:
                    raise ValueError("Supervisor metadata is too large")
                raw = json.loads(encoded)
            if (
                not isinstance(raw, dict)
                or type(raw.get("pid")) is not int
                or raw["pid"] <= 1
                or raw.get("mode") not in ("dev", "start")
                or type(raw.get("timeout")) is not int
                or not 1 <= raw["timeout"] <= 3600
                or not isinstance(raw.get("env_file"), str)
                or not isinstance(raw.get("identity"), str)
                or not re.fullmatch(r"[a-f0-9]{32}", raw["identity"])
            ):
                raise ValueError("Invalid supervisor metadata")
            state = cast(ProcessState, raw)
        except (OSError, ValueError, RecursionError):
            raise ProcessError(
                f"Cannot identify the running {self.label}; no request sent."
            ) from None

        return state


class APIProcess(ManagedProcess):
    """Preserve the API's public process paths and lifecycle contract."""

    def __init__(self, directory: str | Path) -> None:
        """Bind the API namespace while leaving runtime files untouched."""
        super().__init__(directory, name="api", label="API")


@contextmanager
def stop_on_signal(stop: asyncio.Event) -> Iterator[None]:
    """Set the worker stop event on SIGINT/SIGTERM and restore previous handlers.

    Enter from the main thread inside its running event loop. Thread-safe
    scheduling writes to the loop's wakeup channel: setting the Event directly
    in a Python signal handler can leave an idle selector asleep until its next
    timer, even though callbacks are ready. Existing signal handlers are restored.
    """
    loop = asyncio.get_running_loop()
    previous = {}
    try:
        for signum in (signal.SIGINT, signal.SIGTERM):
            previous[signum] = signal.signal(
                signum, lambda *_: loop.call_soon_threadsafe(stop.set)
            )
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
