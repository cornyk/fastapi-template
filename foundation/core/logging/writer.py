"""Own bounded process-local queues, writer threads and append-only file delivery.

Handlers submit prepared bytes. The registry shares writers by directory and
application timezone, while each writer serializes its own FIFO and performs
filesystem work outside the queue lock. OS file locks coordinate cooperating
processes; fork hooks discard inherited queues and descriptors in children.
"""

from __future__ import annotations

import atexit
import fcntl
import logging
import os
import threading
import time
from collections import deque
from collections.abc import Iterable
from datetime import datetime
from multiprocessing.util import Finalize
from pathlib import Path
from zoneinfo import ZoneInfo

from foundation.core.logging.categories import (
    BASE_CATEGORIES,
    LOG_ENTRIES,
    entry_prefix,
    validate_categories,
)
from foundation.core.logging.formatting import LogFormatter
from foundation.core.logging.retention import remove_expired_logs

# Idle writers recheck retention once an hour without another maintenance thread.
_RETENTION_CHECK_SECONDS = 3600
# Process-local registry keyed by absolute directory, timezone and entry prefix.
_writers: dict[tuple[Path, str, str], FileWriter] = {}
# Serialize registry updates and lazy installation of lifecycle hooks.
_registry_lock = threading.Lock()
# Guard descriptor ownership while a process fork snapshots file handles.
_fork_gate = threading.Lock()
# Descriptors a forked child must close without unlocking the parent's files.
_open_descriptors: set[int] = set()
# Install at-fork and atexit callbacks only on first writer acquisition.
_hooks_installed = False
# Multiprocessing finalizer covers exits that bypass ordinary atexit handlers.
_finalizer: Finalize[bool] | None = None


class FileWriter:
    """Own one bounded FIFO and a daemon thread for a directory in this process.

    Queue limits cover retained payload bytes and record count. ERROR capacity is
    reserved, not guaranteed delivery. One in-flight batch is additional to the
    queue; a single large record may exceed the normal batch byte limit.
    The registry normally owns shutdown. Directly constructed instances require
    the caller to invoke shutdown and must not be reused after a process fork.
    Queue admission and counters are synchronized; only the daemon appends records.
    """

    def __init__(
        self,
        directory: str | Path,
        *,
        timezone: str = "UTC",
        retention_days: int = 0,
        prefix: str = "",
        max_records: int = 4096,
        reserve_records: int = 256,
        max_bytes: int = 16 * 1024 * 1024,
        reserve_bytes: int = 2 * 1024 * 1024,
        batch_records: int = 128,
        batch_bytes: int = 256 * 1024,
        batch_interval: float = 0.01,
    ) -> None:
        """Create the directory and start the writer after validating queue bounds.

        The queue admits normal records below reserved ERROR capacity and rejects
        excess work immediately. These are memory and latency limits, not a
        durability guarantee; inspect loss counters even after a successful drain.
        """
        if not (0 <= reserve_records < max_records and 0 <= reserve_bytes < max_bytes):
            raise ValueError("Invalid logging queue limits")
        if batch_records < 1 or batch_bytes < 1 or batch_interval < 0:
            raise ValueError("Invalid logging batch limits")
        if type(retention_days) is not int or retention_days < 0:
            raise ValueError("Log retention days must be a non-negative integer")
        if prefix not in ("", *(entry_prefix(entry) for entry in LOG_ENTRIES)):
            raise ValueError("Invalid log file prefix")
        # Filesystem destination owned by this writer and shared by its category files.
        self.directory = Path(directory)
        # Entry prefix of every file name ("" for the API); retention only sees these.
        self.prefix = prefix
        # Application zone used to route each record by its original creation date.
        self.timezone = ZoneInfo(timezone)
        self.directory.mkdir(parents=True, exist_ok=True)
        # Hard queue limits by record count and retained payload bytes.
        self._max_records, self._max_bytes = max_records, max_bytes
        # Capacity kept unavailable to records below ERROR severity.
        self._reserve_records, self._reserve_bytes = reserve_records, reserve_bytes
        # Per-drain batch bounds; a single large record may exceed the byte target.
        self._batch_records, self._batch_bytes = batch_records, batch_bytes
        # Seconds allowed to coalesce nearby records before writing a batch.
        self._batch_interval = batch_interval
        # Protect queue state and counters, and wake drain/shutdown waiters.
        self._condition = threading.Condition()
        # Accepted categories; hosts add theirs before submitting or cleaning up.
        self._categories: frozenset[str] = BASE_CATEGORIES
        # Retention runs only on the writer thread, both at startup and while idle.
        self._retention_days = retention_days
        self._maintenance_pending = retention_days > 0
        self._next_retention_check = time.monotonic() + _RETENTION_CHECK_SECONDS
        # FIFO entries contain category, creation time, immutable bytes, and severity.
        self._queue: deque[tuple[str, float, bytes, int]] = deque()
        # Bytes still queued; the in-flight batch is accounted for separately.
        self._bytes = 0
        # Whether the daemon is writing a batch or a delivery diagnostic.
        self._busy = False
        # Admission closes permanently when bounded shutdown begins.
        self._closing = False
        # First monotonic shutdown deadline, shared by repeated shutdown callers.
        self._shutdown_deadline: float | None = None
        # Flush requests bypass the normal batch coalescing delay.
        self._draining = False
        # Wake the daemon when loss counters need a delivery diagnostic.
        self._report_requested = False
        # Last successfully reported cumulative drop, write and cleanup failure totals.
        self._reported = (0, 0, 0)
        # Process-local admission, delivery, and loss counters for inspection.
        self._counts = {
            "accepted": 0,
            "written": 0,
            "dropped": 0,
            "dropped_error": 0,
            "oversized": 0,
            "queue_full": 0,
            "format_failed": 0,
            "write_failed": 0,
            "cleanup_failed": 0,
            "expired": 0,
        }
        # Last delivery exception type only; never a failed payload or credential.
        self._last_error: str | None = None
        # Sole filesystem writer; daemon status keeps process exit bounded.
        self._thread = threading.Thread(
            target=self._run, name="log-writer", daemon=True
        )
        self._thread.start()

    def set_retention_days(self, days: int) -> None:
        """Update directory retention without replacing a writer or losing queued data."""
        if type(days) is not int or days < 0:
            raise ValueError("Log retention days must be a non-negative integer")
        with self._condition:
            if days != self._retention_days:
                self._retention_days = days
                self._maintenance_pending = days > 0
                self._next_retention_check = time.monotonic() + _RETENTION_CHECK_SECONDS
                self._condition.notify_all()

    def _retention_cutoff(self) -> int | None:
        """Return the oldest retained calendar ordinal, avoiding timedelta overflow."""
        with self._condition:
            days = self._retention_days
        if not days:
            return None
        return datetime.now(self.timezone).date().toordinal() - days + 1

    def _clean_expired_logs(self) -> None:
        """Remove expired known-category daily files; never recurse or follow links.

        Races with another process removing the same expired file are harmless.
        Other filesystem errors are counted locally and retried on the next scan,
        never propagated through a request or recursively sent to this logger.
        """
        cutoff = self._retention_cutoff()
        if cutoff is None:
            return
        remove_expired_logs(
            self.directory,
            categories={self.prefix + category for category in self._categories},
            cutoff_ordinal=cutoff,
            on_error=self._cleanup_failure,
        )

    def _cleanup_failure(self, error: OSError) -> None:
        """Count failed maintenance separately from failed writes and expired records."""
        with self._condition:
            self._counts["cleanup_failed"] += 1
            self._last_error = type(error).__name__

    def allow_categories(self, categories: Iterable[str]) -> None:
        """Accept validated host categories for submission and retention cleanup."""
        extra = validate_categories(categories)
        if extra - self._categories:
            with self._condition:
                self._categories = self._categories | extra

    def submit(self, category: str, created: float, payload: bytes, level: int) -> bool:
        """Offer prepared bytes without waiting for disk I/O or queue capacity.

        The producer applies text formatting before this call.
        A false result is a counted drop, including submissions after shutdown;
        true means accepted into memory and does not promise successful delivery.
        """
        if category not in self._categories:
            raise ValueError("Unknown log category")
        with self._condition:
            count_limit, byte_limit = self._max_records, self._max_bytes
            if level < logging.ERROR:
                count_limit -= self._reserve_records
                byte_limit -= self._reserve_bytes
            if self._closing or len(payload) > byte_limit:
                self._reject(level, "oversized" if len(payload) > byte_limit else None)
                return False
            if (
                len(self._queue) >= count_limit
                or self._bytes + len(payload) > byte_limit
            ):
                self._reject(level, "queue_full")
                return False
            self._queue.append((category, created, payload, level))
            self._bytes += len(payload)
            self._counts["accepted"] += 1
            # A new record also retries an undelivered diagnostic after disk recovery.
            self._report_requested |= self._totals() != self._reported
            self._condition.notify_all()
            return True

    def reject_format(self, level: int) -> None:
        """Account for a preparation failure without leaking its exception or input to stderr."""
        with self._condition:
            self._reject(level, "format_failed")

    def _reject(self, level: int, reason: str | None) -> None:
        """Count a dropped record and request diagnostics while the caller holds the lock."""
        self._counts["dropped"] += 1
        self._counts["dropped_error"] += int(level >= logging.ERROR)
        if reason:
            self._counts[reason] += 1
        self._report_requested = True
        self._condition.notify_all()

    def _totals(self) -> tuple[int, int, int]:
        """Return cumulative loss totals used to detect unreported delivery failures."""
        return (
            self._counts["dropped"],
            self._counts["write_failed"],
            self._counts["cleanup_failed"],
        )

    def status(self) -> dict:
        """Snapshot counters without exposing message contents; counts are process-local."""
        with self._condition:
            return {
                **self._counts,
                "queued": len(self._queue),
                "queued_bytes": self._bytes,
                "in_flight": self._busy,
                "last_error": self._last_error,
                "closing": self._closing,
                "alive": self._thread.is_alive(),
            }

    def flush(self, timeout: float = 5.0) -> bool:
        """Wait for pending work to finish, not for fsync or successful delivery.

        False means the timeout expired. Inspect write_failed/dropped separately:
        a drained queue can contain records whose disk writes failed.
        """
        deadline = time.monotonic() + timeout
        with self._condition:
            self._draining = True
            self._condition.notify_all()
            try:
                while (
                    self._queue
                    or self._busy
                    or self._maintenance_pending
                    or (self._report_requested and self._thread.is_alive())
                ):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    self._condition.wait(remaining)
                return True
            finally:
                self._draining = False

    def shutdown(self, timeout: float = 5.0) -> bool:
        """Stop admission and wait within the first shutdown call's shared deadline.

        Repeated callers cannot extend that deadline. False means the daemon is
        still draining or blocked in I/O; its remaining records are not guaranteed
        to survive process exit. This method does not interrupt a filesystem call.
        """
        with self._condition:
            self._closing = True
            if self._shutdown_deadline is None:
                self._shutdown_deadline = time.monotonic() + timeout
            remaining = max(0, min(timeout, self._shutdown_deadline - time.monotonic()))
            self._condition.notify_all()
        # CLI, multiprocessing and atexit may all call us; share the first deadline.
        self._thread.join(remaining)
        return not self._thread.is_alive()

    def _run(self) -> None:
        """Group nearby records while keeping the queue lock outside all filesystem work."""
        while True:
            with self._condition:
                if (
                    self._retention_days
                    and time.monotonic() >= self._next_retention_check
                ):
                    self._maintenance_pending = True
                while (
                    not self._queue
                    and not self._report_requested
                    and not self._closing
                    and not self._maintenance_pending
                ):
                    self._condition.wait(
                        max(0, self._next_retention_check - time.monotonic())
                        if self._retention_days
                        else None
                    )
                    if (
                        self._retention_days
                        and time.monotonic() >= self._next_retention_check
                    ):
                        self._maintenance_pending = True
                if (
                    self._closing
                    and not self._queue
                    and not self._report_requested
                    and not self._maintenance_pending
                ):
                    return
                if self._queue and not self._closing and not self._draining:
                    self._condition.wait(self._batch_interval)
                batch: list[tuple[str, float, bytes, int]] = []
                size = 0
                while self._queue and len(batch) < self._batch_records:
                    item = self._queue[0]
                    if batch and size + len(item[2]) > self._batch_bytes:
                        break
                    batch.append(self._queue.popleft())
                    size += len(item[2])
                self._bytes -= size
                self._busy = True
                self._report_requested = False
                maintenance = self._maintenance_pending
                self._maintenance_pending = False
                if maintenance:
                    self._next_retention_check = (
                        time.monotonic() + _RETENTION_CHECK_SECONDS
                    )
            try:
                if maintenance:
                    self._clean_expired_logs()
                self._write_batch(batch)
                self._report()
            finally:
                with self._condition:
                    self._busy = False
                    self._condition.notify_all()

    def _path(self, category: str, created: float) -> Path:
        """Choose the daily file from record time in the configured application timezone."""
        date = datetime.fromtimestamp(created, self.timezone)
        name = f"{self.prefix}{category}_{date:%Y%m%d}.log"
        return self.directory / name

    def _write_batch(self, batch: list[tuple[str, float, bytes, int]]) -> None:
        """Group records by file and account for failed writes without stopping the daemon."""
        grouped: dict[Path, list[bytes]] = {}
        cutoff = self._retention_cutoff()
        for category, created, payload, _level in batch:
            if (
                cutoff is not None
                and datetime.fromtimestamp(created, self.timezone).date().toordinal()
                < cutoff
            ):
                # A delayed batch must not resurrect files already removed by retention.
                with self._condition:
                    self._counts["expired"] += 1
                continue
            grouped.setdefault(self._path(category, created), []).append(payload)
        for path, payloads in grouped.items():
            try:
                self._append(path, b"".join(payloads))
            except Exception as error:  # noqa: BLE001 - Count loss and keep the writer alive.
                with self._condition:
                    self._counts["write_failed"] += len(payloads)
                    self._last_error = type(error).__name__
            else:
                with self._condition:
                    self._counts["written"] += len(payloads)

    def _append(self, path: Path, payload: bytes) -> None:
        """Append under an OS file lock; only this background thread waits for that lock.

        Reopen per batch to follow external file replacement. Forked children close
        inherited descriptors before using their own writer. Writes reach the OS page cache,
        not an fsync durability boundary. All project writers must use this path.
        """
        with _fork_gate:
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o666)
            _open_descriptors.add(descriptor)
        try:
            # Do not hold the fork gate while waiting for another process or a slow disk.
            fcntl.flock(descriptor, fcntl.LOCK_EX)
            view = memoryview(payload)
            while view:
                size = os.write(descriptor, view)
                if size == 0:
                    raise OSError("Log write made no progress")
                view = view[size:]
        finally:
            with _fork_gate:
                os.close(descriptor)
                _open_descriptors.discard(descriptor)

    def _report(self) -> None:
        """Write safe cumulative loss counters without recursively entering logging."""
        with self._condition:
            totals, counts = self._totals(), dict(self._counts)
        if totals == self._reported:
            return
        message = (
            f"logging_delivery dropped={counts['dropped']} "
            f"dropped_error={counts['dropped_error']} write_failed={counts['write_failed']}"
            f" cleanup_failed={counts['cleanup_failed']}"
        )
        record = logging.LogRecord("app", logging.ERROR, "", 0, message, (), None)
        record.request_id = "-"
        try:
            self._append(
                self._path("error", record.created),
                (LogFormatter(timezone=self.timezone.key).format(record) + "\n").encode(
                    "utf-8"
                ),
            )
        except Exception as error:  # noqa: BLE001 - Report failure without recursive logging.
            with self._condition:
                self._last_error = type(error).__name__
            # Retry on a subsequent enqueue/rejection, never spin against a failing disk.
        else:
            self._reported = totals


def _before_fork() -> None:
    """Prevent descriptor creation during fork using the logging-compatible lock order."""
    # Match logging's own fork/configuration lock order. Its registered before hook
    # runs after ours and reacquires this RLock; the parent releases both acquisitions.
    # Never hold the registry while waiting: dictConfig needs it to construct handlers.
    # CPython logging requires this private lock to preserve its fork lock order.
    logging._acquireLock()  # type: ignore[attr-defined]
    _fork_gate.acquire()


def _after_fork_parent() -> None:
    """Release the fork guards so the parent continues using its existing writers."""
    _fork_gate.release()
    # Paired with the logging lock acquired by _before_fork.
    logging._releaseLock()  # type: ignore[attr-defined]


def _after_fork_child() -> None:
    """Discard inherited writer state and descriptors without unlocking parent files."""
    global _writers, _registry_lock, _fork_gate, _finalizer, _open_descriptors
    # Close duplicates without LOCK_UN: unlocking a shared open-file description
    # here would release the parent's active flock too. The parent still owns its fd.
    for descriptor in _open_descriptors:
        os.close(descriptor)
    _open_descriptors = set()
    # Parent records belong to the parent; do not duplicate their inherited queue.
    # Python logging's earlier child hook has already reset its lock; do not release it.
    _writers = {}
    _registry_lock = threading.Lock()
    _fork_gate = threading.Lock()
    _finalizer = None


def get_writer(
    directory: str | Path,
    *,
    timezone: str = "UTC",
    retention_days: int = 0,
    categories: Iterable[str] = (),
    prefix: str = "",
) -> FileWriter:
    """Acquire a process-local writer and install process-exit/fork hooks lazily.

    Directory and timezone form the registry key so older queued records retain
    their original calendar routing during reconfiguration. retention_days initializes new writers; reconfiguration uses set_retention_days.
    Host categories are validated and added to the writer's accepted set.
    A stopped writer is replaced on demand; callers never transfer its queue into the replacement.
    """
    global _hooks_installed, _finalizer
    directory = Path(os.path.abspath(directory))
    key = (directory, timezone, prefix)
    with _registry_lock:
        if not _hooks_installed:
            atexit.register(shutdown_logging)
            os.register_at_fork(
                before=_before_fork,
                after_in_parent=_after_fork_parent,
                after_in_child=_after_fork_child,
            )
            _hooks_installed = True
        if _finalizer is None:
            # multiprocessing exits with os._exit; its finalizers run where atexit does not.
            _finalizer = Finalize(None, shutdown_logging, exitpriority=10)
        writer = _writers.get(key)
        if writer is None or not writer._thread.is_alive():
            writer = _writers[key] = FileWriter(
                directory,
                timezone=timezone,
                retention_days=retention_days,
                prefix=prefix,
            )
        writer.allow_categories(categories)
        return writer


def registered_writers(directory: str | Path | None = None) -> list[FileWriter]:
    """Snapshot existing writers without creating a thread or reopening a closed writer."""
    with _registry_lock:
        if directory is None:
            return list(_writers.values())
        directory = Path(os.path.abspath(directory))
        return [writer for (path, *_), writer in _writers.items() if path == directory]


def flush_logs(timeout: float = 5.0, *, directory: str | Path | None = None) -> bool:
    """Drain selected process-local queues within one shared deadline; inspect counters for loss."""
    deadline = time.monotonic() + timeout
    results = [
        writer.flush(max(0, deadline - time.monotonic()))
        for writer in registered_writers(directory)
    ]
    return all(results)


def shutdown_logging(
    timeout: float = 5.0, *, directory: str | Path | None = None
) -> bool:
    """Drain and stop selected writers within one deadline shared across all of them.

    Normal atexit and multiprocessing finalizers use the same function. Existing
    registry entries remain inspectable after shutdown; this call does not create
    writers or retry records that were already counted as delivery failures.
    """
    deadline = time.monotonic() + timeout
    results = [
        writer.shutdown(max(0, deadline - time.monotonic()))
        for writer in registered_writers(directory)
    ]
    return all(results)


def logging_status() -> dict:
    """Return queue/loss counters; non-UTC writers include their timezone in the key."""
    return {
        str(writer.directory)
        + (
            f" [{writer.timezone.key}]" if writer.timezone.key != "UTC" else ""
        ): writer.status()
        for writer in registered_writers(None)
    }
