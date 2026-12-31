"""Real local processes verify file locks, fork isolation and exit-time draining."""

import logging
import multiprocessing
import os
import re
import subprocess
import sys
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

from foundation.core.logging.formatting import LogFormatter
from foundation.core.logging.handlers import QueuedFileHandler
from foundation.core.logging.writer import (
    flush_logs,
    logging_status,
    shutdown_logging,
)


def record_for(producer, index):
    record = logging.LogRecord(
        "probe", logging.ERROR, "", 0, f"job-{producer}-{index}", (), None
    )
    record.created = datetime(2026, 10, 29, 12, 0, 0, 123000, tzinfo=UTC).timestamp()
    record.request_id = f"request-{producer}"
    record.connection = "analytics"
    record.duration_ms = 1.25
    record.exception_text = (
        f"trace-{producer}-{index}\n" + str(producer) * 12000 + "\nend"
    )
    return record


def concurrent_producer(directory, producer):
    handler = QueuedFileHandler(directory, "sql_err")
    original_write = os.write
    # Force many partial writes so missing interprocess locking would split records.
    with patch(
        "foundation.core.logging.writer.os.write",
        side_effect=lambda fd, data: original_write(fd, data[:97]),
    ):
        for index in range(20):
            handler.handle(record_for(producer, index))
        if not flush_logs(timeout=10):
            raise RuntimeError("Test writer did not drain")
    if next(iter(logging_status().values()))["write_failed"]:
        raise RuntimeError("Test writer failed")


def inherited_producer(handler):
    record = logging.LogRecord("probe", logging.INFO, "", 0, "child-only", (), None)
    handler.handle(record)
    # No explicit drain: multiprocessing finalization must deliver this record.


class MultiprocessLoggingTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.addCleanup(shutdown_logging, directory=self.directory)

    def wait_process(self, process):
        process.join(15)
        if process.is_alive():
            process.terminate()
            process.join(3)
            self.fail("Isolated logging process timed out")
        self.assertEqual(process.exitcode, 0)

    def test_independent_processes_keep_large_multiline_records_intact(self):
        context = multiprocessing.get_context("spawn")
        processes = [
            context.Process(target=concurrent_producer, args=(str(self.directory), i))
            for i in range(3)
        ]
        for process in processes:
            process.start()
        for process in processes:
            self.wait_process(process)
        content = (self.directory / "sql_err_20261029.log").read_text()
        records = [
            part
            for part in re.split(r"(?=2026-10-29 12:00:00\.123\[ERROR\])", content)
            if part
        ]
        expected = [
            LogFormatter().format(record_for(i, n)) + "\n"
            for i in range(3)
            for n in range(20)
        ]
        self.assertCountEqual(records, expected)

    def test_fork_restarts_writer_without_replaying_parent_queue(self):
        handler = QueuedFileHandler(self.directory, "access")
        handler.handle(
            logging.LogRecord("probe", logging.INFO, "", 0, "parent-only", (), None)
        )
        process = multiprocessing.get_context("fork").Process(
            target=inherited_producer, args=(handler,)
        )
        process.start()
        self.wait_process(process)
        self.assertTrue(flush_logs(directory=self.directory))
        content = next(self.directory.glob("access_*.log")).read_text()
        self.assertEqual(content.count("parent-only"), 1)
        self.assertEqual(content.count("child-only"), 1)
        self.assertEqual(logging_status()[str(self.directory)]["accepted"], 1)

    def test_short_lived_python_process_drains_without_explicit_flush(self):
        script = """
import logging,sys
from foundation.core.logging.handlers import QueuedFileHandler
handler=QueuedFileHandler(sys.argv[1], 'server')
for index in range(80):
    handler.handle(logging.LogRecord('probe', logging.INFO, '', 0, f'exit-{index}', (), None))
"""
        result = subprocess.run(
            [sys.executable, "-B", "-c", script, str(self.directory)],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        lines = next(self.directory.glob("server_*.log")).read_text().splitlines()
        self.assertEqual(len(lines), 80)
        self.assertTrue(lines[-1].endswith("exit-79"))

    def test_fork_during_dictconfig_does_not_invert_logging_and_registry_locks(self):
        script = """
import logging, logging.config, os, sys, threading, time
from foundation.core.logging.handlers import QueuedFileHandler
from foundation.core.logging.writer import get_writer, shutdown_logging
directory=sys.argv[1]
get_writer(directory)
entered, release, starting=threading.Event(), threading.Event(), threading.Event()
main_id=threading.get_ident()
def factory():
    entered.set()
    if not release.wait(3):
        raise RuntimeError('test synchronization failed')
    return QueuedFileHandler(directory, 'access')
def configure():
    logging.config.dictConfig({'version':1, 'handlers':{'q':{'()':factory}},
                              'root':{'level':'INFO','handlers':['q']}})
def unlock_when_fork_waits_for_logging():
    starting.wait(3)
    deadline=time.monotonic()+3
    while time.monotonic()<deadline:
        frame=sys._current_frames().get(main_id)
        while frame:
            if frame.f_code.co_name=='_acquireLock' and frame.f_globals.get('__name__')=='logging':
                release.set()
                return
            frame=frame.f_back
        threading.Event().wait(0.001)
thread=threading.Thread(target=configure,daemon=True)
thread.start()
assert entered.wait(3)
threading.Thread(target=unlock_when_fork_waits_for_logging,daemon=True).start()
starting.set()
child=os.fork()
if child==0:
    logging.info('child after concurrent config')
    assert shutdown_logging()
    os._exit(0)
_,status=os.waitpid(child,0)
assert status==0
thread.join(2)
assert not thread.is_alive()
assert shutdown_logging()
"""
        result = subprocess.run(
            [sys.executable, "-B", "-c", script, str(self.directory)],
            check=False,
            capture_output=True,
            text=True,
            timeout=8,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            "child after concurrent config",
            next(self.directory.glob("access_*.log")).read_text(),
        )

    def test_fork_during_write_closes_child_descriptor_without_unlocking_parent(self):
        script = """
import fcntl, logging, os, select, sys, threading
from pathlib import Path
from foundation.core.logging import writer
from foundation.core.logging.handlers import QueuedFileHandler
directory=Path(sys.argv[1])
handler=QueuedFileHandler(directory,'access')
entered,release=threading.Event(),threading.Event()
original_write=os.write
def slow(fd,data):
    entered.set()
    if not release.wait(4):
        raise RuntimeError('disk gate not released')
    return original_write(fd,data)
os.write=slow
handler.handle(logging.LogRecord('probe',logging.INFO,'',0,'parent pending',(),None))
assert entered.wait(3)
read_pipe,write_pipe=os.pipe()
child=os.fork()
if child==0:
    assert not writer._open_descriptors
    descriptor=os.open(next(directory.glob('access_*.log')),os.O_WRONLY)
    try:
        try:
            fcntl.flock(descriptor,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            original_write(write_pipe,b'locked')
        else:
            original_write(write_pipe,b'unlocked')
    finally:
        os.close(descriptor)
    os._exit(0)
os.close(write_pipe)
assert select.select([read_pipe],[],[],2)[0], 'fork waited for disk write'
assert os.read(read_pipe,32)==b'locked', 'child released parent flock'
release.set()
assert writer.shutdown_logging()
_,status=os.waitpid(child,0)
assert status==0
"""
        result = subprocess.run(
            [sys.executable, "-B", "-c", script, str(self.directory)],
            check=False,
            capture_output=True,
            text=True,
            timeout=8,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
