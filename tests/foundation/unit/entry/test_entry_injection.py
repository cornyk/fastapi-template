"""CLI and task dispatch use the same service declaration as HTTP."""

import argparse
import asyncio
import unittest
from types import ModuleType
from unittest.mock import patch

from fastapi import Depends

from foundation.core.exceptions.server_error import ServerError
from foundation.core.resources.bindings import get_runtime
from foundation.entry.cli.command import Command
from foundation.services.queue.messages import TaskMessage
from tests.foundation.queue_fakes import Reservation, process_with_policy
from tests.foundation.support import FixtureHandler, run_commands


class CLIInjectionTests(unittest.TestCase):
    def test_command_awaits_service_and_closes_dependencies(self):
        events = []

        async def resource():
            events.append("open")
            try:
                yield object()
            finally:
                events.append("close")

        class Service:
            def __init__(self, value=Depends(resource)):
                self.value = value

            async def run(self):
                events.append("run")
                return 7

        async def handler(args: argparse.Namespace, service=Depends(Service)):
            self.assertEqual(args.command, "demo")
            return await service.run()

        with patch(
            "foundation.entry.cli.discovery.discover_commands",
            return_value={"demo": Command("demo", "Example command", handler)},
        ):
            self.assertEqual(
                run_commands(
                    ModuleType("fixture"),
                    ["demo"],
                    exception_handler=FixtureHandler(),
                ),
                7,
            )
        self.assertEqual(events, ["open", "run", "close"])


class WorkerInjectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_each_attempt_has_new_resources_closed_before_acknowledgment(self):
        events = []
        values = []
        runtime = object()
        failed = True

        async def resource(received=Depends(get_runtime)):
            self.assertIs(received, runtime)
            value = object()
            values.append(value)
            try:
                yield value
            finally:
                self.assertEqual(reservation.actions, [])
                events.append("close")

        async def handler(runtime, message, value=Depends(resource)):
            events.append("run")
            if failed:
                raise ServerError(-1005, "retry fixture")

        for _attempt in range(2):
            reservation = Reservation(
                TaskMessage("demo", {}, task_id="fixture").encode()
            )
            if failed:
                with self.assertLogs("app", level="ERROR"):
                    await process_with_policy(
                        runtime,
                        reservation,
                        {"demo": handler},
                        max_attempts=3,
                        retry_delay=1,
                        exception_handler=FixtureHandler(),
                        retryable_codes=frozenset({-1005}),
                    )
                self.assertEqual(reservation.actions, [("release", 1)])
            else:
                await process_with_policy(
                    runtime,
                    reservation,
                    {"demo": handler},
                    max_attempts=3,
                    retry_delay=1,
                    exception_handler=FixtureHandler(),
                    retryable_codes=frozenset({-1005}),
                )
                self.assertEqual(reservation.actions, ["delete"])
            failed = False
        self.assertEqual(events, ["run", "close", "run", "close"])
        self.assertIsNot(values[0], values[1])

    async def test_cancel_unwinds_dependencies_without_acknowledgment(self):
        started = asyncio.Event()
        closed = asyncio.Event()
        reservation = Reservation(TaskMessage("demo", {}, task_id="fixture").encode())

        async def resource():
            try:
                yield object()
            finally:
                closed.set()

        async def handler(runtime, message, value=Depends(resource)):
            started.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(
            process_with_policy(
                None,
                reservation,
                {"demo": handler},
                max_attempts=3,
                retry_delay=1,
                exception_handler=FixtureHandler(),
            )
        )
        try:
            await asyncio.wait_for(started.wait(), 1)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertTrue(closed.is_set())
        self.assertEqual(reservation.actions, [])

    async def test_cleanup_failure_buries_task_instead_of_acknowledging_success(self):
        reservation = Reservation(TaskMessage("demo", {}, task_id="fixture").encode())
        events = []

        async def outer():
            try:
                yield object()
            except ValueError:
                pass
            finally:
                self.assertEqual(reservation.actions, [])
                events.append("outer closed")

        async def resource(value=Depends(outer)):
            try:
                yield value
            finally:
                events.append("inner closed")
                raise ValueError("resource cleanup failed")

        async def handler(runtime, message, value=Depends(resource)):
            events.append("handler")

        with self.assertLogs("app", level="ERROR"):
            await process_with_policy(
                None,
                reservation,
                {"demo": handler},
                max_attempts=3,
                retry_delay=1,
                exception_handler=FixtureHandler(),
            )
        self.assertEqual(events, ["handler", "inner closed", "outer closed"])
        self.assertEqual(reservation.actions, ["bury"])

    async def test_cancel_with_cleanup_failure_neither_acknowledges_nor_retries(self):
        reservation = Reservation(TaskMessage("demo", {}, task_id="fixture").encode())
        ready = asyncio.Event()
        cleanup_error = OSError("cleanup failed")

        async def resource():
            try:
                yield object()
            finally:
                raise cleanup_error

        async def handler(runtime, message, value=Depends(resource)):
            ready.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(
            process_with_policy(
                None,
                reservation,
                {"demo": handler},
                max_attempts=3,
                retry_delay=1,
                exception_handler=FixtureHandler(),
            )
        )
        try:
            await asyncio.wait_for(ready.wait(), 1)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError) as caught:
                await task
        self.assertIn(str(cleanup_error), "\n".join(caught.exception.__notes__))
        self.assertEqual(reservation.actions, [])
