"""Native Depends resolution outside HTTP owns one execution scope."""

import asyncio
import inspect
import threading
import unittest
from contextvars import ContextVar
from unittest.mock import patch

import anyio
import anyio.lowlevel
from fastapi import Depends, Request

from foundation.core.resources.injection import DependencyInvoker, invoke


class InjectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_worker_plan_reuses_declarations_but_reopens_each_resource(self):
        inspected = []
        closed = []

        class Source:
            @property
            def __signature__(self):
                inspected.append(True)
                return inspect.Signature()

            async def __call__(self):
                value = object()
                try:
                    yield value
                finally:
                    closed.append(value)

        source = Source()

        async def handler(first=Depends(source), second=Depends(source)):
            self.assertIs(first, second)
            return first

        run = DependencyInvoker(handler)
        first = await run()
        initial_inspections = len(inspected)
        second = await run()
        self.assertGreater(initial_inspections, 0)
        self.assertEqual(len(inspected), initial_inspections)
        self.assertIsNot(first, second)
        self.assertEqual(closed, [first, second])

        async def replacement():
            return "replacement"

        self.assertEqual(
            await run(dependency_overrides={source: replacement}), "replacement"
        )
        self.assertIsNot(await run(), second)

    async def test_distinct_declarations_using_one_replacement_keep_native_cache_identity(
        self,
    ):
        async def left():
            return None

        async def right():
            return None

        async def replacement():
            yield object()

        async def handler(a=Depends(left), b=Depends(right), same=Depends(left)):
            return a, b, same

        a, b, same = await invoke(
            handler, dependency_overrides={left: replacement, right: replacement}
        )
        self.assertIs(a, same)
        self.assertIsNot(a, b)

    async def test_level_cancellation_finishes_cleanup_on_the_acquiring_task(self):
        context = ContextVar("test_owned_resource")
        entered = anyio.Event()
        closed = []

        async def resource():
            task = asyncio.current_task()
            token = context.set("active")
            with anyio.CancelScope():
                try:
                    yield
                finally:
                    await anyio.lowlevel.checkpoint()
                    self.assertIs(task, asyncio.current_task())
                    context.reset(token)
                    closed.append(True)

        async def handler(dep=Depends(resource)):
            self.assertEqual(context.get(), "active")
            entered.set()
            await anyio.sleep_forever()

        async with anyio.create_task_group() as group:
            group.start_soon(invoke, handler)
            await entered.wait()
            group.cancel_scope.cancel()
        self.assertEqual(closed, [True])

    async def test_pre_cancelled_scope_does_not_start_providers(self):
        events = []

        async def resource():
            events.append("open")
            yield

        async def handler(dep=Depends(resource)):
            events.append("work")

        with anyio.CancelScope() as scope:
            scope.cancel()
            await invoke(handler)
        self.assertEqual(events, [])

    async def test_repeated_cancellation_while_exiting_drains_then_propagates(self):
        work, exiting, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
        closed = []

        async def resource():
            try:
                yield
            finally:
                exiting.set()
                await finish.wait()
                closed.append(True)

        async def handler(dep=Depends(resource)):
            work.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(invoke(handler))
        await work.wait()
        task.cancel("first")
        await exiting.wait()
        task.cancel("second")
        finish.set()
        with self.assertRaises(asyncio.CancelledError) as caught:
            await task
        self.assertEqual(caught.exception.args, ("first",))
        self.assertEqual(closed, [True])

    async def test_stalled_dependency_exit_expires_and_older_dependency_finishes(self):
        closed = []

        async def outer():
            try:
                yield
            finally:
                closed.append(True)

        async def stuck():
            try:
                yield
            finally:
                await asyncio.Event().wait()

        async def handler(first=Depends(outer), second=Depends(stuck)):
            raise ValueError("primary")

        with (
            patch("foundation.core.resources.injection._DEPENDENCY_EXIT_SECONDS", 0.01),
            self.assertRaisesRegex(ValueError, "primary") as caught,
        ):
            await invoke(handler)
        self.assertIn("TimeoutError", "\n".join(caught.exception.__notes__))
        self.assertEqual(closed, [True])

    async def test_nested_service_cache_and_explicit_arguments(self):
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

        async def handler(payload, service=Depends(Service), value=Depends(resource)):
            self.assertIs(service.value, value)
            self.assertEqual(events, ["open"])
            return payload

        self.assertEqual(await invoke(handler, 42), 42)
        self.assertEqual(events, ["open", "close"])

    async def test_class_dependencies_are_constructed_on_the_event_loop(self):
        threads = []

        class Repository:
            def __init__(self):
                threads.append(threading.get_ident())

        class Service:
            def __init__(self, first=Depends(Repository), second=Depends(Repository)):
                threads.append(threading.get_ident())
                self.shared = first is second

        async def replacement():
            return Repository()

        async def handler(service=Depends(Service)):
            return service.shared

        self.assertTrue(await invoke(handler))
        self.assertTrue(
            await invoke(handler, dependency_overrides={Repository: replacement})
        )
        self.assertEqual(set(threads), {threading.get_ident()})

    async def test_failure_reaches_generator_cleanup(self):
        await self.assert_failure_cleanup(ValueError)

    async def test_cancellation_reaches_generator_cleanup(self):
        await self.assert_failure_cleanup(asyncio.CancelledError)

    async def assert_failure_cleanup(self, failure):
        events = []

        async def resource():
            try:
                yield object()
            except failure:
                events.append("failed")
                raise
            finally:
                events.append("closed")

        async def handler(value=Depends(resource)):
            raise failure()

        with self.assertRaises(failure):
            await invoke(handler)
        self.assertEqual(events, ["failed", "closed"])

    async def test_overrides_uncached_dependencies_and_scope_isolation(self):
        async def source():
            self.fail("Overridden provider must not execute")

        async def replacement():
            return object()

        async def handler(a=Depends(source), b=Depends(source, use_cache=False)):
            self.assertIsNot(a, b)
            return a

        results = await asyncio.gather(
            *(
                invoke(handler, dependency_overrides={source: replacement})
                for _ in range(2)
            )
        )
        self.assertIsNot(results[0], results[1])

    async def test_rejects_http_dependencies_before_side_effects(self):
        events = []

        async def resource():
            events.append("opened")

        async def http_dependency(request: Request):
            return request

        async def handler(a=Depends(resource), b=Depends(http_dependency)):
            self.fail("HTTP context cannot be fabricated for a command")

        with self.assertRaisesRegex(ValueError, "HTTP"):
            await invoke(handler)
        self.assertEqual(events, [])

    async def test_explicit_dependency_skips_resolution_and_plain_handlers_work(self):
        async def source():
            self.fail("Explicit arguments take precedence")

        async def handler(value=Depends(source)):
            return value

        async def plain(*args):
            return args

        self.assertEqual(await invoke(handler, "explicit"), "explicit")
        self.assertEqual(await invoke(plain, 1, 2), (1, 2))

    async def test_dependency_cannot_turn_handler_failure_into_success(self):
        async def suppressing_resource():
            try:
                yield object()
            except ValueError:
                pass

        async def handler(value=Depends(suppressing_resource)):
            raise ValueError("handler failed")

        with self.assertRaisesRegex(ValueError, "handler failed"):
            await invoke(handler)

    async def test_native_function_scope_and_failed_resolution_unwind(self):
        events = []

        async def request_resource():
            try:
                yield object()
            finally:
                events.append("request closed")

        async def function_resource(value=Depends(request_resource)):
            try:
                yield value
            finally:
                events.append("function closed")

        async def handler(value=Depends(function_resource, scope="function")):
            events.append("handler")

        await invoke(handler)
        self.assertEqual(events, ["handler", "function closed", "request closed"])

        async def rejected(value=Depends(request_resource)):
            raise ValueError("provider failed")

        async def unreachable(value=Depends(rejected)):
            self.fail("Failed resolution must not invoke handler")

        with self.assertRaisesRegex(ValueError, "provider failed"):
            await invoke(unreachable)
        self.assertEqual(events[-1], "request closed")

    async def test_cleanup_failure_cannot_be_suppressed_by_another_dependency(self):
        events = []

        async def outer():
            try:
                yield object()
            except ValueError:
                events.append("attempted suppression")
            finally:
                events.append("outer closed")

        async def inner(value=Depends(outer)):
            try:
                yield value
            finally:
                events.append("inner closed")
                raise ValueError("cleanup failed")

        async def handler(value=Depends(inner)):
            events.append("handler")

        with self.assertRaisesRegex(ValueError, "cleanup failed"):
            await invoke(handler)
        self.assertEqual(
            events, ["handler", "inner closed", "attempted suppression", "outer closed"]
        )

    async def test_execution_uses_a_snapshot_of_validated_overrides(self):
        overrides = {}

        async def source():
            return "original"

        async def replacement():
            return "validated"

        async def http_replacement(request: Request):
            self.fail("Override mutation must not bypass the HTTP dependency check")

        async def mutate():
            overrides[source] = http_replacement

        async def handler(first=Depends(mutate), value=Depends(source)):
            return value

        overrides[source] = replacement
        self.assertEqual(
            await invoke(handler, dependency_overrides=overrides), "validated"
        )

    async def test_replacement_http_dependency_is_rejected_before_opening_resources(
        self,
    ):
        events = []

        async def first():
            events.append("opened")

        async def source():
            return object()

        async def replacement(request: Request):
            return request

        async def handler(value=Depends(first), other=Depends(source)):
            self.fail("HTTP-dependent replacement must fail preflight")

        with self.assertRaisesRegex(ValueError, "HTTP"):
            await invoke(handler, dependency_overrides={source: replacement})
        self.assertEqual(events, [])

    async def test_class_constructor_failure_closes_its_dependencies(self):
        events = []

        async def resource():
            try:
                yield object()
            finally:
                events.append("closed")

        class BrokenService:
            def __init__(self, value=Depends(resource)):
                raise ValueError("construction failed")

        async def handler(service: BrokenService = Depends()):
            self.fail("Unconstructed service must not reach the handler")

        with self.assertRaisesRegex(ValueError, "construction failed"):
            await invoke(handler)
        self.assertEqual(events, ["closed"])

    async def test_cancellation_during_dependency_setup_closes_acquired_resources(self):
        ready = asyncio.Event()
        closed = []

        async def resource():
            try:
                yield object()
            finally:
                closed.append(True)

        async def pending(value=Depends(resource)):
            ready.set()
            await asyncio.Event().wait()

        async def handler(value=Depends(pending)):
            self.fail("Cancelled setup must not reach the handler")

        task = asyncio.create_task(invoke(handler))
        try:
            await asyncio.wait_for(ready.wait(), 1)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(closed, [True])

    async def test_sync_generator_cannot_suppress_function_scope_cleanup_failure(self):
        closed = []

        def request_resource():
            try:
                yield object()
            except ValueError:
                pass
            finally:
                closed.append("request")

        async def function_resource(value=Depends(request_resource)):
            try:
                yield value
            finally:
                closed.append("function")
                raise ValueError("function cleanup failed")

        async def handler(value=Depends(function_resource, scope="function")):
            return "success"

        with self.assertRaisesRegex(ValueError, "function cleanup failed"):
            await invoke(handler)
        self.assertEqual(closed, ["function", "request"])

    async def test_sync_generator_exits_in_thread_and_observes_handler_cancellation(
        self,
    ):
        events = []
        loop_thread = threading.get_ident()

        def resource():
            try:
                yield
            except asyncio.CancelledError:
                events.append(("cancelled", threading.get_ident()))
                raise

        async def handler(value=Depends(resource)):
            raise asyncio.CancelledError()

        with self.assertRaises(asyncio.CancelledError):
            await invoke(handler)
        self.assertEqual([event for event, _ in events], ["cancelled"])
        self.assertNotEqual(events[0][1], loop_thread)

    async def test_cancelled_sync_acquisition_closes_before_returning(self):
        loop = asyncio.get_running_loop()
        entering, release = asyncio.Event(), threading.Event()
        closed = []

        def resource():
            loop.call_soon_threadsafe(entering.set)
            if not release.wait(5):
                raise TimeoutError("Fixture was not released")
            try:
                yield
            finally:
                closed.append(True)

        async def handler(value=Depends(resource)):
            self.fail("Cancelled acquisition reached the handler")

        task = asyncio.create_task(invoke(handler))
        try:
            await asyncio.wait_for(entering.wait(), 5)
            task.cancel()
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
        self.assertTrue(task.cancelled())
        self.assertEqual(closed, [True])

    async def test_cleanup_error_preserves_original_handler_failure(self):
        await self.assert_cleanup_preserves_failure(ValueError("handler failed"))

    async def test_cleanup_error_does_not_convert_cancellation_into_retryable_error(
        self,
    ):
        await self.assert_cleanup_preserves_failure(asyncio.CancelledError())

    async def assert_cleanup_preserves_failure(self, failure):
        cleanup_error = OSError("cleanup failed")

        async def resource():
            try:
                yield object()
            finally:
                raise cleanup_error

        async def handler(value=Depends(resource)):
            raise failure

        with self.assertRaises(type(failure)) as caught:
            await invoke(handler)
        self.assertIs(caught.exception, failure)
        self.assertIn(str(cleanup_error), "\n".join(caught.exception.__notes__))
