"""Password hashing verifies credentials without accepting dummy hashes."""

import asyncio
import gc
import threading
import unittest
from contextvars import ContextVar
from unittest.mock import patch

from argon2 import PasswordHasher

from foundation.core.security.passwords import DUMMY_HASH, PasswordHashing


class PasswordTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_hash_retains_concurrency_slot(self):
        await self._check_cancelled_password_work("hash")

    async def test_cancelled_verify_retains_concurrency_slot(self):
        await self._check_cancelled_password_work("verify")

    async def _check_cancelled_password_work(self, method):
        passwords = PasswordHashing()
        loop = asyncio.get_running_loop()
        started = [asyncio.Event() for _ in range(3)]
        release = threading.Event()
        counter_lock = threading.Lock()
        calls = 0

        def blocked(*args):
            nonlocal calls
            with counter_lock:
                index = calls
                calls += 1
            loop.call_soon_threadsafe(started[index].set)
            if not release.wait(5):
                raise TimeoutError("Test did not release password worker")
            return "fixture-hash" if method == "hash" else True

        async def invoke():
            if method == "hash":
                return await passwords.hash("fixture-password")
            return await passwords.verify("fixture-hash", "fixture-password")

        tasks = []
        with patch.object(PasswordHasher, method, blocked):
            try:
                for index in range(2):
                    task = asyncio.create_task(invoke())
                    tasks.append(task)
                    await asyncio.wait_for(started[index].wait(), 1)
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(task, 1)
                third = asyncio.create_task(invoke())
                tasks.append(third)
                # A condition deadline detects premature admission; no
                # sleep determines when either worker enters or exits.
                with self.assertRaises(TimeoutError):
                    await asyncio.wait_for(started[2].wait(), 0.1)
                release.set()
                await asyncio.wait_for(started[2].wait(), 1)
                self.assertEqual(
                    await third, "fixture-hash" if method == "hash" else True
                )
            finally:
                release.set()
                await asyncio.gather(*tasks, return_exceptions=True)

    async def test_password_threads_copy_and_isolate_callers_context(self):
        value = ContextVar("password-test-context", default="outside")
        passwords = PasswordHashing()

        def hash_with_context(*args):
            observed = value.get()
            value.set("worker")
            return observed

        with patch.object(PasswordHasher, "hash", hash_with_context):
            token = value.set("request")
            try:
                self.assertEqual(await passwords.hash("fixture"), "request")
                self.assertEqual(value.get(), "request")
            finally:
                value.reset(token)

    async def test_executor_submission_failure_does_not_leak_slots(self):
        passwords = PasswordHashing()
        loop = asyncio.get_running_loop()
        with patch.object(
            loop, "run_in_executor", side_effect=RuntimeError("Executor unavailable")
        ):
            for _ in range(2):
                with self.assertRaisesRegex(RuntimeError, "Executor unavailable"):
                    await passwords.hash("fixture")
        encoded = await asyncio.wait_for(passwords.hash("fixture"), 1)
        self.assertTrue(await passwords.verify(encoded, "fixture"))

    async def test_late_worker_failure_keeps_cancellation_and_is_observed(self):
        passwords = PasswordHashing()
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        finished = asyncio.Event()
        release = threading.Event()
        unhandled = []
        previous = loop.get_exception_handler()
        loop.set_exception_handler(lambda _, context: unhandled.append(context))

        def fail_after_release(*args):
            loop.call_soon_threadsafe(started.set)
            try:
                if not release.wait(5):
                    raise TimeoutError("Test did not release password worker")
                raise RuntimeError("Late password failure")
            finally:
                loop.call_soon_threadsafe(finished.set)

        try:
            with patch.object(PasswordHasher, "hash", fail_after_release):
                task = asyncio.create_task(passwords.hash("fixture"))
                await asyncio.wait_for(started.wait(), 1)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 1)
                release.set()
                await asyncio.wait_for(finished.wait(), 1)
            encoded = await asyncio.wait_for(passwords.hash("fixture"), 1)
            self.assertTrue(await passwords.verify(encoded, "fixture"))
            del task
            gc.collect()
            self.assertEqual(unhandled, [])
        finally:
            release.set()
            loop.set_exception_handler(previous)

    async def test_corrupt_argon2_hash_performs_dummy_verification(self):
        passwords = PasswordHashing()
        verify = PasswordHasher.verify
        for stored in (
            "$argon2id$v=19$m=19456,t=2,p=1$broken$broken",
            "$argon2id$garbage",
        ):
            with (
                self.subTest(stored=stored),
                patch.object(
                    PasswordHasher, "verify", autospec=True, side_effect=verify
                ) as checked,
            ):
                self.assertFalse(await passwords.verify(stored, "wrong"))
                # Observe real library work without relying on machine timing.
                self.assertEqual(checked.call_count, 2)
                self.assertEqual(checked.call_args.args[1:], (DUMMY_HASH, "wrong"))

    async def test_valid_hash_password_mismatch_does_not_repeat_expensive_work(self):
        passwords = PasswordHashing()
        stored = await passwords.hash("correct")
        with patch.object(
            PasswordHasher,
            "verify",
            autospec=True,
            side_effect=PasswordHasher.verify,
        ) as checked:
            self.assertFalse(await passwords.verify(stored, "wrong"))
        self.assertEqual(checked.call_count, 1)

    async def test_argon2_verifies_and_rejects_missing_corrupt_and_wrong_password(self):
        passwords = PasswordHashing()
        encoded = await passwords.hash("test-password")
        self.assertTrue(encoded.startswith("$argon2id$"))
        self.assertTrue(await passwords.verify(encoded, "test-password"))
        self.assertFalse(await passwords.verify(encoded, "wrong"))
        self.assertFalse(await passwords.verify(None, "dummy-password-never-accepted"))
        self.assertFalse(await passwords.verify("", "dummy-password-never-accepted"))
        self.assertFalse(await passwords.verify("plain-password", "plain-password"))
        self.assertFalse(await passwords.verify(encoded, "x" * 1025))
        self.assertNotEqual(encoded, await passwords.hash("test-password"))
