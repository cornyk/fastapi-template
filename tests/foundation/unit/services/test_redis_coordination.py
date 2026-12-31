"""Redis locks and rate limits: argument rules, lock control flow, HTTP 429.

Atomic Redis semantics (owner-checked release, renewal, concurrent limits)
are verified against real Redis in the opt-in integration suite; these unit
tests cover validation and the control flow around those calls.
"""

import asyncio
import time
import unittest
from contextlib import nullcontext

import httpx
from fastapi import Depends, FastAPI

from foundation.services.redis.counters import RateLimitResult, RedisCounters
from foundation.services.redis.locks import (
    LockLost,
    LockUnavailable,
    RedisLock,
    RedisLocks,
)
from foundation.services.redis.provider import get_redis
from foundation.services.redis.rate_limit import (
    sliding_window_limit,
    token_bucket_limit,
)


class FakeRedis:
    """Accepts SET NX while free; owner-checked scripts answer as configured."""

    def __init__(self, *, free=True, script_result=1):
        self.free = free
        self.script_result = script_result
        self.calls = []

    async def set(self, key, value, *, nx, px):
        self.calls.append(("set", key, px))
        return self.free

    async def eval(self, script, numkeys, *args):
        self.calls.append(("eval", args))
        result = self.script_result
        return result() if callable(result) else result


class LockValidationTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_arguments_fail_before_io(self):
        redis = FakeRedis()
        locks = RedisLocks(redis)
        for kwargs in (
            {"key": "", "ttl": 1},
            {"key": "job", "ttl": 0},
            {"key": "job", "ttl": True},
            {"key": "job", "ttl": 1, "wait": -1},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                await locks.acquire(**kwargs)
        self.assertEqual(redis.calls, [])

    async def test_acquire_uses_millisecond_expiry_and_bounded_wait(self):
        redis = FakeRedis(free=False)
        locks = RedisLocks(redis)
        async with asyncio.timeout(2):
            self.assertIsNone(await locks.acquire("job", ttl=1.5, wait=0.12))
        attempts = [call for call in redis.calls if call[0] == "set"]
        self.assertGreater(len(attempts), 1)
        self.assertTrue(all(call[2] == 1500 for call in attempts))
        redis.free = True
        lock = await locks.acquire("job", ttl=2)
        self.assertIsInstance(lock, RedisLock)
        self.assertEqual((lock.key, lock.ttl, lock.lost), ("job", 2.0, False))


class LockHoldTests(unittest.IsolatedAsyncioTestCase):
    async def test_busy_lock_raises_unavailable(self):
        with self.assertRaises(LockUnavailable):
            async with RedisLocks(FakeRedis(free=False)).hold("job", ttl=1):
                self.fail("must not enter")

    async def test_failures_release_and_propagate_the_original_error(self):
        redis = FakeRedis()
        with self.assertRaisesRegex(RuntimeError, "business failure"):
            async with RedisLocks(redis).hold("job", ttl=1, renew=False):
                raise RuntimeError("business failure")
        self.assertEqual([call[0] for call in redis.calls], ["set", "eval"])

    async def test_expired_lock_is_reported_after_successful_work(self):
        # The owner-checked release finds another owner (or none): work overlapped.
        with self.assertRaises(LockLost):
            async with RedisLocks(FakeRedis(script_result=0)).hold(
                "job", ttl=1, renew=False
            ):
                pass

    async def test_release_failure_never_hides_the_blocks_own_error(self):
        class BrokenRelease(FakeRedis):
            async def eval(self, script, numkeys, *args):
                raise ConnectionError("redis went away")

        with self.assertRaisesRegex(ValueError, "business failure") as caught:
            async with RedisLocks(BrokenRelease()).hold("job", ttl=1, renew=False):
                raise ValueError("business failure")
        self.assertIn("Lock release failed", "\n".join(caught.exception.__notes__))

    async def test_failed_renewal_marks_the_lock_lost(self):
        redis = FakeRedis(script_result=0)
        with self.assertRaises(LockLost):
            async with RedisLocks(redis).hold("job", ttl=0.03) as lock:
                await asyncio.sleep(0.08)
                self.assertTrue(lock.lost)
                with self.assertRaises(LockLost):
                    lock.ensure_held()

    async def test_transient_renewal_failure_keeps_an_owned_lock(self):
        # One lost command says nothing about ownership; the key is still ours.
        recovered = asyncio.Event()
        replies = [ConnectionError("fixture network blip")]

        def reply():
            if replies:
                raise replies.pop()
            recovered.set()
            return 1

        async with RedisLocks(FakeRedis(script_result=reply)).hold(
            "job", ttl=0.3
        ) as lock:
            async with asyncio.timeout(5):
                await recovered.wait()
            lock.ensure_held()

    async def test_renewal_failing_past_the_expiry_marks_the_lock_lost(self):
        class Unreachable(FakeRedis):
            async def eval(self, script, numkeys, *args):
                self.calls.append(("eval", args))
                # Renewals carry the new TTL; the final release does not.
                if len(args) == 3:
                    raise ConnectionError("fixture outage")
                return self.script_result

        for still_ours in (0, 1):
            redis = Unreachable(script_result=still_ours)
            # Finding our token at release proves the lock was never taken over.
            expected = nullcontext() if still_ours else self.assertRaises(LockLost)
            with self.subTest(still_ours=still_ours), expected:
                async with RedisLocks(redis).hold("job", ttl=0.1) as lock:
                    async with asyncio.timeout(5):
                        while not lock.lost:
                            await asyncio.sleep(0.01)
                    self.assertGreaterEqual(time.monotonic(), lock.held_until)
                    with self.assertRaises(LockLost):
                        lock.ensure_held()
            renewals = [call for call in redis.calls if len(call[1]) == 3]
            self.assertGreater(len(renewals), 1)

    async def test_hanging_renewal_cannot_hide_an_expired_lock(self):
        class Hanging(FakeRedis):
            async def eval(self, script, numkeys, *args):
                if len(args) == 3:
                    await asyncio.Event().wait()
                return 0

        with self.assertRaises(LockLost):
            async with RedisLocks(Hanging()).hold("job", ttl=0.1) as lock:
                async with asyncio.timeout(5):
                    while not lock.lost:
                        await asyncio.sleep(0.01)

    async def test_confirmed_expiry_counts_from_before_the_command(self):
        class Slow(FakeRedis):
            async def set(self, key, value, *, nx, px):
                await asyncio.sleep(0.05)
                return True

        started = time.monotonic()
        lock = await RedisLocks(Slow()).acquire("job", ttl=10)
        self.assertLess(lock.held_until, time.monotonic() + 10 - 0.04)
        self.assertGreaterEqual(lock.held_until, started + 10)

    async def test_renewal_keeps_a_long_block_owned(self):
        redis = FakeRedis(script_result=1)
        async with RedisLocks(redis).hold("job", ttl=0.03) as lock:
            await asyncio.sleep(0.08)
            lock.ensure_held()
        extends = [call for call in redis.calls if call[0] == "eval"]
        # At least two renewals plus the final release.
        self.assertGreaterEqual(len(extends), 3)

    async def test_cancelled_owner_still_releases(self):
        redis = FakeRedis()
        entered = asyncio.Event()

        async def owner():
            async with RedisLocks(redis).hold("job", ttl=5):
                entered.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(owner())
        await entered.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)
        self.assertEqual(redis.calls[-1][0], "eval")


class CounterValidationTests(unittest.IsolatedAsyncioTestCase):
    async def test_limits_reject_invalid_arguments_before_io(self):
        redis = FakeRedis()
        counters = RedisCounters(redis)
        for call in (
            counters.sliding_window("", limit=1, window=1),
            counters.sliding_window("k", limit=0, window=1),
            counters.sliding_window("k", limit=1, window=1.5),
            counters.token_bucket("k", capacity=1, rate=0),
            counters.token_bucket("k", capacity=1, rate=1, cost=2),
        ):
            with self.assertRaises(ValueError):
                await call
        self.assertEqual(redis.calls, [])


class FakeCounters:
    def __init__(self, result):
        self.result = result
        self.keys = []

    async def sliding_window(self, key, *, limit, window):
        self.keys.append(key)
        return self.result

    async def token_bucket(self, key, *, capacity, rate):
        self.keys.append(key)
        return self.result


class RateLimitDependencyTests(unittest.IsolatedAsyncioTestCase):
    async def call(self, dependency, result):
        counters = FakeCounters(result)
        app = FastAPI()

        @app.get("/limited", dependencies=[Depends(dependency)])
        async def limited():
            return {"ok": True}

        async def fake_redis():
            return type("Client", (), {"counters": counters})()

        app.dependency_overrides[get_redis()] = fake_redis
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, client=("203.0.113.9", 1234)),
            base_url="http://test",
        ) as client:
            return await client.get("/limited"), counters

    async def test_allowed_requests_pass_and_rejected_ones_get_429(self):
        for dependency in (
            sliding_window_limit("login", limit=5, window=60),
            token_bucket_limit("login", capacity=5, rate=1),
        ):
            with self.subTest(dependency=dependency.__qualname__):
                response, counters = await self.call(
                    dependency, RateLimitResult(True, 4, 0)
                )
                self.assertEqual(response.status_code, 200)
                response, _ = await self.call(dependency, RateLimitResult(False, 0, 7))
                self.assertEqual(response.status_code, 429)
                self.assertEqual(response.headers["Retry-After"], "7")
                # Keys are scoped and hashed; the client address is never stored.
                (key,) = counters.keys
                self.assertTrue(key.startswith("rate-limit:login:"))
                self.assertNotIn("203.0.113.9", key)

    async def test_namespace_separates_applications_sharing_redis(self):
        dependency = sliding_window_limit(
            "login", limit=5, window=60, namespace="tenant-a"
        )
        _, counters = await self.call(dependency, RateLimitResult(True, 4, 0))
        (key,) = counters.keys
        self.assertTrue(key.startswith("tenant-a:login:"))

    def test_declarations_are_validated_at_import_time(self):
        for build in (
            lambda: sliding_window_limit("ok", limit=1, window=1, namespace="Bad NS"),
            lambda: sliding_window_limit("Bad Scope", limit=1, window=1),
            lambda: sliding_window_limit("ok", limit=0, window=1),
            lambda: token_bucket_limit("ok", capacity=1, rate=0),
        ):
            with self.assertRaises(ValueError):
                build()


if __name__ == "__main__":
    unittest.main()
