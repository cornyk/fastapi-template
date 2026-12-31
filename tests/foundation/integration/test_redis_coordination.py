"""Redis locks and rate limits under temporary keys on the configured server.

These verify the atomic scripts themselves: owner-checked release and
renewal, expiry, and limits that hold under concurrent callers.
"""

import asyncio
import unittest

from foundation.services.redis.client import create_redis
from foundation.services.redis.locks import LockLost
from tests.foundation.support import requires, temporary_keys


@requires("redis")
class RedisCoordinationIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        config, self.prefix = temporary_keys(self)
        self.redis = create_redis(config)
        self.addAsyncCleanup(self.redis.close)

    async def test_only_the_owner_releases_and_expiry_frees_the_lock(self):
        locks = self.redis.locks
        first = await locks.acquire(self.prefix + "lock:job", ttl=0.3)
        self.assertIsNotNone(first)
        self.assertIsNone(await locks.acquire(self.prefix + "lock:job", ttl=5))
        # Another owner's release must not delete the current lock.
        second = await locks.acquire(self.prefix + "lock:other", ttl=5)
        second.key = self.prefix + "lock:job"
        self.assertFalse(await second.release())
        self.assertIsNotNone(await self.redis.get(self.prefix + "lock:job"))
        # After expiry a waiting caller takes over and the old owner cannot release.
        taken = await locks.acquire(self.prefix + "lock:job", ttl=5, wait=1)
        self.assertIsNotNone(taken)
        self.assertFalse(await first.release())
        self.assertTrue(await taken.release())
        self.assertIsNone(await self.redis.get(self.prefix + "lock:job"))

    async def test_renewal_outlives_the_ttl_and_loss_is_reported(self):
        async with self.redis.locks.hold(self.prefix + "lock:long", ttl=0.3):
            await asyncio.sleep(0.7)
            self.assertIsNone(
                await self.redis.locks.acquire(self.prefix + "lock:long", ttl=1)
            )
        self.assertIsNone(await self.redis.get(self.prefix + "lock:long"))
        with self.assertRaises(LockLost):
            async with self.redis.locks.hold(
                self.prefix + "lock:lost", ttl=0.3
            ) as lock:
                await self.redis.delete(self.prefix + "lock:lost")
                await asyncio.sleep(0.3)
                self.assertTrue(lock.lost)

    async def test_lock_survives_one_dropped_renewal_connection(self):
        async with self.redis.locks.hold(self.prefix + "lock:blip", ttl=0.6) as lock:
            extend, failures = lock.extend, []

            async def flaky(ttl=None):
                if not failures:
                    failures.append(True)
                    raise ConnectionError("fixture network blip")
                return await extend(ttl)

            lock.extend = flaky
            await asyncio.sleep(1.2)
            lock.ensure_held()
            self.assertIsNone(
                await self.redis.locks.acquire(self.prefix + "lock:blip", ttl=1)
            )
        self.assertTrue(failures)

    async def test_sliding_window_holds_under_concurrency(self):
        results = await asyncio.gather(
            *(
                self.redis.counters.sliding_window(
                    self.prefix + "rate:login", limit=5, window=30
                )
                for _ in range(20)
            )
        )
        allowed = [result for result in results if result.allowed]
        self.assertEqual(len(allowed), 5)
        self.assertEqual(
            sorted(result.remaining for result in allowed), [0, 1, 2, 3, 4]
        )
        rejected = [result for result in results if not result.allowed]
        self.assertTrue(all(1 <= result.retry_after <= 30 for result in rejected))
        # Rejected calls are not counted: the window still holds exactly five.
        # One hash per limit key holds the current window's count.
        self.assertEqual(int(await self.redis.hget(self.prefix + "rate:login", "c")), 5)

    async def test_token_bucket_bursts_then_refills(self):
        bucket = self.redis.counters.token_bucket
        results = [
            await bucket(self.prefix + "rate:bucket", capacity=3, rate=5)
            for _ in range(4)
        ]
        self.assertEqual([result.allowed for result in results], [True] * 3 + [False])
        self.assertEqual(results[3].retry_after, 1)
        await asyncio.sleep(0.25)
        self.assertTrue(
            (await bucket(self.prefix + "rate:bucket", capacity=3, rate=5)).allowed
        )
        self.assertGreater(await self.redis.ttl(self.prefix + "rate:bucket"), 0)


if __name__ == "__main__":
    unittest.main()
