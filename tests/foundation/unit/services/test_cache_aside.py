"""Typed cache-aside behavior, per-key contention and resource ownership."""

import asyncio
import json
import unittest
from unittest.mock import AsyncMock, MagicMock

from redis.exceptions import ConnectionError as RedisConnectionError

from foundation.services.redis.client import RedisClient


def decode_options(raw: str) -> list[int]:
    value = json.loads(raw)
    if not isinstance(value, dict) or set(value) != {"items"}:
        raise ValueError("Invalid options")
    items = value["items"]
    if not isinstance(items, list) or any(type(item) is not int for item in items):
        raise ValueError("Invalid items")
    return items


def encode_options(items: list[int]) -> str:
    return json.dumps({"items": items}, separators=(",", ":"))


class CacheAsideTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.values = {}
        self.client = RedisClient()
        self.client.get = AsyncMock(side_effect=self.values.get)

        async def save(key, value, *, ex):
            self.values[key] = value
            return True

        self.client.set = AsyncMock(side_effect=save)
        self.cache = self.client.cache
        self.loader = AsyncMock(return_value=[1])

    async def read(self, key="fixture", loader=None, **kwargs):
        return await self.cache.get_or_load(
            key=key,
            ttl=86400,
            loader=loader or self.loader,
            decoder=decode_options,
            encoder=encode_options,
            **kwargs,
        )

    async def test_hit_including_empty_does_not_load_or_extend_ttl(self):
        for items in ([], [1]):
            self.values["fixture"] = encode_options(items)
            self.assertEqual((await self.read()), items)
        self.loader.assert_not_awaited()
        self.client.set.assert_not_awaited()

    async def test_nullable_and_falsey_root_values_are_hits(self):
        for raw, expected in (("null", None), ("0", 0)):
            self.values["fixture"] = raw
            actual = await self.cache.get_or_load(
                key="fixture",
                ttl=10,
                loader=self.loader,
                decoder=json.loads,
                encoder=json.dumps,
            )
            self.assertEqual(actual, expected)
        self.loader.assert_not_awaited()

    async def test_miss_validates_and_caches_with_requested_ttl(self):
        self.assertEqual(await self.read(), [1])
        self.client.set.assert_awaited_once_with("fixture", '{"items":[1]}', ex=86400)
        self.assertEqual(await self.read(), [1])
        self.loader.assert_awaited_once()
        self.assertFalse(self.cache._locks)

    async def test_same_key_waiters_share_one_rebuild_and_other_keys_progress(self):
        started, release, waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
        reads = 0

        async def get(key):
            nonlocal reads
            if key == "fixture":
                reads += 1
                if reads == 6:  # Two checks by the owner, four initial waiter reads.
                    waiting.set()
            return self.values.get(key)

        async def load():
            started.set()
            await release.wait()
            return [7]

        self.client.get.side_effect = get
        loader = AsyncMock(side_effect=load)
        async with asyncio.TaskGroup() as group:
            owner = group.create_task(self.read(loader=loader))
            await asyncio.wait_for(started.wait(), 1)
            waiters = [group.create_task(self.read(loader=loader)) for _ in range(4)]
            try:
                await asyncio.wait_for(waiting.wait(), 1)
                self.assertEqual((await asyncio.wait_for(self.read("other"), 1)), [1])
                loader.assert_awaited_once()
            finally:
                release.set()
        self.assertTrue(all(task.result() == owner.result() for task in waiters))
        loader.assert_awaited_once()
        self.assertFalse(self.cache._locks)

    async def hold_owner(self, count, **kwargs):
        """Start one rebuild and queue count callers behind it."""
        started, release = asyncio.Event(), asyncio.Event()

        async def load():
            started.set()
            await release.wait()
            return [7]

        loader = AsyncMock(side_effect=load)
        owner = asyncio.create_task(self.read(loader=loader, **kwargs))
        async with asyncio.timeout(1):
            await started.wait()
            waiters = [
                asyncio.create_task(self.read(loader=loader, **kwargs))
                for _ in range(count)
            ]
            while self.cache._locks["fixture"].users < count + 1:
                await asyncio.sleep(0)
        return owner, waiters, release, loader

    async def test_waiters_reuse_the_written_content_without_reading_again(self):
        owner, waiters, release, loader = await self.hold_owner(20)
        before = self.client.get.await_count
        release.set()
        results = await asyncio.gather(owner, *waiters)
        self.assertEqual(results, [[7]] * 21)
        self.assertEqual(self.client.get.await_count, before)
        loader.assert_awaited_once()
        # Every caller owns its value; changing one must not affect another.
        results[1].append(8)
        self.assertEqual(results[2], [7])
        self.assertFalse(self.cache._locks)

    async def test_caller_arriving_after_the_write_was_sent_reads_redis_again(self):
        # The write may already have been invalidated when this caller arrives.
        writing, finish = asyncio.Event(), asyncio.Event()

        async def save(key, value, *, ex):
            if self.client.set.await_count == 1:
                writing.set()
                await finish.wait()
            else:
                self.values[key] = value
            return True

        self.client.set = AsyncMock(side_effect=save)
        loader = AsyncMock(side_effect=[[1], [2]])
        owner = asyncio.create_task(self.read(loader=loader))
        async with asyncio.timeout(1):
            await writing.wait()
            late = asyncio.create_task(self.read(loader=loader))
            while self.cache._locks["fixture"].users < 2:
                await asyncio.sleep(0)
            finish.set()
            self.assertEqual(await owner, [1])
            self.assertEqual(await late, [2])

    async def test_owner_failure_is_not_shared_with_waiters(self):
        owner, waiters, release, loader = await self.hold_owner(2)
        self.client.set.side_effect = [RedisConnectionError("fixture"), True]
        release.set()
        results = await asyncio.gather(owner, *waiters, return_exceptions=True)
        self.assertIsInstance(results[0], RedisConnectionError)
        self.assertEqual(results[1:], [[7], [7]])
        self.assertEqual(loader.await_count, 2)

    async def test_uncached_oversize_results_are_not_shared(self):
        owner, waiters, release, loader = await self.hold_owner(
            1, max_bytes=3, allow_uncached_oversize=True
        )
        release.set()
        self.assertEqual(await asyncio.gather(owner, *waiters), [[7], [7]])
        self.assertEqual(loader.await_count, 2)
        self.client.set.assert_not_awaited()

    async def test_bulk_waiters_share_each_key_with_single_reads(self):
        owner, _, release, _ = await self.hold_owner(0)
        self.client.mget = AsyncMock(
            side_effect=lambda keys: [self.values.get(key) for key in keys]
        )
        bulk_loader = AsyncMock(return_value={"other": [3]})
        pipe = MagicMock()
        pipe.__aenter__ = AsyncMock(return_value=pipe)
        pipe.__aexit__ = AsyncMock(return_value=False)
        pipe.execute = AsyncMock()
        self.client.pipeline = MagicMock(return_value=pipe)

        def bulk():
            return self.cache.get_many_or_load(
                keys=["fixture", "other"],
                ttl=10,
                loader=bulk_loader,
                decoder=lambda key, raw: decode_options(raw),
                encoder=encode_options,
                max_bytes=100,
            )

        tasks = [asyncio.create_task(bulk()) for _ in range(3)]
        async with asyncio.timeout(1):
            while self.cache._locks["fixture"].users < 4:
                await asyncio.sleep(0)
        release.set()
        await owner
        for result in await asyncio.gather(*tasks):
            self.assertEqual(result, {"fixture": [7], "other": [3]})
        # Three first reads, then one recheck by the first bulk caller only.
        self.assertEqual(self.client.mget.await_count, 4)
        bulk_loader.assert_awaited_once_with(["other"])
        self.assertFalse(self.cache._locks)

    async def test_invalid_cached_content_is_rebuilt(self):
        for raw in (
            "not-json",
            '{"items":[true]}',
            '{"items":[],"extra":1}',
            "x" * 100,
        ):
            with self.subTest(raw=raw):
                self.values["fixture"] = raw
                self.assertEqual((await self.read(max_bytes=50)), [1])
        self.assertEqual(self.loader.await_count, 4)

    async def test_redis_read_errors_are_not_cache_misses(self):
        error = RedisConnectionError("fixture")
        for replies in ([error], [None, error]):
            with self.subTest(replies=replies):
                self.client.get.side_effect = replies
                with self.assertRaises(RedisConnectionError) as caught:
                    await self.read()
                self.assertIs(caught.exception, error)
                self.assertFalse(self.cache._locks)
        self.loader.assert_not_awaited()
        self.client.set.assert_not_awaited()

    async def test_loader_and_write_failures_propagate_and_release_lock(self):
        for stage in (self.loader, self.client.set):
            with self.subTest(stage=stage):
                error = RuntimeError("fixture failure")
                saved = stage.side_effect
                stage.side_effect = error
                with self.assertRaises(RuntimeError) as caught:
                    await self.read()
                self.assertIs(caught.exception, error)
                self.assertFalse(self.cache._locks)
                stage.side_effect = saved
        self.assertEqual((await self.read()), [1])

    async def test_custom_wire_encoding_roundtrips_on_miss_and_hit(self):
        def encode(value):
            return json.dumps({"displayName": value})

        def decode(raw):
            return json.loads(raw)["displayName"]

        loader = AsyncMock(return_value="Fixture")
        for _ in range(2):
            result = await self.cache.get_or_load(
                "fixture", ttl=10, loader=loader, decoder=decode, encoder=encode
            )
            self.assertEqual(result, "Fixture")
        self.assertEqual(json.loads(self.values["fixture"]), {"displayName": "Fixture"})
        loader.assert_awaited_once()
        self.assertEqual(self.client.set.await_count, 1)

    async def test_invalid_loader_output_is_not_cached(self):
        self.loader.return_value = [True]
        with self.assertRaises(ValueError):
            await self.read()
        self.client.set.assert_not_awaited()
        self.assertFalse(self.cache._locks)

    async def test_size_limit_counts_utf8_bytes_before_writing(self):
        loader = AsyncMock(return_value="中文")
        with self.assertRaises(ValueError):
            await self.cache.get_or_load(
                key="fixture",
                ttl=10,
                loader=loader,
                decoder=json.loads,
                encoder=json.dumps,
                max_bytes=6,
            )
        self.client.set.assert_not_awaited()
        self.assertFalse(self.cache._locks)

    async def test_waiter_cancellation_does_not_remove_active_owner_lock(self):
        started, release, waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
        reads = 0

        async def get(key):
            nonlocal reads
            reads += 1
            if reads >= 3:
                waiting.set()
            return self.values.get(key)

        async def load():
            started.set()
            await release.wait()
            return [1]

        self.client.get.side_effect = get
        self.loader.side_effect = load
        owner = asyncio.create_task(self.read())
        waiter = None
        try:
            await asyncio.wait_for(started.wait(), 1)
            waiter = asyncio.create_task(self.read())
            await asyncio.wait_for(waiting.wait(), 1)
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            self.assertEqual(len(self.cache._locks), 1)
        finally:
            release.set()
            await owner
            if waiter is not None:
                await asyncio.gather(waiter, return_exceptions=True)
        self.assertFalse(self.cache._locks)

    async def test_owner_cancellation_and_historical_keys_leave_no_locks(self):
        started = asyncio.Event()

        async def load():
            started.set()
            await asyncio.Event().wait()

        self.loader.side_effect = load
        task = asyncio.create_task(self.read())
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(self.cache._locks)
        self.client.set.assert_not_awaited()
        self.loader.side_effect = None
        for key in range(25):
            await self.read(str(key))
        self.assertFalse(self.cache._locks)

    async def test_cancelled_owner_hands_lock_to_waiter_during_write(self):
        writing, waiting = asyncio.Event(), asyncio.Event()
        reads = 0

        async def get(key):
            nonlocal reads
            reads += 1
            if reads == 3:
                waiting.set()
            return self.values.get(key)

        async def save(key, value, *, ex):
            if self.client.set.await_count == 1:
                writing.set()
                await asyncio.Event().wait()
            self.values[key] = value
            return True

        self.client.get.side_effect = get
        self.client.set = AsyncMock(side_effect=save)
        owner = asyncio.create_task(self.read())
        waiter = None
        try:
            await asyncio.wait_for(writing.wait(), 1)
            waiter = asyncio.create_task(self.read())
            await asyncio.wait_for(waiting.wait(), 1)
            owner.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await owner
            self.assertEqual((await asyncio.wait_for(waiter, 1)), [1])
            self.assertEqual(self.loader.await_count, 2)
            self.assertFalse(self.cache._locks)
        finally:
            owner.cancel()
            if waiter is not None:
                waiter.cancel()
                await asyncio.gather(waiter, return_exceptions=True)
            await asyncio.gather(owner, return_exceptions=True)

    async def test_invalid_options_fail_before_redis_io(self):
        for option in ({"ttl": 0}, {"ttl": True}, {"max_bytes": 0}, {"key": ""}):
            with self.subTest(option=option), self.assertRaises(ValueError):
                await self.cache.get_or_load(
                    **(
                        {
                            "key": "fixture",
                            "ttl": 1,
                            "loader": self.loader,
                            "decoder": decode_options,
                            "encoder": encode_options,
                        }
                        | option
                    )
                )
        self.client.get.assert_not_awaited()
