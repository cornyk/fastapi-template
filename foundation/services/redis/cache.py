"""Cache-aside loading over a borrowed Redis client, coordinated per key.

The rebuild lock is local to one event loop and one cache instance; it is not a
distributed lock. Business keys, TTLs, schemas and loaders belong to callers.
"""

import asyncio
from collections.abc import Awaitable, Callable, Iterator
from contextlib import AsyncExitStack, ExitStack, contextmanager
from dataclasses import dataclass, field
from functools import partial
from typing import TypeVar

from redis.asyncio import Redis

# Preserve the decoded value type through cache reads and source loading.
Value = TypeVar("Value")


class RedisCache:
    """Read validated JSON or load and cache it, one rebuild per key at a time.

    Share one instance per client within an event loop so concurrent callers
    coordinate. Redis, loader and cancellation errors propagate unchanged.
    """

    def __init__(self, redis: Redis) -> None:
        """Borrow the client; this object never opens or closes connections."""
        self._redis = redis
        # Retain only active per-key rebuilds and their waiters in this event loop.
        self._locks: dict[str, _RefreshLock] = {}

    async def get_or_load(
        self,
        key: str,
        *,
        ttl: int,
        loader: Callable[[], Awaitable[Value]],
        decoder: Callable[[str], Value],
        encoder: Callable[[Value], str],
        max_bytes: int = 65536,
        allow_uncached_oversize: bool = False,
    ) -> Value:
        """Read validated JSON or load and cache it under a per-key local lock.

        Share this client within one event loop. Callers using the same key must
        agree on its decoder, encoder, loader, TTL and size limit. The decoder
        must raise ValueError for invalid content and accept the encoder output.
        Callers waiting for the same key share the content the current one read
        or wrote, each decoding its own copy; a failure is never shared.
        This is not a distributed
        lock or a transaction with the source database. Hits do not renew TTL.
        Invalid cached content is a miss; loader, Redis and cancellation errors
        propagate unchanged. Empty values and None are valid cache hits.
        When requested, oversized source results are validated and returned uncached.
        """
        if not isinstance(key, str) or not key:
            raise ValueError("Cache key must be a nonempty string")
        if type(ttl) is not int or ttl <= 0:
            raise ValueError("Cache TTL must be a positive number of seconds")
        if type(max_bytes) is not int or max_bytes <= 0:
            raise ValueError("Cache size limit must be a positive number of bytes")
        cached = await self._read_value(key=key, decoder=decoder, max_bytes=max_bytes)
        if cached is not None:
            return cached[0]

        with self._join(key) as turn:
            async with turn.entry.lock:
                cached = self._decode_value(
                    turn.shared(), decoder=decoder, max_bytes=max_bytes
                )
                if cached is not None:
                    return cached[0]
                turn.start_io()
                raw = await self._redis.get(key)
                cached = self._decode_value(raw, decoder=decoder, max_bytes=max_bytes)
                if cached is not None:
                    turn.share(raw)
                    return cached[0]
                payload = encoder(await loader())
                if len(payload) > max_bytes or len(payload.encode("utf-8")) > max_bytes:
                    if allow_uncached_oversize:
                        return decoder(payload)
                    raise ValueError("Loaded cache payload exceeds size limit")
                validated = decoder(payload)
                turn.start_io()
                await self._redis.set(key, payload, ex=ttl)
                turn.share(payload)
                return validated

    @contextmanager
    def _join(self, key: str) -> Iterator["_Turn"]:
        """Queue for a key's event-loop lock, shared by single and bulk reads.

        The caller then takes ``turn.entry.lock``; the entry lives as long as
        anyone holds or waits for it.
        """
        entry = self._locks.setdefault(key, _RefreshLock())
        entry.users += 1
        turn = _Turn(entry, entry.arrivals)
        entry.arrivals += 1
        try:
            yield turn
        finally:
            entry.users -= 1
            if entry.users == 0:
                del self._locks[key]

    async def get_many_or_load(
        self,
        *,
        keys: list[str],
        ttl: int,
        loader: Callable[[list[str]], Awaitable[dict[str, Value]]],
        decoder: Callable[[str, str], Value],
        encoder: Callable[[Value], str],
        max_bytes: int,
        allow_uncached_oversize: bool = False,
    ) -> dict[str, Value]:
        """Bulk read at most 16 keys. A source may omit rows deleted after discovery.

        Cached hits keep their TTL. Acquire locks in a global order, take content
        shared by the previous holder or recheck Redis, validate each result
        against its key before writing, and propagate errors.
        Oversized results can be returned without caching the affected keys.
        """
        if len(keys) > 16 or any(not isinstance(key, str) or not key for key in keys):
            raise ValueError("Invalid cache keys or batch size")
        if (
            type(ttl) is not int
            or ttl < 1
            or type(max_bytes) is not int
            or max_bytes < 1
        ):
            raise ValueError("Cache TTL and size limit must be positive integers")
        result: dict[str, Value] = {}

        turns: dict[str, _Turn] = {}

        def accept(key: str, raw: str | bytes | None) -> bool:
            """Keep a valid hit; False means the key still needs rebuilding."""
            value = self._decode_value(
                raw, decoder=partial(decoder, key), max_bytes=max_bytes
            )
            if value is None:
                return False
            result[key] = value[0]
            return True

        async def read(batch: list[str]) -> list[str]:
            """Read a batch, share hits with waiters and return the missed keys."""
            for key in batch:
                if key in turns:
                    turns[key].start_io()
            missed = []
            for key, raw in zip(batch, await self._redis.mget(batch), strict=True):
                if not accept(key, raw):
                    missed.append(key)
                elif key in turns:
                    turns[key].share(raw)
            return missed

        if not keys:
            return result
        missing = await read(sorted(set(keys)))
        if missing:
            with ExitStack() as joined:
                # Queue for every key first, so content written while waiting for
                # an earlier key can still be shared.
                for key in missing:
                    turns[key] = joined.enter_context(self._join(key))
                async with AsyncExitStack() as locks:
                    for key in missing:
                        await locks.enter_async_context(turns[key].entry.lock)
                    missing = [
                        key for key in missing if not accept(key, turns[key].shared())
                    ]
                    if missing:
                        missing = await read(missing)
                    if missing:
                        loaded = await loader(missing)
                        if loaded.keys() - set(missing):
                            raise ValueError("Loader returned an unrequested cache key")
                        payloads = {}
                        for key, item in loaded.items():
                            payload = encoder(item)
                            if (
                                len(payload) > max_bytes
                                or len(payload.encode("utf-8")) > max_bytes
                            ):
                                if not allow_uncached_oversize:
                                    raise ValueError(
                                        "Loaded cache payload exceeds size limit"
                                    )
                            else:
                                payloads[key] = payload
                            result[key] = decoder(key, payload)
                        if payloads:
                            async with self._redis.pipeline(transaction=False) as pipe:
                                for key, payload in payloads.items():
                                    pipe.set(key, payload, ex=ttl)
                                    turns[key].start_io()
                                await pipe.execute()
                            for key, payload in payloads.items():
                                turns[key].share(payload)
        return result

    async def _read_value(
        self, *, key: str, decoder: Callable[[str], Value], max_bytes: int
    ) -> tuple[Value] | None:
        """Distinguish a missing entry from a decoded None without custom wrappers."""
        # SDK decoding and transport failures are outside the validation fallback.
        return self._decode_value(
            await self._redis.get(key), decoder=decoder, max_bytes=max_bytes
        )

    @staticmethod
    def _decode_value(
        raw: str | bytes | None, *, decoder: Callable[[str], Value], max_bytes: int
    ) -> tuple[Value] | None:
        """Apply the same wire validation for single and bulk cache hits."""
        if raw is None or len(raw) > max_bytes:
            return None
        if isinstance(raw, str) and len(raw.encode("utf-8")) > max_bytes:
            return None
        try:
            payload = raw.decode("utf-8") if isinstance(raw, bytes) else raw
            return (decoder(payload),)
        except ValueError:
            return None


@dataclass(slots=True)
class _RefreshLock:
    """Track holders and waiters so cancellation cannot split a key's lock."""

    # One event-loop-local mutex for a currently rebuilding cache key.
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    # Include queued borrowers; deleting a held or awaited lock would break exclusion.
    users: int = 0
    # Callers that ever queued for this lock; numbers them in arrival order.
    arrivals: int = 0
    # Cache content seen by the last holder, for callers numbered below covers.
    content: str | bytes | None = None
    covers: int = 0


@dataclass(slots=True)
class _Turn:
    """One caller's place in a key's queue and its view of the shared content.

    Content is shared only with callers that were already queued before the
    Redis command that read or wrote it was sent. Redis therefore held it after
    they arrived, exactly as if they had read it themselves; a caller arriving
    later (perhaps after an invalidation) reads Redis again.
    """

    entry: _RefreshLock
    # This caller's arrival number.
    number: int
    # Arrivals counted when the current Redis command was sent.
    _covers: int = 0

    def shared(self) -> str | bytes | None:
        """Content a previous holder may pass to this caller, or None."""
        return self.entry.content if self.number < self.entry.covers else None

    def start_io(self) -> None:
        """Fix who may share the result; call right before the Redis command."""
        self._covers = self.entry.arrivals

    def share(self, content: str | bytes | None) -> None:
        """Publish content after its Redis command succeeded."""
        self.entry.content, self.entry.covers = content, self._covers
