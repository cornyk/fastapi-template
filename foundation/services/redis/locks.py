"""Distributed locks over a borrowed Redis client.

A lock is one Redis key holding a random owner token with an expiry. Only the
owner can release or extend it (atomic compare-and-act scripts), waiting is
bounded, and an optional renewal task keeps long work from outliving the lock.
A lock coordinates work; it never replaces database constraints, transactions
or idempotency, since an expired or lost lock lets another owner start.
"""

import asyncio
import secrets
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from redis.asyncio import Redis

from foundation.core.lifecycle import join_owned_task

# KEYS[1] is the lock key; ARGV[1] the owner token. Delete only our own lock.
_RELEASE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""
# KEYS[1] is the lock key; ARGV[1] the owner token; ARGV[2] the new TTL in ms.
_EXTEND_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""
# Delay bounds between acquisition attempts while waiting, in seconds.
_RETRY_MIN_SECONDS = 0.05
_RETRY_MAX_SECONDS = 0.5
# After a failed renewal, wait this fraction of the TTL before trying again.
_RENEW_RETRY_FRACTION = 1 / 10


class LockUnavailable(RuntimeError):
    """The lock stayed held by another owner for the whole wait budget."""


class LockLost(RuntimeError):
    """The lock expired or was taken over before its owner finished.

    Work done under it may overlap with another owner; callers must rely on
    database constraints or idempotency to stay correct.
    """


class RedisLock:
    """One acquired lock; the token proves ownership for release and renewal."""

    def __init__(
        self,
        redis: Redis,
        key: str,
        token: str,
        ttl: float,
        *,
        held_until: float | None = None,
    ) -> None:
        """Record an already acquired lock; use RedisLocks to create one.

        held_until is the monotonic time the acquisition is good for, measured
        from before the command was sent; it defaults to ttl from now.
        """
        self._redis = redis
        # Lock key and the random owner token stored as its value.
        self.key = key
        self._token = token
        # Expiry in seconds applied on acquisition and each renewal.
        self.ttl = ttl
        # Monotonic time until which the last confirmed expiry protects us. It
        # counts from before the command was sent, so it never overestimates.
        self.held_until = time.monotonic() + ttl if held_until is None else held_until
        # Set when the lock is gone, owned by someone else, or could not be
        # renewed before its last confirmed expiry passed.
        self.lost = False

    async def extend(self, ttl: float | None = None) -> bool:
        """Reset the expiry if we still own the lock; False marks it lost."""
        seconds = self.ttl if ttl is None else _positive_seconds(ttl)
        sent = time.monotonic()
        extended = await self._redis.eval(
            _EXTEND_SCRIPT, 1, self.key, self._token, int(seconds * 1000)
        )
        if extended:
            self.held_until = sent + seconds
        else:
            self.lost = True
        return bool(extended)

    async def release(self) -> bool:
        """Delete the lock only if we still own it; False if it had expired."""
        released = await self._redis.eval(_RELEASE_SCRIPT, 1, self.key, self._token)
        if not released:
            self.lost = True
        return bool(released)

    def ensure_held(self) -> None:
        """Raise LockLost when a renewal found the lock gone or could not keep it."""
        if self.lost:
            raise LockLost(f"Lock {self.key} was lost before the work finished")


class RedisLocks:
    """Acquire owner-checked locks; callers own key scope, TTL and wait budget."""

    def __init__(self, redis: Redis) -> None:
        """Borrow the client; this object never opens or closes connections."""
        self._redis = redis

    async def acquire(
        self, key: str, *, ttl: float, wait: float = 0
    ) -> RedisLock | None:
        """Try to take the lock, retrying with backoff for up to wait seconds.

        Returns None when another owner still holds it after the wait budget.
        A failed or cancelled attempt propagates; a lock that may have been
        set by an attempt whose reply was lost simply expires after ttl.
        """
        if not isinstance(key, str) or not key:
            raise ValueError("Lock key must be a nonempty string")
        ttl = _positive_seconds(ttl)
        if wait < 0:
            raise ValueError("Lock wait must not be negative")
        token = secrets.token_hex(16)
        deadline = time.monotonic() + wait
        delay = _RETRY_MIN_SECONDS
        while True:
            sent = time.monotonic()
            if await self._redis.set(key, token, nx=True, px=int(ttl * 1000)):
                return RedisLock(self._redis, key, token, ttl, held_until=sent + ttl)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            await asyncio.sleep(min(delay, remaining))
            delay = min(delay * 2, _RETRY_MAX_SECONDS)

    @asynccontextmanager
    async def hold(
        self, key: str, *, ttl: float, wait: float = 0, renew: bool = True
    ) -> AsyncIterator[RedisLock]:
        """Hold the lock for the block, renewing it every ttl/3 when renew is set.

        Raises LockUnavailable if it cannot be acquired within wait. The lock
        is released on exit, including failure and cancellation. A renewal that
        fails in transit is retried while the last confirmed expiry still
        protects the lock. If a renewal finds the lock gone, or none succeeds
        before that expiry, the block keeps running (it cannot be stopped
        safely from outside); long blocks can call lock.ensure_held(). When the
        block succeeded but the release no longer finds our lock, LockLost is
        raised on exit.
        """
        lock = await self.acquire(key, ttl=ttl, wait=wait)
        if lock is None:
            raise LockUnavailable(f"Lock {key} is held by another owner")
        renewal = asyncio.create_task(_renew(lock)) if renew else None
        try:
            yield lock
        except BaseException as failure:
            try:
                await _stop_and_release(renewal, lock)
            except BaseException as cleanup:  # noqa: BLE001 - keep the block's own failure.
                if cleanup is not failure:
                    failure.add_note(
                        f"Lock release failed: key={key} "
                        f"error_type={type(cleanup).__name__}"
                    )
            raise
        # Finding our token still there proves nobody else held the lock in
        # between, even if renewals had failed and marked it lost meanwhile.
        if not await _stop_and_release(renewal, lock):
            raise LockLost(f"Lock {key} was lost before the work finished")


async def _stop_and_release(
    renewal: "asyncio.Task[None] | None", lock: RedisLock
) -> bool:
    """Stop renewing and release, finishing even if the owner is cancelled again."""

    async def stop() -> bool:
        if renewal is not None:
            renewal.cancel()
            # Wait without reading the result, so the renewal's own
            # cancellation is not mistaken for (or hides) the owner's.
            await asyncio.wait((renewal,))
        return await lock.release()

    # An owned task survives repeated cancellation of the owner, so the lock is
    # freed promptly instead of staying held until it expires.
    return await join_owned_task(asyncio.create_task(stop()))


async def _renew(lock: RedisLock) -> None:
    """Extend the lock every ttl/3 until cancelled or the lock is gone.

    A failed command says nothing about ownership: the key keeps its last
    confirmed expiry, so retry sooner until that expiry passes. Attempts are
    cut off there too, so a hanging command cannot hide a lapsed lock. A merely
    late attempt (busy event loop) still lets Redis decide who owns the key.
    """
    delay = lock.ttl / 3
    failing = False
    while True:
        await asyncio.sleep(delay)
        remaining = lock.held_until - time.monotonic()
        if failing and remaining <= 0:
            lock.lost = True
            return
        try:
            async with asyncio.timeout(remaining if remaining > 0 else lock.ttl / 3):
                if not await lock.extend():
                    return
        except Exception:  # noqa: BLE001 - retried until the confirmed expiry passes.
            failing = True
            left = max(0.0, lock.held_until - time.monotonic())
            delay = min(lock.ttl * _RENEW_RETRY_FRACTION, left)
        else:
            failing = False
            delay = lock.ttl / 3


def _positive_seconds(value: float) -> float:
    """Validate a lock duration in seconds (at least one millisecond)."""
    if isinstance(value, bool) or not isinstance(value, int | float) or value < 0.001:
        raise ValueError("Lock TTL must be at least 0.001 seconds")
    return float(value)
