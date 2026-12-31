"""Atomic rate counters over a borrowed Redis client.

Fixed windows count hits per key. Sliding windows weight the previous window
so limits do not double at window edges. Token buckets allow short bursts up
to a capacity while enforcing an average rate. All decisions are made by one
Lua script per call, so concurrent processes cannot overshoot a limit.
"""

import math
from dataclasses import dataclass

from redis.asyncio import Redis

# KEYS[1] is the counter key; ARGV[1] is its fixed window in seconds.
# Combine INCR and the first EXPIRE without a client-side cancellation gap.
_INCREMENT_WINDOW_SCRIPT = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
return count
"""


# Both limiters read Redis's own clock (TIME), so every application server
# shares one time source and clock skew between them cannot widen a limit.
# Redis 5+ replicates script effects, so writes after TIME are allowed.

# KEYS[1] window hash; ARGV[1] window seconds, ARGV[2] limit, ARGV[3] cost.
# The hash keeps the current window index ("i"), its count ("c") and the
# previous window's count ("p"). Returns {allowed, remaining, retry-after}.
_SLIDING_WINDOW_SCRIPT = """
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) + tonumber(clock[2]) / 1000000
local index = math.floor(now / window)
local elapsed = (now - index * window) / window
local state = redis.call('HMGET', KEYS[1], 'i', 'c', 'p')
local stored = tonumber(state[1])
local current, previous = 0, 0
if stored == index then
    current = tonumber(state[2]) or 0
    previous = tonumber(state[3]) or 0
elseif stored == index - 1 then
    previous = tonumber(state[2]) or 0
end
local weighted = previous * (1 - elapsed) + current
local retry = math.max(1, math.ceil(window * (1 - elapsed)))
if weighted + cost > limit then
    return {0, math.max(0, math.floor(limit - weighted)), retry}
end
redis.call('HSET', KEYS[1], 'i', index, 'c', current + cost, 'p', previous)
redis.call('EXPIRE', KEYS[1], window * 2)
return {1, math.max(0, math.floor(limit - weighted - cost)), 0}
"""
# KEYS[1] bucket hash; ARGV[1] capacity, ARGV[2] tokens per second, ARGV[3]
# cost, ARGV[4] key TTL in seconds.
# Returns {allowed, remaining tokens, retry-after seconds}.
_TOKEN_BUCKET_SCRIPT = """
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) + tonumber(clock[2]) / 1000000
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1]) or capacity
local stamp = tonumber(state[2]) or now
tokens = math.min(capacity, tokens + math.max(0, now - stamp) * rate)
local allowed = 0
local retry = 0
if tokens >= cost then
    tokens = tokens - cost
    allowed = 1
else
    retry = math.ceil((cost - tokens) / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('EXPIRE', KEYS[1], ARGV[4])
return {allowed, math.floor(tokens), retry}
"""


@dataclass(frozen=True, slots=True)
class RateLimitResult:
    """One rate-limit decision; retry_after is in whole seconds (0 if allowed)."""

    allowed: bool
    # Requests (or cost units) still available right after this decision.
    remaining: int
    retry_after: int


class RedisCounters:
    """Count hits atomically; callers own keys, windows and rejection thresholds."""

    def __init__(self, redis: Redis) -> None:
        """Borrow the client; this object never opens or closes connections."""
        self._redis = redis

    async def increment_window(self, key: str, *, ttl: int) -> int:
        """Atomically count a hit and start expiry only on the first hit.

        Callers own the key scope, window duration and rejection threshold.
        Use a dedicated counter key; later hits do not renew the window.
        Failures and cancellation propagate without retrying an uncertain increment.
        """
        if not isinstance(key, str) or not key:
            raise ValueError("Counter key must be a nonempty string")
        if type(ttl) is not int or ttl <= 0:
            raise ValueError("Counter TTL must be a positive number of seconds")
        return await self._redis.eval(_INCREMENT_WINDOW_SCRIPT, 1, key, ttl)

    async def sliding_window(
        self, key: str, *, limit: int, window: int, cost: int = 1
    ) -> RateLimitResult:
        """Allow at most limit units per rolling window seconds.

        The previous fixed window is weighted by how much of it still overlaps
        the rolling window, an approximation that never doubles the limit at a
        window edge. Rejected requests are not counted. Windows follow the
        Redis server's clock, shared by every application server.
        """
        _check_key(key)
        _check_positive(limit=limit, window=window, cost=cost)
        allowed, remaining, retry_after = await self._redis.eval(
            _SLIDING_WINDOW_SCRIPT, 1, key, window, limit, cost
        )
        return RateLimitResult(bool(allowed), int(remaining), int(retry_after))

    async def token_bucket(
        self, key: str, *, capacity: int, rate: float, cost: int = 1
    ) -> RateLimitResult:
        """Allow bursts up to capacity, refilled at rate units per second.

        A rejected request keeps the bucket unchanged apart from refilling and
        reports how many seconds until cost units are available. The bucket
        expires once it would be full again, so idle keys do not accumulate.
        """
        _check_key(key)
        _check_positive(capacity=capacity, cost=cost)
        if isinstance(rate, bool) or not isinstance(rate, int | float) or rate <= 0:
            raise ValueError("Token bucket rate must be positive")
        if cost > capacity:
            raise ValueError("Token bucket cost must not exceed its capacity")
        ttl = max(1, math.ceil(capacity / rate))
        allowed, remaining, retry_after = await self._redis.eval(
            _TOKEN_BUCKET_SCRIPT,
            1,
            key,
            capacity,
            repr(float(rate)),
            cost,
            ttl,
        )
        return RateLimitResult(bool(allowed), int(remaining), int(retry_after))


def _check_key(key: str) -> None:
    """Rate keys are nonempty strings chosen and scoped by the caller."""
    if not isinstance(key, str) or not key:
        raise ValueError("Counter key must be a nonempty string")


def _check_positive(**values: int) -> None:
    """Limits, windows, capacities and costs are positive integers."""
    for name, value in values.items():
        if type(value) is not int or value <= 0:
            raise ValueError(f"Counter {name} must be a positive integer")
