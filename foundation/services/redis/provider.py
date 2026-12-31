"""Redis provider: configuration, construction and dependency declarations.

Importing this module loads no Redis SDK; clients are created on first use.
"""

import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar

from fastapi import Depends

from foundation.core.config.service import ConfigReader, ServiceProvider
from foundation.core.resources.bindings import get_runtime, validate_profile_name
from foundation.core.resources.runtime import Runtime

if TYPE_CHECKING:
    from foundation.services.redis.client import RedisClient


@dataclass(frozen=True, slots=True)
class RedisConfig:
    """One Redis profile with its process-local pool and logging thresholds."""

    name: str
    host: str = field(repr=False)
    port: int = 6379
    # Optional ACL identity and secret; empty delegates to client defaults.
    username: str = field(default="", repr=False)
    password: str = field(default="", repr=False)
    # Nonnegative logical database number.
    db: int = 0
    ssl: bool = False
    # Maximum connections in this profile's process-local pool.
    max_connections: int = 20
    # Elapsed milliseconds at which successful calls log a warning.
    slow_log_ms: int = 100
    # Socket connect and operation timeout in seconds.
    io_timeout_seconds: int = 5


@dataclass(frozen=True, slots=True)
class _Shared:
    """Service-wide pool and logging settings applied to every Redis profile."""

    max_connections: int
    slow_log_ms: int


class RedisProvider(ServiceProvider[RedisConfig, "RedisClient"]):
    """redis-py asyncio clients with command logging, one pool per profile."""

    key: ClassVar[str] = "redis"
    env_prefix: ClassVar[str] = "REDIS"
    shared_fields: ClassVar[tuple[str, ...]] = ("MAX_CONNECTIONS", "SLOW_LOG_MS")
    profile_fields: ClassVar[tuple[str, ...]] = (
        "HOST",
        "PORT",
        "USERNAME",
        "PASSWORD",
        "DB",
        "SSL",
    )

    def parse_shared(self, reader: ConfigReader) -> _Shared:
        """Pool size and slow-call threshold shared by every profile."""
        return _Shared(
            max_connections=reader.integer("REDIS_MAX_CONNECTIONS", 20),
            slow_log_ms=reader.integer("REDIS_SLOW_LOG_MS", 100, maximum=60000),
        )

    def parse_profile(
        self,
        reader: ConfigReader,
        *,
        name: str,
        prefix: str,
        fields: frozenset[str],
        shared: _Shared,
        io_timeout: int,
        required: bool,
    ) -> RedisConfig:
        """Only HOST is required; other fields use their own code defaults."""
        return RedisConfig(
            name=name,
            host=reader.host(prefix + "HOST"),
            port=reader.integer(prefix + "PORT", 6379, maximum=65535),
            username=reader.string(prefix + "USERNAME"),
            password=reader.string(prefix + "PASSWORD"),
            db=reader.integer(prefix + "DB", 0, minimum=0),
            ssl=reader.boolean(prefix + "SSL"),
            max_connections=shared.max_connections,
            slow_log_ms=shared.slow_log_ms,
            io_timeout_seconds=io_timeout,
        )

    def create(self, config: RedisConfig) -> "RedisClient":
        """Construct a client and pool; no connection is opened yet."""
        from foundation.services.redis.client import create_redis  # noqa: PLC0415 - Redis SDK loads with the first profile.

        return create_redis(config)

    def is_unavailable(self, error: BaseException) -> bool:
        """Connection and timeout failures; authentication failures are not."""
        if "redis" not in sys.modules:
            # No redis-py error can exist before a client was ever created.
            return False
        from redis.exceptions import (  # noqa: PLC0415 - already loaded.
            AuthenticationError,
            ConnectionError,
            TimeoutError,
        )

        if isinstance(error, AuthenticationError):
            return False
        return isinstance(error, (ConnectionError, TimeoutError))

    def describe_failure(self, error: BaseException) -> str | None:
        """Explain credential, permission, database-number and network failures.

        AuthenticationError subclasses ConnectionError in redis-py, so it is
        checked first; server reply text only selects a category.
        """
        if "redis" not in sys.modules:
            return None
        from redis.exceptions import (  # noqa: PLC0415 - already loaded.
            AuthenticationError,
            AuthorizationError,
            ConnectionError,
            MaxConnectionsError,
            NoPermissionError,
            ResponseError,
            TimeoutError,
        )

        prefix = self.env_prefix + "_<NAME>_"
        if isinstance(error, MaxConnectionsError):
            # A ConnectionError subclass, but the server was never contacted.
            return (
                f"The Redis connection pool is exhausted; raise "
                f"{self.env_prefix}_MAX_CONNECTIONS or reduce concurrent use"
            )
        if isinstance(error, (AuthenticationError, AuthorizationError)):
            return (
                f"Redis rejected the credentials; check {prefix}USERNAME and "
                f"{prefix}PASSWORD"
            )
        if isinstance(error, NoPermissionError):
            return f"Redis denied a command; check the ACL of {prefix}USERNAME"
        if isinstance(error, TimeoutError):
            return (
                f"Redis timed out; check {prefix}HOST, {prefix}PORT and the server load"
            )
        if isinstance(error, ConnectionError):
            return (
                f"Redis is unreachable; check {prefix}HOST, {prefix}PORT and "
                f"{prefix}SSL"
            )
        if isinstance(error, ResponseError) and "db index" in str(error).lower():
            return f"Redis rejected the database number; check {prefix}DB"
        return None


# The provider shipped with the framework; hosts enable it by listing it.
REDIS = RedisProvider()


@dataclass(frozen=True)
class _RedisDependency:
    """Borrow one named client; the cache key is the profile name."""

    # Lowercase profile identifier; never populated from HTTP input.
    name: str

    def __post_init__(self) -> None:
        """Reject malformed names at declaration time without reading configuration."""
        validate_profile_name(self.name)

    async def __call__(self, runtime: Runtime = Depends(get_runtime)) -> "RedisClient":
        """Return the runtime-owned client without opening or closing its pool."""
        return runtime.get(REDIS, self.name)


def get_redis(name: str = "default") -> Callable[..., Awaitable["RedisClient"]]:
    """Declare a borrowed Redis client with Depends(get_redis(name))."""
    return _RedisDependency(name)
