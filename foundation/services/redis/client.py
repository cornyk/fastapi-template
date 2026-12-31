"""One async Redis client: redis-py's native commands with execution logging.

Cache-aside loading, atomic rate counters and owner-checked locks are separate
collaborators, composed onto every client as ``client.cache``,
``client.counters`` and ``client.locks``.
"""

import asyncio
from typing import Any, Self, cast

from redis.asyncio import Redis
from redis.asyncio.client import Pipeline
from redis.asyncio.connection import (
    AbstractConnection,
    BlockingConnectionPool,
    Connection,
    SSLConnection,
)
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import MaxConnectionsError

from foundation.services.redis.cache import RedisCache
from foundation.services.redis.command_log import (
    MAX_BATCH_COMMANDS,
    RedisCommandLogger,
    batch_text,
    command_text,
)
from foundation.services.redis.counters import RedisCounters
from foundation.services.redis.locks import RedisLocks
from foundation.services.redis.provider import RedisConfig


class RedisClient(Redis):
    """Keep redis-py's public async API while observing actual command execution.

    Construction does no I/O. Pipelines share the connection pool and log policy;
    command arguments and options pass to redis-py unchanged. Pub/Sub receive loops
    are separate streaming APIs and are not command-execution logs.
    Any is restricted to the SDK's command-specific arguments/results; individual
    Redis commands retain redis-py's typed methods rather than a false shared type.

    redis-py exposes no per-command hook carrying arguments and results, so
    observation overrides only the public execute_command/pipeline entry points.
    Cache and counter policies are composed, not inherited.
    """

    def __init__(
        self,
        *args: Any,
        command_logger: RedisCommandLogger | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the SDK client and attach an injected or default log policy."""
        super().__init__(*args, **kwargs)
        # Shared observation policy propagated to pipelines and dedicated clients.
        self.command_logger = command_logger or RedisCommandLogger()
        # Cache-aside loading with event-loop-local per-key rebuild coordination.
        self.cache = RedisCache(self)
        # Atomic fixed-window, sliding-window and token-bucket rate counters.
        self.counters = RedisCounters(self)
        # Distributed locks with owner tokens, bounded waits and renewal.
        self.locks = RedisLocks(self)

    async def execute_command(self, *args: Any, **options: Any) -> Any:
        """Observe the full client call, including pool acquisition and network I/O."""
        execute = super().execute_command
        return await self.command_logger.execute(
            lambda: execute(*args, **options),
            lambda: command_text(args),
            get=bool(args) and args[0] in ("GET", b"GET"),
        )

    def pipeline(
        self, transaction: bool = True, shard_hint: str | None = None
    ) -> "LoggingPipeline":
        """Create an observed pipeline without executing its queued commands."""
        return LoggingPipeline(
            self.connection_pool,
            self.response_callbacks,
            transaction,
            shard_hint,
            command_logger=self.command_logger,
        )

    def client(self) -> Self:
        """Preserve policy when redis-py creates a dedicated single-connection client."""
        # redis-py constructs self.__class__, but its annotation only names Redis.
        client = cast(Self, super().client())
        client.command_logger = self.command_logger
        # Share rebuild coordination with the parent client in this event loop.
        client.cache = self.cache
        client.counters = RedisCounters(client)
        client.locks = RedisLocks(client)
        return client

    async def ping(self, **kwargs: Any) -> bool:
        """Narrow redis-py's shared sync/async command to this asynchronous client."""
        return await self.execute_command("PING", **kwargs)

    async def close(self, close_connection_pool: bool | None = None) -> None:
        """Close for runtime shutdown, preserving the SDK's explicit pool override."""
        owns_pool = (
            self.auto_close_connection_pool
            if close_connection_pool is None
            else close_connection_pool
        )
        try:
            await self.aclose(close_connection_pool=False)
        finally:
            # Disconnect once, even if releasing this client's connection fails.
            # Dedicated clients borrow the pool and leave it open by default.
            if owns_pool:
                await self.connection_pool.disconnect()


class LoggingPipeline(Pipeline):
    """Observe whole batches and immediate WATCH-mode operations.

    Pipeline execution does not go through Redis.execute_command. Intercept its
    public execute and immediate-command paths separately; queued declarations
    produce no logs until an actual execution occurs.
    """

    def __init__(
        self, *args: Any, command_logger: RedisCommandLogger, **kwargs: Any
    ) -> None:
        """Borrow the SDK pipeline pool and retain its parent client's log policy."""
        super().__init__(*args, **kwargs)
        # Borrow the parent policy so batch and immediate command logs agree.
        self.command_logger = command_logger

    async def immediate_execute_command(self, *args: Any, **options: Any) -> Any:
        """Observe WATCH and pre-MULTI commands while retaining redis-py semantics."""
        execute = super().immediate_execute_command
        return await self.command_logger.execute(
            lambda: execute(*args, **options),
            lambda: command_text(args),
            get=bool(args) and args[0] in ("GET", b"GET"),
        )

    async def execute(self, raise_on_error: bool = True) -> list[Any]:
        """Record one batch result; snapshot bounded arguments before SDK reset."""
        execute = super().execute
        if not self.command_stack and not self.watching:
            return await execute(raise_on_error=raise_on_error)
        count = len(self.command_stack)
        commands = tuple(args for args, _ in self.command_stack[:MAX_BATCH_COMMANDS])
        transaction = self.is_transaction or self.explicit_transaction
        return await self.command_logger.execute(
            lambda: execute(raise_on_error=raise_on_error),
            lambda: batch_text(commands, count, transaction),
            batch=True,
        )


class WaitingConnectionPool(BlockingConnectionPool):
    """Queue for a free connection when the pool is full instead of failing at once.

    redis-py's default pool raises MaxConnectionsError as soon as every
    connection is borrowed, so a short burst above max_connections fails
    requests that would have succeeded milliseconds later. This pool waits up
    to ``timeout`` seconds; when the wait expires it raises MaxConnectionsError,
    keeping the exhausted-pool type that providers report as unavailable, rather
    than the SDK's generic ConnectionError that reads as an unreachable server.
    """

    async def get_connection(self, *args: Any, **kwargs: Any) -> AbstractConnection:
        """Borrow a connection, waiting for a release while the pool is full."""
        try:
            return await super().get_connection(*args, **kwargs)
        except RedisConnectionError as error:
            # Only the pool wait timing out chains asyncio.TimeoutError; connect
            # and socket failures keep their original redis-py types.
            if type(error) is RedisConnectionError and isinstance(
                error.__cause__, asyncio.TimeoutError
            ):
                raise MaxConnectionsError(
                    f"No Redis connection became free within {self.timeout}s"
                ) from error
            raise


def create_redis(config: RedisConfig) -> RedisClient:
    """Create an asynchronous, text-decoding Redis client with bounded I/O and pool size.

    Automatic retries are disabled; callers decide whether an operation is safe
    to retry. This client does not define business keys, TTLs or cache policies.
    Construction does not ping Redis; connection/authentication errors surface
    when an operation runs. When all max_connections are borrowed, commands wait
    for a released connection up to io_timeout_seconds, then raise
    MaxConnectionsError.
    """
    pool = WaitingConnectionPool(
        connection_class=SSLConnection if config.ssl else Connection,
        max_connections=config.max_connections,
        timeout=config.io_timeout_seconds,
        host=config.host,
        port=config.port,
        username=config.username or None,
        password=config.password or None,
        db=config.db,
        decode_responses=True,
        socket_connect_timeout=config.io_timeout_seconds,
        socket_timeout=config.io_timeout_seconds,
        retry=Retry(NoBackoff(), 0),
    )
    client = RedisClient(
        connection_pool=pool,
        command_logger=RedisCommandLogger(
            connection_name=config.name, slow_ms=config.slow_log_ms
        ),
    )
    # A passed-in pool is not closed by default; this client is its only owner.
    client.auto_close_connection_pool = True
    return client
