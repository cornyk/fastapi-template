"""Async Beanstalkd connections and reservations owned by explicit scopes."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from functools import cached_property
from uuid import uuid4

from foundation.core.lifecycle import preserve_failure
from foundation.services.queue.messages import (
    BrokerUnreachable,
    JsonValue,
    TaskMessage,
)
from foundation.services.queue.protocol import (
    DEFAULT_PRIORITY,
    MAX_LINE_BYTES,
    MAX_PRIORITY,
    BeanstalkClient,
    Job,
    ProtocolError,
)
from foundation.services.queue.provider import QueueConfig


class LeaseLost(RuntimeError):
    """The lease cannot be confirmed; no further acknowledgment is safe."""


class QueueConnectionError(BrokerUnreachable):
    """Opening a Beanstalkd stream failed; the original error is the cause.

    A ConnectionError (and so an OSError), so existing socket handlers still
    match; the provider recognizes this type without guessing at bare OSErrors
    raised by unrelated code. Nothing was sent, so no job can have been queued.
    """


class ReservedJob:
    """One job and its heartbeat share the reserving socket and a terminal-action lock.

    Lease loss prevents final actions. Already running business work still needs
    its own idempotency and concurrency protection, including after cancellation.
    """

    def __init__(self, client: BeanstalkClient, job: Job, *, ttr: int) -> None:
        """Bind a broker job to its reserving stream and positive TTR in seconds.

        The connection scope retains socket ownership. This wrapper neither
        starts renewal nor transfers the reservation to a different connection.
        """
        # Borrowed reserving stream, broker job, and lease duration in seconds.
        self._client, self.job, self.ttr = client, job, ttr
        # Opaque envelope bytes; authorization belongs to the consumer.
        self.body = job.body
        # Serialize heartbeat renewal, statistics reads, and terminal actions.
        self._lock = asyncio.Lock()
        # A failed renewal permanently forbids further acknowledgment attempts.
        self._lost = False
        # Set before a terminal action so uncertain outcomes cannot be retried here.
        self._finished = False
        # True only after the broker confirms the single terminal action.
        self._settled = False

    @cached_property
    def message(self) -> TaskMessage:
        """Decode the standard envelope on demand; consumers own rejection policy."""
        return TaskMessage.decode(self.body)

    @property
    def settled(self) -> bool:
        """Whether delete, release or bury was confirmed, not whether work succeeded."""
        return self._settled

    @asynccontextmanager
    async def keepalive(self) -> AsyncGenerator[None, None]:
        """Confirm ownership before entry, then renew at TTR/3 intervals.

        The initial touch is bounded by TTR/3; failure or cancellation marks the
        lease lost and prevents scope entry. Later renewal failure does not
        interrupt business work already running. Normal body completion raises LeaseLost;
        an exception or cancellation from the body retains precedence. The
        heartbeat is canceled and awaited when the scope exits.
        """
        async with self._lock:
            if self._finished or self._lost:
                raise LeaseLost("Task lease is no longer available")
            try:
                async with asyncio.timeout(self.ttr / 3):
                    await self._client.touch(self.job)
            except BaseException:
                self._lost = True
                raise

        async def heartbeat() -> None:
            """Renew within the lease budget until completion or ownership loss."""
            while True:
                await asyncio.sleep(self.ttr / 3)
                async with self._lock:
                    if self._finished or self._lost:
                        return
                    try:
                        # A touch must finish before the previous lease can expire.
                        async with asyncio.timeout(self.ttr / 3):
                            await self._client.touch(self.job)
                    except Exception:  # noqa: BLE001 - every renewal failure invalidates ownership.
                        self._lost = True
                        return

        task = asyncio.create_task(heartbeat(), name="beanstalk-heartbeat")
        try:
            yield
        finally:
            task.cancel()
            # Child cancellation is expected; cancellation of this owner must
            # still propagate instead of being mistaken for the child's result.
            result = (await asyncio.gather(task, return_exceptions=True))[0]
            if isinstance(result, BaseException) and not isinstance(
                result, asyncio.CancelledError
            ):
                raise result
        if self._lost:
            raise LeaseLost("Task lease could not be renewed")

    async def _finish(self, action: Callable[[], Awaitable[None]]) -> None:
        """Refresh ownership, then attempt one terminal action under the lease lock.

        Mark the reservation finished before sending the action because failure
        or cancellation may leave the broker result unknown. The caller must
        not attempt a second acknowledgment through this reservation.
        """
        async with self._lock:
            if self._lost or self._finished:
                raise LeaseLost("Task lease is no longer available")
            try:
                async with asyncio.timeout(self.ttr / 3):
                    await self._client.touch(self.job)
            except BaseException:
                self._lost = True
                raise
            # Once sent, even a failed acknowledgment may have reached the broker.
            self._finished = True
            await action()
            self._settled = True

    async def delete(self) -> None:
        """Acknowledge completion after refreshing the lease; do not retry on doubt."""
        await self._finish(lambda: self._client.delete(self.job))

    async def release(self, delay: int) -> None:
        """Return the job for retry after a caller-validated delay in seconds.

        Lease loss rejects the action; transport failures leave its result
        uncertain. Release does not roll back business work already performed.
        """
        await self._finish(lambda: self._client.release(self.job, delay=delay))

    async def bury(self) -> None:
        """Retain a failed job outside the ready queue after refreshing its lease."""
        await self._finish(lambda: self._client.bury(self.job))

    async def attempts(self) -> int:
        """Read the broker's positive reserve count, including this reservation.

        A lost/finished lease raises LeaseLost; missing or malformed statistics
        raise ProtocolError. The count measures reservations, not side effects.
        """
        async with self._lock:
            if self._lost or self._finished:
                raise LeaseLost("Task lease is no longer available")
            return _positive_stat(await self._client.stats_job(self.job), "reserves")


def _positive_stat(stats: dict[str, str], name: str) -> int:
    """Require a positive ASCII decimal broker statistic before using lease data."""
    value = stats.get(name, "")
    if not value.isascii() or not value.isdecimal() or int(value) < 1:
        raise ProtocolError("Invalid queue job statistics")
    return int(value)


class BeanstalkQueue:
    """Create scoped queue streams without owning a persistent connection pool.

    Construction stores configuration without opening sockets. Publishing and
    consuming provide delivery mechanics only; callers own durable enqueue
    coordination, authorization, retry policy and business idempotency.
    """

    def __init__(
        self,
        config: QueueConfig,
        *,
        connector: Callable[[], Awaitable[BeanstalkClient]] | None = None,
    ) -> None:
        """Use one queue profile and an optional connector for fresh streams.

        An injected connector must return a connected client; each scope selects
        its tube, takes ownership and closes that client on exit.
        """
        # Queue profile supplies endpoint, tube, lease and timeout policy.
        self._config = config
        # Fresh-stream factory; each caller scope assumes ownership of its result.
        self._connector = connector or self._connect

    async def _connect(self) -> BeanstalkClient:
        """Open a bounded stream without sending any command.

        Socket, name-resolution and connect-timeout failures raise
        QueueConnectionError chained to the original error.
        """
        config = self._config
        try:
            async with asyncio.timeout(config.io_timeout_seconds):
                reader, writer = await asyncio.open_connection(
                    config.host,
                    config.port,
                    limit=MAX_LINE_BYTES,
                )
        except TimeoutError as error:
            raise QueueConnectionError("Queue connection timed out") from error
        except OSError as error:
            raise QueueConnectionError("Queue connection failed") from error
        return BeanstalkClient(reader, writer, timeout=config.io_timeout_seconds)

    @asynccontextmanager
    async def connection(self) -> AsyncGenerator[BeanstalkClient, None]:
        """Lend a fresh client that publishes to and reserves from this tube.

        All reservations and heartbeat scopes must finish before leaving this
        scope. Connection and close failures propagate to the lifecycle caller.
        """
        async with self._stream() as client:
            await client.select_tube(self._config.tube)
            yield client

    @asynccontextmanager
    async def _stream(self) -> AsyncGenerator[BeanstalkClient, None]:
        """Open a client and close it after success, failure or cancellation.

        No tube is selected: every command is one round trip, so callers send
        only the selection they need.
        """
        client = await self._connector()
        async with preserve_failure(AsyncExitStack()) as stack:
            stack.push_async_callback(client.close)
            try:
                yield client
            except asyncio.CancelledError:
                # An enclosing deadline already expired; a new graceful-close
                # budget would delay the original request's failure response.
                stack.pop_all()
                client.abort()
                raise

    async def publish(
        self,
        *,
        name: str,
        payload: dict[str, JsonValue],
        task_id: str | None = None,
        delay: int = 0,
        priority: int = DEFAULT_PRIORITY,
    ) -> int:
        """Enqueue an envelope and return its broker ID, not business completion.

        Delay is an unsigned 32-bit count of seconds; the configured TTR governs
        each reservation. Among ready jobs the smallest priority number is
        reserved first, and equal priorities in the order they became ready.
        Envelope/size errors fail before sending the job.
        Transport failure may follow acceptance, so blind retry can duplicate
        delivery. The stable task ID does not deduplicate jobs in this adapter.
        """
        if type(delay) is not int or not 0 <= delay < 2**32:
            raise ValueError("delay must be a non-negative 32-bit integer")
        if type(priority) is not int or not 0 <= priority <= MAX_PRIORITY:
            raise ValueError("priority must be a non-negative 32-bit integer")
        message = TaskMessage(
            name=name,
            payload=payload,
            task_id=uuid4().hex if task_id is None else task_id,
        )
        body = message.encode().encode("utf-8")
        async with self._stream() as client:
            await client.use_tube(self._config.tube)
            return await client.put(
                body,
                delay=delay,
                ttr=self._config.ttr_seconds,
                priority=priority,
            )

    async def reserve(self, client: BeanstalkClient) -> ReservedJob | None:
        """Reserve on a caller-owned stream, returning None for the broker timeout.

        Read the job's actual TTR in seconds, which may differ from this
        process's publication setting. The caller keeps this connection open
        and enters keepalive() while executing and acknowledging the job.
        Protocol/transport errors propagate; no implicit retry is performed.
        """
        job = await client.reserve(timeout=self._config.reserve_timeout_seconds)
        if job is None:
            return None
        ttr = _positive_stat(await client.stats_job(job), "ttr")
        return ReservedJob(client, job, ttr=ttr)

    async def ping(self) -> bool:
        """Read broker statistics on a temporary stream without enqueuing a job."""
        async with self._stream() as client:
            return "current-jobs-ready" in await client.stats()

    async def close(self) -> None:
        """Connections are closed by their scopes; there is no persistent client."""
