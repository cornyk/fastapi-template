"""Queue-specific resident lifecycle built on the infrastructure-neutral worker."""

import inspect
from abc import abstractmethod
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import ClassVar

from foundation.core.config.service import PROFILE_NAME_PATTERN
from foundation.core.config.settings import ConfigurationError, RequiredProfile
from foundation.core.lifecycle import preserve_failure
from foundation.core.resources.injection import DependencyInvoker, DependencyOverrides
from foundation.entry.worker.base_worker import BaseWorker, WorkerContext
from foundation.services.queue.beanstalk import BeanstalkQueue, ReservedJob
from foundation.services.queue.executor import process_job
from foundation.services.queue.protocol import BeanstalkClient
from foundation.services.queue.provider import BEANSTALKD


@dataclass(frozen=True, slots=True)
class _Consumer:
    """The running state of one consumer lifespan, owned by that lifespan."""

    # Borrowed runtime adapter for the worker's named queue profile.
    queue: BeanstalkQueue
    # Idle reserving streams, one per concurrent iteration; an iteration takes one
    # and retains it through its job's final action.
    clients: list[BeanstalkClient]
    # Prepared handler declarations, compiled once per lifespan.
    execute: DependencyInvoker[None]
    # Worker resource bindings overlaid by the process bindings.
    dependency_overrides: DependencyOverrides


class QueueWorker(BaseWorker):
    """Consume raw jobs from one named queue profile; execute settles each job.

    Subclasses declare queue_name and implement execute. They may extend
    validate (calling super) and resources for consumer-specific adapters. The
    process runtime and host resources are opened by the worker runner; this
    class only adds the reserving connections and per-message dispatch. With
    concurrency above one, each iteration reserves on a connection of its own, so
    waiting for a job never delays another job's lease renewal.
    """

    # Named Beanstalkd profile whose host, port and tube this worker consumes;
    # "default" selects BEANSTALKD_DEFAULT_*. No fallback between names.
    queue_name: ClassVar[str] = "default"
    # reserve already provides a bounded wait when the tube has no ready jobs.
    interval_seconds: ClassVar[float] = 0

    def __init__(self) -> None:
        """Start inactive; a lifespan creates the consumer state and clears it."""
        self._consumer: _Consumer | None = None

    @classmethod
    def required_profiles(cls) -> tuple[RequiredProfile, ...]:
        """Require the consumed queue profile in addition to declared profiles."""
        if not isinstance(cls.queue_name, str) or not PROFILE_NAME_PATTERN.fullmatch(
            cls.queue_name
        ):
            raise ConfigurationError("Invalid queue worker connection name")
        return (*cls.requires, (BEANSTALKD, cls.queue_name))

    async def validate(self, context: WorkerContext) -> None:
        """Reject invalid declarations before restart stops the old owner.

        Subclasses adding their own checks must await super().validate(context).
        """
        if not inspect.iscoroutinefunction(self.execute):
            raise ConfigurationError("Queue worker execute must be async")

    @asynccontextmanager
    async def resources(
        self, context: WorkerContext
    ) -> AsyncGenerator[DependencyOverrides, None]:
        """Own optional consumer-specific adapters and yield their providers.

        Process bindings from the runner take precedence over these providers;
        each message still resolves dependencies in a fresh scope.
        """
        yield {}

    @asynccontextmanager
    async def lifespan(self, context: WorkerContext) -> AsyncGenerator[None, None]:
        """Open consumer resources and reserving streams; unwind partial startup."""
        if self._consumer is not None:
            raise RuntimeError("Queue worker lifecycle is already active")
        queue = context.runtime.get(BEANSTALKD, self.queue_name)
        async with (
            preserve_failure(self.resources(context)) as overrides,
            preserve_failure(self._connections(queue)) as clients,
        ):
            self._consumer = _Consumer(
                queue=queue,
                clients=clients,
                execute=DependencyInvoker(self.execute),
                dependency_overrides={**overrides, **context.dependency_overrides},
            )
            try:
                yield
            finally:
                self._consumer = None

    @asynccontextmanager
    async def _connections(
        self, queue: BeanstalkQueue
    ) -> AsyncGenerator[list[BeanstalkClient], None]:
        """Open one reserving stream per concurrent iteration."""
        async with preserve_failure(AsyncExitStack()) as stack:
            yield [
                await stack.enter_async_context(preserve_failure(queue.connection()))
                for _ in range(self.concurrency)
            ]

    async def run_once(self, context: WorkerContext) -> None:
        """Reserve one job and retain its lease while execute chooses its action.

        A failed iteration keeps its connection out of use: the reservation may
        still be open on it, and only closing the lifespan returns it to the broker.
        """
        consumer = self._consumer
        if consumer is None:
            raise RuntimeError("Queue worker lifecycle is not active")
        if not consumer.clients:
            raise RuntimeError("Queue worker has no idle connection")
        client = consumer.clients.pop()
        reservation = await consumer.queue.reserve(client)
        if reservation is not None:
            await process_job(
                reservation,
                consumer.execute,
                context,
                dependency_overrides=consumer.dependency_overrides,
            )
        consumer.clients.append(client)

    @abstractmethod
    async def execute(self, job: ReservedJob, context: WorkerContext) -> None:
        """Handle and explicitly delete/release/bury; extra parameters may use Depends."""
