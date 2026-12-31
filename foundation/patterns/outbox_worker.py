"""A resident worker that relays a host's outbox table to its queues.

The host declares one subclass in its worker package with the usual name,
description and example, plus ``outbox_model`` (its SQLModel for the outbox
table) and, if not "default", the ``database`` connection holding that table.
Each round claims one batch through SqlOutboxStore and publishes it with
OutboxRelay; queue connections are looked up by the name stored in each row.
Rows that fail permanently are reported once per round through the worker's
exception handler (the host's logging and alarms) and stay in the table.
"""

from typing import ClassVar

from sqlmodel import SQLModel

from foundation.core.config.settings import RequiredProfile
from foundation.entry.worker.base_worker import BaseWorker, WorkerContext
from foundation.patterns.outbox_sql import SqlOutboxStore
from foundation.services.database.provider import DATABASE
from foundation.services.queue.messages import TaskPublisher
from foundation.services.queue.outbox import OutboxRelay
from foundation.services.queue.provider import BEANSTALKD


class OutboxDeliveryFailed(RuntimeError):
    """Outbox rows that will not be retried; reported for manual handling."""


class BaseOutboxWorker(BaseWorker):
    """Relay due outbox rows each round; subclasses bind the host's model."""

    # Host SQLModel mapping the outbox table (see OUTBOX_REQUIRED_COLUMNS).
    outbox_model: ClassVar[type[SQLModel]]
    # Database connection (profile) that holds the outbox table.
    database: ClassVar[str] = "default"
    # Rows claimed per round and the claim lease in seconds.
    batch_size: ClassVar[int] = 100
    lease_seconds: ClassVar[int] = 60
    # Publish attempts before a row fails, and the retry backoff in seconds.
    max_attempts: ClassVar[int] = 10
    retry_base_seconds: ClassVar[int] = 5
    retry_max_seconds: ClassVar[int] = 3600

    @classmethod
    def required_profiles(cls) -> tuple[RequiredProfile, ...]:
        """The outbox database connection is required in addition to requires."""
        return (*cls.requires, (DATABASE, cls.database))

    def _store(self, context: WorkerContext) -> SqlOutboxStore:
        """The shared store over this process's database adapter."""
        return SqlOutboxStore(
            context.runtime.get(DATABASE, self.database), self.outbox_model
        )

    async def validate(self, context: WorkerContext) -> None:
        """Refuse to start when the host table is missing or incomplete."""
        await super().validate(context)
        await self._store(context).check_table()

    def publisher(self, context: WorkerContext, name: str) -> TaskPublisher:
        """The queue named in a row; Beanstalkd profiles by default.

        Hosts on another broker override this to return their own TaskPublisher.
        An unknown name raises KeyError, which fails that row permanently.
        """
        return context.runtime.get(BEANSTALKD, name)

    async def run_once(self, context: WorkerContext) -> None:
        """Relay one batch; report rows that failed permanently."""
        relay = OutboxRelay(
            self._store(context),
            lambda name: self.publisher(context, name),
            batch_size=self.batch_size,
            lease_seconds=self.lease_seconds,
            max_attempts=self.max_attempts,
            base_delay_seconds=self.retry_base_seconds,
            max_delay_seconds=self.retry_max_seconds,
        )
        result = await relay.relay_once()
        if result.failed:
            listed = ", ".join(
                f"id={message.id} task_id={message.task_id} queue={message.queue}"
                for message in result.failed
            )
            await context.exception_handler.handle_report_async(
                OutboxDeliveryFailed(
                    f"{len(result.failed)} outbox rows failed permanently: {listed}"
                ),
                boundary="worker",
            )
