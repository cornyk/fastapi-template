"""Transactional outbox: record queue jobs in the database, deliver after commit.

A producer writes the job (queue connection name, task name, task ID and the
JSON payload) into the host's outbox table inside its business transaction,
so the job exists exactly when the business change commits. A relay worker
then claims due rows, publishes them through a TaskPublisher (Beanstalkd by
default) and records the outcome.

Delivery is at least once: a crash or a lost reply between publishing and
recording "sent" publishes the job again after the claim expires. Consumers
must deduplicate by the stable task ID. This module owns the rules (payload
validation, retries, backoff, final failure). The host owns the table and
either implements OutboxStore itself or uses the shared SQL store in
foundation.patterns.outbox_sql with its own model; this module never imports
a database client.
"""

import json
import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Protocol

from foundation.services.queue.messages import (
    BrokerUnreachable,
    InvalidMessage,
    JsonValue,
    PublishedButHeld,
    TaskMessage,
    TaskPublisher,
)

logger = logging.getLogger("app")

# Largest stored payload in bytes; keeps outbox rows and queue jobs small.
OUTBOX_PAYLOAD_MAX_BYTES = 60 * 1024
# Largest encoded job (envelope plus payload) accepted by encode_payload:
# Beanstalkd's default maximum job size (-z 65535). Hosts running the server
# with a smaller -z must keep their payloads below that instead.
OUTBOX_JOB_MAX_BYTES = 65535
# Share of the claim lease one round may spend before it releases the rest,
# so another relay never re-claims rows this one is still publishing.
_LEASE_BUDGET = 0.8
# Longest stored error summary; the full exception goes to the logs.
OUTBOX_ERROR_MAX_CHARS = 500

# Persisted status codes shared with host tables; never renumber or reuse.
OUTBOX_PENDING = 1
OUTBOX_SENT = 2
OUTBOX_FAILED = 3

# Columns a host table must provide for the shared SQL store
# (foundation.patterns.outbox_sql). The host owns the table: its name,
# types, indexes and any extra business columns (such as tenant_id). Types:
# id integer primary key; task_id text (>=128, unique); queue text (>=64);
# task_name text (>=100); payload text (>= OUTBOX_PAYLOAD_MAX_BYTES bytes);
# status, attempts, available_at, claimed_until, job_id, sent_at,
# updated_at, deleted_at integers (times in Unix seconds, deleted_at 0 when
# active); last_error text (>= OUTBOX_ERROR_MAX_CHARS); claim_token text
# (>= 32, "" when unclaimed).
OUTBOX_REQUIRED_COLUMNS = (
    "id",
    "task_id",
    "queue",
    "task_name",
    "payload",
    "status",
    "attempts",
    "available_at",
    "claimed_until",
    "claim_token",
    "job_id",
    "sent_at",
    "last_error",
    "updated_at",
    "deleted_at",
)


@dataclass(frozen=True, slots=True)
class OutboxMessage:
    """One claimed outbox row as handed to the relay."""

    # Host primary key of the row.
    id: int
    # Beanstalkd connection (profile) name, such as "mail".
    queue: str
    # Task name the consumer dispatches on.
    name: str
    # Stable task ID; also the consumer's deduplication key.
    task_id: str
    # The payload object as compact JSON text.
    payload: str
    # Publish attempts already made before this claim.
    attempts: int
    # Token of this claim; outcome updates apply only while it still holds,
    # so a relay whose lease expired cannot overwrite another relay's result.
    claim_token: str


class OutboxStore(Protocol):
    """Host persistence for the relay; each call commits on its own.

    claim must hand each due row to one relay at a time (for example with
    ``FOR UPDATE SKIP LOCKED``), hide it until lease_seconds pass and give the
    batch a fresh claim token. The mark_* and release calls update only rows
    still pending under that token; rows are kept, never deleted.
    """

    async def claim(self, *, limit: int, lease_seconds: int) -> Sequence[OutboxMessage]:
        """Lease up to limit due rows (oldest first) and return them."""
        ...

    async def mark_sent(self, message: OutboxMessage, *, job_id: int) -> None:
        """Record successful publication with the broker's job ID."""
        ...

    async def mark_retry(
        self, message: OutboxMessage, *, error: str, delay_seconds: int
    ) -> None:
        """Count the failed attempt and make the row due again after the delay."""
        ...

    async def mark_failed(self, message: OutboxMessage, *, error: str) -> None:
        """Stop delivering the row; it stays for inspection and manual replay."""
        ...

    async def release(self, messages: Sequence[OutboxMessage]) -> None:
        """Make claimed rows due again at once without counting an attempt."""
        ...


def encode_payload(*, name: str, task_id: str, payload: dict[str, JsonValue]) -> str:
    """Validate a job before it is stored and return the payload as JSON text.

    Producers call this (through the host's outbox service) inside their
    transaction, so invalid names, IDs, non-JSON values or oversized payloads
    fail with the business change instead of at delivery time.
    """
    envelope = TaskMessage(name=name, payload=payload, task_id=task_id).encode()
    text = json.dumps(
        payload, allow_nan=False, ensure_ascii=False, separators=(",", ":")
    )
    if (
        len(text.encode("utf-8")) > OUTBOX_PAYLOAD_MAX_BYTES
        or len(envelope.encode("utf-8")) > OUTBOX_JOB_MAX_BYTES
    ):
        raise InvalidMessage("Outbox payload exceeds size limit")
    return text


@dataclass(frozen=True, slots=True)
class OutboxRelayResult:
    """What one relay round did; failed rows need operator attention."""

    sent: int = 0
    retried: int = 0
    failed: tuple[OutboxMessage, ...] = ()
    # Claimed rows handed back without an attempt (broker unreachable or the
    # lease budget ran out); they are due again at once.
    released: int = 0


class OutboxRelay:
    """Publish claimed outbox rows with bounded retries and exponential backoff.

    queues maps a connection name to its TaskPublisher (usually
    ``lambda name: runtime.get(BEANSTALKD, name)``); an unknown name raises
    KeyError and fails the row permanently. Store errors propagate, so the
    worker boundary reports infrastructure outages instead of hiding them.
    """

    def __init__(
        self,
        store: OutboxStore,
        queues: Callable[[str], TaskPublisher],
        *,
        batch_size: int = 100,
        lease_seconds: int = 60,
        max_attempts: int = 10,
        base_delay_seconds: int = 5,
        max_delay_seconds: int = 3600,
    ) -> None:
        """Validate bounds; retry delays double from base up to max seconds."""
        for label, value in (
            ("batch_size", batch_size),
            ("lease_seconds", lease_seconds),
            ("max_attempts", max_attempts),
            ("base_delay_seconds", base_delay_seconds),
            ("max_delay_seconds", max_delay_seconds),
        ):
            if type(value) is not int or value <= 0:
                raise ValueError(f"Outbox {label} must be a positive integer")
        self._store = store
        self._queues = queues
        self._batch_size = batch_size
        self._lease_seconds = lease_seconds
        self._max_attempts = max_attempts
        self._base_delay = base_delay_seconds
        self._max_delay = max_delay_seconds

    def retry_delay(self, attempts: int) -> int:
        """Seconds before the next attempt after this many failed attempts."""
        return min(self._max_delay, self._base_delay * 2 ** max(0, attempts - 1))

    async def relay_once(self) -> OutboxRelayResult:
        """Claim one batch and publish each row; return the round's counts.

        An unreachable broker ends the round and releases the remaining rows
        without counting attempts, so an outage never exhausts retries. The
        round also stops once it has used most of the claim lease, releasing
        the rest before another relay may claim them.
        """
        messages = list(
            await self._store.claim(
                limit=self._batch_size, lease_seconds=self._lease_seconds
            )
        )
        deadline = time.monotonic() + self._lease_seconds * _LEASE_BUDGET
        sent = retried = 0
        failed: list[OutboxMessage] = []
        for index, message in enumerate(messages):
            if time.monotonic() >= deadline:
                await self._store.release(messages[index:])
                return OutboxRelayResult(
                    sent=sent,
                    retried=retried,
                    failed=tuple(failed),
                    released=len(messages) - index,
                )
            try:
                queue = self._queues(message.queue)
                payload = json.loads(message.payload)
                if not isinstance(payload, dict):
                    raise InvalidMessage("Outbox payload must be a JSON object")
            except (KeyError, ValueError) as error:
                # Unknown connection or malformed row: retrying cannot help.
                await self._store.mark_failed(message, error=_summary(error))
                failed.append(message)
                continue
            try:
                job_id = await queue.publish(
                    name=message.name, payload=payload, task_id=message.task_id
                )
            except BrokerUnreachable as error:
                # Nothing reached the broker; hand the batch back untouched.
                logger.warning(
                    "outbox_broker_unreachable queue=%s released=%d error_type=%s",
                    message.queue,
                    len(messages) - index,
                    type(error).__name__,
                    exc_info=error,
                )
                await self._store.release(messages[index:])
                return OutboxRelayResult(
                    sent=sent,
                    retried=retried,
                    failed=tuple(failed),
                    released=len(messages) - index,
                )
            except (ValueError, PublishedButHeld) as error:
                # Envelope, size or server size limit (ValueError, including
                # JobTooBig): it can never be published. PublishedButHeld: it was
                # stored, so publishing again would duplicate it.
                await self._store.mark_failed(message, error=_summary(error))
                failed.append(message)
                continue
            except Exception as error:
                attempts = message.attempts + 1
                logger.warning(
                    "outbox_publish_failed id=%s queue=%s name=%s task_id=%s "
                    "attempts=%d error_type=%s",
                    message.id,
                    message.queue,
                    message.name,
                    message.task_id,
                    attempts,
                    type(error).__name__,
                    exc_info=error,
                )
                if attempts >= self._max_attempts:
                    await self._store.mark_failed(message, error=_summary(error))
                    failed.append(message)
                else:
                    await self._store.mark_retry(
                        message,
                        error=_summary(error),
                        delay_seconds=self.retry_delay(attempts),
                    )
                    retried += 1
                continue
            await self._store.mark_sent(message, job_id=job_id)
            sent += 1
        return OutboxRelayResult(sent=sent, retried=retried, failed=tuple(failed))


def _summary(error: BaseException) -> str:
    """Exception type and first message line, bounded for storage."""
    message = str(error).splitlines()[0] if str(error) else ""
    text = f"{type(error).__name__}: {message}" if message else type(error).__name__
    if len(text) > OUTBOX_ERROR_MAX_CHARS:
        return text[: OUTBOX_ERROR_MAX_CHARS - 3] + "..."
    return text
