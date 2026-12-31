"""Versioned JSON queue envelope; task IDs are preserved across retries, not deduplicated here."""

import json
import re
from dataclasses import dataclass, field
from typing import Any, Protocol, Self, TypeAlias
from uuid import uuid4

# A JSON-compatible value a producer may publish; encoding still validates it.
JsonValue: TypeAlias = (
    dict[str, "JsonValue"] | list["JsonValue"] | str | int | float | bool | None
)


class BrokerUnreachable(ConnectionError):
    """Publishing could not reach the broker; nothing was sent, so nothing queued.

    Publishers raise it (or a subclass) only when the job certainly was not
    accepted, so callers may hand the work back without counting an attempt.
    """


class PublishedButHeld(RuntimeError):
    """The broker stored the job but will not run it until an operator acts.

    Publishing again would create a duplicate; the job needs manual handling.
    """


class TaskPublisher(Protocol):
    """Publishes task envelopes to one broker queue (Beanstalkd or another).

    Reusable components (the outbox relay, the alarm publisher) depend on this
    protocol only. publish returns the broker's job ID (0 when the broker
    assigns none) and raises ValueError for a job that can never be accepted
    (invalid envelope or too large), BrokerUnreachable when nothing was sent,
    PublishedButHeld when the job was stored but held, and any other exception
    when the outcome is unknown.
    """

    async def publish(
        self,
        *,
        name: str,
        payload: dict[str, JsonValue],
        task_id: str | None = None,
    ) -> int:
        """Publish one envelope and return the broker's job ID."""
        ...


class InvalidMessage(ValueError):
    """A safe envelope validation error that never includes the rejected payload."""


@dataclass(frozen=True)
class TaskMessage:
    """Version-1 task envelope with a stable business task ID across broker retries.

    Envelope validation does not authorize or validate task-specific
    payload fields. Consumers must enforce those rules before business execution.
    The frozen envelope still contains a mutable payload; producers must not
    mutate it during publication. Broker byte limits belong to the transport,
    and task_id is distinct from the broker's per-delivery numeric job ID.
    """

    # Validated dispatch name selecting the consumer's registered task handler.
    name: str
    # Task-specific JSON object; consumers validate its schema and authorization.
    # Untrusted decoded JSON on receipt; consumers validate fields before use.
    payload: dict[str, Any]
    # Stable correlation identity retained across retries; not a deduplication lock.
    task_id: str = field(default_factory=lambda: uuid4().hex, kw_only=True)

    def __post_init__(self) -> None:
        """Validate envelope identifiers and payload shape without inspecting business fields."""
        if not isinstance(self.name, str) or not re.fullmatch(
            r"[a-z][a-z0-9_.-]{0,99}", self.name
        ):
            raise InvalidMessage("Invalid task name")
        if not isinstance(self.task_id, str) or not re.fullmatch(
            r"[A-Za-z0-9_.:-]{1,128}", self.task_id
        ):
            raise InvalidMessage("Invalid task identity")
        if not isinstance(self.payload, dict):
            raise InvalidMessage("Task payload must be an object")

    def encode(self) -> str:
        """Serialize compact UTF-8-compatible JSON text, rejecting non-finite numbers.

        Encoding failures become InvalidMessage without echoing payload values.
        The queue adapter performs the final conversion from text to bytes.
        """
        try:
            return json.dumps(
                {
                    "version": 1,
                    "task_id": self.task_id,
                    "name": self.name,
                    "payload": self.payload,
                },
                allow_nan=False,
                ensure_ascii=False,
                separators=(",", ":"),
            )
        except (TypeError, ValueError, RecursionError):
            raise InvalidMessage("Task payload is not valid JSON") from None

    @classmethod
    def decode(cls, body: str | bytes) -> Self:
        """Parse a version-1 envelope and validate it without trusting producer input.

        Re-encoding also catches numeric overflow accepted by Python's JSON parser.
        Unsupported versions or malformed fields produce a safe InvalidMessage.
        Unknown envelope fields are ignored.
        Transport callers must bound the body size before decoding untrusted data.
        """

        def reject_constant(_):
            """Reject JSON parser extensions for NaN and infinity before construction."""
            raise InvalidMessage("Non-finite JSON number")

        try:
            data = json.loads(body, parse_constant=reject_constant)
            if (
                not isinstance(data, dict)
                or type(data.get("version")) is not int
                or data["version"] != 1
            ):
                raise InvalidMessage("Unsupported task envelope")
            result = cls(
                name=data["name"],
                payload=data["payload"],
                task_id=data["task_id"],
            )
            result.encode()  # Also rejects JSON numbers that overflow to infinity (e.g. 1e400).
            return result
        except (ValueError, TypeError, KeyError, RecursionError):
            raise InvalidMessage("Invalid task envelope") from None
