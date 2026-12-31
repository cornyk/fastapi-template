"""Idempotency keys: recognize a repeated request and return its first result.

The host stores one record per (scope, key) under a unique constraint, inside
the same database transaction as the business change, and records only a
reference to the result (such as a resource type and ID), never a response
body. The host owns that table; foundation.patterns.idempotency_sql offers a
shared SQL store for any host model with the columns listed below. This
module holds the storage-neutral rules:

- request_fingerprint() digests the request fields that must match on replay;
- decide() turns an existing record into "replay this result", "still in
  progress" or "key reused for a different request".

Because the record is written in the business transaction, a concurrent
duplicate waits on the unique constraint until the first transaction ends,
then sees either a completed record (replay) or none (the first one rolled
back, so the duplicate proceeds). Records that stay "processing" are only
visible when a flow commits the reservation before finishing its work.
"""

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from typing import Any

# Accepted client keys: URL-safe characters, long enough to be unguessable.
IDEMPOTENCY_KEY_PATTERN = re.compile(r"[A-Za-z0-9_-]{8,128}")
# Hosts prefix scopes with their own context, such as a site or tenant.
IDEMPOTENCY_SCOPE_PATTERN = re.compile(r"[a-z0-9][a-z0-9_.:-]{0,99}")


class IdempotencyStatus(Enum):
    """Lifecycle of one stored key; persisted with IDEMPOTENCY_STATUS_CODES."""

    PROCESSING = "processing"
    COMPLETED = "completed"


# Persisted status codes shared with host tables; never renumber or reuse.
IDEMPOTENCY_STATUS_CODES: dict[IdempotencyStatus, int] = {
    IdempotencyStatus.PROCESSING: 1,
    IdempotencyStatus.COMPLETED: 2,
}
IDEMPOTENCY_STATUSES: dict[int, IdempotencyStatus] = {
    code: status for status, code in IDEMPOTENCY_STATUS_CODES.items()
}
# Longest stored result reference parts.
IDEMPOTENCY_RESULT_TYPE_MAX_CHARS = 50
IDEMPOTENCY_RESULT_ID_MAX_CHARS = 64

# Columns a host table must provide for the shared SQL store
# (foundation.patterns.idempotency_sql), with a unique constraint or unique
# index on exactly (scope, idempotency_key). The host owns the table: name,
# types, indexes and extra columns, which must be nullable or have database
# defaults because the store does not fill them. Types: id integer primary
# key; scope text (>=100); idempotency_key text (>=128); fingerprint text
# (>=64); result_type text (>=50); result_id text (>=64); status,
# completed_at, created_at, updated_at, deleted_at integers (Unix seconds,
# deleted_at 0 when active).
IDEMPOTENCY_REQUIRED_COLUMNS = (
    "id",
    "scope",
    "idempotency_key",
    "fingerprint",
    "status",
    "result_type",
    "result_id",
    "completed_at",
    "created_at",
    "updated_at",
    "deleted_at",
)
# The unique pair that makes concurrent duplicates collide.
IDEMPOTENCY_UNIQUE_COLUMNS = ("scope", "idempotency_key")


@dataclass(frozen=True, slots=True)
class IdempotencyRecord:
    """An existing stored key as read back by the host."""

    fingerprint: str
    status: IdempotencyStatus
    # Kind and identifier of the first request's result; empty while processing.
    result_type: str = ""
    result_id: str = ""


@dataclass(frozen=True, slots=True)
class IdempotentReplay:
    """The first request's result reference, to be re-read and returned."""

    result_type: str
    result_id: str


class IdempotencyError(Exception):
    """A repeated key cannot be served; hosts map subclasses to responses."""


class IdempotencyInProgress(IdempotencyError):
    """The first request with this key has not finished yet (retry later)."""


class IdempotencyKeyReused(IdempotencyError):
    """The key was already used for a request with different content."""


def check_key(key: str) -> str:
    """Validate a client-supplied key; the value itself is never logged here."""
    if not isinstance(key, str) or not IDEMPOTENCY_KEY_PATTERN.fullmatch(key):
        raise ValueError("Idempotency key must match [A-Za-z0-9_-]{8,128}")
    return key


def check_scope(scope: str) -> str:
    """Validate a host-chosen scope such as ``tenant:3:report.create``."""
    if not isinstance(scope, str) or not IDEMPOTENCY_SCOPE_PATTERN.fullmatch(scope):
        raise ValueError("Idempotency scope must match [a-z0-9][a-z0-9_.:-]{0,99}")
    return scope


def check_fingerprint(fingerprint: str) -> str:
    """Validate a request_fingerprint() digest (64 lowercase hex characters)."""
    if not isinstance(fingerprint, str) or not re.fullmatch(
        r"[0-9a-f]{64}", fingerprint
    ):
        raise ValueError("Idempotency fingerprint must be a SHA-256 hex digest")
    return fingerprint


def request_fingerprint(fields: Mapping[str, Any]) -> str:
    """SHA-256 of the canonical JSON of the fields that define "the same request".

    Pass explicit, JSON-compatible values (strings, numbers, booleans, None,
    lists and objects of those); key order does not matter. Include every
    field whose change would make a replay wrong, and nothing volatile such as
    timestamps. Non-JSON values raise ValueError.
    """
    try:
        canonical = json.dumps(
            dict(fields),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (TypeError, ValueError):
        raise ValueError("Fingerprint fields must be JSON-compatible") from None
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def decide(existing: IdempotencyRecord, fingerprint: str) -> IdempotentReplay:
    """Resolve a key that is already stored.

    Returns the first result to replay when it completed with the same
    fingerprint; raises IdempotencyKeyReused for different content and
    IdempotencyInProgress while the first request is still processing.
    """
    if existing.fingerprint != fingerprint:
        raise IdempotencyKeyReused("Idempotency key was used for another request")
    if existing.status is not IdempotencyStatus.COMPLETED:
        raise IdempotencyInProgress("Request with this idempotency key is running")
    return IdempotentReplay(existing.result_type, existing.result_id)
