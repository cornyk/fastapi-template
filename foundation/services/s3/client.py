"""Async S3-compatible object storage adapter over aioboto3.

The adapter owns one SDK client per profile, opened on first use and closed
with the runtime. Operations take validated object keys only; bucket,
endpoint and credentials come from the profile. Failures surface as this
module's StorageError types, chained to the SDK error, carrying only the HTTP
status and storage error code (never response bodies or connection details).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import re
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from types import TracebackType
from typing import Any, Protocol, Self, cast

import aioboto3  # type: ignore[import-untyped]
import anyio
from aiohttp import ClientError as AioHTTPClientError
from botocore.config import Config  # type: ignore[import-untyped]
from botocore.exceptions import BotoCoreError, ClientError  # type: ignore[import-untyped]

from foundation.services.s3.provider import S3Config

# Read size when comparing a remote object with a local file (64 KiB).
_STREAM_CHUNK_BYTES = 64 * 1024
# Longest accepted object key, matching the S3 limit in bytes for ASCII keys.
_MAX_KEY_LENGTH = 1024


class _S3Body(Protocol):
    """The SDK's async object body, limited to what comparison needs."""

    async def __aenter__(self) -> Self: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None: ...

    def iter_chunks(self, chunk_size: int) -> AsyncIterator[bytes]: ...


class _S3SDKClient(Protocol):
    """The standard S3 SDK calls this adapter uses."""

    async def put_object(self, **values: object) -> dict[str, object]: ...

    async def get_object(self, **values: object) -> dict[str, object]: ...

    async def delete_object(self, **values: object) -> dict[str, object]: ...

    async def head_object(self, **values: object) -> dict[str, object]: ...

    async def head_bucket(self, **values: object) -> dict[str, object]: ...


class StorageConflictError(RuntimeError):
    """A conditional create met an existing or concurrent object; compare contents."""


class StorageUnavailableError(RuntimeError):
    """A storage request failed or its outcome is unknown.

    status is the HTTP status (0 without a response) and code the storage
    error code ("" when absent); neither contains secrets or response bodies.
    """

    def __init__(self, message: str, *, status: int = 0, code: str = "") -> None:
        """Keep the safe classification beside the message."""
        super().__init__(message)
        self.status = status
        self.code = code


class StorageRejectedError(StorageUnavailableError):
    """The storage service refused the request; it was not performed."""


class StoragePoolExhaustedError(StorageUnavailableError):
    """Every connection slot stayed busy for the whole wait; nothing was sent.

    Local concurrency exceeded S3_MAX_CONNECTIONS, so the request never reached
    the storage service and is safe to retry.
    """


class StoragePublicUrlUnavailableError(RuntimeError):
    """This profile has no public base URL, so no public URL can be built."""


class StorageLimitError(RuntimeError):
    """A download stopped because the object exceeds the caller's size limit."""


class S3Client:
    """One storage profile; the SDK client opens lazily and closes with close()."""

    def __init__(self, config: S3Config, *, sdk: _S3SDKClient | None = None) -> None:
        """Keep the profile; an injected SDK client (tests) is borrowed, not closed."""
        self._config = config
        self._client: _S3SDKClient | None = sdk
        self._stack: AsyncExitStack | None = None
        self._lock = asyncio.Lock()
        # One slot per pooled SDK connection, held until a response body is closed.
        # aiohttp waits for a free pooled connection without any time limit, so
        # waiting here instead bounds it and reports exhaustion distinctly.
        self._slots = asyncio.Semaphore(config.max_connections)

    @asynccontextmanager
    async def _slot(self) -> AsyncIterator[None]:
        """Hold one connection slot, waiting at most the connect timeout for one.

        Raises StoragePoolExhaustedError when no slot frees in time; the request
        was not sent.
        """
        try:
            async with asyncio.timeout(self._config.connect_timeout_seconds):
                await self._slots.acquire()
        except TimeoutError:
            raise StoragePoolExhaustedError(
                "No object storage connection became free in time"
            ) from None
        try:
            yield
        finally:
            self._slots.release()

    async def _sdk(self) -> _S3SDKClient:
        """Open the SDK client once; concurrent first uses share one client."""
        if self._client is not None:
            return self._client
        async with self._lock:
            if self._client is None:
                config = self._config
                stack = AsyncExitStack()
                client = await stack.enter_async_context(
                    aioboto3.Session().client(
                        "s3",
                        endpoint_url=config.endpoint,
                        region_name=config.region,
                        aws_access_key_id=config.access_key_id,
                        aws_secret_access_key=config.secret_access_key,
                        config=Config(
                            connect_timeout=config.connect_timeout_seconds,
                            read_timeout=config.read_timeout_seconds,
                            max_pool_connections=config.max_connections,
                            retries={"mode": "standard", "total_max_attempts": 1},
                            proxies={},
                            signature_version="s3v4",
                            s3={"addressing_style": config.addressing_style},
                            request_checksum_calculation="when_required",
                            response_checksum_validation="when_required",
                        ),
                    )
                )
                self._stack = stack
                self._client = cast(_S3SDKClient, client)
            return self._client

    async def put(self, *, key: str, path: Path, content_type: str) -> None:
        """Stream a local file and create the object only if the key is free.

        A taken key raises StorageConflictError; the caller compares contents.
        """
        _validate_key(key)
        # The SDK signs Content-MD5 over HTTPS; computing it in a thread avoids
        # re-reading the whole file on the event loop while signing.
        size, checksum = await anyio.to_thread.run_sync(_upload_metadata, path)
        # Hash before taking a slot: no connection is used while reading the file.
        async with self._slot():
            source = await anyio.to_thread.run_sync(path.open, "rb")
            try:
                await (await self._sdk()).put_object(
                    Bucket=self._config.bucket,
                    Key=key,
                    Body=source,
                    ContentType=content_type,
                    ContentLength=size,
                    ContentMD5=checksum,
                    IfNoneMatch="*",
                )
            except ClientError as error:
                if _is_conflict(error):
                    raise StorageConflictError(
                        "Object already exists or is being created"
                    ) from None
                raise _response_error(error) from error
            except (BotoCoreError, AioHTTPClientError, TimeoutError) as error:
                raise _transport_error() from error
            finally:
                # Closing a read-only local file needs no I/O wait, so
                # cancellation cannot skip it.
                source.close()

    async def matches(self, *, key: str, path: Path) -> bool:
        """Compare the object with a local file in bounded chunks.

        A missing object or different content returns False.
        """
        _validate_key(key)
        async with self._slot():
            size = (await anyio.to_thread.run_sync(path.stat)).st_size
            try:
                response = await (await self._sdk()).get_object(
                    Bucket=self._config.bucket, Key=key
                )
            except ClientError as error:
                if _is_missing(error):
                    return False
                # A failed read is never a rejection: callers use
                # StorageRejectedError to mean "nothing was written", which a read
                # cannot establish.
                status, code = _error_details(error)
                raise StorageUnavailableError(
                    "Object storage request failed", status=status, code=code
                ) from error
            except (BotoCoreError, AioHTTPClientError, TimeoutError) as error:
                raise _transport_error() from error
            body = cast(_S3Body, response["Body"])
            try:
                async with body:
                    declared_size = _declared_length(response)
                    if declared_size is not None and declared_size != size:
                        return False
                    async with await anyio.open_file(path, "rb") as source:
                        received = 0
                        # Remote chunk sizes are untrusted; never read past the
                        # local size.
                        async for chunk in body.iter_chunks(
                            chunk_size=_STREAM_CHUNK_BYTES
                        ):
                            received += len(chunk)
                            if received > size:
                                return False
                            if await source.read(len(chunk)) != chunk:
                                return False
                        return received == size
            except (BotoCoreError, AioHTTPClientError, TimeoutError) as error:
                raise _transport_error() from error

    async def exists(self, *, key: str) -> bool:
        """HeadObject: whether the object exists, without reading its content.

        Any failure other than "not found" raises StorageUnavailableError, so a
        caller never mistakes an outage for a missing object.
        """
        _validate_key(key)
        async with self._slot():
            try:
                await (await self._sdk()).head_object(
                    Bucket=self._config.bucket, Key=key
                )
            except ClientError as error:
                status, code = _error_details(error)
                # HEAD responses carry no error body, only the status.
                if status == 404 and code in ("", "404", "NotFound", "NoSuchKey"):
                    return False
                raise StorageUnavailableError(
                    "Object storage request failed", status=status, code=code
                ) from error
            except (BotoCoreError, AioHTTPClientError, TimeoutError) as error:
                raise _transport_error() from error
        return True

    async def download(self, *, key: str, path: Path, max_bytes: int) -> bool:
        """Stream an object into a local file, writing at most max_bytes.

        Returns False when the object does not exist. A larger object raises
        StorageLimitError before or while streaming; the caller owns and
        discards the partially written file.
        """
        _validate_key(key)
        if max_bytes < 1:
            raise ValueError("Download limit must be positive")
        # The slot stays held until the response body is closed.
        async with self._slot():
            try:
                response = await (await self._sdk()).get_object(
                    Bucket=self._config.bucket, Key=key
                )
            except ClientError as error:
                if _is_missing(error):
                    return False
                # As in matches(): a failed read never reports a rejection.
                status, code = _error_details(error)
                raise StorageUnavailableError(
                    "Object storage request failed", status=status, code=code
                ) from error
            except (BotoCoreError, AioHTTPClientError, TimeoutError) as error:
                raise _transport_error() from error
            body = cast(_S3Body, response["Body"])
            try:
                async with body:
                    declared_size = _declared_length(response)
                    if declared_size is not None and declared_size > max_bytes:
                        raise StorageLimitError("Object exceeds the download limit")
                    async with await anyio.open_file(path, "wb") as target:
                        received = 0
                        # Remote chunk sizes are untrusted; stop as soon as the limit
                        # is passed instead of trusting the declared length.
                        async for chunk in body.iter_chunks(
                            chunk_size=_STREAM_CHUNK_BYTES
                        ):
                            received += len(chunk)
                            if received > max_bytes:
                                raise StorageLimitError(
                                    "Object exceeds the download limit"
                                )
                            await target.write(chunk)
            except (BotoCoreError, AioHTTPClientError, TimeoutError) as error:
                raise _transport_error() from error
        return True

    async def delete(self, *, key: str) -> None:
        """Delete one object; a missing object counts as deleted."""
        _validate_key(key)
        async with self._slot():
            try:
                await (await self._sdk()).delete_object(
                    Bucket=self._config.bucket, Key=key
                )
            except ClientError as error:
                if not _is_missing(error):
                    raise _response_error(error) from error
            except (BotoCoreError, AioHTTPClientError, TimeoutError) as error:
                raise _transport_error() from error

    @property
    def supports_public_urls(self) -> bool:
        """Whether this profile configures a public base URL."""
        return self._config.public_base_url is not None

    def public_url(self, key: str) -> str:
        """Public URL of a validated key; never an arbitrary target address."""
        _validate_key(key)
        public_base_url = self._config.public_base_url
        if public_base_url is None:
            raise StoragePublicUrlUnavailableError(
                "S3 profile does not provide public URLs"
            )
        return f"{public_base_url}/{key}"

    async def ping(self) -> bool:
        """HeadBucket: checks endpoint, credentials and bucket without writing."""
        async with self._slot():
            try:
                await (await self._sdk()).head_bucket(Bucket=self._config.bucket)
            except ClientError as error:
                status, code = _error_details(error)
                if status == 404 and code in ("", "404", "NotFound", "NoSuchBucket"):
                    # HEAD responses carry no error body, only the status.
                    raise StorageRejectedError(
                        "Object storage rejected the request",
                        status=status,
                        code="NoSuchBucket",
                    ) from error
                raise _response_error(error) from error
            except (BotoCoreError, AioHTTPClientError, TimeoutError) as error:
                raise _transport_error() from error
        return True

    async def close(self) -> None:
        """Close the SDK client opened by this adapter; injected clients stay open."""
        stack, self._stack = self._stack, None
        if stack is not None:
            self._client = None
            await stack.aclose()


def _upload_metadata(path: Path) -> tuple[int, str]:
    """Size and base64 MD5 of a file, read in chunks inside a worker thread."""
    with path.open("rb") as source:
        size = os.fstat(source.fileno()).st_size
        digest = hashlib.file_digest(source, lambda: hashlib.md5(usedforsecurity=False))
    return size, base64.b64encode(digest.digest()).decode("ascii")


def _declared_length(response: dict[str, object]) -> int | None:
    """ContentLength of a read response; a malformed value is a storage failure."""
    value = response.get("ContentLength")
    if value is None:
        return None
    try:
        return int(cast(int | str, value))
    except (TypeError, ValueError):
        raise StorageUnavailableError("Object storage request failed") from None


def _validate_key(key: str) -> None:
    """Safe ASCII path segments only; no traversal or URL-changing characters."""
    if (
        not key
        or len(key) > _MAX_KEY_LENGTH
        or not re.fullmatch(r"[A-Za-z0-9_./-]+", key)
        or any(segment in {"", ".", ".."} for segment in key.split("/"))
    ):
        raise ValueError("Invalid storage object key")


def _error_details(error: ClientError) -> tuple[int, str]:
    """Only the HTTP status and error code; vendor messages are not copied."""
    response: dict[str, Any] = error.response
    metadata = response.get("ResponseMetadata", {})
    details = response.get("Error", {})
    code = str(details.get("Code", ""))
    # Error codes are short identifiers; anything else is not echoed.
    if not re.fullmatch(r"[A-Za-z0-9.]{1,64}", code):
        code = ""
    return int(metadata.get("HTTPStatusCode", 0) or 0), code


def _is_conflict(error: ClientError) -> bool:
    """A conditional create conflict."""
    status, code = _error_details(error)
    return status in {409, 412} or code in {
        "ConditionalRequestConflict",
        "PreconditionFailed",
    }


def _is_missing(error: ClientError) -> bool:
    """The object does not exist."""
    status, code = _error_details(error)
    return status == 404 and code == "NoSuchKey"


def _transport_error() -> StorageUnavailableError:
    """No (complete) response: connection, timeout or SDK failure."""
    return StorageUnavailableError("Object storage request failed")


# Error code names for responses that carried only a status.
_STATUS_CODES = {
    301: "PermanentRedirect",
    400: "BadRequest",
    403: "AccessDenied",
    429: "SlowDown",
}


def _response_error(error: ClientError) -> StorageUnavailableError:
    """Rejections versus uncertain responses.

    Timeouts, gateway errors and other uncertain responses are not rejections,
    so callers must not treat the key as unused after them.
    """
    status, code = _error_details(error)
    if not code or code.isdigit():
        # HEAD and some gateway responses have no body: name the status instead.
        code = _STATUS_CODES.get(status, "")
    if status in {301, 400, 401, 403, 429} or code in {
        "NoSuchBucket",
        "BadDigest",
        "SlowDown",
        "Throttling",
        "AccessDenied",
        "InvalidAccessKeyId",
        "SignatureDoesNotMatch",
    }:
        return StorageRejectedError(
            "Object storage rejected the request", status=status, code=code
        )
    return StorageUnavailableError(
        "Object storage request failed", status=status, code=code
    )
