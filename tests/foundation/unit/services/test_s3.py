"""S3 provider configuration, failure descriptions and the async SDK adapter."""

import asyncio
import inspect
import io
import tempfile
import threading
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import anyio
from aiohttp.payload import get_payload
from botocore.exceptions import ClientError, EndpointConnectionError

from foundation.core.config.settings import ConfigurationError, Settings
from foundation.core.resources.runtime import Runtime
from foundation.services.s3.client import (
    S3Client,
    StorageConflictError,
    StorageLimitError,
    StoragePoolExhaustedError,
    StoragePublicUrlUnavailableError,
    StorageRejectedError,
    StorageUnavailableError,
)
from foundation.services.s3.provider import S3, S3Config, get_optional_s3, get_s3

VALUES = {
    "S3_DEFAULT_ENDPOINT": "https://example.r2.cloudflarestorage.com",
    "S3_DEFAULT_BUCKET": "fixture-media",
    "S3_DEFAULT_ACCESS_KEY_ID": "fixture-access",
    "S3_DEFAULT_SECRET_ACCESS_KEY": "fixture-secret",
    "S3_DEFAULT_PUBLIC_BASE_URL": "https://media.example.test/assets/",
}

ARCHIVE_VALUES = {
    "S3_ARCHIVE_ENDPOINT": "https://archive.r2.cloudflarestorage.com",
    "S3_ARCHIVE_BUCKET": "fixture-archive",
    "S3_ARCHIVE_ACCESS_KEY_ID": "archive-access",
    "S3_ARCHIVE_SECRET_ACCESS_KEY": "archive-secret",
}


def parse(values):
    return Settings.from_mapping(values, providers=(S3,))


def settings() -> S3Config:
    return parse(VALUES).profile(S3)


def private_settings() -> S3Config:
    return parse(ARCHIVE_VALUES).profile(S3, "archive")


def client_error(status, code, operation="GetObject", message="private fixture"):
    return ClientError(
        {
            "ResponseMetadata": {"HTTPStatusCode": status},
            "Error": {"Code": code, "Message": message},
        },
        operation,
    )


class TrackedStream:
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = chunks
        self.read_count = 0
        self.closed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        self.closed = True

    async def iter_chunks(self, chunk_size: int):
        del chunk_size
        for chunk in self.chunks:
            self.read_count += 1
            yield chunk


class FakeS3Client:
    """Only the standard S3 SDK methods the adapter may use."""

    def __init__(self) -> None:
        self.put_object = AsyncMock()
        self.get_object = AsyncMock()
        self.delete_object = AsyncMock()
        self.head_object = AsyncMock()
        self.head_bucket = AsyncMock()


class S3ConfigTests(unittest.TestCase):
    def test_absent_or_blank_configuration_does_not_enable_storage(self):
        self.assertEqual(dict(parse({}).profiles(S3)), {})
        self.assertEqual(dict(parse({"S3_DEFAULT_ENDPOINT": ""}).profiles(S3)), {})

    def test_named_profile_uses_only_its_independent_values(self):
        configured = parse(VALUES | ARCHIVE_VALUES).profile(S3, "archive")
        self.assertEqual(configured.name, "archive")
        self.assertEqual(
            configured.endpoint, "https://archive.r2.cloudflarestorage.com"
        )
        self.assertEqual(configured.bucket, "fixture-archive")
        self.assertEqual(configured.access_key_id, "archive-access")
        self.assertEqual(configured.secret_access_key, "archive-secret")
        self.assertIsNone(configured.public_base_url)
        self.assertEqual(
            settings().public_base_url, "https://media.example.test/assets"
        )

    def test_named_profile_never_inherits_missing_fields_from_default(self):
        with self.assertRaises(ConfigurationError) as caught:
            parse(VALUES | {"S3_ARCHIVE_BUCKET": "fixture-archive"})
        message = str(caught.exception)
        self.assertIn("S3_ARCHIVE_ENDPOINT", message)
        self.assertIn("S3_ARCHIVE_ACCESS_KEY_ID", message)
        self.assertIn("S3_ARCHIVE_SECRET_ACCESS_KEY", message)
        self.assertNotIn("S3_ARCHIVE_PUBLIC_BASE_URL", message)

    def test_partial_configuration_lists_fields_without_values(self):
        with self.assertRaises(ConfigurationError) as caught:
            parse({"S3_DEFAULT_ACCESS_KEY_ID": "private-input"})
        self.assertIn("S3_DEFAULT_ENDPOINT", str(caught.exception))
        self.assertIn("S3_DEFAULT_SECRET_ACCESS_KEY", str(caught.exception))
        self.assertNotIn("private-input", str(caught.exception))

    def test_region_addressing_and_pool_are_configurable(self):
        default = settings()
        self.assertEqual((default.region, default.addressing_style), ("auto", "path"))
        configured = parse(
            VALUES
            | {
                "S3_DEFAULT_REGION": "eu-west-1",
                "S3_DEFAULT_ADDRESSING_STYLE": "virtual",
                "S3_MAX_CONNECTIONS": "8",
                "IO_TIMEOUT_SECONDS": "7",
            }
        ).profile(S3)
        self.assertEqual(
            (
                configured.region,
                configured.addressing_style,
                configured.max_connections,
                configured.connect_timeout_seconds,
            ),
            ("eu-west-1", "virtual", 8, 7),
        )
        for key, value in (
            ("S3_DEFAULT_REGION", "Europe"),
            ("S3_DEFAULT_ADDRESSING_STYLE", "dns"),
        ):
            with self.subTest(key=key), self.assertRaises(ConfigurationError):
                parse(VALUES | {key: value})

    def test_sensitive_fields_are_not_in_repr_and_config_is_frozen(self):
        configured = settings()
        for value in VALUES.values():
            self.assertNotIn(value.rstrip("/"), repr(configured))
        with self.assertRaises(AttributeError):
            configured.bucket = "changed"  # type: ignore[misc]

    def test_url_and_bucket_validation_never_echoes_values(self):
        cases = {
            "S3_DEFAULT_ENDPOINT": [
                "http://example.test",
                "https://user:secret@example.test",
                "https://example.test?secret=value",
                "https://example.test/#fragment",
                "https://example.test/path",
                "https://example.test:bad",
                "https://example.test\\evil",
                "https://example.test\nsecret",
            ],
            "S3_DEFAULT_PUBLIC_BASE_URL": [
                "http://media.example.test",
                "https://user@example.test",
                "https://example.test/?secret=value",
                "https://example.test/#fragment",
            ],
            "S3_DEFAULT_BUCKET": ["../private", "InvalidBucket", "a", "a..b"],
        }
        for name, values in cases.items():
            for value in values:
                with self.subTest(name=name, value=value):
                    with self.assertRaises(ConfigurationError) as caught:
                        parse(VALUES | {name: value})
                    self.assertIn(name, str(caught.exception))
                    # Short fixtures (such as "a") occur in any message.
                    if len(value) > 3:
                        self.assertNotIn(value, str(caught.exception))


class S3FailureTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeS3Client()
        self.client = S3Client(settings(), sdk=self.sdk)

    async def failure(self, error):
        self.sdk.head_bucket.side_effect = error
        with self.assertRaises(StorageUnavailableError) as caught:
            await self.client.ping()
        return caught.exception

    async def test_ping_checks_the_bucket_without_writing(self):
        self.assertTrue(await self.client.ping())
        self.sdk.head_bucket.assert_awaited_once_with(Bucket="fixture-media")
        self.sdk.put_object.assert_not_awaited()

    async def test_rejections_are_described_and_not_outages(self):
        for status, code, hint in (
            (403, "InvalidAccessKeyId", "S3_<NAME>_ACCESS_KEY_ID"),
            (403, "SignatureDoesNotMatch", "S3_<NAME>_SECRET_ACCESS_KEY"),
            (404, "NoSuchBucket", "S3_<NAME>_BUCKET"),
        ):
            with self.subTest(code=code):
                error = await self.failure(client_error(status, code, "HeadBucket"))
                self.assertIsInstance(error, StorageRejectedError)
                self.assertFalse(S3.is_unavailable(error))
                reason = S3.describe_failure(error)
                self.assertIn(hint, reason)
                self.assertNotIn("private fixture", reason)
                self.assertNotIn("fixture-media", reason)

    async def test_transport_and_server_failures_are_outages(self):
        error = await self.failure(
            EndpointConnectionError(endpoint_url="https://example.invalid")
        )
        self.assertTrue(S3.is_unavailable(error))
        reason = S3.describe_failure(error)
        self.assertIn("S3_<NAME>_ENDPOINT", reason)
        self.assertNotIn("example", reason)
        error = await self.failure(client_error(500, "InternalError", "HeadBucket"))
        self.assertTrue(S3.is_unavailable(error))
        self.assertIn("HTTP 500 InternalError", S3.describe_failure(error))

    async def test_head_responses_without_a_body_are_classified_by_status(self):
        error = await self.failure(client_error(404, "404", "HeadBucket"))
        self.assertIsInstance(error, StorageRejectedError)
        self.assertIn("S3_<NAME>_BUCKET", S3.describe_failure(error))
        error = await self.failure(client_error(301, "301", "HeadBucket"))
        self.assertIsInstance(error, StorageRejectedError)
        self.assertIn("S3_<NAME>_REGION", S3.describe_failure(error))

    async def test_throttling_is_temporary(self):
        for status, code in ((503, "SlowDown"), (429, "429")):
            with self.subTest(code=code):
                error = await self.failure(client_error(status, code, "HeadBucket"))
                self.assertIsInstance(error, StorageRejectedError)
                self.assertTrue(S3.is_unavailable(error))
                self.assertIn("throttling", S3.describe_failure(error))

    async def test_full_pool_waits_for_a_slot_then_reports_exhaustion(self):
        config = replace(settings(), max_connections=1, connect_timeout_seconds=1)
        client = S3Client(config, sdk=self.sdk)
        started = asyncio.Event()
        finish = asyncio.Event()

        async def slow_delete(**values):
            started.set()
            await finish.wait()

        self.sdk.delete_object.side_effect = slow_delete
        first = asyncio.create_task(client.delete(key="media/a.webp"))
        await started.wait()
        # A request above the limit waits instead of failing at once.
        waiting = asyncio.create_task(client.ping())
        await asyncio.sleep(0.05)
        self.assertFalse(waiting.done())
        finish.set()
        await first
        self.assertTrue(await waiting)
        # No slot frees within the wait budget: exhaustion, never sent.
        finish.clear()
        started.clear()
        blocked = asyncio.create_task(client.delete(key="media/b.webp"))
        await started.wait()
        with self.assertRaises(StoragePoolExhaustedError) as raised:
            await client.ping()
        self.assertEqual(self.sdk.head_bucket.await_count, 1)
        finish.set()
        await blocked
        self.assertTrue(S3.is_unavailable(raised.exception))
        reason = S3.describe_failure(raised.exception)
        self.assertIn("S3_MAX_CONNECTIONS", reason)
        self.assertNotIn("ENDPOINT", reason)

    async def test_exists_and_download_also_wait_for_a_slot(self):
        config = replace(settings(), max_connections=1, connect_timeout_seconds=1)
        client = S3Client(config, sdk=self.sdk)
        started = asyncio.Event()
        finish = asyncio.Event()

        async def slow_delete(**values):
            started.set()
            await finish.wait()

        self.sdk.delete_object.side_effect = slow_delete
        blocked = asyncio.create_task(client.delete(key="media/a.webp"))
        await started.wait()
        # Every request takes a slot, so these are never sent while it is held.
        with self.assertRaises(StoragePoolExhaustedError):
            await client.exists(key="media/a_thumb120.webp")
        with (
            tempfile.TemporaryDirectory() as directory,
            self.assertRaises(StoragePoolExhaustedError),
        ):
            await client.download(
                key="media/a.webp", path=Path(directory) / "a", max_bytes=10
            )
        self.sdk.head_object.assert_not_awaited()
        self.sdk.get_object.assert_not_awaited()
        finish.set()
        await blocked

    async def test_slot_is_returned_after_failures(self):
        client = S3Client(replace(settings(), max_connections=1), sdk=self.sdk)
        self.sdk.head_bucket.side_effect = EndpointConnectionError(
            endpoint_url="https://example.invalid"
        )
        with self.assertRaises(StorageUnavailableError):
            await client.ping()
        self.sdk.head_bucket.side_effect = None
        # The only slot came back, so the next request runs without waiting.
        self.assertTrue(await client.ping())

    def test_other_errors_are_not_described(self):
        self.assertIsNone(S3.describe_failure(RuntimeError("other")))
        self.assertFalse(S3.is_unavailable(RuntimeError("other")))


class S3ClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_delete_distinguishes_confirmed_rejection_from_unknown_result(self):
        sdk = FakeS3Client()
        client = S3Client(settings(), sdk=sdk)
        for status, code, expected in [
            (404, "NoSuchBucket", StorageRejectedError),
            (404, "404", StorageUnavailableError),
            (503, "SlowDown", StorageRejectedError),
            (504, "GatewayTimeout", StorageUnavailableError),
        ]:
            sdk.delete_object.side_effect = ClientError(
                {
                    "ResponseMetadata": {"HTTPStatusCode": status},
                    "Error": {"Code": code},
                },
                "DeleteObject",
            )
            with self.assertRaises(StorageUnavailableError) as caught:
                await client.delete(key="media/file")
            self.assertIs(type(caught.exception), expected)

    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "upload.bin"
        self.path.write_bytes(b"hello")
        self.s3 = FakeS3Client()
        self.client = S3Client(settings(), sdk=self.s3)

    async def test_missing_key_is_already_clean(self):
        self.s3.delete_object.side_effect = ClientError(
            {
                "Error": {"Code": "NoSuchKey"},
                "ResponseMetadata": {"HTTPStatusCode": 404},
            },
            "DeleteObject",
        )
        await self.client.delete(key="media/file")

    async def test_bad_digest_is_a_confirmed_write_rejection(self):
        self.s3.put_object.side_effect = ClientError(
            {
                "Error": {"Code": "BadDigest"},
                "ResponseMetadata": {"HTTPStatusCode": 400},
            },
            "PutObject",
        )
        with self.assertRaises(StorageRejectedError):
            await self.client.put(
                key="media/file", path=self.path, content_type="image/png"
            )

    async def test_put_delegates_signing_and_protocol_to_s3_sdk(self):
        captured = {}

        async def put_object(**values):
            captured.update(values)
            body = values["Body"]
            data = body.read()
            captured["content"] = await data if inspect.isawaitable(data) else data

        self.s3.put_object.side_effect = put_object
        await self.client.put(
            key="files/original.jpg", path=self.path, content_type="image/jpeg"
        )
        self.assertEqual(captured["Bucket"], "fixture-media")
        self.assertEqual(captured["Key"], "files/original.jpg")
        self.assertEqual(captured["ContentType"], "image/jpeg")
        self.assertEqual(captured["ContentLength"], 5)
        self.assertEqual(captured["ContentMD5"], "XUFAKrxLKna5cZ2REBfFkg==")
        self.assertEqual(captured["IfNoneMatch"], "*")
        self.assertEqual(captured["content"], b"hello")

    async def test_real_sdk_signs_and_streams_without_reading_on_the_event_loop(self):
        loop_thread = threading.get_ident()
        threads = []

        class Reader(io.BufferedReader):
            def read(self, size=-1):
                threads.append(threading.get_ident())
                return super().read(size)

            def readinto(self, buffer):
                threads.append(threading.get_ident())
                return super().readinto(buffer)

        class Source(type(self.path)):
            def open(self, mode):
                return Reader(io.FileIO(self, mode))

        class Sent(Exception):
            pass

        async def transport(session, request):
            self.assertIn(b"content-md5", request.headers["Authorization"])
            self.assertEqual(
                request.headers["Content-MD5"], b"XUFAKrxLKna5cZ2REBfFkg=="
            )
            self.assertEqual(request.headers["If-None-Match"], b"*")
            writer = AsyncMock()
            await get_payload(request.body).write(writer)
            self.assertEqual(
                b"".join(call.args[0] for call in writer.write.await_args_list),
                b"hello",
            )
            raise Sent

        with patch("aiobotocore.httpsession.AIOHTTPSession.send", transport):
            client = S3Client(settings())
            try:
                with self.assertRaises(Sent):
                    await client.put(
                        key="fixture", path=Source(self.path), content_type="text/plain"
                    )
            finally:
                await client.close()
        self.assertTrue(threads)
        self.assertNotIn(loop_thread, threads)

    async def test_private_profile_rejects_public_url_construction(self):
        client = S3Client(private_settings(), sdk=self.s3)
        self.assertIs(client.supports_public_urls, False)
        with self.assertRaises(StoragePublicUrlUnavailableError):
            client.public_url("files/private.bin")

    async def test_named_dependencies_select_exact_profile_without_fallback(self):
        archive = S3Client(private_settings(), sdk=self.s3)
        runtime = Runtime(
            settings=Mock(),
            adapters={"s3": {"default": self.client, "archive": archive}},
        )
        declaration = get_s3("archive")
        self.assertEqual(declaration, get_s3("archive"))
        self.assertIs(await declaration(runtime=runtime), archive)
        with self.assertRaises(KeyError):
            await get_s3("missing")(runtime=runtime)
        self.assertIsNone(await get_optional_s3("missing")(runtime=runtime))
        self.assertIs(await get_optional_s3()(runtime=runtime), self.client)
        for factory in (get_s3, get_optional_s3):
            with self.subTest(factory=factory.__name__), self.assertRaises(ValueError):
                factory("bad-name")

    async def test_put_closes_local_file_when_cancelled(self):
        captured = {}

        async def put_object(**values):
            captured.update(values)
            await anyio.sleep_forever()

        self.s3.put_object.side_effect = put_object
        with anyio.move_on_after(0.01) as scope:
            await self.client.put(
                key="files/original.jpg",
                path=self.path,
                content_type="image/jpeg",
            )

        self.assertTrue(scope.cancel_called)
        self.assertTrue(captured["Body"].closed)

    async def test_conditional_conflicts_are_distinct_and_never_retried(self):
        for status, code in (
            (409, "ConditionalRequestConflict"),
            (412, "PreconditionFailed"),
        ):
            self.s3.put_object.reset_mock()
            self.s3.put_object.side_effect = ClientError(
                {
                    "Error": {"Code": code, "Message": "fixture"},
                    "ResponseMetadata": {"HTTPStatusCode": status},
                },
                "PutObject",
            )
            with self.subTest(status=status), self.assertRaises(StorageConflictError):
                await self.client.put(
                    key="image.jpg", path=self.path, content_type="image/jpeg"
                )
            self.s3.put_object.assert_awaited_once()

    async def test_matches_compares_content_across_different_chunk_boundaries(self):
        stream = TrackedStream([b"h", b"el", b"lo"])
        self.s3.get_object.return_value = {"Body": stream, "ContentLength": 5}
        self.assertTrue(await self.client.matches(key="a.jpg", path=self.path))
        self.s3.get_object.assert_awaited_once_with(Bucket="fixture-media", Key="a.jpg")
        self.assertTrue(stream.closed)

    async def test_matches_rejects_missing_short_long_or_different_objects(self):
        cases = [[b"hell"], [b"hello!"], [b"wrong"]]
        for chunks in cases:
            stream = TrackedStream(chunks)
            self.s3.get_object.return_value = {"Body": stream}
            with self.subTest(chunks=chunks):
                self.assertFalse(await self.client.matches(key="a.jpg", path=self.path))
                self.assertTrue(stream.closed)

        self.s3.get_object.side_effect = ClientError(
            {
                "Error": {"Code": "NoSuchKey", "Message": "fixture"},
                "ResponseMetadata": {"HTTPStatusCode": 404},
            },
            "GetObject",
        )
        self.assertFalse(await self.client.matches(key="missing.jpg", path=self.path))

    async def test_matches_stops_before_reading_oversize_declared_object(self):
        stream = TrackedStream([b"hello", b"must-not-read"])
        self.s3.get_object.return_value = {"Body": stream, "ContentLength": 50000001}
        self.assertFalse(await self.client.matches(key="a.jpg", path=self.path))
        self.assertEqual(stream.read_count, 0)
        self.assertTrue(stream.closed)

    async def test_matches_stops_when_stream_exceeds_local_file(self):
        stream = TrackedStream([b"hello!", b"must-not-read"])
        self.s3.get_object.return_value = {"Body": stream}
        self.assertFalse(await self.client.matches(key="a.jpg", path=self.path))
        self.assertEqual(stream.read_count, 1)

    async def test_exists_reads_only_object_metadata(self):
        self.s3.head_object.return_value = {"ContentLength": 5}
        self.assertTrue(await self.client.exists(key="files/a_thumb120.webp"))
        self.s3.head_object.assert_awaited_once_with(
            Bucket="fixture-media", Key="files/a_thumb120.webp"
        )
        self.s3.get_object.assert_not_awaited()

    async def test_exists_reports_missing_objects_from_bodyless_head_responses(self):
        for code in ("", "404", "NotFound", "NoSuchKey"):
            self.s3.head_object.side_effect = client_error(404, code, "HeadObject")
            with self.subTest(code=code):
                self.assertFalse(await self.client.exists(key="files/missing.webp"))

    async def test_exists_never_mistakes_failures_for_missing_objects(self):
        for error in (
            client_error(403, "403", "HeadObject"),
            client_error(503, "SlowDown", "HeadObject"),
            EndpointConnectionError(endpoint_url="https://example.invalid"),
        ):
            self.s3.head_object.side_effect = error
            with (
                self.subTest(error=type(error).__name__),
                self.assertRaises(StorageUnavailableError) as caught,
            ):
                await self.client.exists(key="files/a.webp")
            # A read never reports a rejection, so nothing is treated as unwritten.
            self.assertIs(type(caught.exception), StorageUnavailableError)
        with self.assertRaises(ValueError):
            await self.client.exists(key="../escape")

    async def test_download_streams_object_into_local_file(self):
        stream = TrackedStream([b"he", b"llo"])
        self.s3.get_object.return_value = {"Body": stream, "ContentLength": 5}
        target = Path(self.directory.name) / "download.bin"
        self.assertTrue(
            await self.client.download(key="files/a.jpg", path=target, max_bytes=5)
        )
        self.assertEqual(target.read_bytes(), b"hello")
        self.assertTrue(stream.closed)
        self.s3.get_object.assert_awaited_once_with(
            Bucket="fixture-media", Key="files/a.jpg"
        )

    async def test_download_returns_false_for_missing_object(self):
        self.s3.get_object.side_effect = client_error(404, "NoSuchKey")
        target = Path(self.directory.name) / "missing.bin"
        self.assertFalse(
            await self.client.download(key="files/a.jpg", path=target, max_bytes=5)
        )
        self.assertFalse(target.exists())

    async def test_download_enforces_limit_from_header_and_stream(self):
        target = Path(self.directory.name) / "large.bin"
        declared = TrackedStream([b"hello!"])
        self.s3.get_object.return_value = {"Body": declared, "ContentLength": 6}
        with self.assertRaises(StorageLimitError):
            await self.client.download(key="files/a.jpg", path=target, max_bytes=5)
        self.assertEqual(declared.read_count, 0)
        self.assertTrue(declared.closed)
        # Without a declared length the stream itself is cut off at the limit.
        streamed = TrackedStream([b"hel", b"lo!", b"must-not-read"])
        self.s3.get_object.return_value = {"Body": streamed}
        with self.assertRaises(StorageLimitError):
            await self.client.download(key="files/a.jpg", path=target, max_bytes=5)
        self.assertEqual(streamed.read_count, 2)
        self.assertTrue(streamed.closed)

    async def test_malformed_content_length_is_a_storage_failure(self):
        target = Path(self.directory.name) / "malformed.bin"
        for call in (
            lambda: self.client.download(key="files/a.jpg", path=target, max_bytes=5),
            lambda: self.client.matches(key="files/a.jpg", path=self.path),
        ):
            stream = TrackedStream([b"hello"])
            self.s3.get_object.return_value = {"Body": stream, "ContentLength": "x"}
            with self.assertRaises(StorageUnavailableError) as caught:
                await call()
            self.assertIs(type(caught.exception), StorageUnavailableError)
            self.assertTrue(stream.closed)

    async def test_download_failures_are_outages_not_rejections(self):
        target = Path(self.directory.name) / "failed.bin"
        self.s3.get_object.side_effect = client_error(403, "AccessDenied")
        with self.assertRaises(StorageUnavailableError) as caught:
            await self.client.download(key="files/a.jpg", path=target, max_bytes=5)
        self.assertIs(type(caught.exception), StorageUnavailableError)
        self.assertNotIn("private fixture", str(caught.exception))
        self.s3.get_object.side_effect = EndpointConnectionError(
            endpoint_url="https://example.invalid"
        )
        with self.assertRaises(StorageUnavailableError):
            await self.client.download(key="files/a.jpg", path=target, max_bytes=5)
        for key, limit in (("../escape", 5), ("files/a.jpg", 0)):
            with self.subTest(key=key, limit=limit), self.assertRaises(ValueError):
                await self.client.download(key=key, path=target, max_bytes=limit)

    async def test_delete_delegates_to_s3_sdk(self):
        await self.client.delete(key="files/a.jpg")
        self.s3.delete_object.assert_awaited_once_with(
            Bucket="fixture-media", Key="files/a.jpg"
        )

    async def test_sdk_failures_are_hidden_behind_storage_error(self):
        self.s3.get_object.side_effect = ClientError(
            {
                "Error": {"Code": "AccessDenied", "Message": "private fixture"},
                "ResponseMetadata": {"HTTPStatusCode": 403},
            },
            "GetObject",
        )
        with self.assertRaises(StorageUnavailableError) as caught:
            await self.client.matches(key="a.jpg", path=self.path)
        self.assertNotIn("private fixture", str(caught.exception))
        # Reads never report a rejection, so callers never treat them as unwritten.
        self.assertIs(type(caught.exception), StorageUnavailableError)
        self.assertEqual(
            (caught.exception.status, caught.exception.code), (403, "AccessDenied")
        )

    async def test_public_url_uses_only_validated_object_key(self):
        self.assertEqual(
            self.client.public_url("files/a.jpg"),
            "https://media.example.test/assets/files/a.jpg",
        )
        for key in (
            "",
            "/a",
            "../a",
            "a/../b",
            "a//b",
            "https://evil.test/a",
            "a?x=1",
            "a%2fb",
            "a\\b",
        ):
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.client.public_url(key)
            with self.subTest(key=key), self.assertRaises(ValueError):
                await self.client.delete(key=key)


class S3LifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_sdk_client_opens_once_on_first_use_and_closes_with_adapter(self):
        events = []
        received = {}
        sdk = FakeS3Client()

        class ClientContext:
            async def __aenter__(self):
                events.append("open")
                return sdk

            async def __aexit__(self, exc_type, exc_value, traceback):
                events.append("close")

        class Session:
            def client(self, service_name, **values):
                received["service_name"] = service_name
                received.update(values)
                return ClientContext()

        with patch("foundation.services.s3.client.aioboto3.Session", Session):
            client = S3.create(settings())
            self.assertEqual(events, [])
            await asyncio.gather(client.ping(), client.ping())
            await client.delete(key="files/a.jpg")
            self.assertEqual(events, ["open"])
            await client.close()
            await client.close()
        self.assertEqual(events, ["open", "close"])
        self.assertEqual(received["service_name"], "s3")
        self.assertEqual(
            received["endpoint_url"], "https://example.r2.cloudflarestorage.com"
        )
        self.assertEqual(received["region_name"], "auto")
        self.assertEqual(received["aws_access_key_id"], "fixture-access")
        self.assertEqual(received["aws_secret_access_key"], "fixture-secret")

    async def test_injected_sdk_client_is_borrowed(self):
        sdk = FakeS3Client()
        client = S3Client(settings(), sdk=sdk)
        await client.close()
        await client.delete(key="files/a.jpg")
        sdk.delete_object.assert_awaited_once()
