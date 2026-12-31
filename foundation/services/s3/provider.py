"""S3-compatible object storage provider: configuration, construction, dependencies.

Each profile is ``S3_<NAME>_ENDPOINT``, ``_BUCKET``, ``_ACCESS_KEY_ID``,
``_SECRET_ACCESS_KEY`` and the optional ``_PUBLIC_BASE_URL``; profiles never
inherit fields from each other. A blank ENDPOINT leaves the profile unused.
Importing this module loads no storage SDK.
"""

import re
import sys
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar
from urllib.parse import urlsplit

from fastapi import Depends

from foundation.core.config.service import ConfigReader, ServiceProvider, blank_field
from foundation.core.resources.bindings import get_runtime, validate_profile_name
from foundation.core.resources.runtime import Runtime

if TYPE_CHECKING:
    from foundation.services.s3.client import S3Client, StorageUnavailableError

# S3 bucket names: DNS-compatible, 3-63 characters (validated further below).
_BUCKET_PATTERN = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_IPV4_PATTERN = re.compile(r"[0-9]+(?:\.[0-9]+){3}")


@dataclass(frozen=True, slots=True)
class S3Config:
    """One validated storage profile; repr hides endpoint, bucket and keys."""

    name: str
    # HTTPS endpoint without bucket or path, such as an R2 or S3 regional URL.
    endpoint: str = field(repr=False)
    # Default bucket of this profile.
    bucket: str = field(repr=False)
    # SigV4 credentials.
    access_key_id: str = field(repr=False)
    secret_access_key: str = field(repr=False)
    # Public HTTPS prefix for browser URLs (may include a fixed path), or None.
    public_base_url: str | None = field(default=None, repr=False)
    # SigV4 signing region: "auto" for Cloudflare R2, the bucket's region
    # (such as us-east-1) for AWS S3.
    region: str = "auto"
    # "path" (endpoint/bucket/key, R2 and most S3-compatible stores) or
    # "virtual" (bucket.endpoint/key, the AWS default).
    addressing_style: str = "path"
    # Connect timeout (the shared IO timeout) and read timeout in seconds;
    # reads cover large object bodies.
    connect_timeout_seconds: int = 10
    read_timeout_seconds: int = 60
    # Pooled HTTP connections per profile (S3_MAX_CONNECTIONS).
    max_connections: int = 4


class S3Provider(ServiceProvider[S3Config, "S3Client"]):
    """Object storage clients, one SDK client per profile opened on first use."""

    key: ClassVar[str] = "s3"
    env_prefix: ClassVar[str] = "S3"
    profile_fields: ClassVar[tuple[str, ...]] = (
        "ENDPOINT",
        "BUCKET",
        "ACCESS_KEY_ID",
        "SECRET_ACCESS_KEY",
        "PUBLIC_BASE_URL",
        "REGION",
        "ADDRESSING_STYLE",
    )
    shared_fields: ClassVar[tuple[str, ...]] = ("MAX_CONNECTIONS",)
    # PUBLIC_BASE_URL is a validated profile field, not a connection URL.
    rejects_urls: ClassVar[bool] = False

    def parse_shared(self, reader: ConfigReader) -> int:
        """Pooled connections per profile, shared by every profile."""
        return reader.integer("S3_MAX_CONNECTIONS", 4, maximum=100)

    def parse_profile(
        self,
        reader: ConfigReader,
        *,
        name: str,
        prefix: str,
        fields: frozenset[str],
        shared: int,
        io_timeout: int,
        required: bool,
    ) -> S3Config:
        """All fields but PUBLIC_BASE_URL are required; URLs must be plain HTTPS."""
        endpoint = reader.string(prefix + "ENDPOINT", required=True)
        if endpoint and not _valid_https_url(endpoint, allow_path=False):
            reader.errors.append(
                prefix + "ENDPOINT: expected an HTTPS URL without path"
            )
        bucket = reader.string(prefix + "BUCKET", required=True)
        if bucket and not _valid_bucket(bucket):
            reader.errors.append(prefix + "BUCKET: invalid bucket name")
        public_base_url = reader.string(prefix + "PUBLIC_BASE_URL")
        if public_base_url and not _valid_https_url(public_base_url, allow_path=True):
            reader.errors.append(
                prefix + "PUBLIC_BASE_URL: expected an HTTPS URL without query"
            )
        return S3Config(
            name=name,
            endpoint=endpoint.rstrip("/"),
            bucket=bucket,
            access_key_id=reader.string(prefix + "ACCESS_KEY_ID", required=True),
            secret_access_key=reader.string(
                prefix + "SECRET_ACCESS_KEY", required=True
            ),
            public_base_url=public_base_url.rstrip("/") or None,
            region=_region(reader, prefix + "REGION"),
            addressing_style=reader.choice(
                prefix + "ADDRESSING_STYLE", "path", ("path", "virtual")
            ),
            connect_timeout_seconds=io_timeout,
            max_connections=shared,
        )

    def is_unconfigured(
        self, values: Mapping[str, str | None], prefix: str, fields: frozenset[str]
    ) -> bool:
        """A blank ENDPOINT switches the profile off, like a blank HOST elsewhere."""
        return blank_field(values, prefix, fields, self.address_field(values, prefix))

    def address_field(self, values: Mapping[str, str | None], prefix: str) -> str:
        """S3 profiles are switched on by their ENDPOINT."""
        return "ENDPOINT"

    def create(self, config: S3Config) -> "S3Client":
        """Construct the adapter; the SDK client opens on first use."""
        from foundation.services.s3.client import S3Client  # noqa: PLC0415 - storage SDK loads with the first profile.

        return S3Client(config)

    def label(self, config: S3Config) -> str:
        """Report the protocol name in readiness reports."""
        return "s3"

    def is_unavailable(self, error: BaseException) -> bool:
        """Transport failures and uncertain responses; rejections are not outages."""
        if _CLIENT_MODULE not in sys.modules:
            return False
        from foundation.services.s3.client import (  # noqa: PLC0415 - already loaded.
            StorageRejectedError,
            StorageUnavailableError,
        )

        if not isinstance(error, StorageUnavailableError):
            return False
        # Throttling was not performed (a rejection) but is temporary.
        return not isinstance(error, StorageRejectedError) or _is_throttled(error)

    def describe_failure(self, error: BaseException) -> str | None:
        """Explain rejected credentials, a missing bucket and unreachable endpoints.

        Only the storage error code (a short identifier) is shown, never the
        endpoint, bucket, keys or response body.
        """
        if _CLIENT_MODULE not in sys.modules:
            return None
        from foundation.services.s3.client import (  # noqa: PLC0415 - already loaded.
            StoragePoolExhaustedError,
            StorageRejectedError,
            StorageUnavailableError,
        )

        if not isinstance(error, StorageUnavailableError):
            return None
        if isinstance(error, StoragePoolExhaustedError):
            # The request was never sent, so endpoint checks would mislead.
            return (
                f"The object storage connection pool is exhausted; raise "
                f"{self.env_prefix}_MAX_CONNECTIONS or reduce concurrent use"
            )
        prefix = self.env_prefix + "_<NAME>_"
        code = error.code or "unknown"
        if isinstance(error, StorageRejectedError):
            if _is_throttled(error):
                return f"Object storage is throttling requests ({code}); retry later"
            if code in _REGION_CODES or error.status == 301:
                return (
                    f"Object storage refused the endpoint or region ({code}); check "
                    f"{prefix}ENDPOINT, {prefix}REGION and {prefix}ADDRESSING_STYLE"
                )
            if code in _CREDENTIAL_CODES or error.status in (401, 403):
                return (
                    f"Object storage rejected the credentials ({code}); check "
                    f"{prefix}ACCESS_KEY_ID, {prefix}SECRET_ACCESS_KEY and the "
                    "bucket permissions"
                )
            if code == "NoSuchBucket":
                return f"Object storage bucket does not exist; check {prefix}BUCKET"
            return f"Object storage rejected the request ({code})"
        if error.status:
            return f"Object storage reported an error (HTTP {error.status} {code})"
        return (
            f"Object storage is unreachable or timed out; check {prefix}ENDPOINT "
            "and the network path"
        )


# Client module whose exception types this provider classifies.
_CLIENT_MODULE = "foundation.services.s3.client"
# Error codes that mean the request was throttled; nothing was performed.
_THROTTLE_CODES = frozenset({"SlowDown", "Throttling", "ThrottlingException"})
# Error codes for a wrong region or endpoint style.
_REGION_CODES = frozenset(
    {
        "PermanentRedirect",
        "AuthorizationHeaderMalformed",
        "IllegalLocationConstraintException",
    }
)
# Error codes that mean the access key or signature was not accepted.
_CREDENTIAL_CODES = frozenset(
    {"AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch"}
)

# The provider shipped with the framework; hosts enable it by listing it.
S3 = S3Provider()


def _is_throttled(error: "StorageUnavailableError") -> bool:
    """A throttling response: temporary, and the request was not performed."""
    return error.status == 429 or error.code in _THROTTLE_CODES


def _region(reader: ConfigReader, key: str) -> str:
    """A signing region: "auto" or a lowercase region name such as eu-west-1."""
    value = reader.string(key, "auto")
    if not re.fullmatch(r"auto|[a-z]{2}(?:-[a-z0-9]+)+-[0-9]", value):
        reader.errors.append(key + ": expected auto or a region such as us-east-1")
    return value


def _valid_bucket(bucket: str) -> bool:
    """DNS-compatible bucket names, excluding IP-like and ambiguous dot forms."""
    return bool(
        _BUCKET_PATTERN.fullmatch(bucket)
        and ".." not in bucket
        and ".-" not in bucket
        and "-." not in bucket
        and not _IPV4_PATTERN.fullmatch(bucket)
    )


def _valid_https_url(value: str, *, allow_path: bool) -> bool:
    """Reject credentials, queries, fragments, dot segments and non-HTTPS schemes."""
    if any(character.isspace() for character in value) or "\\" in value:
        return False
    try:
        parsed = urlsplit(value)
        if parsed.port is not None and not 1 <= parsed.port <= 65535:
            return False
        return bool(
            parsed.scheme == "https"
            and parsed.hostname
            and parsed.username is None
            and parsed.password is None
            and not parsed.query
            and not parsed.fragment
            and "?" not in value
            and "#" not in value
            and (allow_path or parsed.path in {"", "/"})
            and all(segment not in {".", ".."} for segment in parsed.path.split("/"))
        )
    except ValueError:
        return False


@dataclass(frozen=True)
class _S3Dependency:
    """Borrow one named storage adapter; the cache key is the profile name."""

    # Lowercase profile identifier; never populated from HTTP input.
    name: str

    def __post_init__(self) -> None:
        """Reject malformed names at declaration time without reading configuration."""
        validate_profile_name(self.name)

    async def __call__(self, runtime: Runtime = Depends(get_runtime)) -> "S3Client":
        """Select the runtime-owned profile; an unconfigured one raises KeyError."""
        return runtime.get(S3, self.name)


@dataclass(frozen=True)
class _OptionalS3Dependency:
    """Like _S3Dependency, but an unconfigured profile yields None."""

    # Lowercase profile identifier; never populated from HTTP input.
    name: str

    def __post_init__(self) -> None:
        """Reject malformed names at declaration time without reading configuration."""
        validate_profile_name(self.name)

    async def __call__(
        self, runtime: Runtime = Depends(get_runtime)
    ) -> "S3Client | None":
        """Select the profile, or None when it is not configured; never another name."""
        try:
            return runtime.get(S3, self.name)
        except KeyError:
            return None


def get_s3(name: str = "default") -> Callable[..., Awaitable["S3Client"]]:
    """Declare a required storage adapter with Depends(get_s3(name))."""
    return _S3Dependency(name)


def get_optional_s3(
    name: str = "default",
) -> Callable[..., Awaitable["S3Client | None"]]:
    """Declare a storage adapter that is None when the profile is not configured."""
    return _OptionalS3Dependency(name)
