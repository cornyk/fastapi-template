"""Beanstalkd provider: configuration, construction and dependency declarations.

A required queue profile must name its tube explicitly, so a business route
never falls back to the generic default tube.
"""

import re
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar

from fastapi import Depends

from foundation.core.config.service import ConfigReader, ServiceProvider
from foundation.core.resources.bindings import get_runtime, validate_profile_name
from foundation.core.resources.runtime import Runtime

if TYPE_CHECKING:
    from foundation.services.queue.beanstalk import BeanstalkQueue

_TUBE_PATTERN = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,199}")


@dataclass(frozen=True, slots=True)
class QueueConfig:
    """One Beanstalkd profile; the tube is both the publish and reserve target."""

    name: str
    host: str = field(repr=False)
    port: int = 11300
    tube: str = "default"
    # Seconds a reserved job has to finish before the broker can release it.
    ttr_seconds: int = 300
    # Maximum seconds spent waiting in one reservation attempt.
    reserve_timeout_seconds: int = 2
    # Connect and command timeout in seconds.
    io_timeout_seconds: int = 5


@dataclass(frozen=True, slots=True)
class _Shared:
    """Service-wide lease and reservation settings applied to every profile."""

    ttr_seconds: int
    reserve_timeout_seconds: int


class BeanstalkdProvider(ServiceProvider[QueueConfig, "BeanstalkQueue"]):
    """Beanstalkd queues; each operation owns a short-lived stream."""

    key: ClassVar[str] = "queue"
    env_prefix: ClassVar[str] = "BEANSTALKD"
    profile_fields: ClassVar[tuple[str, ...]] = ("HOST", "PORT", "TUBE")
    shared_fields: ClassVar[tuple[str, ...]] = (
        "TTR_SECONDS",
        "RESERVE_TIMEOUT_SECONDS",
    )
    # Beanstalkd has no URL form; *_URL keys are not specially rejected.
    rejects_urls: ClassVar[bool] = False

    def parse_shared(self, reader: ConfigReader) -> _Shared:
        """Lease (TTR) and reservation wait shared by every profile."""
        for old, new in _RENAMED_KEYS:
            # Former names sit outside this provider's prefix and would otherwise
            # be ignored silently, reverting to the defaults after an upgrade.
            if old in reader.values:
                reader.errors.append(f"{old}: renamed to {new}")
        return _Shared(
            ttr_seconds=reader.integer("BEANSTALKD_TTR_SECONDS", 300, minimum=3),
            reserve_timeout_seconds=reader.integer(
                "BEANSTALKD_RESERVE_TIMEOUT_SECONDS", 2, maximum=30
            ),
        )

    def parse_profile(
        self,
        reader: ConfigReader,
        *,
        name: str,
        prefix: str,
        fields: frozenset[str],
        shared: _Shared,
        io_timeout: int,
        required: bool,
    ) -> QueueConfig:
        """HOST is required; a required profile must also declare its TUBE."""
        if required and "TUBE" not in fields:
            reader.errors.append(prefix + "TUBE: required")
        tube = reader.string(prefix + "TUBE", "default")
        if not _TUBE_PATTERN.fullmatch(tube):
            reader.errors.append(prefix + "TUBE: invalid tube name")
        return QueueConfig(
            name=name,
            host=reader.host(prefix + "HOST"),
            port=reader.integer(prefix + "PORT", 11300, maximum=65535),
            tube=tube,
            ttr_seconds=shared.ttr_seconds,
            reserve_timeout_seconds=shared.reserve_timeout_seconds,
            io_timeout_seconds=io_timeout,
        )

    def create(self, config: QueueConfig) -> "BeanstalkQueue":
        """Construct the queue adapter; it opens no socket until used."""
        from foundation.services.queue.beanstalk import BeanstalkQueue  # noqa: PLC0415 - loads with the first profile.

        return BeanstalkQueue(config)

    def label(self, config: QueueConfig) -> str:
        """Report the product name in readiness reports."""
        return "beanstalkd"

    def is_unavailable(self, error: BaseException) -> bool:
        """A stream that could not be opened; nothing was sent to the broker."""
        if _ADAPTER_MODULE not in sys.modules:
            # The adapter's error types cannot exist before it was ever imported.
            return False
        from foundation.services.queue.beanstalk import QueueConnectionError  # noqa: PLC0415 - already loaded.

        return isinstance(error, QueueConnectionError)

    def describe_failure(self, error: BaseException) -> str | None:
        """Explain connection failures and unexpected broker replies.

        Beanstalkd has no authentication, so there is no credential category.
        """
        if _ADAPTER_MODULE not in sys.modules:
            return None
        from foundation.services.queue.beanstalk import QueueConnectionError  # noqa: PLC0415 - already loaded.
        from foundation.services.queue.protocol import ProtocolError  # noqa: PLC0415 - loaded with the adapter.

        prefix = self.env_prefix + "_<NAME>_"
        if isinstance(error, QueueConnectionError):
            if isinstance(error.__cause__, TimeoutError):
                return (
                    f"Beanstalkd connection timed out; check {prefix}HOST, "
                    f"{prefix}PORT and the network path to the server"
                )
            return f"Beanstalkd is unreachable; check {prefix}HOST and {prefix}PORT"
        if isinstance(error, ProtocolError):
            return (
                "Beanstalkd returned an unexpected reply; check that "
                f"{prefix}HOST and {prefix}PORT point to a Beanstalkd server"
            )
        return None


# Service-wide keys renamed under the provider prefix (2026-12). Remove this
# check once no deployed configuration uses the former names.
_RENAMED_KEYS = (
    ("QUEUE_TTR_SECONDS", "BEANSTALKD_TTR_SECONDS"),
    ("QUEUE_RESERVE_TIMEOUT_SECONDS", "BEANSTALKD_RESERVE_TIMEOUT_SECONDS"),
)

# Adapter module whose exception types this provider classifies.
_ADAPTER_MODULE = "foundation.services.queue.beanstalk"

# The provider shipped with the framework; hosts enable it by listing it.
BEANSTALKD = BeanstalkdProvider()


@dataclass(frozen=True)
class _QueueDependency:
    """Borrow one named queue adapter; the cache key is the profile name."""

    # Lowercase profile identifier; never populated from HTTP input.
    name: str

    def __post_init__(self) -> None:
        """Reject malformed names at declaration time without reading configuration."""
        validate_profile_name(self.name)

    async def __call__(
        self, runtime: Runtime = Depends(get_runtime)
    ) -> "BeanstalkQueue":
        """Select the runtime-owned queue profile without implicit fallback."""
        return runtime.get(BEANSTALKD, self.name)


def get_queue(name: str = "default") -> Callable[..., Awaitable["BeanstalkQueue"]]:
    """Declare a borrowed queue adapter with Depends(get_queue(name))."""
    return _QueueDependency(name)
