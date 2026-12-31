"""The contract every pluggable infrastructure service implements.

A ServiceProvider turns ``<PREFIX>_<NAME>_<FIELD>`` configuration into one
immutable config per named profile, constructs the adapter for a profile
without network I/O, classifies its own transient failures and describes its
own failures safely for terminals and health reports. The host
chooses which providers are enabled; the framework knows none of them by name.
Importing a provider module must not import its client SDK: adapters are
imported inside create().
"""

import ipaddress
import re
from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping, Sequence
from typing import Any, ClassVar, Generic, Protocol, TypeVar

# Lowercase profile identifiers used by code; configuration uses the uppercase form.
PROFILE_NAME_PATTERN = re.compile(r"[a-z][a-z0-9_]*")


class ConfigReader:
    """Read raw string values while collecting every field error without values."""

    def __init__(self, values: Mapping[str, str | None]) -> None:
        """Keep the raw values and an error list shared by all parsing helpers."""
        self.values = values
        # Field-level messages naming keys and constraints, never supplied values.
        self.errors: list[str] = []

    def string(self, key: str, default: str = "", *, required: bool = False) -> str:
        """Normalize surrounding whitespace and record a missing required field."""
        value = self.values.get(key)
        result = value.strip() if isinstance(value, str) else default
        if required and not result:
            self.errors.append(key + ": required")
        return result

    def integer(
        self, key: str, default: int, *, minimum: int = 1, maximum: int = 2147483647
    ) -> int:
        """Parse a bounded integer, returning the default after recording an error."""
        try:
            value = int(self.string(key, str(default)))
        except ValueError:
            value = minimum - 1
        if not minimum <= value <= maximum:
            self.errors.append(key + ": invalid integer or out of range")
            return default
        return value

    def boolean(self, key: str, default: bool = False) -> bool:
        """Accept explicit true/false values only."""
        value = self.string(key, str(default).lower()).lower()
        if value not in {"true", "false"}:
            self.errors.append(key + ": expected true or false")
        return value == "true"

    def choice(self, key: str, default: str, allowed: Sequence[str]) -> str:
        """Accept one of a closed set of values, naming the alternatives on error."""
        value = self.string(key, default)
        if value not in allowed:
            listed = (
                allowed[0]
                if len(allowed) == 1
                else ", ".join(allowed[:-1]) + " or " + allowed[-1]
            )
            self.errors.append(f"{key}: expected {listed}")
        return value

    def host(self, key: str) -> str:
        """Require an endpoint hostname or IP address, rejecting URL-like input."""
        value = self.string(key, required=True)
        if value and not is_hostname(value):
            self.errors.append(key + ": expected a hostname or IP address")
        return value


def is_hostname(value: str) -> bool:
    """A hostname or a bare IPv4/IPv6 address (no brackets, port or URL parts).

    Whitespace and URL delimiters are rejected so credentials cannot hide in a
    host; colons are accepted only as part of a valid IPv6 address.
    """
    if any(c.isspace() for c in value) or any(c in value for c in "/@?#[]%"):
        return False
    if ":" in value:
        try:
            return ipaddress.ip_address(value).version == 6
        except ValueError:
            return False
    return bool(value)


def url_host(host: str) -> str:
    """The host as written in a URL authority: IPv6 addresses in brackets."""
    return f"[{host}]" if ":" in host else host


class ProfileConfig(Protocol):
    """Every profile config carries its lowercase profile name."""

    @property
    def name(self) -> str:
        """The profile name, such as default or reporting."""
        ...


ConfigT = TypeVar("ConfigT", bound=ProfileConfig)
AdapterT = TypeVar("AdapterT")


class ServiceProvider(ABC, Generic[ConfigT, AdapterT]):
    """Parse, construct and classify one kind of infrastructure service.

    Instances are immutable declarations; equality follows the key, so a host
    may supply its own instance (for example with extra drivers) and still be
    found by the dependency declarations of the shipped provider.
    """

    # Logical identifier, unique among enabled providers, such as "database".
    key: ClassVar[str]
    # Configuration prefix, such as DATABASE in DATABASE_DEFAULT_HOST.
    env_prefix: ClassVar[str]
    # Profile-specific field suffixes; other prefixed keys are service-wide.
    profile_fields: ClassVar[tuple[str, ...]]
    # Whether *_URL keys under this prefix are rejected as unsupported.
    rejects_urls: ClassVar[bool] = True
    # Service-wide field suffixes read by parse_shared, such as MAX_CONNECTIONS
    # in REDIS_MAX_CONNECTIONS. Any other key under the prefix that is not a
    # profile field is reported as unknown, so a typo never goes unnoticed.
    shared_fields: ClassVar[tuple[str, ...]] = ()

    def parse_shared(self, reader: ConfigReader) -> Any:
        """Parse service-wide fields (pools, timeouts) applied to every profile."""
        return None

    @abstractmethod
    def parse_profile(
        self,
        reader: ConfigReader,
        *,
        name: str,
        prefix: str,
        fields: frozenset[str],
        shared: Any,
        io_timeout: int,
        required: bool,
    ) -> ConfigT:
        """Parse one declared profile; prefix is ``<PREFIX>_<NAME>_``.

        fields lists the suffixes actually present. required profiles may
        demand fields that are otherwise optional. Record errors on the reader.
        """

    @abstractmethod
    def create(self, config: ConfigT) -> AdapterT:
        """Construct the adapter without network I/O, importing its SDK here."""

    def label(self, config: ConfigT) -> str:
        """Product name for readiness reports; profile names are appended."""
        return self.key

    def is_unavailable(self, error: BaseException) -> bool:
        """Whether an error means this service is temporarily unreachable."""
        return False

    def is_unconfigured(
        self, values: Mapping[str, str | None], prefix: str, fields: frozenset[str]
    ) -> bool:
        """Whether a declared profile is switched off by an empty address field.

        fields are the profile's field suffixes present in values; prefix is
        ``<PREFIX>_<NAME>_``. By default an empty HOST turns the profile off, so
        template lines like ``REDIS_DEFAULT_HOST=`` leave the service unused. A
        missing HOST key with other fields set is still an incomplete profile.
        """
        return "HOST" in self.profile_fields and blank_field(
            values, prefix, fields, "HOST"
        )

    def address_field(self, values: Mapping[str, str | None], prefix: str) -> str:
        """The field that switches a profile on, named when a required one is missing.

        prefix is ``<PREFIX>_<NAME>_``; providers whose address field depends
        on the profile (such as a database driver) inspect values.
        """
        return "HOST"

    def describe_failure(self, error: BaseException) -> str | None:
        """A short, safe English reason when this service raised the error.

        Return None for errors this service did not raise. The reason may name
        configuration keys to check (with ``<NAME>`` for the profile) but must
        never contain configured values, hosts, URLs, credentials, statements or
        response bodies, because terminals and health reports display it.
        Recognize only the service's own exception types, so errors from other
        clients built on the same library are never misattributed.
        """
        return None

    def __eq__(self, other: object) -> bool:
        """Providers with the same key are interchangeable lookups."""
        return isinstance(other, ServiceProvider) and other.key == self.key

    def __hash__(self) -> int:
        """Hash by key, matching equality."""
        return hash(self.key)

    def __repr__(self) -> str:
        """Show the key only; providers hold no secrets."""
        return f"{type(self).__name__}({self.key!r})"


def blank_field(
    values: Mapping[str, str | None], prefix: str, fields: frozenset[str], suffix: str
) -> bool:
    """Whether the profile sets ``<prefix><suffix>`` to an empty value."""
    if suffix not in fields:
        return False
    value = values.get(prefix + suffix)
    return value is None or not value.strip()


# Bound on exceptions visited along __cause__/__context__ links.
_MAX_FAILURE_CHAIN = 16


def describe_service_failure(
    error: BaseException, providers: Iterable[ServiceProvider[Any, Any]]
) -> str | None:
    """Ask each provider about the error and its causes; first answer wins.

    Adapters and business code often wrap a client error, so the explicit
    __cause__ and then the implicit __context__ are followed breadth-first,
    visiting each exception once and at most a bounded number in total. A
    provider whose describe_failure itself fails is skipped, so diagnostics
    never replace the failure being reported. Returns None when no enabled
    provider recognizes any exception in the chain.
    """
    candidates = tuple(providers)
    pending: list[BaseException] = [error]
    seen: set[int] = set()
    while pending and len(seen) < _MAX_FAILURE_CHAIN:
        current = pending.pop(0)
        if id(current) in seen:
            continue
        seen.add(id(current))
        for provider in candidates:
            try:
                reason = provider.describe_failure(current)
            except Exception:  # noqa: BLE001 - diagnostics must not mask the failure.
                reason = None
            if reason:
                return reason
        for linked in (current.__cause__, current.__context__):
            if linked is not None:
                pending.append(linked)
    return None
