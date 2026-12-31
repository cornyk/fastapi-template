"""Load explicit process configuration without creating infrastructure resources.

Only load_settings reads the selected configuration file; importing this module does not.
Validation errors identify fields and constraints without exposing supplied secrets.

Infrastructure services are pluggable: the host passes the providers it enables,
and only their configuration is parsed. Every provider accepts any number of
named profiles declared as ``<PREFIX>_<NAME>_<FIELD>``; ``DEFAULT`` is an
ordinary profile name. Each adapter receives only the config of its own profile.
"""

from __future__ import annotations

import ipaddress
import re
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, TypeAlias, TypeVar, cast
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dotenv import dotenv_values

from foundation.core.config.service import (
    PROFILE_NAME_PATTERN,
    ConfigReader,
    ConfigT,
    ServiceProvider,
    is_hostname,
)


class ConfigurationError(ValueError):
    """An operator-facing configuration error with no sensitive input values."""


_T = TypeVar("_T")
# Loopback only: a reverse proxy on the same host connects from these addresses.
DEFAULT_FORWARDED_ALLOW_IPS: tuple[str, ...] = ("127.0.0.1", "::1")


def _forwarded_allow_ips(reader: ConfigReader) -> tuple[str, ...]:
    """Parse the trusted proxy list as normalized IP addresses or CIDR networks.

    Entries are comma separated. Host bits in a network (192.168.1.1/24) and the
    trust-everyone wildcard ``*`` are rejected: a typo must not silently widen
    who may set the client address. An explicitly empty value trusts no peer.
    """
    raw = reader.string(
        "API_FORWARDED_ALLOW_IPS", ",".join(DEFAULT_FORWARDED_ALLOW_IPS)
    )
    entries: list[str] = []
    for part in raw.split(","):
        item = part.strip()
        if not item:
            continue
        try:
            network = ipaddress.ip_network(item)
        except ValueError:
            reader.errors.append(
                "API_FORWARDED_ALLOW_IPS: expected comma-separated IP addresses "
                "or CIDR networks"
            )
            return DEFAULT_FORWARDED_ALLOW_IPS
        # A bare address keeps its plain form; servers accept both spellings.
        text = str(network) if "/" in item else str(network.network_address)
        if text not in entries:
            entries.append(text)
    return tuple(entries)


# A host-owned parser for an additional typed configuration section. It receives
# the same raw values as Settings, must not perform I/O, and raises
# ConfigurationError (naming fields, never values) for invalid input.
SettingsExtension: TypeAlias = Callable[[Mapping[str, str | None]], object]
# A (provider, lowercase profile name) pair an entry point cannot run without.
RequiredProfile: TypeAlias = tuple[ServiceProvider[Any, Any], str]

# Per-connection check policy fields, accepted for every provider:
# <PREFIX>_<NAME>_STARTUP_CHECK and <PREFIX>_<NAME>_READINESS.
# APP_ENV values: lowercase identifiers such as development, test, staging,
# uat or production. Only "production" changes framework behaviour (it turns
# the built-in documentation off); hosts decide what other names mean.
APP_ENV_PATTERN = re.compile(r"[a-z][a-z0-9_-]{0,31}")
STARTUP_CHECK_FIELD = "STARTUP_CHECK"
READINESS_FIELD = "READINESS"
CHECK_FIELDS = (STARTUP_CHECK_FIELD, READINESS_FIELD)
# off skips the probe; warn logs and reports failures but starts; strict
# refuses to start when the connection cannot be verified.
StartupCheckMode: TypeAlias = Literal["off", "warn", "strict"]
STARTUP_CHECK_MODES: tuple[StartupCheckMode, ...] = ("off", "warn", "strict")


@dataclass(frozen=True, slots=True)
class ConnectionChecks:
    """Operator-chosen verification policy of one configured connection.

    These are deployment choices, not code requirements: whether an entry needs
    a connection at all is declared in code through required profiles.
    """

    # How long-running entries (API, workers) verify the connection at startup.
    startup: StartupCheckMode = "warn"
    # Whether the API readiness probe includes it; None uses the entry default.
    readiness: bool | None = None


@dataclass(frozen=True, slots=True)
class Settings:
    """Validated configuration snapshot shared by every process entry point.

    Use from_mapping/load_settings for validation; direct construction is reserved
    for explicitly controlled values such as tests. Connection profiles are only
    reachable through profile()/profiles() and never fall back to another name.
    """

    # Exact selected configuration file for project-specific typed extensions.
    env_file: Path | None = field(default=None, repr=False, compare=False)
    # Display name supplied by the selected configuration file, used in diagnostics.
    app_name: str = "Application"
    # Deployment environment; only production disables public API documentation.
    app_env: str = "development"
    # Available IANA zone used for application log timestamps and file dates.
    app_timezone: str = "UTC"
    # Minimum configured severity for application and server logging.
    log_level: str = "INFO"
    # Calendar days of daily logs to keep, including today; zero disables cleanup.
    # Applies to the API's unprefixed files and is the default for other entries.
    log_retention_days: int = 0
    # Retention of cli_* files; defaults to log_retention_days when unset.
    log_cli_retention_days: int = 0
    # Retention of worker_* files; defaults to log_retention_days when unset.
    log_worker_retention_days: int = 0
    # Mirror every log record to standard output, for container log collection.
    log_stdout: bool = False
    # Write actual SQL/Redis arguments, HTTP bodies, headers and queries to logs.
    log_payloads: bool = False
    # Host logger names that get their own daily files, declared by the host
    # loader rather than the configuration file; validated by logging setup.
    log_categories: frozenset[str] = field(default=frozenset(), compare=False)
    # Configured API bind address; entry points do not override it ad hoc.
    api_host: str = field(default="127.0.0.1", repr=False)
    # API listener TCP port, validated from 1 through 65535.
    api_port: int = 8000
    # Worker process count; zero selects the bounded CPU-based default.
    api_workers: int = 0
    # API shutdown grace period in seconds before control reports a timeout.
    api_graceful_timeout_seconds: int = 30
    # Peers (IP addresses or CIDR networks) whose X-Forwarded-For/-Proto headers
    # the API server applies to the request client and scheme; empty trusts none.
    # Addresses stay out of repr like api_host.
    api_forwarded_allow_ips: tuple[str, ...] = field(
        default=DEFAULT_FORWARDED_ALLOW_IPS, repr=False
    )
    # Named worker shutdown grace period in seconds.
    worker_graceful_timeout_seconds: int = 30
    # Shared external-operation timeout budget in seconds.
    io_timeout_seconds: int = 5
    # Enabled providers by key, in the order the host listed them.
    providers: Mapping[str, ServiceProvider[Any, Any]] = field(
        default_factory=lambda: MappingProxyType({}), repr=False, compare=False
    )
    # Validated profiles by provider key and lowercase name.
    connections: Mapping[str, Mapping[str, Any]] = field(
        default_factory=lambda: MappingProxyType({}), repr=False, compare=False
    )
    # Host extension sections keyed by their parser; read through extension().
    extensions: Mapping[SettingsExtension, object] = field(
        default_factory=lambda: MappingProxyType({}), repr=False, compare=False
    )
    # Per-connection check policies by provider key and lowercase name.
    checks: Mapping[str, Mapping[str, ConnectionChecks]] = field(
        default_factory=lambda: MappingProxyType({}), repr=False, compare=False
    )

    def connection_checks(self, provider_key: str, name: str) -> ConnectionChecks:
        """The check policy of one configured connection, or the defaults."""
        return self.checks.get(provider_key, MappingProxyType({})).get(
            name, ConnectionChecks()
        )

    def extension(self, parser: Callable[[Mapping[str, str | None]], _T]) -> _T:
        """Return the section produced by this exact parser at load time.

        Raises KeyError when the entry point did not request the extension, so a
        missing host declaration fails loudly instead of yielding empty settings.
        """
        try:
            value = self.extensions[parser]
        except KeyError:
            name = getattr(parser, "__qualname__", type(parser).__name__)
            raise KeyError(f"Settings extension is not loaded: {name}") from None
        # The mapping only stores values returned by the same parser key.
        return cast(_T, value)

    def profiles(
        self, provider: ServiceProvider[ConfigT, Any]
    ) -> Mapping[str, ConfigT]:
        """Return every configured profile of one provider; empty when none."""
        # Profiles under a key are always parsed by that key's provider.
        return cast(
            Mapping[str, ConfigT],
            self.connections.get(provider.key, MappingProxyType({})),
        )

    def profile(
        self, provider: ServiceProvider[ConfigT, Any], name: str = "default"
    ) -> ConfigT:
        """Select an exact profile; a missing provider or name raises KeyError."""
        try:
            return self.profiles(provider)[name]
        except KeyError:
            raise KeyError(f"{provider.key}:{name}") from None

    @classmethod
    def from_mapping(
        cls,
        values: Mapping[str, str | None],
        *,
        providers: Sequence[ServiceProvider[Any, Any]] = (),
        required: Collection[RequiredProfile] = (),
        extensions: Sequence[SettingsExtension] = (),
        log_categories: Collection[str] = (),
    ) -> Settings:
        """Parse environment-style strings and report all validation errors safely.

        No environment variables are read or changed. Only the enabled providers
        are parsed; keys of any other service are ignored. Unconfigured providers
        stay optional, but any declared profile must satisfy its own required
        fields. Each required profile must be declared (providers may demand more
        for required profiles). Extension parsers receive the same raw values
        after the base settings validate; their errors are reported together.
        """
        enabled: dict[str, ServiceProvider[Any, Any]] = {}
        for provider in providers:
            if provider.key in enabled:
                raise ValueError("Duplicate service provider")
            enabled[provider.key] = provider
        required_names: dict[str, set[str]] = {}
        for provider, name in required:
            if provider.key not in enabled or not PROFILE_NAME_PATTERN.fullmatch(name):
                raise ValueError("Invalid required connection profile")
            required_names.setdefault(provider.key, set()).add(name)
        reader = ConfigReader(values)
        environment = reader.string("APP_ENV", "development")
        if not APP_ENV_PATTERN.fullmatch(environment):
            reader.errors.append(
                "APP_ENV: expected a lowercase name such as development or production"
            )
        app_timezone = reader.string("APP_TIMEZONE", "UTC")
        try:
            ZoneInfo(app_timezone)
        except (ZoneInfoNotFoundError, ValueError):
            reader.errors.append("APP_TIMEZONE: expected an available IANA timezone")
        level = reader.string("LOG_LEVEL", "INFO").upper()
        if level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            reader.errors.append("LOG_LEVEL: invalid logging level")
        listener_host = reader.string("API_HOST", "127.0.0.1")
        if not listener_host or not is_hostname(listener_host):
            reader.errors.append("API_HOST: expected a bind address")
        io_timeout = reader.integer("IO_TIMEOUT_SECONDS", 5, maximum=60)
        connections: dict[str, Mapping[str, Any]] = {}
        checks: dict[str, Mapping[str, ConnectionChecks]] = {}
        for key, provider in enabled.items():
            profiles, policies = _parse_profiles(
                reader, provider, io_timeout, required_names.get(key, set())
            )
            connections[key] = MappingProxyType(profiles)
            checks[key] = MappingProxyType(policies)
        # Unprefixed API retention; other entries default to it when unset.
        retention_days = reader.integer("LOG_RETENTION_DAYS", 0, minimum=0)
        result = cls(
            app_name=reader.string("APP_NAME", "Application"),
            app_env=environment,
            app_timezone=app_timezone,
            log_level=level,
            log_retention_days=retention_days,
            log_cli_retention_days=reader.integer(
                "LOG_CLI_RETENTION_DAYS", retention_days, minimum=0
            ),
            log_worker_retention_days=reader.integer(
                "LOG_WORKER_RETENTION_DAYS", retention_days, minimum=0
            ),
            log_stdout=reader.boolean("LOG_STDOUT"),
            log_payloads=reader.boolean("LOG_PAYLOADS"),
            log_categories=frozenset(log_categories),
            api_host=listener_host,
            api_port=reader.integer("API_PORT", 8000, maximum=65535),
            api_workers=reader.integer("API_WORKERS", 0, minimum=0, maximum=32),
            api_graceful_timeout_seconds=reader.integer(
                "API_GRACEFUL_TIMEOUT_SECONDS", 30, maximum=3600
            ),
            api_forwarded_allow_ips=_forwarded_allow_ips(reader),
            worker_graceful_timeout_seconds=reader.integer(
                "WORKER_GRACEFUL_TIMEOUT_SECONDS", 30, maximum=3600
            ),
            io_timeout_seconds=io_timeout,
            providers=MappingProxyType(enabled),
            connections=MappingProxyType(connections),
            checks=MappingProxyType(checks),
        )
        if reader.errors:
            raise ConfigurationError("; ".join(reader.errors))
        if extensions:
            object.__setattr__(
                result, "extensions", _parse_extensions(values, extensions)
            )
        return result


def _profile_names(
    reader: ConfigReader, provider: ServiceProvider[Any, Any]
) -> dict[str, set[str]]:
    """Map each declared uppercase profile name to the field suffixes it sets.

    Legacy unnamed keys and URL configuration are rejected. The longest suffix
    wins, so a profile name never absorbs part of a compound field like API_KEY.
    """
    prefix = provider.env_prefix + "_"
    # Check-policy fields are recognized for every provider; see _parse_profiles.
    suffixes = sorted((*provider.profile_fields, *CHECK_FIELDS), key=len, reverse=True)
    names: dict[str, set[str]] = {}
    shared = {prefix + field for field in provider.shared_fields}
    for key in reader.values:
        if not key.startswith(prefix) or key in shared:
            continue
        if provider.rejects_urls and key.endswith("_URL"):
            reader.errors.append(key + ": URL configuration is not supported")
            continue
        for suffix in suffixes:
            if key == prefix + suffix:
                reader.errors.append(key + ": use explicit DEFAULT connection name")
                break
            ending = "_" + suffix
            if not key.endswith(ending) or len(key) <= len(prefix) + len(ending):
                continue
            name = key[len(prefix) : -len(ending)]
            if not re.fullmatch(r"[A-Z][A-Z0-9_]*", name):
                reader.errors.append(key + ": invalid connection name")
            else:
                names.setdefault(name, set()).add(suffix)
            break
        else:
            # Neither a profile field nor a declared service-wide field.
            reader.errors.append(key + ": unknown configuration key")
    return names


def _parse_profiles(
    reader: ConfigReader,
    provider: ServiceProvider[Any, Any],
    io_timeout: int,
    required: set[str],
) -> tuple[dict[str, Any], dict[str, ConnectionChecks]]:
    """Validate every declared profile of one provider independently.

    Profiles never inherit fields from DEFAULT or each other; service-wide
    fields apply equally to every profile of the provider. A profile is
    declared by at least one of the provider's own fields; check-policy
    fields alone never declare a connection. The provider decides when a
    declared profile is switched off by an empty address field
    (ServiceProvider.is_unconfigured), so template lines such as
    ``REDIS_DEFAULT_HOST=`` with a sample port leave the service off.
    """
    declared: dict[str, set[str]] = {}
    for name, fields in _profile_names(reader, provider).items():
        prefix = f"{provider.env_prefix}_{name}_"
        own = fields - set(CHECK_FIELDS)
        if not own:
            # Check policies alone declare nothing: usually a misspelled name.
            for field in sorted(fields):
                reader.errors.append(f"{prefix}{field}: no such connection")
            continue
        if provider.is_unconfigured(reader.values, prefix, frozenset(own)):
            if reader.string(prefix + STARTUP_CHECK_FIELD).lower() == "strict":
                reader.errors.append(
                    f"{prefix}{STARTUP_CHECK_FIELD}: strict check on a switched-off "
                    f"connection (blank {provider.address_field(reader.values, prefix)})"
                )
            continue
        declared[name] = fields
    for name in sorted(required):
        if name.upper() not in declared:
            prefix = f"{provider.env_prefix}_{name.upper()}_"
            field = provider.address_field(reader.values, prefix)
            reader.errors.append(f"{prefix}{field}: required")
    shared = provider.parse_shared(reader)
    profiles: dict[str, Any] = {}
    checks: dict[str, ConnectionChecks] = {}
    for upper_name, fields in sorted(declared.items()):
        name = upper_name.lower()
        prefix = f"{provider.env_prefix}_{upper_name}_"
        profiles[name] = provider.parse_profile(
            reader,
            name=name,
            prefix=prefix,
            fields=frozenset(fields - set(CHECK_FIELDS)),
            shared=shared,
            io_timeout=io_timeout,
            required=name in required,
        )
        checks[name] = _parse_checks(reader, prefix)
    return profiles, checks


def _parse_checks(reader: ConfigReader, prefix: str) -> ConnectionChecks:
    """Read one profile's check policy; empty values mean the defaults."""
    startup = reader.string(prefix + STARTUP_CHECK_FIELD).lower() or "warn"
    if startup not in STARTUP_CHECK_MODES:
        reader.errors.append(
            f"{prefix}{STARTUP_CHECK_FIELD}: expected off, warn or strict"
        )
        startup = "warn"
    readiness: bool | None = None
    if reader.string(prefix + READINESS_FIELD):
        readiness = reader.boolean(prefix + READINESS_FIELD)
    return ConnectionChecks(
        startup=cast(StartupCheckMode, startup), readiness=readiness
    )


def _parse_extensions(
    values: Mapping[str, str | None], extensions: Sequence[SettingsExtension]
) -> Mapping[SettingsExtension, object]:
    """Run every host parser and combine their safe error messages."""
    parsed: dict[SettingsExtension, object] = {}
    errors: list[str] = []
    for parser in extensions:
        if parser in parsed:
            raise ValueError("Duplicate settings extension")
        try:
            parsed[parser] = parser(values)
        except ConfigurationError as error:
            errors.append(str(error))
    if errors:
        raise ConfigurationError("; ".join(errors))
    return MappingProxyType(parsed)


def require_profiles(settings: Settings, required: Collection[RequiredProfile]) -> None:
    """Fail naming each absent required profile's address key (HOST, ENDPOINT...)."""
    missing = []
    for provider, name in required:
        if name not in settings.profiles(provider):
            prefix = f"{provider.env_prefix}_{name.upper()}_"
            missing.append(f"{prefix}{provider.address_field({}, prefix)}: required")
    if missing:
        raise ConfigurationError("; ".join(missing))


def load_settings(
    env_file: str | Path | None = None,
    *,
    providers: Sequence[ServiceProvider[Any, Any]] = (),
    required: Collection[RequiredProfile] = (),
    extensions: Sequence[SettingsExtension] = (),
    log_categories: Collection[str] = (),
) -> Settings:
    """Read only the selected dotenv file over code defaults.

    env_file=None uses code defaults only. An explicitly selected file that does
    not exist is a configuration error, never a silent fallback to defaults.
    This is the single file reader: host configuration sections are declared as
    extensions instead of re-reading the file. Process environment and dotenv
    interpolation are never consulted. See from_mapping for the other options.
    """
    values: dict[str, str | None] = {}
    path = None
    if env_file is not None:
        path = Path(env_file).resolve()
        if not path.exists():
            raise ConfigurationError(f"Configuration file not found: {path}")
        values.update(dotenv_values(path, interpolate=False))
    return replace(
        Settings.from_mapping(
            values,
            providers=providers,
            required=required,
            extensions=extensions,
            log_categories=log_categories,
        ),
        env_file=path,
    )
