"""One async resource lifecycle shared by HTTP, commands and workers.

The runtime knows no service by name: it opens every configured profile of the
providers the host enabled, and lends adapters by (provider, profile name).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from functools import partial
from traceback import TracebackException
from types import MappingProxyType, TracebackType
from typing import Any, Literal, Protocol, TypeVar, cast

from foundation.core.config.service import ServiceProvider, describe_service_failure
from foundation.core.config.settings import (
    ConfigurationError,
    RequiredProfile,
    Settings,
    require_profiles,
)
from foundation.core.lifecycle import join_owned_task

logger = logging.getLogger("app")
# Maximum simultaneous checks in one readiness report, including named profiles.
_HEALTH_CONCURRENCY = 4
_Adapter = TypeVar("_Adapter")
# Test seam: replace one provider's adapter construction, keyed by provider key.
Factories = Mapping[str, Callable[[Any], Any]]


class Resource(Protocol):
    """The async lifecycle contract of every process-owned adapter."""

    async def ping(self) -> bool:
        """Probe availability without changing business data."""
        ...

    async def close(self) -> None:
        """Release owned clients and pools on the loop that created them."""
        ...


@dataclass(frozen=True)
class Runtime:
    """Borrow adapters from one async runtime scope by provider and profile name.

    Every configured profile is opened (construction performs no I/O), so any
    consumer can borrow any configured connection without fallback between names.
    The runtime does not own business transactions. Consumers must not close
    borrowed adapters; open_runtime releases them when the scope exits.
    """

    # Validated process settings shared by consumers of this runtime scope.
    settings: Settings
    # Opened adapters by provider key, then lowercase profile name.
    adapters: Mapping[str, Mapping[str, Resource]]

    def get(
        self, provider: ServiceProvider[Any, _Adapter], name: str = "default"
    ) -> _Adapter:
        """Borrow one adapter; an unconfigured provider or name raises KeyError."""
        try:
            adapter = self.adapters[provider.key][name]
        except KeyError:
            raise KeyError(f"{provider.key}:{name}") from None
        # Adapters under a key are always created by that key's provider.
        return cast(_Adapter, adapter)

    async def health(
        self, providers: Collection[ServiceProvider[Any, Any]] | None = None
    ) -> dict[str, Literal["ok", "unavailable"]]:
        """Probe selected providers concurrently under one shared I/O deadline.

        providers=None probes every opened adapter. Keys are the providers'
        product labels, with ":<name>" for non-default profiles. The result is
        status only, for public readiness responses; reasons go to the log and
        to diagnose().
        """
        results = await self._check(_by_provider(providers))
        return {
            label: "ok" if reason is None else "unavailable"
            for label, (_key, _name, reason) in results.items()
        }

    async def readiness(
        self, defaults: Collection[ServiceProvider[Any, Any]]
    ) -> dict[str, Literal["ok", "unavailable"]]:
        """Probe the connections that make up this entry's readiness.

        Each connection's ``<PREFIX>_<NAME>_READINESS`` setting decides; when it
        is unset, connections of the entry's default providers are included.
        Results are status only, like health().
        """
        default_keys = {provider.key for provider in defaults}

        def include(key: str, name: str) -> bool:
            """The operator's choice first, then the entry default."""
            chosen = self.settings.connection_checks(key, name).readiness
            return key in default_keys if chosen is None else chosen

        results = await self._check(include)
        return {
            label: "ok" if reason is None else "unavailable"
            for label, (_key, _name, reason) in results.items()
        }

    async def diagnose(
        self, providers: Collection[ServiceProvider[Any, Any]] | None = None
    ) -> dict[str, str]:
        """Like health(), but each failure reads ``unavailable: <safe reason>``.

        Reasons come from the owning provider's describe_failure, so they name
        configuration keys to check without values or server messages. Meant
        for operator tools such as a service check command, not public endpoints.
        """
        results = await self._check(_by_provider(providers))
        return {
            label: "ok" if reason is None else f"unavailable: {reason}"
            for label, (_key, _name, reason) in results.items()
        }

    async def _check(
        self, include: Callable[[str, str], bool]
    ) -> dict[str, tuple[str, str, str | None]]:
        """Probe adapters selected by (provider key, profile name).

        Returns label -> (key, name, reason); a None reason means healthy.
        """
        resources: dict[
            str, tuple[Resource, ServiceProvider[Any, Any] | None, str, str]
        ] = {}
        for key, adapters in self.adapters.items():
            provider = self.settings.providers.get(key)
            profiles = self.settings.connections.get(key, {})
            for name, resource in adapters.items():
                if not include(key, name):
                    continue
                config = profiles.get(name)
                # Adapters injected without a parsed profile report the key.
                label = (
                    provider.label(config)
                    if provider is not None and config is not None
                    else key
                )
                resources[label if name == "default" else f"{label}:{name}"] = (
                    resource,
                    provider,
                    key,
                    name,
                )
        pending = iter(resources.items())
        results: dict[str, str | None] = {}

        def unavailable(label: str, error_type: str, reason: str) -> None:
            """Record and log one failed probe; the reason carries no values."""
            logger.warning(
                "dependency_unavailable service=%s error_type=%s reason=%s",
                label,
                error_type,
                reason,
            )
            results[label] = reason

        async def probe_remaining() -> None:
            """Take the next profile before yielding, so each is checked at most once."""
            for label, (resource, provider, _key, _name) in pending:
                try:
                    healthy = await resource.ping()
                except Exception as error:  # noqa: BLE001 - isolate adapter probe failures
                    described = (
                        describe_service_failure(error, (provider,))
                        if provider is not None
                        else None
                    )
                    unavailable(
                        label,
                        type(error).__name__,
                        described or f"{type(error).__name__} during the check",
                    )
                    continue
                if healthy:
                    results[label] = None
                else:
                    unavailable(label, "none", "the service reported it is not ready")

        try:
            async with (
                asyncio.timeout(self.settings.io_timeout_seconds),
                asyncio.TaskGroup() as group,
            ):
                tasks = [
                    group.create_task(probe_remaining())
                    for _ in range(min(len(resources), _HEALTH_CONCURRENCY))
                ]
        except TimeoutError:
            timeout = self.settings.io_timeout_seconds
            for label in resources.keys() - results.keys():
                unavailable(
                    label,
                    "TimeoutError",
                    f"no answer within IO_TIMEOUT_SECONDS ({timeout}s)",
                )
        else:
            for task in tasks:
                task.result()
        # Every label is recorded above; the fallback only guards future edits.
        return {
            label: (key, name, results.get(label, "the check did not run"))
            for label, (_resource, _provider, key, name) in resources.items()
        }


def _by_provider(
    providers: Collection[ServiceProvider[Any, Any]] | None,
) -> Callable[[str, str], bool]:
    """Select every profile of the given providers; None selects everything."""
    if providers is None:
        return lambda key, name: True
    keys = {provider.key for provider in providers}
    return lambda key, name: key in keys


class StartupCheckError(ConfigurationError):
    """A connection in strict startup-check mode could not be verified.

    A configuration-class failure: commands and workers exit with status 2 and
    print the message, which lists safe provider reasons only.
    """


class StartupCheckWarning(RuntimeError):
    """Connections in warn mode failed their startup check; reported, not raised."""


async def check_startup(
    settings: Settings,
    runtime: Runtime,
    *,
    report: Callable[[Exception], Awaitable[None]],
) -> None:
    """Verify configured connections once before an API or worker starts serving.

    Each connection's ``<PREFIX>_<NAME>_STARTUP_CHECK`` decides: off skips it,
    warn logs failures and hands one combined StartupCheckWarning to report
    (the host's logging and alarm path) but continues, strict raises
    StartupCheckError naming every failed connection. All selected connections
    share one I/O deadline. settings is the configuration the runtime was
    opened with; the runtime is not touched when every connection is off.
    """
    modes = {
        (key, name): settings.connection_checks(key, name).startup
        for key, profiles in settings.connections.items()
        for name in profiles
    }
    selected = {target for target, mode in modes.items() if mode != "off"}
    if not selected:
        return
    results = await runtime._check(lambda key, name: (key, name) in selected)
    failed = {
        label: (modes.get((key, name), "warn"), reason)
        for label, (key, name, reason) in sorted(results.items())
        if reason is not None
    }
    logger.info("startup_check checked=%d failed=%d", len(results), len(failed))
    if not failed:
        return
    summary = "; ".join(f"{label}: {reason}" for label, (_, reason) in failed.items())
    if any(mode == "strict" for mode, _ in failed.values()):
        raise StartupCheckError("Startup check failed: " + summary)
    message = "Startup check found unavailable connections: " + summary
    await report(StartupCheckWarning(message))


async def _close_resource(
    resource: Resource,
    timeout: int,
    exc_type: type[BaseException] | None,
    exc: BaseException | None,
    traceback: TracebackType | None,
) -> None:
    """Bound shutdown and preserve an existing startup/body failure."""

    async def close() -> None:
        """Enforce the resource budget independently of further owner cancellation."""
        async with asyncio.timeout(timeout):
            await resource.close()

    try:
        await join_owned_task(asyncio.create_task(close()))
    except (Exception, asyncio.CancelledError) as error:
        if exc is None:
            raise
        # Preserve the original failure/cancellation and its existing cause.
        # The outer boundary owns reporting; a warning here would discard the
        # cleanup traceback and could itself interfere with stack unwinding.
        diagnostic = "".join(TracebackException.from_exception(error).format()).rstrip()
        exc.add_note(f"Resource cleanup failed:\n{diagnostic}")


@asynccontextmanager
async def open_runtime(
    settings: Settings,
    factories: Factories | None = None,
    *,
    required: Collection[RequiredProfile] = (),
) -> AsyncGenerator[Runtime, None]:
    """Open every configured profile of the enabled providers, closing in reverse.

    Required profiles are validated before any constructor runs; adapter
    construction performs no network I/O, so opening an unused profile never
    makes the caller depend on that service's availability. A provider's SDK is
    imported only when it has at least one profile. Every acquired adapter is
    registered for cleanup immediately. factories replaces construction for
    the given provider keys, for isolated tests.
    """
    require_profiles(settings, required)
    factories = factories or {}
    async with AsyncExitStack() as stack:
        adapters: dict[str, Mapping[str, Resource]] = {}
        for key, provider in settings.providers.items():
            create = factories.get(key, provider.create)
            opened: dict[str, Resource] = {}
            for name, config in settings.connections[key].items():
                adapter = create(config)
                stack.push_async_exit(
                    partial(_close_resource, adapter, settings.io_timeout_seconds)
                )
                opened[name] = adapter
            if opened:
                adapters[key] = MappingProxyType(opened)
        yield Runtime(settings, MappingProxyType(adapters))


async def probe(settings: Settings) -> dict[str, str]:
    """Probe every configured profile in one owned scope and return a data-only report.

    Values are "ok" or ``unavailable: <safe reason>`` (see Runtime.diagnose).
    Cleanup completes before the caller renders results or chooses an exit code.
    An empty configuration produces an empty report; the caller decides whether
    that is acceptable for its entry point.
    """
    async with open_runtime(settings) as runtime:
        return await runtime.diagnose()
