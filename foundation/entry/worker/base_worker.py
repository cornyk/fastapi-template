"""Infrastructure-neutral resident work and framework-owned draining.

Implement one bounded iteration, never a private forever loop or signal handler.
The owner stops scheduling iterations, drains the active one and closes lifespan
resources. Every I/O operation must be bounded so shutdown can make progress.
"""

import asyncio
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, ClassVar

from foundation.core.config.settings import RequiredProfile, Settings
from foundation.core.exceptions.exception_handler import BaseExceptionHandler
from foundation.core.lifecycle import preserve_failure
from foundation.core.resources.injection import (
    DependencyInvoker,
    DependencyOverrides,
    invoke,
)

if TYPE_CHECKING:
    # Annotation only: declaring or controlling workers loads no service SDK.
    from foundation.core.resources.runtime import Runtime


@dataclass(frozen=True, slots=True)
class WorkerContext:
    """One worker process scope, created once its resources are open.

    The runtime and every bound host resource stay open until the last
    iteration and its dependency cleanup finish; consumers borrow, never close.
    """

    # Validated configuration shared across iterations in this worker process.
    settings: Settings
    # Selected configuration path, reused by restart for the replacement process.
    env_file: Path
    # Host policy for reporting failures at the process boundary.
    exception_handler: BaseExceptionHandler
    # Process-owned adapters for every configured connection profile.
    runtime: "Runtime"
    # Process bindings copied into each invocation's independent DI scope.
    dependency_overrides: DependencyOverrides = field(
        default_factory=lambda: MappingProxyType({})
    )


class BaseWorker(ABC):
    """Declare a resident task without opening resources during import/construction.

    validate checks configuration before a restart stops the existing process.
    lifespan owns async resources. run_once handles one bounded unit of work;
    the framework awaits its dependency cleanup before scheduling another unit.
    Polling defaults to a one-second idle delay; blocking adapters may set zero.
    Required connection profiles are validated before any resource opens.
    """

    # Unique command/discovery name; also selects this worker's process locks.
    name: ClassVar[str]
    # Nonempty ASCII summary displayed by the resident-worker CLI.
    description: ClassVar[str]
    # Optional invocation example; the CLI supplies a default when absent.
    example: ClassVar[str | None] = None
    # Idle delay between completed iterations in seconds; zero still yields the loop.
    interval_seconds: ClassVar[float] = 1.0
    # How many iterations may run at the same time, each with its own dependency
    # scope. Above one, run_once must not share mutable state between iterations.
    concurrency: ClassVar[int] = 1
    # Connection profiles this worker cannot run without, as (kind, name) pairs.
    requires: ClassVar[tuple[RequiredProfile, ...]] = ()
    # Whether this worker's own failures go to external reporting (alarms).
    # False for workers that deliver those reports, so a broken alarm
    # consumer never reports into its own queue.
    reports_failures_externally: ClassVar[bool] = True

    @classmethod
    def required_profiles(cls) -> tuple[RequiredProfile, ...]:
        """Profiles validated before the process scope opens; subclasses may extend."""
        return cls.requires

    async def validate(self, context: WorkerContext) -> None:  # noqa: B027 - Optional preflight hook; workers may have no extra configuration.
        """Check configuration without consuming work or performing side effects."""

    @asynccontextmanager
    async def lifespan(self, context: WorkerContext) -> AsyncGenerator[None, None]:
        """Own resources until the last iteration and its dependency cleanup finish."""
        yield

    @abstractmethod
    async def run_once(self, context: WorkerContext) -> None:
        """Await one bounded poll/receive and its business work, without a loop."""


async def serve_worker(
    worker: BaseWorker, context: WorkerContext, stop: asyncio.Event
) -> None:
    """Drain cooperatively; signals never cancel an active side effect.

    Exceptions and explicit task cancellation still unwind resources and propagate
    to the host boundary. A process-control timeout does not force-kill this scope.
    An event-loop turn between iterations lets signals run even for pure CPU/no-op
    implementations; implementations must not perform blocking work themselves.
    A worker declaring concurrency runs that many of these loops side by side.
    """
    if stop.is_set():
        return
    async with preserve_failure(worker.lifespan(context)):
        run_once = DependencyInvoker(worker.run_once)
        if worker.concurrency == 1:
            await _serve_loop(worker, context, run_once, stop)
        else:
            await _serve_concurrently(worker, context, run_once, stop)


async def _serve_loop(
    worker: BaseWorker,
    context: WorkerContext,
    run_once: DependencyInvoker[None],
    halt: asyncio.Event,
) -> None:
    """Run iterations one after another until halt is set."""
    while not halt.is_set():
        await invoke(
            run_once,
            context,
            dependency_overrides=context.dependency_overrides,
        )
        if worker.interval_seconds > 0 and not halt.is_set():
            try:
                await asyncio.wait_for(halt.wait(), worker.interval_seconds)
            except TimeoutError:
                pass
        await asyncio.sleep(0)


async def _serve_concurrently(
    worker: BaseWorker,
    context: WorkerContext,
    run_once: DependencyInvoker[None],
    stop: asyncio.Event,
) -> None:
    """Run the declared number of loops; one failure drains the others first.

    A failure stops every loop after its active iteration, so it never cancels a
    side effect another iteration has started. The first failure then propagates
    like that of a single loop; later ones are reported here, because the
    process boundary sees only the first.
    """
    halt = asyncio.Event()
    failures: list[BaseException] = []

    async def loop() -> None:
        """Serve until halted and make a failure halt the other loops."""
        try:
            await _serve_loop(worker, context, run_once, halt)
        except BaseException as error:
            failures.append(error)
            halt.set()
            raise

    async def forward_stop() -> None:
        """Pass the process stop request on to the loops."""
        await stop.wait()
        halt.set()

    forwarding = asyncio.create_task(forward_stop(), name="worker-stop")
    try:
        # Waits for every loop, also when this task itself is cancelled.
        await asyncio.gather(
            *(loop() for _ in range(worker.concurrency)), return_exceptions=True
        )
    finally:
        forwarding.cancel()
    if failures:
        first, *others = failures
        for error in others:
            if isinstance(error, Exception):
                await context.exception_handler.handle_report_async(
                    error, boundary="worker"
                )
        raise first
