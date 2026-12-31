"""Async reservation fake shared by worker and logging contract tests."""

from contextlib import asynccontextmanager
from functools import cached_property
from types import SimpleNamespace

from foundation.core.exceptions.server_error import ServerError
from foundation.core.resources.bindings import get_runtime
from foundation.core.resources.injection import invoke
from foundation.services.queue.beanstalk import LeaseLost
from foundation.services.queue.executor import process_job
from foundation.services.queue.messages import InvalidMessage, TaskMessage


class Reservation:
    def __init__(self, body, attempts=1):
        self.body, self.reserves = body, attempts
        self.actions = []
        self.job = SimpleNamespace(id=1)
        self.settled = False

    @cached_property
    def message(self):
        return TaskMessage.decode(self.body)

    @asynccontextmanager
    async def keepalive(self):
        yield

    async def delete(self):
        self.actions.append("delete")
        self.settled = True

    async def release(self, delay):
        self.actions.append(("release", delay))
        self.settled = True

    async def bury(self):
        self.actions.append("bury")
        self.settled = True

    async def attempts(self):
        return self.reserves


async def process_with_policy(
    runtime,
    reservation,
    handlers,
    *,
    exception_handler,
    max_attempts,
    retry_delay,
    retryable_codes=frozenset(),
    dependency_overrides=None,
):
    """Example consumer that explicitly chooses bounded retry or manual burial.

    Reporting/injection tests exercise this chosen consumer policy: only system
    errors whose codes the consumer lists are retried. Production process_job
    supplies only the lease and never selects these actions itself.
    """

    async def execute(job):
        try:
            message = job.message
        except InvalidMessage as error:
            await exception_handler.handle_report_async(
                error, boundary="worker", business=True
            )
            await job.bury()
            return
        handler = handlers.get(message.name)
        if handler is None:
            await exception_handler.handle_report_async(
                RuntimeError(f"Unknown task handler: {message.name}"), boundary="worker"
            )
            await job.bury()
            return

        async def provide_runtime():
            return runtime

        try:
            await invoke(
                handler,
                runtime,
                message,
                dependency_overrides={
                    get_runtime: provide_runtime,
                    **(dependency_overrides or {}),
                },
            )
        except LeaseLost:
            raise
        except Exception as error:  # noqa: BLE001 - Explicit example consumer policy.
            await exception_handler.handle_report_async(error, boundary="worker")
            retryable = isinstance(error, ServerError) and error.code in retryable_codes
            if retryable and await job.attempts() < max_attempts:
                await job.release(delay=retry_delay)
            else:
                await job.bury()
        else:
            await job.delete()

    await process_job(reservation, execute)
