"""Lease and dependency scopes for consumers that explicitly settle their jobs."""

from collections.abc import Awaitable, Callable

from foundation.core.logging.context import request_id
from foundation.core.resources.injection import DependencyOverrides, invoke
from foundation.services.queue.beanstalk import ReservedJob
from foundation.services.queue.messages import InvalidMessage


async def process_job(
    reservation: ReservedJob,
    execute: Callable[..., Awaitable[None]],
    *args: object,
    dependency_overrides: DependencyOverrides | None = None,
) -> None:
    """Keep the lease alive while the consumer chooses its own broker action.

    delete/release/bury execute immediately. The consumer must finish business
    transactions before settling; later dependency cleanup cannot undo a broker
    action. No return value or exception triggers an automatic acknowledgment.
    Unhandled failures, cancellation and an unsettled return exit the owning
    connection scope; the broker may redeliver an unacknowledged reservation.
    """
    token = None
    try:
        async with reservation.keepalive():
            # Correlate valid envelopes without choosing policy for invalid ones.
            # Consumers receive the raw job and can inspect body or use message.
            try:
                correlation = reservation.message.task_id
            except InvalidMessage:
                correlation = f"queue-job-{reservation.job.id}"
            token = request_id.set(correlation)

            await invoke(
                execute,
                reservation,
                *args,
                dependency_overrides=dependency_overrides,
            )
            if not reservation.settled:
                raise RuntimeError(
                    "Queue execute returned without a confirmed job action"
                )
    except Exception as error:
        # The process boundary reports once after dependency and lease cleanup.
        error.add_note(f"Queue job failed: job_id={reservation.job.id}")
        if token is not None:
            error.add_note(f"Queue task correlation: task_id={request_id.get()}")
        raise
    finally:
        if token is not None:
            request_id.reset(token)
