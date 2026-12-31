"""Alarm publishing: one bounded queue job per alarm, never blocking the caller.

Exceptions reported at process boundaries and manual alarms share one path:
an AlarmEvent snapshot (who, where, when, what) is validated, the message is
truncated to fit, and the job is published to the host's alarm queue within a
total time budget and a per-process concurrency limit. A failed or uncertain
enqueue is logged locally and never retried or raised, so alarms cannot
replace the business failure being reported. Delivery (rendering a chat card,
calling a webhook) belongs to the host's consumer of that queue.

The host supplies an AlarmPolicy: the task name, channel names, budgets and
an optional size check matching its renderer.
"""

import asyncio
import logging
import re
import socket
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Literal, Protocol
from uuid import uuid4
from zoneinfo import ZoneInfo

from pydantic import JsonValue

from foundation.core.config.settings import APP_ENV_PATTERN
from foundation.core.logging.context import request_id
from foundation.core.logging.safety import exception_text, log_exception
from foundation.services.queue.messages import TaskPublisher

AlarmLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
ALARM_LEVELS: tuple[AlarmLevel, ...] = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
# Entry point that raised the alarm: API, console command or resident worker.
AppMode = Literal["web", "cli", "worker"]
ALARM_APP_MODES: tuple[AppMode, ...] = ("web", "cli", "worker")

# Character limits of the snapshot fields; the full exception stays in local logs.
ALARM_PROJECT_MAX_CHARS = 100
ALARM_MESSAGE_MAX_CHARS = 6000
ALARM_TRACE_ID_MAX_CHARS = 128
ALARM_SERVER_NAME_MAX_CHARS = 255
# Channel names in failure logs are cut to this length.
_CHANNEL_LOG_MAX_CHARS = 64
# Appended to any shortened text.
_TRUNCATED = "\n[truncated]"
# Event time format in the application timezone (a display string, not a timestamp).
ALARM_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
_TIME_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}")


@dataclass(frozen=True, slots=True)
class AlarmEvent:
    """The producer's snapshot; the queue payload uses camelCase keys."""

    # APP_NAME of the producing application.
    project: str
    # APP_ENV of the producer.
    env: str
    message: str
    level: str
    # Delivery channel chosen by the producer, such as "developer".
    channel: str
    # Local time of the event in the producer's APP_TIMEZONE.
    time: str
    app_mode: str
    # Correlation (request) ID of the failing execution.
    trace_id: str
    # Host name of the producing machine.
    server_name: str

    def payload(self) -> dict[str, JsonValue]:
        """The queue job payload."""
        values = asdict(self)
        values["appMode"] = values.pop("app_mode")
        values["traceId"] = values.pop("trace_id")
        values["serverName"] = values.pop("server_name")
        return values


def validate_alarm_event(event: AlarmEvent, *, channel_pattern: str) -> None:
    """Strictly validate a snapshot without converting or rewriting it.

    Consumers call this on decoded payloads too; any violation raises ValueError.
    """
    values = (
        event.project,
        event.env,
        event.message,
        event.level,
        event.channel,
        event.time,
        event.app_mode,
        event.trace_id,
        event.server_name,
    )
    if not all(isinstance(value, str) for value in values):
        raise ValueError("Alarm fields must be strings")
    if (
        not 1 <= len(event.project) <= ALARM_PROJECT_MAX_CHARS
        or len(event.message) > ALARM_MESSAGE_MAX_CHARS
        or len(event.trace_id) > ALARM_TRACE_ID_MAX_CHARS
        or len(event.server_name) > ALARM_SERVER_NAME_MAX_CHARS
        or not isinstance(event.env, str)
        or APP_ENV_PATTERN.fullmatch(event.env) is None
        or event.level not in ALARM_LEVELS
        or event.app_mode not in ALARM_APP_MODES
        or re.fullmatch(channel_pattern, event.channel) is None
        or _TIME_PATTERN.fullmatch(event.time) is None
    ):
        raise ValueError("Invalid alarm fields")


def bounded(value: str, limit: int) -> str:
    """Cut text to limit characters with an explicit truncation marker."""
    return (
        value if len(value) <= limit else value[: limit - len(_TRUNCATED)] + _TRUNCATED
    )


@dataclass(frozen=True, slots=True)
class AlarmPolicy:
    """What the host decides about its alarm queue and delivery format."""

    # Task name of the queue job; the consumer checks it.
    task_name: str
    # Channel used when send() is not given one.
    default_channel: str
    # Regular expression a channel name must fully match.
    channel_pattern: str
    # Total seconds for waiting on a slot plus publishing one job.
    enqueue_timeout_seconds: float
    # Simultaneous enqueues per publisher; waiting counts toward the budget.
    enqueue_concurrency: int
    # Whether an event fits the host's delivery format (for example a chat
    # card byte limit); messages are shortened until it does.
    fits: Callable[[AlarmEvent], bool] = lambda event: True


class AlarmReporter(Protocol):
    """Exception-handler callback: report one failure from an execution boundary."""

    async def __call__(self, error: Exception, *, boundary: str) -> None:
        """Publish one alarm for error; cancellation propagates."""


class AlarmPublisher:
    """Publish alarms to one queue with a bounded, non-retrying enqueue.

    Construction opens nothing. report() can be passed directly as an
    exception handler's alarm callback.
    """

    def __init__(
        self,
        queue: TaskPublisher | None,
        *,
        policy: AlarmPolicy,
        environment: str,
        project: str = "Application",
        app_mode: AppMode = "cli",
        timezone: str = "UTC",
        hostname: str | None = None,
    ) -> None:
        """Keep the queue (None means alarms are not configured) and identity."""
        if policy.enqueue_concurrency < 1 or policy.enqueue_timeout_seconds <= 0:
            raise ValueError("Alarm enqueue budget must be positive")
        # The queue opens a short connection per publish; nothing is held here.
        self._queue = queue
        self._policy = policy
        self._environment = environment
        self._project = project
        self._app_mode = app_mode
        self._timezone = ZoneInfo(timezone)
        self._hostname = hostname if hostname is not None else socket.gethostname()
        self._slots = asyncio.Semaphore(policy.enqueue_concurrency)

    async def report(self, error: Exception, *, boundary: str) -> None:
        """Exception-handler callback; the same path as manual alarms."""
        await self.send(message=error)

    async def send(
        self,
        *,
        message: str | Exception,
        channel: str | None = None,
        code: int | None = None,
        level: AlarmLevel = "ERROR",
    ) -> tuple[str, bool]:
        """Publish one alarm; return (alarm_id, confirmed by the queue).

        An exception message keeps its chain, traceback and ``code`` attribute;
        code prefixes a manual message. Confirmation means the queue accepted
        the job, not that it was delivered. Failures are logged locally only.
        """
        error = message if isinstance(message, Exception) else None
        alarm_id = uuid4().hex
        selected = self._policy.default_channel if channel is None else channel
        try:
            if self._queue is None:
                raise RuntimeError("Alarm queue is not configured")
            if isinstance(message, Exception):
                code = getattr(message, "code", None)
                message = exception_text(message)
            event = self._build_event(
                message=message, code=code, level=level, channel=selected
            )
            # One budget covers waiting for a slot and publishing, so alarms
            # never stretch the failing request indefinitely.
            async with (
                asyncio.timeout(self._policy.enqueue_timeout_seconds),
                self._slots,
            ):
                await self._queue.publish(
                    name=self._policy.task_name,
                    payload=event.payload(),
                    task_id=alarm_id,
                )
            return alarm_id, True
        except Exception as enqueue_error:  # noqa: BLE001 - alarm failures must not replace the business failure.
            self._log_enqueue_failure(
                enqueue_error, alarm_id=alarm_id, channel=selected, original=error
            )
            return alarm_id, False

    def _build_event(
        self, *, message: str, code: int | None, level: str, channel: str
    ) -> AlarmEvent:
        """Validated snapshot; only the message is shortened to fit the policy."""
        if type(code) is int:
            message = f"Code: {code}\n{message}"
        event = AlarmEvent(
            project=bounded(self._project, ALARM_PROJECT_MAX_CHARS),
            env=self._environment,
            message=bounded(message, ALARM_MESSAGE_MAX_CHARS),
            level=level,
            channel=channel,
            time=datetime.fromtimestamp(time.time(), self._timezone).strftime(
                ALARM_TIME_FORMAT
            ),
            app_mode=self._app_mode,
            trace_id=bounded(request_id.get(), ALARM_TRACE_ID_MAX_CHARS),
            server_name=bounded(self._hostname, ALARM_SERVER_NAME_MAX_CHARS),
        )
        validate_alarm_event(event, channel_pattern=self._policy.channel_pattern)
        fits = self._policy.fits
        if fits(event):
            return event

        def with_message(text: str) -> AlarmEvent:
            return AlarmEvent(**(asdict(event) | {"message": text}))

        # Binary search for the longest prefix (plus marker) that fits.
        full = event.message
        lower, upper = 0, max(0, len(full) - len(_TRUNCATED))
        while lower < upper:
            middle = (lower + upper + 1) // 2
            if fits(with_message(full[:middle] + _TRUNCATED)):
                lower = middle
            else:
                upper = middle - 1
        return with_message(full[:lower] + _TRUNCATED)

    @staticmethod
    def _log_enqueue_failure(
        error: Exception,
        *,
        alarm_id: str,
        channel: str,
        original: Exception | None,
    ) -> None:
        """Log locally; a logging failure becomes a note, never a new alarm."""
        try:
            log_exception(
                logging.getLogger("app"),
                f"alarm_enqueue_failed alarm_id={alarm_id} "
                f"channel={bounded(channel, _CHANNEL_LOG_MAX_CHARS)}",
                error,
                channel=channel,
                alarm_id=alarm_id,
            )
        except Exception as logging_error:  # noqa: BLE001 - logging failures must not replace the business failure; cancellation propagates.
            primary = original if original is not None else error
            primary.add_note(
                f"Alarm enqueue failure logging failed: {type(logging_error).__name__}; "
                f"alarm_id={alarm_id}"
            )
