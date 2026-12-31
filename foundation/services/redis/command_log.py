"""Observe client-side Redis calls without owning their execution or retry policy.

Command bodies retain actual arguments only while payload logging is on; otherwise
records name the command alone, since keys can hold tokens or addresses. Output
is bounded and escaped for one-line logging; complete response values are never
rendered. Timings include pool acquisition, transport and response parsing.
"""

import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from time import perf_counter
from typing import TypeVar

from foundation.core.logging.context import request_id
from foundation.core.logging.safety import OMITTED, exception_text, payloads_logged

logger = logging.getLogger("redis")
error_logger = logging.getLogger("redis_err")
# Maximum characters retained in one command or batch log preview.
MAX_COMMAND_CHARS = 4096
# Maximum source units sampled per string/byte argument before rendering.
MAX_ARGUMENT_CHARS = 1024
# Maximum arguments inspected for one command preview.
MAX_COMMAND_ARGUMENTS = 64
# Maximum command previews included in one pipeline/transaction record.
MAX_BATCH_COMMANDS = 64
T = TypeVar("T")


def _bounded(text: str, limit: int) -> str:
    """Fit a preview within its character budget, including the truncation marker."""
    marker = "...[TRUNCATED]"
    return text if len(text) <= limit else text[: limit - len(marker)] + marker


def command_text(args: Sequence[object]) -> str:
    """Render a bounded command preview without masking actual supported arguments.

    Slice byte/string arguments before repr to avoid allocating copies of large
    values. Unsupported argument objects are not inspected: redis-py owns their
    validation, and arbitrary repr implementations must not affect execution.
    """
    parts = []
    for index, value in enumerate(args[:MAX_COMMAND_ARGUMENTS]):
        if isinstance(value, (str, bytes, bytearray)):
            part = repr(value[:MAX_ARGUMENT_CHARS])
            if len(value) > MAX_ARGUMENT_CHARS:
                part += "...[TRUNCATED]"
            if index == 0:
                part = (
                    value[:64].decode("ascii", "replace")
                    if isinstance(value, (bytes, bytearray))
                    else value[:64]
                )
        elif isinstance(value, memoryview):
            part = repr(value[:MAX_ARGUMENT_CHARS].tobytes())
            if len(value) > MAX_ARGUMENT_CHARS:
                part += "...[TRUNCATED]"
        elif isinstance(value, (int, float)):
            part = repr(value)
        else:
            part = "<unsupported>"
        parts.append(part)
    if len(args) > MAX_COMMAND_ARGUMENTS:
        parts.append("...[TRUNCATED]")
    return _bounded(" ".join(parts), MAX_COMMAND_CHARS)


def batch_text(
    commands: Sequence[Sequence[object]], count: int, transaction: bool
) -> str:
    """Describe an executed batch; its duration is never attributed to each command."""
    label = "TRANSACTION" if transaction else "PIPELINE"
    prefix = f"{label} commands={count} "
    body = "; ".join(command_text(args) for args in commands[:MAX_BATCH_COMMANDS])
    if count > MAX_BATCH_COMMANDS:
        body += " ...[TRUNCATED]"
    return _bounded(prefix + body, MAX_COMMAND_CHARS)


def _without_arguments(preview: str) -> str:
    """Keep the command name, or the label and count of a batch."""
    words = preview.split(" ")
    kept = 2 if words[0] in {"PIPELINE", "TRANSACTION"} else 1
    return " ".join([*words[:kept], OMITTED])


@dataclass
class RedisCommandLogger:
    """Per-profile log policy shared by the client and its pipelines.

    Each invocation owns its timing and correlation fields. Normal records,
    slow calls and errors all obey the application's logging level.
    Cancellation propagates without manufacturing a success or command failure.
    """

    # Logical resource profile label; never a connection address or credential.
    connection_name: str = "default"
    # Elapsed milliseconds at which a successful operation becomes a warning.
    slow_ms: int = 100
    # Instrumentation failures are counted separately from Redis failures. This
    # observer is owned by one event loop; increments contain no await points.
    logging_failures: int = field(default=0, init=False)

    async def execute(
        self,
        operation: Callable[[], Awaitable[T]],
        describe: Callable[[], str],
        *,
        get: bool = False,
        batch: bool = False,
    ) -> T:
        """Await exactly once, preserve results/errors, and record the completed call.

        Pipeline execute(raise_on_error=False) returns embedded errors rather than
        raising; those still produce one batch failure record. No retry, mutation
        of return data or ownership of connections is introduced here.
        """
        started = perf_counter()
        try:
            result = await operation()
        except Exception as error:
            self._write(describe, started, "error", error=error)
            raise
        errors = (
            [item for item in result if isinstance(item, Exception)]
            if batch and isinstance(result, list)
            else []
        )
        if errors:
            self._write(describe, started, f"errors:{len(errors)}", error=errors[0])
        else:
            outcome = ("miss" if result is None else "hit") if get else "ok"
            self._write(describe, started, outcome)
        return result

    def _write(
        self,
        describe: Callable[[], str],
        started: float,
        outcome: str,
        *,
        error: Exception | None = None,
    ) -> None:
        """Keep diagnostic failures from changing an already completed operation.

        Preview/trace failures fall back to explicit placeholders. Handler failures
        are counted and dropped; recursively logging them could fail again. The
        host can inspect logging_failures independently of Redis health/results.
        """
        try:
            duration = max(0.0, (perf_counter() - started) * 1000)
            level = (
                logging.ERROR
                if error is not None
                else (logging.WARNING if duration >= self.slow_ms else logging.INFO)
            )
            target = error_logger if error is not None else logger
            if not target.isEnabledFor(level):
                return
            fields = {
                "connection": self.connection_name,
                "request_id": request_id.get(),
                "duration_ms": duration,
            }
            try:
                preview = describe()
                if not payloads_logged():
                    preview = _without_arguments(preview)
            except Exception:  # noqa: BLE001 - diagnostics cannot replace a command outcome.
                self.logging_failures += 1
                preview = "[PREVIEW UNAVAILABLE]"
            if error is not None:
                try:
                    fields["exception_text"] = exception_text(error)
                except Exception:  # noqa: BLE001 - preserve the original SDK exception.
                    self.logging_failures += 1
                    fields["exception_text"] = (
                        f"{type(error).__name__}: [TRACE UNAVAILABLE]"
                    )
            target.log(level, "%s result=%s", preview, outcome, extra=fields)
        except Exception:  # noqa: BLE001 - a broken handler must not invalidate a completed write.
            self.logging_failures += 1
