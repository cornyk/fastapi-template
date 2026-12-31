"""Shared terminal arguments, result presentation and process failure boundaries."""

import argparse
import json
import os
import sys
import traceback
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from foundation.core.config.settings import ConfigurationError
from foundation.core.exceptions.business_error import BusinessError
from foundation.core.exceptions.exception_handler import BaseExceptionHandler
from foundation.core.logging.writer import shutdown_logging
from foundation.entry.process import ProcessStatus


class CommandError(ValueError):
    """An expected terminal operation failure whose message is safe to display."""


def add_environment_argument(
    parser: argparse.ArgumentParser, *, env_file: str | Path | None = None
) -> None:
    """Add the explicit config-file option; file values override code defaults."""
    parser.add_argument(
        "--env-file",
        metavar="FILE",
        default=None if env_file is None else str(env_file),
        help="Explicit .env path (file values override code defaults)",
    )


def colors_enabled() -> bool:
    """Color only an interactive terminal; NO_COLOR (no-color.org) disables it."""
    return sys.stdout.isatty() and "NO_COLOR" not in os.environ


def paint(text: str, code: str, *, enabled: bool) -> str:
    """Wrap text in one ANSI color; callers pad text before painting it."""
    return f"\033[{code}m{text}\033[0m" if enabled else text


def report_health(report: Mapping[str, str]) -> int:
    """Render a completed probe and translate its results to a process exit code.

    Probing and resource cleanup belong to bootstrap.runtime. This presentation
    boundary rejects an empty report rather than reporting unconfigured services
    as healthy; any value other than "ok" (such as ``unavailable: <reason>``)
    returns 1 and a healthy set returns 0.
    """
    if not report:
        raise ConfigurationError("No service connections configured")
    print(json.dumps(dict(report), sort_keys=True))
    return 0 if all(value == "ok" for value in report.values()) else 1


def report_process_status(label: str, result: ProcessStatus) -> int:
    """Render process ownership only; avoid exposing env paths or control tokens."""
    print(f"{label}: {result.status}")
    if result.state is not None:
        print(f"PID: {result.state['pid']}")
        print(f"Mode: {result.state['mode']}")
    if result.reason:
        print(f"Reason: {result.reason}")
    return {"running": 0, "stopped": 3, "unknown": 1}[result.status]


def _print_unexpected(
    error: Exception, exception_handler: BaseExceptionHandler
) -> None:
    """Show an unexpected failure on stderr with its full traceback and a hint.

    Terminal entry points are run by operators, schedulers and supervisors, not
    end users, so failures surface directly as in the default interpreter output.
    Reporting has already written the error log and sent alerts. When the host
    recognizes the failure (exception_handler.describe_failure, usually from
    the owning service provider), one ``Hint:`` line naming the settings to
    check follows the traceback; a failing description is ignored.
    """
    traceback.print_exception(error, file=sys.stderr)
    try:
        reason = exception_handler.describe_failure(error)
    except Exception:  # noqa: BLE001 - diagnostics must not mask the failure.
        reason = None
    if reason:
        print(f"Hint: {reason}", file=sys.stderr)
    sys.stderr.flush()


def guarded(
    operation: Callable[[], int | None],
    *,
    exception_handler: BaseExceptionHandler,
    boundary: str = "cli",
) -> int:
    """Translate terminal entry outcomes into exit codes and visible messages.

    Configuration/dependency errors return 2, interruption returns 130. Business
    and command errors print their message. Unexpected failures are reported to
    the host (error log and alerts) and their traceback is printed to stderr
    with a provider ``Hint:`` when known, before returning 1; terminal
    entry points never fail silently.
    """
    try:
        return operation() or 0
    except ConfigurationError as error:
        exception_handler.handle_report(error, boundary=boundary)
        print(f"Configuration error: {error}", file=sys.stderr)
        return 2
    except ModuleNotFoundError as error:
        exception_handler.handle_report(error, boundary=boundary)
        print(
            f"Missing dependency: {error.name}. Install it in the active Python environment.",
            file=sys.stderr,
        )
        return 2
    except (BusinessError, CommandError) as error:
        exception_handler.handle_report(error, business=True, boundary=boundary)
        print(f"Error: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    except Exception as error:  # noqa: BLE001 — process boundary reports every failure.
        exception_handler.handle_report(error, boundary=boundary)
        _print_unexpected(error, exception_handler)
        return 1
    finally:
        # One-shot commands must drain before returning to their caller or exiting.
        shutdown_logging()


async def guarded_async(
    operation: Callable[[], Awaitable[int | None]],
    *,
    exception_handler: BaseExceptionHandler,
    boundary: str = "cli",
) -> int:
    """Await work and reporting before the entry point closes its event loop.

    Exit codes and terminal messages match guarded(). Cancellation propagates.
    The outer synchronous guarded() owns log draining after asynchronous resources
    have closed; this helper must not block the event loop with shutdown_logging().
    """
    try:
        return await operation() or 0
    except ConfigurationError as error:
        await exception_handler.handle_report_async(error, boundary=boundary)
        print(f"Configuration error: {error}", file=sys.stderr)
        return 2
    except ModuleNotFoundError as error:
        await exception_handler.handle_report_async(error, boundary=boundary)
        print(
            f"Missing dependency: {error.name}. Install it in the active Python environment.",
            file=sys.stderr,
        )
        return 2
    except (BusinessError, CommandError) as error:
        await exception_handler.handle_report_async(
            error, business=True, boundary=boundary
        )
        print(f"Error: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    except Exception as error:  # noqa: BLE001 — process boundary reports every failure.
        await exception_handler.handle_report_async(error, boundary=boundary)
        _print_unexpected(error, exception_handler)
        return 1


def format_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    """Left-aligned plain-text columns two spaces apart, with a rule under headers.

    Without rows only the header and rule are returned; trailing spaces are
    stripped from every line.
    """
    widths = [
        max([len(header), *(len(row[index]) for row in rows)])
        for index, header in enumerate(headers)
    ]

    def line(cells: Sequence[str]) -> str:
        """Join one row and drop trailing padding."""
        return "  ".join(
            cell.ljust(width) for cell, width in zip(cells, widths, strict=True)
        ).rstrip()

    output = [line(headers), line(["-" * width for width in widths])]
    output.extend(line(row) for row in rows)
    return "\n".join(output)


def format_time(timestamp: int, timezone: ZoneInfo) -> str:
    """Unix seconds as local ``YYYY-MM-DD HH:MM:SS``; 0 or less shows "-"."""
    if timestamp <= 0:
        return "-"
    return datetime.fromtimestamp(timestamp, timezone).strftime("%Y-%m-%d %H:%M:%S")


def format_elapsed(elapsed_ms: int) -> str:
    """Milliseconds as seconds with one decimal, such as ``1.5s``."""
    return f"{elapsed_ms / 1000:.1f}s"
