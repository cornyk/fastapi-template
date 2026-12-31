"""Attach SQLAlchemy event observers without taking ownership of SQL execution.

Execution contexts own timing, and the caller's logging context supplies request
correlation. SQL bodies show bound values only while payload logging is on.
"""

import logging
from time import perf_counter
from typing import Protocol, cast

from sqlalchemy import event
from sqlalchemy.engine import Engine

from foundation.core.logging.context import request_id
from foundation.core.logging.safety import exception_text, payloads_logged, single_line
from foundation.services.database.sql_rendering import render_sql

logger = logging.getLogger("sql")
error_logger = logging.getLogger("sql_err")


class _SQLLoggingState(Protocol):
    """Observer-owned attributes attached to each SQLAlchemy engine on installation."""

    _foundation_sql_logging: bool
    _foundation_sql_logging_failures: int


def log_lost_connection(connection_name: str, error: BaseException) -> None:
    """Record a failed liveness check; no statement was running, so none is shown."""
    try:
        error_logger.error(
            "[CONNECTION ERROR]",
            extra={
                "connection": connection_name,
                "request_id": request_id.get(),
                "exception_text": exception_text(error),
            },
        )
    except Exception:  # noqa: BLE001, S110 - diagnostics must not stop the reconnect.
        pass


def install_sql_logging(engine: Engine, connection_name: str) -> None:
    """Attach timing and logging hooks once per engine, including injected engines.

    The first connection_name labels all records for that engine. Successful
    executions go to sql, failures to sql_err; original driver exceptions continue
    to propagate and parameter binding remains entirely under SQLAlchemy control.
    The engine owns listener lifetime. Install during engine assembly, before
    concurrent use; the installation marker prevents repeated setup from adding
    duplicate records, rather than providing a concurrent registration lock.
    """
    if getattr(engine, "_foundation_sql_logging", False):
        return
    # SQLAlchemy engines allow extension attributes; this installer initializes
    # the entire observer-owned state before any event callback can use it.
    state = cast(_SQLLoggingState, engine)
    state._foundation_sql_logging = True
    # Diagnostic loss is observable without recursively calling a broken logger.
    state._foundation_sql_logging_failures = 0
    # SQLAlchemy errors quote bound values too, wherever they end up being logged.
    if not payloads_logged():
        engine.hide_parameters = True

    def before(conn, cursor, statement, parameters, context, executemany):
        """Start a monotonic timer for this execution before the driver runs."""
        # Store timing on this execution context, never on the shared engine.
        context._foundation_log_start = perf_counter()

    def entries(statement, parameters, context):
        """Normalize a single execution or executemany batch into parameter sets."""
        if context is not None and context.executemany and parameters:
            return parameters
        return [parameters or {}]

    def prepare_and_write(target, statement, parameters, context, error=None):
        """Emit one record per parameter set, sharing the execution's elapsed duration."""
        if not target.isEnabledFor(logging.ERROR if error else logging.INFO):
            return
        duration = (
            perf_counter() - getattr(context, "_foundation_log_start", perf_counter())
        ) * 1000
        fields = {
            "connection": connection_name,
            "request_id": request_id.get(),
            "duration_ms": max(0.0, duration),
        }
        statement = statement or "[CONNECTION ERROR]"
        if payloads_logged():
            bodies = [
                render_sql(statement, values, engine.dialect)
                for values in entries(statement, parameters, context)
            ]
        else:
            # Placeholders stay unbound, so a batch needs only one record.
            bodies = [single_line(" ".join(statement.splitlines()))]
        for sql in bodies:
            if error:
                target.error(
                    sql, extra={**fields, "exception_text": exception_text(error)}
                )
            else:
                target.info(sql, extra=fields)

    def write(target, statement, parameters, context, error=None):
        """Keep rendering, traceback and handler failures outside SQL execution.

        after_cursor_execute runs after the driver may already have changed data.
        Raising here could roll back a successful transaction or replace the real
        driver failure. Count diagnostic loss instead; never retry the SQL or log
        recursively through the same broken destination.
        """
        try:
            prepare_and_write(target, statement, parameters, context, error)
        except Exception:  # noqa: BLE001 — observers must preserve database outcomes.
            state._foundation_sql_logging_failures += 1

    def after(conn, cursor, statement, parameters, context, executemany):
        """Observe successful execution without altering its result or transaction."""
        write(logger, statement, parameters, context)

    def failed(context):
        """Observe the original driver failure without taking over error propagation."""
        write(
            error_logger,
            context.statement,
            context.parameters,
            context.execution_context,
            context.original_exception,
        )

    event.listen(engine, "before_cursor_execute", before)
    event.listen(engine, "after_cursor_execute", after)
    event.listen(engine, "handle_error", failed)
