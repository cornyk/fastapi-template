"""API process entry: mode selection, process control and server startup.

The host supplies paths, configuration loading, failure reporting and how its
application is built; this module owns the generic dev/start/stop/restart/status
flow and the Uvicorn (development) and Gunicorn (production) server wiring.
Importing it loads no configuration, application or optional server package.
"""

import argparse
import os
from collections.abc import Callable, Mapping, Sequence
from contextlib import ExitStack
from pathlib import Path
from typing import Any, Protocol

from foundation.core.config.settings import Settings
from foundation.core.exceptions.exception_handler import BaseExceptionHandler
from foundation.core.logging.setup import configure_logging, server_logging
from foundation.entry.console import (
    add_environment_argument,
    guarded,
    report_process_status,
)
from foundation.entry.process import APIProcess, ProcessError

# Upper bound for the automatic worker count; explicit API_WORKERS may differ.
_AUTO_WORKER_LIMIT = 4
# Seconds an idle keep-alive connection stays open. Longer than the 60 seconds a
# reverse proxy such as nginx keeps idle upstream connections by default, so the
# proxy closes first and never reuses a connection this server is closing.
_KEEPALIVE_SECONDS = 75


class ConfigureSettings(Protocol):
    """Validate the selected file and initialize logging for one API mode."""

    def __call__(self, env_file: str | Path, *, dev_console: bool) -> Settings: ...


class RunDevelopment(Protocol):
    """Run the reloading server; each replacement child reloads env_file."""

    def __call__(self, settings: Settings, *, env_file: str | Path) -> None: ...


# Run the production server in the foreground with already validated settings.
RunProduction = Callable[[Settings], None]


def api_worker_count(settings: Settings) -> int:
    """Use an I/O-worker baseline bounded by the machine and downstream pools."""
    if settings.api_workers:
        return settings.api_workers
    try:
        available = len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        available = os.cpu_count() or 1
    return max(1, min(available, _AUTO_WORKER_LIMIT))


def serve_development(
    settings: Settings,
    *,
    app_factory: str,
    env_file: str | Path,
    reload_dir: Path,
    reload_excludes: Sequence[str],
    log_dir: str | Path,
    factory_kwargs: Mapping[str, str] | None = None,
) -> None:
    """Run hot reload with an explicit config path carried to each replacement child.

    app_factory is an importable "module:function" accepting env_file plus any
    factory_kwargs (strings); excluded names are skipped only when they exist
    under reload_dir.
    """
    from foundation.entry.server.reload import run_reloading_factory  # noqa: PLC0415 - optional dev server.

    run_reloading_factory(
        app_factory,
        factory_kwargs={
            **(factory_kwargs or {}),
            "env_file": str(Path(env_file).resolve()),
        },
        reload_dirs=[str(reload_dir)],
        reload_excludes=[
            str(reload_dir / name)
            for name in reload_excludes
            if (reload_dir / name).is_dir()
        ],
        host=settings.api_host,
        port=settings.api_port,
        log_level=settings.log_level.lower(),
        access_log=False,
        log_config=server_logging(
            settings.log_level,
            dev_console=True,
            timezone=settings.app_timezone,
            retention_days=settings.log_retention_days,
            categories=settings.log_categories,
            stdout=settings.log_stdout,
            log_dir=log_dir,
        ),
        timeout_graceful_shutdown=settings.api_graceful_timeout_seconds,
        # Always explicit so only the selected configuration decides which peers
        # may set the client address through X-Forwarded-For.
        proxy_headers=True,
        forwarded_allow_ips=list(settings.api_forwarded_allow_ips),
    )


def serve_production(
    settings: Settings,
    *,
    load_app: Callable[[Settings], Any],
    report_startup_failure: Callable[[Exception], None],
    log_dir: str | Path,
) -> None:
    """Run Gunicorn with Uvicorn workers; each worker binds logging, then loads the app.

    load_app runs inside every worker after its logging destination is set, so
    import failures are captured. Failures are reported through the host policy
    and the worker is still rejected with a stable message.
    """
    from gunicorn.app.base import BaseApplication  # noqa: PLC0415 - production server only.

    class Application(BaseApplication):
        def load_config(self) -> None:
            self.cfg.set("bind", f"{settings.api_host}:{settings.api_port}")
            self.cfg.set("workers", api_worker_count(settings))
            self.cfg.set("worker_class", "uvicorn_worker.UvicornWorker")
            self.cfg.set("loglevel", settings.log_level.lower())
            # The shared dictConfig owns daily files; avoid Gunicorn opening a fixed file first.
            self.cfg.set("errorlog", None)
            self.cfg.set("capture_output", False)
            self.cfg.set(
                "logconfig_dict",
                server_logging(
                    settings.log_level,
                    timezone=settings.app_timezone,
                    retention_days=settings.log_retention_days,
                    categories=settings.log_categories,
                    stdout=settings.log_stdout,
                    log_dir=log_dir,
                ),
            )
            self.cfg.set("graceful_timeout", settings.api_graceful_timeout_seconds)
            self.cfg.set("keepalive", _KEEPALIVE_SECONDS)
            # Gunicorn's default reads FORWARDED_ALLOW_IPS from the process
            # environment; set it from the selected configuration instead. The
            # Uvicorn worker applies X-Forwarded-For only from these peers.
            self.cfg.set(
                "forwarded_allow_ips", ",".join(settings.api_forwarded_allow_ips)
            )
            # Process control goes through ManagedProcess (api.py stop/status), not
            # gunicornc. Gunicorn's default control socket lives under $HOME, which
            # the container user lacks and which same-user instances would share.
            self.cfg.set("control_socket_disable", True)

        def load(self) -> Any:
            try:
                # Gunicorn may inherit application handlers from its parent.
                # Bind this worker's destination before importing any app code.
                configure_logging(
                    settings.log_level,
                    timezone=settings.app_timezone,
                    retention_days=settings.log_retention_days,
                    categories=settings.log_categories,
                    stdout=settings.log_stdout,
                    payloads=settings.log_payloads,
                    log_dir=log_dir,
                )
                return load_app(settings)
            except Exception as error:  # noqa: BLE001 — worker boot must use the host reporting policy.
                report_startup_failure(error)
                # Gunicorn must still reject this worker. Its server log receives
                # a stable boundary message; original diagnostics were reported above.
                raise RuntimeError(
                    "Application startup failed; inspect error logs"
                ) from None

    Application().run()


def run_api(
    argv: list[str] | None,
    *,
    env_file: str | Path,
    runtime_dir: str | Path,
    log_dir: str | Path,
    configure: ConfigureSettings,
    exception_handler_factory: Callable[[bool], BaseExceptionHandler],
    run_development: RunDevelopment,
    run_production: RunProduction,
) -> int:
    """Parse the API mode and run it under the host's reporting policy.

    status only reads ownership. stop needs no configuration. restart reuses the
    running owner's env file and mode, validates the full configuration before
    stopping it, and never overlaps two owners. The handler factory receives
    whether development console output is enabled.
    """
    parser = argparse.ArgumentParser(description="Backend API")
    add_environment_argument(parser, env_file=env_file)
    parser.add_argument("mode", choices=("dev", "start", "stop", "restart", "status"))
    args = parser.parse_args(argv)

    if args.mode == "status":
        process = APIProcess(runtime_dir)
        return report_process_status(process.label, process.status())

    exception_handler = exception_handler_factory(args.mode == "dev")
    selected_env: str | Path = args.env_file

    def execute() -> int:
        process = APIProcess(runtime_dir)
        try:
            with ExitStack() as lifetime:
                with process.control():
                    if args.mode == "stop":
                        print("Waiting for API to stop gracefully...", flush=True)
                        state = process.stop()
                        print(
                            "API stopped." if state else "API is not running.",
                            flush=True,
                        )
                        return 0
                    mode = args.mode
                    owner_env = selected_env
                    if mode == "restart":
                        if not process.state_path.exists():
                            raise ProcessError("API is not running; use dev or start.")
                        # Validate bounded regular-file metadata before using its
                        # environment path or preparing to stop a running server.
                        state = process.read_state()
                        owner_env = state["env_file"]
                        mode = state["mode"]
                        # Validate current configuration before stopping the service.
                        print("Validating configuration before restart...", flush=True)
                        settings = configure(owner_env, dev_console=mode == "dev")
                        print("Waiting for API to stop gracefully...", flush=True)
                        if process.stop() is None:
                            raise ProcessError("API is not running; use dev or start.")
                        print(
                            "Previous API stopped; starting replacement...", flush=True
                        )
                    else:
                        settings = configure(owner_env, dev_console=mode == "dev")
                    lifetime.enter_context(
                        process.running(
                            mode,
                            owner_env,
                            settings.api_graceful_timeout_seconds,
                        )
                    )
                print(
                    f"Starting API: mode={mode}, pid={os.getpid()}, "
                    f"listen={settings.api_host}:{settings.api_port}",
                    flush=True,
                )
                print(f"Logs: {log_dir}", flush=True)
                print(
                    "Waiting for server startup; use Ctrl+C to stop gracefully.",
                    flush=True,
                )
                if mode == "dev":
                    run_development(settings, env_file=owner_env)
                else:
                    run_production(settings)
                print("API process exited.", flush=True)
        except ProcessError as error:
            exception_handler.handle_report(error, boundary="api", business=True)
            print(str(error), flush=True)
            return 1
        return 0

    return guarded(
        execute,
        exception_handler=exception_handler,
        boundary="api",
    )
