"""Load process settings and initialize logging before acquiring async resources.

This synchronous startup boundary accepts configuration values, not CLI parser
objects. HTTP, CLI and Worker entry points choose their own console policy.
"""

from collections.abc import Callable
from pathlib import Path

from foundation.core.config.settings import Settings, load_settings
from foundation.core.logging.categories import entry_prefix
from foundation.core.logging.setup import configure_logging


def configure(
    env_file: str | Path | None = None,
    *,
    dev_console: bool = False,
    log_dir: str | Path,
    load: Callable[[str | Path | None], Settings] | None = None,
    log_entry: str | None = None,
) -> Settings:
    """Validate configuration and install logging without opening service clients.

    Only the selected file overrides code defaults; a host loader (default
    load_settings) may validate its extensions and required profiles in the
    same pass. Development console output
    is opt-in; APP_ENV alone never enables it. Call before async execution, or
    offload this file-reading operation when already inside an event loop.
    """
    # Reject an unknown entry before reading configuration.
    file_prefix = entry_prefix(log_entry)
    settings = (load or load_settings)(env_file)
    retention_days = {
        None: settings.log_retention_days,
        "cli": settings.log_cli_retention_days,
        "worker": settings.log_worker_retention_days,
    }[log_entry]
    configure_logging(
        settings.log_level,
        timezone=settings.app_timezone,
        retention_days=retention_days,
        file_prefix=file_prefix,
        categories=settings.log_categories,
        stdout=settings.log_stdout,
        payloads=settings.log_payloads,
        dev_console=dev_console,
        log_dir=log_dir,
    )
    return settings
