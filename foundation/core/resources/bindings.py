"""Entry-neutral binding points every host overrides for its own scope.

Service-specific dependency declarations (get_db, get_redis, ...) live with
their providers; this module knows no infrastructure service. No sessions,
clients or dependency instances are held in a global registry.
"""

from fastapi import Depends

from foundation.core.config.service import PROFILE_NAME_PATTERN
from foundation.core.config.settings import Settings
from foundation.core.resources.runtime import Runtime


async def get_runtime() -> Runtime:
    """Host binding point; each entry supplies its own owned runtime override."""
    raise RuntimeError("Runtime dependency is not bound by the application")


async def get_settings() -> Settings:
    """Host binding point for the validated settings of the current entry."""
    raise RuntimeError("Settings dependency is not bound by the application")


def validate_profile_name(name: object) -> None:
    """Reject a malformed profile name when a dependency is declared."""
    if not isinstance(name, str) or not PROFILE_NAME_PATTERN.fullmatch(name):
        raise ValueError("Connection name must be a lowercase identifier")


async def get_app_env(settings: Settings = Depends(get_settings)) -> str:
    """Borrow APP_ENV from the bound settings for environment-gated behaviour."""
    return settings.app_env
