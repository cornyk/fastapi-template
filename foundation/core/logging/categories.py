"""Log category names: the framework set and validated host registrations.

A category is both a logger name and a daily file prefix, so names are closed
and restricted to safe identifiers.
"""

import re
from collections.abc import Iterable

# Framework categories. Hosts may add their own through validated registration;
# a closed per-writer set keeps caller-selected names from becoming arbitrary paths.
# send_request/send_request_err belong to foundation.http.outbound.
BASE_CATEGORIES = frozenset(
    {
        "app",
        "access",
        "sql",
        "sql_err",
        "redis",
        "redis_err",
        "send_request",
        "send_request_err",
        "error",
        "server",
    }
)
# Host category names: lowercase identifiers that are safe as file-name prefixes.
_CATEGORY_NAME = re.compile(r"[a-z][a-z0-9_]{0,63}")
# Non-HTTP entry points write "<entry>_<category>_<date>.log" in the shared log
# directory; the API keeps unprefixed names. Host categories cannot start with
# these prefixes, so one entry's files are never mistaken for another's.
LOG_ENTRIES = ("cli", "worker")


def entry_prefix(entry: str | None) -> str:
    """File-name prefix for an entry point; None is the unprefixed API."""
    if entry is None:
        return ""
    if entry not in LOG_ENTRIES:
        raise ValueError("Unknown log entry")
    return entry + "_"


def validate_categories(categories: Iterable[str]) -> frozenset[str]:
    """Return host categories after rejecting unsafe or reserved names."""
    result = frozenset(categories)
    for name in result:
        if not isinstance(name, str) or not _CATEGORY_NAME.fullmatch(name):
            raise ValueError("Invalid log category name")
        if name in BASE_CATEGORIES:
            raise ValueError("Log category is reserved by the framework")
        if name.startswith(tuple(entry + "_" for entry in LOG_ENTRIES)):
            raise ValueError("Log category must not start with an entry prefix")
    return result
