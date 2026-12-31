"""Daily log retention: delete expired files of known categories only."""

import os
import re
import stat
from collections.abc import Callable, Collection
from datetime import datetime
from pathlib import Path

# Daily file layout written by the background writer: <category>_<YYYYmmdd>.log.
_DAILY_FILE = re.compile(r"(.+)_([0-9]{8})\.log")


def remove_expired_logs(
    directory: Path,
    *,
    categories: Collection[str],
    cutoff_ordinal: int,
    on_error: Callable[[OSError], None],
) -> None:
    """Unlink regular files of known categories dated before the cutoff ordinal.

    The scan never recurses, follows links or touches unknown files. Files
    already removed by another process are ignored; other filesystem errors go
    to on_error and the scan continues, so a later run can retry.
    """
    try:
        with os.scandir(directory) as entries:
            for entry in entries:
                match = _DAILY_FILE.fullmatch(entry.name)
                if match is None or match[1] not in categories:
                    continue
                try:
                    date = datetime.strptime(match[2], "%Y%m%d").date()
                except ValueError:
                    continue
                if date.toordinal() >= cutoff_ordinal:
                    continue
                try:
                    if stat.S_ISREG(entry.stat(follow_symlinks=False).st_mode):
                        (directory / entry.name).unlink()
                except FileNotFoundError:
                    pass
                except OSError as error:
                    on_error(error)
    except OSError as error:
        on_error(error)
