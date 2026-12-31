"""dev:clean: remove Python bytecode caches under a project root."""

import argparse
import errno
import stat
from collections.abc import Collection
from pathlib import Path

import anyio

from foundation.entry.cli.command import Command
from foundation.entry.console import CommandError

# Never entered at any depth: dependencies, version control and runtime files.
DEFAULT_EXCLUDED_DIRS = frozenset({".venv", ".git", "runtime"})


async def clean_bytecode(
    root: Path,
    *,
    source_dirs: Collection[str],
    excluded_dirs: Collection[str] = DEFAULT_EXCLUDED_DIRS,
) -> tuple[int, int]:
    """Delete .pyc/.pyo files and emptied __pycache__ directories.

    At the root only source_dirs and the root __pycache__ are entered; below
    them every directory except excluded_dirs is visited. Symlinks are never
    followed and non-bytecode files keep their cache directory. Returns the
    deleted file and directory counts.
    """
    allowed = frozenset(source_dirs) | {"__pycache__"}
    excluded = frozenset(excluded_dirs)

    async def visit(directory: anyio.Path, *, root_only: bool) -> tuple[int, int]:
        files = directories = 0
        async for path in directory.iterdir():
            if path.name in excluded:
                continue
            try:
                mode = (await path.lstat()).st_mode
            except FileNotFoundError:
                # A reloader or another cleaner may have removed it meanwhile.
                continue
            if stat.S_ISDIR(mode):
                if root_only and path.name not in allowed:
                    continue
                child_files, child_directories = await visit(path, root_only=False)
                files += child_files
                directories += child_directories
            elif stat.S_ISREG(mode) and path.suffix in {".pyc", ".pyo"}:
                try:
                    await path.unlink()
                except FileNotFoundError:
                    continue
                files += 1
        if directory.name == "__pycache__":
            try:
                await directory.rmdir()
            except OSError as error:
                # Keep foreign content and freshly written caches; never rmtree.
                if error.errno not in {errno.ENOTEMPTY, errno.ENOENT}:
                    raise
            else:
                directories += 1
        return files, directories

    return await visit(anyio.Path(root), root_only=True)


def clean_command(
    *,
    root: Path,
    source_dirs: Collection[str],
    excluded_dirs: Collection[str] = DEFAULT_EXCLUDED_DIRS,
    name: str = "dev:clean",
) -> Command:
    """Build the command for a project root and its top-level source directories."""
    sources = frozenset(source_dirs)
    excluded = frozenset(excluded_dirs)

    async def run(args: argparse.Namespace) -> int:
        """Clean without restarting running processes; failures exit non-zero."""
        try:
            files, directories = await clean_bytecode(
                root, source_dirs=sources, excluded_dirs=excluded
            )
        except OSError as error:
            raise CommandError(f"Could not clean Python caches: {error}") from None
        print(
            f"Removed {files} bytecode files and {directories} __pycache__ directories."
        )
        return 0

    return Command(
        name,
        "Remove project Python bytecode caches",
        run,
        example=f"./cli.sh {name}",
    )
