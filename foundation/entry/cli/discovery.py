"""Discover declared commands under an explicitly supplied application package."""

import importlib
import pkgutil
from collections.abc import Sequence
from types import ModuleType

from foundation.entry.cli.command import Command


class CommandDiscoveryError(ValueError):
    """A safe command loading error, without raw module exception details."""


def discover_commands(package: ModuleType) -> dict[str, Command]:
    """Collect declarations beneath a trusted, explicitly supplied package.

    Visit non-private packages and *_command modules in sorted order, accepting
    only handlers defined in the visited module. Duplicate names or import errors
    abort discovery; silently skipping broken commands would conceal deployment
    faults. Discovery imports definitions but never invokes command handlers.
    """
    commands: dict[str, Command] = {}

    def visit(module: ModuleType) -> None:
        """Collect locally owned declarations and recurse into eligible child modules."""
        for value in vars(module).values():
            if (
                not isinstance(value, Command)
                or value.handler.__module__ != module.__name__
            ):
                continue
            if value.name in commands:
                raise CommandDiscoveryError(f"Duplicate command name: {value.name}")
            commands[value.name] = value
        paths = getattr(module, "__path__", None)
        if paths is None:
            return
        children = pkgutil.iter_modules(paths, prefix=module.__name__ + ".")
        for child in sorted(children, key=lambda entry: entry.name):
            name = child.name.rsplit(".", 1)[-1]
            if name.startswith("_"):
                continue
            if not child.ispkg and not name.endswith("_command"):
                continue
            try:
                imported = importlib.import_module(child.name)
            except Exception as error:
                # Import failures are reported at this boundary without exposing their values.
                raise CommandDiscoveryError(
                    f"Cannot load command module: {child.name}"
                ) from error
            visit(imported)

    visit(package)
    return dict(sorted(commands.items()))


def collect_commands(
    package: ModuleType, builtin_commands: Sequence[Command] = ()
) -> dict[str, Command]:
    """Discovered commands plus the host's built-ins, sorted by name.

    Built-ins come from foundation factories (foundation.entry.cli.builtin)
    configured by the host; a name used twice is a CommandDiscoveryError.
    """
    commands = discover_commands(package)
    for definition in builtin_commands:
        if not isinstance(definition, Command):
            raise CommandDiscoveryError("Built-in commands must be Command objects")
        if definition.name in commands:
            raise CommandDiscoveryError(f"Duplicate command name: {definition.name}")
        commands[definition.name] = definition
    return dict(sorted(commands.items()))
