"""Discover resident task classes from an explicitly trusted application package."""

import importlib
import inspect
import math
import pkgutil
import re
from collections.abc import Sequence
from types import ModuleType

from foundation.entry.worker.base_worker import BaseWorker


class WorkerDiscoveryError(ValueError):
    """A safe worker declaration or import failure."""


def discover_workers(package: ModuleType) -> dict[str, type[BaseWorker]]:
    """Load *_worker modules in stable order without instantiating task classes.

    Definitions must be local, concrete BaseWorker subclasses named *Worker.
    Imported classes do not register twice. Broken imports, invalid declarations
    and duplicates reject discovery instead of silently hiding deployed tasks.
    """
    workers: dict[str, type[BaseWorker]] = {}

    def visit(module: ModuleType) -> None:
        """Validate local concrete declarations before traversing eligible children."""
        for value in vars(module).values():
            if (
                not inspect.isclass(value)
                or not issubclass(value, BaseWorker)
                or value is BaseWorker
                or value.__module__ != module.__name__
                or inspect.isabstract(value)
            ):
                continue
            name = getattr(value, "name", "")
            description = getattr(value, "description", "")
            interval = value.interval_seconds
            try:
                interval_valid = (
                    type(interval) in (int, float)
                    and math.isfinite(interval)
                    and interval >= 0
                )
            except OverflowError:
                interval_valid = False
            if (
                not isinstance(name, str)
                or not re.fullmatch(r"[a-z][a-z0-9_]*", name)
                or name == "list"
                or not value.__name__.endswith("Worker")
                or not isinstance(description, str)
                or not description.strip()
                or not description.isascii()
                or not inspect.iscoroutinefunction(value.run_once)
                or not interval_valid
                or type(value.concurrency) is not int
                or value.concurrency < 1
            ):
                raise WorkerDiscoveryError(
                    f"Invalid worker declaration: {module.__name__}"
                )
            if name in workers:
                raise WorkerDiscoveryError(f"Duplicate worker name: {name}")
            workers[name] = value
        paths = getattr(module, "__path__", None)
        if paths is None:
            return
        for child in sorted(pkgutil.iter_modules(paths, module.__name__ + ".")):
            name = child.name.rsplit(".", 1)[-1]
            if name.startswith("_") or (
                not child.ispkg and not name.endswith("_worker")
            ):
                continue
            try:
                imported = importlib.import_module(child.name)
            except Exception as error:
                raise WorkerDiscoveryError(
                    f"Cannot load worker module: {child.name}"
                ) from error
            visit(imported)

    visit(package)
    return dict(sorted(workers.items()))


def collect_workers(
    package: ModuleType, builtin_workers: Sequence[type[BaseWorker]] = ()
) -> dict[str, type[BaseWorker]]:
    """Discovered workers plus foundation-built ones (such as the scheduler).

    A name used twice is a WorkerDiscoveryError, like duplicate discoveries.
    """
    workers = discover_workers(package)
    for definition in builtin_workers:
        name = getattr(definition, "name", "")
        if not (
            inspect.isclass(definition)
            and issubclass(definition, BaseWorker)
            and isinstance(name, str)
            and re.fullmatch(r"[a-z][a-z0-9_]*", name)
            and name != "list"
        ):
            raise WorkerDiscoveryError("Invalid built-in worker declaration")
        if name in workers:
            raise WorkerDiscoveryError(f"Duplicate worker name: {name}")
        workers[name] = definition
    return dict(sorted(workers.items()))
