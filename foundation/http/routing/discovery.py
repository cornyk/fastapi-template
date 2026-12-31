"""Discover host controllers by convention and register them as native routers.

Convention: every ``<name>_controller.py`` in the host's controllers package, or
in any subpackage, defines exactly one BaseController subclass named after the
file. Other files and names starting with an underscore are not imported.
The host passes its trusted package; nothing is registered globally.
"""

import importlib
import pkgutil
import re
from collections.abc import Iterator
from copy import deepcopy
from types import ModuleType

from fastapi import APIRouter
from fastapi.params import Depends
from fastapi.routing import APIRoute

from foundation.core.resources.injection import BoundAPIRoute
from foundation.http.routing.controller import (
    BaseController,
    ControllerDefinitionError,
    get_route_definition,
)


def build_controller_routers(controller: type[BaseController]) -> tuple[APIRouter, ...]:
    """Build separate public and protected routers, keeping auth dependencies and docs."""
    if not controller.prefix.startswith("/") or (
        controller.prefix != "/" and controller.prefix.endswith("/")
    ):
        raise ControllerDefinitionError(
            "Controller prefix must start with / and not end with /"
        )
    # Reject inherited endpoints so a subclass cannot change a channel's auth policy.
    for parent in controller.__mro__[1:]:
        for member in vars(parent).values():
            function = (
                member.__func__
                if isinstance(member, (staticmethod, classmethod))
                else member
            )
            if get_route_definition(function) is not None:
                raise ControllerDefinitionError(
                    "Controller routes must not be inherited"
                )

    groups: dict[bool, APIRouter] = {}
    for name, member in vars(controller).items():
        function = (
            member.__func__
            if isinstance(member, (staticmethod, classmethod))
            else member
        )
        definition = get_route_definition(function)
        if definition is None:
            continue
        if not isinstance(member, staticmethod):
            raise ControllerDefinitionError(
                f"Endpoint must be a staticmethod: {controller.__name__}.{name}"
            )
        authentication = controller.authentication
        if not definition.public and (
            not isinstance(authentication, Depends)
            or not callable(authentication.dependency)
        ):
            raise ControllerDefinitionError(
                f"Protected endpoint requires authentication: {controller.__name__}.{name}"
            )
        extra = deepcopy(definition.openapi_extra) or {}
        if definition.public:
            # A public endpoint may keep an empty security requirement, so an optional
            # auth dependency documents "anonymous or authenticated".
            security = extra.get("security", [])
            if security not in ([], [{}]):
                raise ControllerDefinitionError(
                    "Public security metadata must preserve anonymous access"
                )
            extra["security"] = security
        elif "security" in extra:
            raise ControllerDefinitionError(
                "Protected security metadata must come from authentication dependencies"
            )
        if definition.public not in groups:
            groups[definition.public] = APIRouter(
                prefix=controller.prefix.rstrip("/"),
                tags=list(controller.documentation_tags(public=definition.public)),
                dependencies=[authentication]
                if authentication is not None and not definition.public
                else [],
                # Bind each route's dependency graph once instead of per request.
                route_class=BoundAPIRoute,
            )
        groups[definition.public].add_api_route(
            definition.path,
            function,
            methods=[definition.method],
            response_model=definition.response_model,
            status_code=definition.status_code,
            include_in_schema=definition.include_in_schema,
            operation_id=definition.operation_id,
            summary=definition.summary,
            description=definition.description,
            responses=deepcopy(definition.responses),
            openapi_extra=extra or None,
            dependencies=list(definition.dependencies),
        )
    if not groups:
        raise ControllerDefinitionError(
            f"Controller must declare at least one endpoint: {controller.__name__}"
        )
    return tuple(groups[public] for public in (True, False) if public in groups)


class RouteDiscoveryError(ValueError):
    """A controller failed to load, validate or assemble into routes."""


def _load_module(name: str) -> ModuleType:
    """Import a trusted module, keeping the original error as the cause."""
    try:
        return importlib.import_module(name)
    except Exception as error:
        raise RouteDiscoveryError(f"Cannot load controller module: {name}") from error


def _children(package: ModuleType) -> list[pkgutil.ModuleInfo]:
    """List direct children in name order without importing them."""
    return sorted(
        pkgutil.iter_modules(package.__path__, prefix=package.__name__ + "."),
        key=lambda entry: entry.name,
    )


def _controller_modules(package: ModuleType) -> Iterator[ModuleType]:
    """Yield controller modules of a package and its subpackages, skipping private names."""
    for entry in _children(package):
        name = entry.name.rsplit(".", 1)[-1]
        if name.startswith("_"):
            continue
        if entry.ispkg:
            yield from _controller_modules(_load_module(entry.name))
        elif name.endswith("_controller"):
            yield _load_module(entry.name)


def discover_routers(
    package: ModuleType, *, exclude: tuple[type[BaseController], ...] = ()
) -> tuple[APIRouter, ...]:
    """Build fresh routers per application, enforcing unique names, routes and operation IDs."""
    routers: list[APIRouter] = []
    routes: set[tuple[str, str]] = set()
    operations: set[str] = set()
    for module in _controller_modules(package):
        controllers = [
            value
            for value in vars(module).values()
            if isinstance(value, type)
            and issubclass(value, BaseController)
            and value.__module__ == module.__name__
        ]
        if len(controllers) != 1:
            raise RouteDiscoveryError(
                f"Module must define exactly one BaseController subclass: {module.__name__}"
            )
        controller = controllers[0]
        if controller in exclude:
            continue
        expected_name = "".join(
            part.capitalize() for part in module.__name__.rsplit(".", 1)[-1].split("_")
        )
        if controller.__name__ != expected_name:
            raise RouteDiscoveryError(
                f"Controller class must be named {expected_name}: {module.__name__}"
            )
        owner = f"{module.__name__}.{controller.__name__}"
        try:
            groups = build_controller_routers(controller)
        except ControllerDefinitionError as error:
            raise RouteDiscoveryError(
                f"Invalid controller declaration: {owner}"
            ) from error
        for router in groups:
            for route in router.routes:
                # Assembly accepts native HTTP routes only.
                if not isinstance(route, APIRoute):
                    raise RouteDiscoveryError(f"Unexpected non-HTTP route: {owner}")
                # Normalize parameter names so equivalent paths cannot register twice.
                path = re.sub(r"\{[^}]+\}", "{}", route.path_format)
                # The native APIRoute has already resolved its methods.
                assert route.methods is not None
                for method in sorted(route.methods):
                    key = (path, method)
                    if key in routes:
                        raise RouteDiscoveryError(
                            f"Duplicate route {method} {route.path}: {owner}"
                        )
                    routes.add(key)
                    if route.include_in_schema:
                        operation = route.operation_id or route.unique_id
                        if operation in operations:
                            raise RouteDiscoveryError(
                                f"Duplicate operationId {operation}: {owner}"
                            )
                        operations.add(operation)
            routers.append(router)
    return tuple(routers)
