"""Describe controller endpoints for a host-owned HTTP assembly.

The decorator stores metadata on the original async function without wrapping it,
so FastAPI retains its normal signature inspection, validation and Depends cache.
Channel-specific authentication belongs to a host-defined BaseController subclass.
"""

import inspect
from collections.abc import Awaitable, Callable, Sequence
from copy import deepcopy
from dataclasses import dataclass
from typing import ClassVar, Literal, TypeVar

from fastapi.datastructures import Default
from fastapi.params import Depends

HTTPMethod = Literal["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]
Endpoint = TypeVar("Endpoint", bound=Callable[..., Awaitable[object]])


class ControllerDefinitionError(ValueError):
    """An endpoint or inherited policy cannot be registered safely."""


@dataclass(frozen=True)
class RouteDefinition:
    """Immutable declaration; mutable documentation values are copied per build."""

    # HTTP verb for this endpoint; validated before metadata is attached.
    method: HTTPMethod
    # Endpoint path appended to the concrete controller prefix.
    path: str
    # Explicit opt-out from the channel authentication dependency.
    public: bool
    # Whether the operation is published in the OpenAPI contract.
    include_in_schema: bool
    # FastAPI response validation model, including its default sentinel.
    response_model: object
    # Optional declared success HTTP status; application codes remain separate.
    status_code: int | None
    # Optional stable public operation identifier for generated clients.
    operation_id: str | None
    # Explicit public documentation summary supplied by the host.
    summary: str | None
    # Explicit public description, independent of internal function docstrings.
    description: str | None
    # Copied response schemas, headers, and documentation for this declaration.
    responses: dict[int | str, dict[str, object]] | None
    # Copied extra schema metadata; protected security cannot be overridden.
    openapi_extra: dict[str, object] | None
    # Keep callable identities intact so native request dependency caching works.
    dependencies: tuple[Depends, ...]


def get_route_definition(endpoint: object) -> RouteDefinition | None:
    """Return the declaration attached by route(), or None for an undecorated member."""
    definition = getattr(endpoint, "__controller_route__", None)
    return definition if isinstance(definition, RouteDefinition) else None


def route(
    method: HTTPMethod,
    path: str,
    *,
    public: bool = False,
    include_in_schema: bool = True,
    response_model: object = Default(None),
    status_code: int | None = None,
    operation_id: str | None = None,
    summary: str | None = None,
    description: str | None = None,
    responses: dict[int | str, dict[str, object]] | None = None,
    openapi_extra: dict[str, object] | None = None,
    dependencies: Sequence[Depends] | None = None,
) -> Callable[[Endpoint], Endpoint]:
    """Mark one async static method; endpoints are protected unless explicitly public.

    Apply @staticmethod above this decorator. No router is created at import time.
    Only supported FastAPI options are exposed, rather than accepting unchecked
    keyword arguments that could override the channel's authentication policy.
    """
    if type(public) is not bool:
        raise ControllerDefinitionError("public must be a boolean")
    if method not in {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}:
        raise ControllerDefinitionError(f"Unsupported HTTP method: {method}")
    if not path.startswith("/"):
        raise ControllerDefinitionError("Endpoint path must start with /")
    endpoint_dependencies = tuple(dependencies or ())
    if any(
        not isinstance(item, Depends) or not callable(item.dependency)
        for item in endpoint_dependencies
    ):
        raise ControllerDefinitionError("Endpoint dependencies must declare callables")
    definition = RouteDefinition(
        method,
        path,
        public,
        include_in_schema,
        response_model,
        status_code,
        operation_id,
        summary,
        description,
        deepcopy(responses),
        deepcopy(openapi_extra),
        endpoint_dependencies,
    )

    def declare(endpoint: Endpoint) -> Endpoint:
        """Attach validated metadata without wrapping the callable or changing its signature."""
        is_async = inspect.iscoroutinefunction(endpoint)
        if not is_async:
            raise ControllerDefinitionError("Controller endpoint must be async")
        if hasattr(endpoint, "__controller_route__"):
            raise ControllerDefinitionError(
                "An endpoint must have one route declaration"
            )
        vars(endpoint)["__controller_route__"] = definition
        return endpoint

    return declare


class BaseController:
    """Policy declarations only: no shared routers, requests or service instances.

    Host channel bases supply authentication. Concrete controllers provide
    documentation groups, a URL prefix and async static endpoints. Shared bases do
    not declare endpoints, avoiding accidental inheritance or overrides of routes.
    """

    # Concrete controller URL prefix; must have a leading but no trailing slash.
    prefix: ClassVar[str] = ""
    # Host dependency required by every protected endpoint in this channel.
    authentication: ClassVar[Depends | None] = None
    # Documentation groups shared by all endpoints in this controller.
    tags: ClassVar[tuple[str, ...]] = ()

    @classmethod
    def documentation_tags(cls, *, public: bool) -> tuple[str, ...]:
        """Allow channel policies to group public and protected operations separately."""
        return cls.tags
