"""Statically typed documentation fields accepted by controller route declarations."""

from typing import TypedDict


class RouteMetadata(TypedDict):
    """Document an endpoint without changing its authentication or execution policy."""

    operation_id: str
    summary: str
    description: str
    response_model: object
    responses: dict[int | str, dict[str, object]]
    openapi_extra: dict[str, object]
