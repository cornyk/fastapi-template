"""Liveness and readiness probes: response models, documentation and handlers.

Controller routes cannot be inherited (each host controller declares its own
endpoints and channel policy), so the host's health controller declares two
public GET routes with HEALTH_LIVE_OPENAPI / HEALTH_READY_OPENAPI and returns
live_response() and await readiness_response(...). Liveness touches no
dependency; readiness probes the runtime's connections selected by each
``<PREFIX>_<NAME>_READINESS`` setting, falling back to the host's defaults.
"""

from collections.abc import Collection
from typing import Any, Literal

from fastapi import Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from foundation.core.config.service import ServiceProvider
from foundation.core.resources.runtime import Runtime
from foundation.http.responses.api_response import ApiResponse
from foundation.http.responses.metadata import REQUEST_ID_HEADERS, REQUEST_ID_PARAMETERS
from foundation.http.responses.models import ErrorResponse, SuccessResponse
from foundation.http.routing.metadata import RouteMetadata

ProbeStatus = Literal["ok", "unavailable"]


# Liveness payload.
class HealthData(BaseModel):
    # Explicit documentation title.
    model_config = ConfigDict(json_schema_extra={"title": "Liveness data"})

    # Responding at all means alive.
    status: Literal["ok"] = Field(
        title="Status",
        description="The process responds; external dependencies are not checked.",
    )


# Readiness payload by logical service name.
class ReadinessData(BaseModel):
    # Explicit documentation title.
    model_config = ConfigDict(json_schema_extra={"title": "Readiness data"})

    # Any failed required probe makes the whole report unavailable.
    status: ProbeStatus = Field(
        title="Status",
        description="ok when every required dependency is available, "
        "otherwise unavailable.",
    )
    # Logical names and outcomes only.
    services: dict[str, ProbeStatus] = Field(
        title="Dependencies",
        description="Probe result by logical service name; named connections "
        "use service:name. No addresses or credentials.",
        examples=[{"postgresql": "ok", "redis": "ok"}],
    )


# Readiness failure keeps the same data structure.
class ReadinessErrorResponse(ErrorResponse[ReadinessData]):
    # Error envelope documented as a readiness failure.
    model_config = ConfigDict(
        json_schema_extra={
            "title": "Readiness failure response",
            "description": "Error response when a dependency is unavailable; "
            "data holds the read-only probe results.",
        },
    )

    # The probe results.
    data: ReadinessData = Field(title="Data", description="Read-only probe results.")


HealthResponse = SuccessResponse[HealthData]
ReadinessResponse = SuccessResponse[ReadinessData]

_INTERNAL_ERROR: dict[str, Any] = {
    "description": "An unexpected internal error occurred.",
    "model": ErrorResponse,
    "headers": REQUEST_ID_HEADERS,
}

HEALTH_LIVE_OPENAPI: RouteMetadata = {
    "operation_id": "health_live",
    "summary": "Liveness probe",
    "description": "Public. Checks only that the process responds; no database, "
    "cache, search or queue is contacted. The X-Request-ID response header "
    "carries the correlation ID.",
    "response_model": HealthResponse,
    "responses": {
        200: {"description": "The process responds.", "headers": REQUEST_ID_HEADERS},
        500: _INTERNAL_ERROR,
    },
    "openapi_extra": {"security": [], "parameters": REQUEST_ID_PARAMETERS},
}

HEALTH_READY_OPENAPI: RouteMetadata = {
    "operation_id": "health_ready",
    "summary": "Readiness probe",
    "description": "Public. Read-only checks of the dependencies this entry "
    "actually opened, including named connections. Returns HTTP 503 without "
    "connection details when one is unavailable.",
    "response_model": ReadinessResponse,
    "responses": {
        200: {
            "description": "Every required dependency is available.",
            "headers": REQUEST_ID_HEADERS,
        },
        503: {
            "description": "At least one required dependency is unavailable; the "
            "error code comes from the host's response policy.",
            "model": ReadinessErrorResponse,
            "headers": REQUEST_ID_HEADERS,
        },
        500: _INTERNAL_ERROR,
    },
    "openapi_extra": {"security": [], "parameters": REQUEST_ID_PARAMETERS},
}


def live_response() -> HealthResponse:
    """The liveness body; never touches a dependency."""
    return ApiResponse.success(HealthData(status="ok"))


async def readiness_response(
    request: Request,
    runtime: Runtime,
    defaults: Collection[ServiceProvider[Any, Any]],
) -> ReadinessResponse | JSONResponse:
    """Probe the selected connections and answer 200 or 503 with the report.

    defaults are the providers probed for connections without an explicit
    READINESS setting. The runtime bounds the probes and reports logical
    names only; failure reasons go to the logs. The 503 code and message come
    from the application's HTTP error resolver.
    """
    report = await runtime.readiness(defaults)
    healthy = all(status == "ok" for status in report.values())
    data = ReadinessData(status="ok" if healthy else "unavailable", services=report)
    if not healthy:
        code, message = request.app.state.http_error_resolver(503)
        return ApiResponse.error(code=code, message=message, status_code=503, data=data)
    return ApiResponse.success(data)
