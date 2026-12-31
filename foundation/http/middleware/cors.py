"""Build non-credentialed CORS responses for every origin or an allowlist."""

import re
from collections.abc import Collection

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import Response

# HTTP method and header names both use the HTTP token grammar.
_TOKEN = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
# Seconds a browser may reuse a preflight answer (Chromium's upper limit). The
# answer only depends on the request, and every actual request is authorized.
_PREFLIGHT_MAX_AGE_SECONDS = 7200
_ORIGIN = re.compile(
    r"[A-Za-z][A-Za-z0-9.+-]*://(?:[A-Za-z0-9._-]+|\[[A-Fa-f0-9:.]+\])(?::[0-9]+)?|null"
)


def apply_cors_headers(
    request: Headers,
    response: MutableHeaders,
    allowed_origins: Collection[str] | None = None,
) -> None:
    """Allow the request's origin: any valid one, or only listed ones.

    Without an allowlist a single serialized origin (scheme, host and port)
    is echoed, otherwise "*". With an allowlist only an exactly listed origin
    is echoed; other origins get no Access-Control-Allow-Origin, so browsers
    block the response.
    """
    origins = request.getlist("origin")
    origin = origins[0] if len(origins) == 1 else ""
    response.add_vary_header("Origin")
    if allowed_origins is None:
        response["Access-Control-Allow-Origin"] = (
            origin if _ORIGIN.fullmatch(origin) else "*"
        )
    elif origin in allowed_origins:
        response["Access-Control-Allow-Origin"] = origin
    else:
        return
    response["Access-Control-Expose-Headers"] = "X-Request-ID"


def validate_origins(origins: Collection[str]) -> frozenset[str]:
    """Allowlisted origins must be serialized origins such as https://app.example."""
    accepted = frozenset(origins)
    if not accepted or not all(
        isinstance(origin, str) and origin != "null" and _ORIGIN.fullmatch(origin)
        for origin in accepted
    ):
        raise ValueError(
            "CORS origins must be serialized origins (scheme://host[:port])"
        )
    return accepted


def cors_preflight(method: str, headers: Headers) -> Response | None:
    """Answer browser preflights without routing or requiring a bearer token."""
    requested_method = headers.get("access-control-request-method")
    if method != "OPTIONS" or "origin" not in headers or requested_method is None:
        return None
    requested_headers = [
        name.strip()
        for value in headers.getlist("access-control-request-headers")
        for name in value.split(",")
    ]
    if not _TOKEN.fullmatch(requested_method) or any(
        not _TOKEN.fullmatch(name) for name in requested_headers
    ):
        return Response(status_code=400)
    # Authorize the requested method, including extension methods, without
    # adding routes. The actual request still passes routing and authorization.
    allowed = {
        "Access-Control-Allow-Methods": requested_method,
        "Access-Control-Max-Age": str(_PREFLIGHT_MAX_AGE_SECONDS),
        "Vary": "Access-Control-Request-Method, Access-Control-Request-Headers",
    }
    if requested_headers:
        allowed["Access-Control-Allow-Headers"] = ", ".join(requested_headers)
    return Response(status_code=204, headers=allowed)
