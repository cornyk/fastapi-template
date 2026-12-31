"""Document request correlation headers without enforcing runtime validation.

Routes reuse these English OpenAPI descriptions (translatable through
channel_openapi); request middleware owns ID validation/generation. Correlation IDs are diagnostic labels, not credentials.
"""

from foundation.http.responses.doc_text import (
    REQUEST_ID_HEADER_DESCRIPTION,
    REQUEST_ID_PARAMETER_DESCRIPTION,
)

# Reusable response-header documentation; runtime echo/generation is middleware-owned.
REQUEST_ID_HEADERS = {
    "X-Request-ID": {
        "description": REQUEST_ID_HEADER_DESCRIPTION,
        "schema": {"type": "string"},
    },
}
# Optional client correlation input; invalid values are replaced rather than rejected.
REQUEST_ID_PARAMETERS = [
    {
        "name": "X-Request-ID",
        "in": "header",
        "required": False,
        "description": REQUEST_ID_PARAMETER_DESCRIPTION,
        "schema": {"type": "string"},
        "example": "health-probe-001",
    }
]
