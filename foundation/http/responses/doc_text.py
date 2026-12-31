"""English OpenAPI text published by the shared response envelopes and headers.

These strings are documentation defaults, not runtime messages. A host that
documents its API in another language passes a translation keyed by these
constants to channel_openapi (foundation.http.routing.openapi), which replaces
matching titles and descriptions in the generated document.
"""

EMPTY_DATA_TITLE = "Empty data"
EMPTY_DATA_DESCRIPTION = "The operation succeeded and returns no data."
SUCCESS_TITLE = "Success response"
SUCCESS_DESCRIPTION = "Successful responses carry code, message and object data."
SUCCESS_CODE_TITLE = "Code"
SUCCESS_CODE_DESCRIPTION = "0 means success."
SUCCESS_MESSAGE_DESCRIPTION = (
    "English success message chosen by the caller; defaults to success."
)
SUCCESS_DATA_DESCRIPTION = (
    "Object data; lists are placed in an items field, and an empty object is "
    "returned when there is no data."
)
ERROR_TITLE = "Error response"
ERROR_DESCRIPTION = (
    "Failures carry a negative error code and object data; the request "
    "correlation ID is returned only in a response header."
)
ERROR_CODE_TITLE = "Error code"
ERROR_CODE_DESCRIPTION = "Negative integer error code chosen by the caller."
ERROR_MESSAGE_DESCRIPTION = (
    "Public English error message, never internal exception details or credentials."
)
ERROR_DATA_DESCRIPTION = (
    "Error data explicitly allowed to be public; an empty object when there is none."
)
MESSAGE_TITLE = "Message"
DATA_TITLE = "Data"
REQUEST_ID_HEADER_DESCRIPTION = "Request ID correlating access, SQL and error logs."
REQUEST_ID_PARAMETER_DESCRIPTION = (
    "Optional request correlation ID of 1 to 64 ASCII letters, digits, "
    "underscores or hyphens. A missing or invalid value is replaced by a new "
    "server-generated ID; the request is not rejected."
)

# Every default above; translations may only use these keys.
FOUNDATION_DOC_TEXT = frozenset(
    {
        EMPTY_DATA_TITLE,
        EMPTY_DATA_DESCRIPTION,
        SUCCESS_TITLE,
        SUCCESS_DESCRIPTION,
        SUCCESS_CODE_TITLE,
        SUCCESS_CODE_DESCRIPTION,
        SUCCESS_MESSAGE_DESCRIPTION,
        SUCCESS_DATA_DESCRIPTION,
        ERROR_TITLE,
        ERROR_DESCRIPTION,
        ERROR_CODE_TITLE,
        ERROR_CODE_DESCRIPTION,
        ERROR_MESSAGE_DESCRIPTION,
        ERROR_DATA_DESCRIPTION,
        MESSAGE_TITLE,
        DATA_TITLE,
        REQUEST_ID_HEADER_DESCRIPTION,
        REQUEST_ID_PARAMETER_DESCRIPTION,
    }
)
