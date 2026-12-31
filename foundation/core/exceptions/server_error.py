"""Transport-independent server-side failure with explicit code and message.

Named ServerError (not SystemError) so it never shadows Python's builtin.
"""

from foundation.core.exceptions.fields import validate_error_fields


class ServerError(Exception):
    """Carry safe application facts; hosts own the HTTP status, consumers own retries.

    Use registered code/message constants. Preserve diagnostics through Python's
    native traceback and ``raise ... from cause``; never place SDK details in the
    public message. Request/task correlation belongs to the execution context.
    """

    def __init__(self, code: int, message: str, *, data: object = None) -> None:
        """Validate public error facts without assigning transport or retry semantics.

        data is optional public response data (a JSON object such as a dict or
        a Pydantic model) that HTTP hosts place in the error envelope; it must
        never contain internal details. None means an empty object.
        """
        validate_error_fields(code, message)
        super().__init__(message)
        # Validated negative application code, interpreted by host policy.
        self.code = code
        # Public English message; diagnostic details stay in the exception chain.
        self.message = message
        # Public structured details for the response, or None.
        self.data = data
