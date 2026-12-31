"""Transport-independent checks for public error codes and messages."""


def validate_message(message: str) -> None:
    """Require nonblank ASCII text without changing or stripping the message.

    Non-strings raise TypeError; blank or non-ASCII values raise ValueError.
    This structural check cannot prove English wording or disclosure safety;
    callers must select a safe public message before invoking it.
    """
    if not isinstance(message, str):
        raise TypeError("Response message must be a string")
    if not message.strip():
        raise ValueError("Response message must not be blank")
    if not message.isascii():
        raise ValueError("Response messages must use ASCII English text")


def validate_error_fields(code: int, message: str) -> None:
    """Validate transport-independent error facts without selecting an HTTP status."""
    if type(code) is not int or code >= 0:
        raise ValueError("Failure code must be a negative integer")
    validate_message(message)
