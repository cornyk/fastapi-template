"""The ``Idempotency-Key`` request header as a FastAPI dependency.

Routes that create resources or move money take the key with
``key: str = Depends(idempotency_key_header())`` and pass it to the service,
which stores it with foundation.core.idempotency rules. Format errors are
ordinary request validation failures (422), and the header appears in the
generated OpenAPI document.
"""

from collections.abc import Awaitable, Callable
from typing import Annotated

from fastapi import Header

from foundation.core.idempotency import IDEMPOTENCY_KEY_PATTERN

# Shown in OpenAPI; clients reuse one key when retrying the same request.
_DESCRIPTION = (
    "Client-generated key (8-128 of A-Z a-z 0-9 _ -) that identifies one "
    "logical request; resend the same key when retrying it."
)


def idempotency_key_header(
    *, required: bool = True
) -> Callable[..., Awaitable[str | None]]:
    """Declare the header; optional keys yield None when the header is absent."""
    # Pydantic patterns are searched, not fully matched; anchor both ends.
    pattern = f"^{IDEMPOTENCY_KEY_PATTERN.pattern}$"
    if required:

        async def required_key(
            idempotency_key: Annotated[
                str,
                Header(
                    alias="Idempotency-Key", pattern=pattern, description=_DESCRIPTION
                ),
            ],
        ) -> str | None:
            """Return the validated key."""
            return idempotency_key

        return required_key

    async def optional_key(
        idempotency_key: Annotated[
            str | None,
            Header(alias="Idempotency-Key", pattern=pattern, description=_DESCRIPTION),
        ] = None,
    ) -> str | None:
        """Return the validated key, or None when the client sent none."""
        return idempotency_key

    return optional_key
