"""Construct ordinary HTTP responses from explicit code/message parameters."""

from collections.abc import Mapping
from typing import Any, cast, overload

from pydantic import BaseModel
from starlette.responses import JSONResponse

from foundation.core.exceptions.fields import validate_message
from foundation.http.responses.models import (
    ErrorResponse,
    ObjectData,
    SuccessResponse,
)
from foundation.http.responses.protocol import validate_error
from foundation.http.responses.serialization import (
    encode_object_data,
    require_object_data,
)


class ApiResponse:
    """Construct the fixed envelope from plain code/message parameters.

    Success returns a model, preserving FastAPI response_model validation. Set
    success HTTP status on the route decorator. Errors take an explicit HTTP
    status, independent of the project-owned code/message constants.
    """

    @staticmethod
    @overload
    def success(
        data: None = None, *, code: int = 0, message: str = "success"
    ) -> SuccessResponse[dict[str, Any]]: ...

    @staticmethod
    @overload
    def success(
        data: ObjectData, *, code: int = 0, message: str = "success"
    ) -> SuccessResponse[ObjectData]: ...

    @staticmethod
    def success(
        data: BaseModel | dict[str, Any] | None = None,
        *,
        code: int = 0,
        message: str = "success",
    ) -> BaseModel:
        """Build a validated success model; None becomes an empty data object.

        Code must be the integer zero, and data must be an object. Validation
        failures propagate instead of producing a misleading success; values
        that cannot be encoded fail when the route serializes the response.
        The route owns the actual success HTTP status.
        """
        if type(code) is not int or code != 0:
            raise ValueError("Success code must be zero")
        validate_message(message)
        value = {} if data is None else data
        # The envelope validates the object shape; encoding happens once, when
        # the route serializes the response.
        require_object_data(value)
        # Pydantic's runtime generic factory returns only type[BaseModel] in its
        # annotation. Specialization preserves every field of the concrete payload.
        response_model = cast(
            type[SuccessResponse[BaseModel | dict[str, Any]]],
            SuccessResponse.__class_getitem__(type(value)),
        )
        return response_model(code=0, message=message, data=value)

    @staticmethod
    def error(
        code: int,
        message: str,
        *,
        status_code: int = 400,
        data: BaseModel | dict[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> JSONResponse:
        """Build an error JSON response with an independent failure HTTP status.

        None becomes empty object data. Protocol headers are preserved except
        content type/length, which are generated for this body. Callers own
        disclosure safety of messages, nested data and header values; validation
        errors propagate rather than being converted into another envelope.
        """
        validate_error(code, message, status_code)
        body = ErrorResponse(
            code=code,
            message=message,
            data=encode_object_data({} if data is None else data),
        )
        # Preserve protocol headers but derive entity headers from this JSON body.
        safe_headers = {
            key: value
            for key, value in (headers or {}).items()
            if key.lower() not in {"content-length", "content-type"}
        }
        return JSONResponse(
            body.model_dump(mode="json"), status_code=status_code, headers=safe_headers
        )
