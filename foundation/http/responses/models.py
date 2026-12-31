"""Typed response envelopes and public field constraints."""

from typing import Any, Generic, Literal, TypeVar

from pydantic import BaseModel, ConfigDict, Field, field_validator
from typing_extensions import TypeVar as TypeVarWithDefault

from foundation.core.exceptions.fields import validate_message
from foundation.http.responses import doc_text
from foundation.http.responses.serialization import require_object_data

ObjectData = TypeVar("ObjectData", bound=BaseModel | dict[str, Any])


# Empty success payload shared by endpoints with no response fields.
class EmptyResponseData(BaseModel):
    # Reject extra fields and document the empty object explicitly.
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "title": doc_text.EMPTY_DATA_TITLE,
            "description": doc_text.EMPTY_DATA_DESCRIPTION,
        },
    )


class SuccessResponse(BaseModel, Generic[ObjectData]):
    """Use SuccessResponse[Payload] on routes to retain typed payload validation.

    This envelope requires object data and code zero but does not choose the
    HTTP status. Explicit schema metadata below keeps these internal notes out
    of the public OpenAPI description.
    """

    # Reject undeclared fields, freeze the envelope, and publish explicit schema text.
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        json_schema_serialization_defaults_required=True,
        json_schema_extra={
            "title": doc_text.SUCCESS_TITLE,
            "description": doc_text.SUCCESS_DESCRIPTION,
        },
    )

    # The protocol success code is always zero, independent of HTTP status.
    code: Literal[0] = Field(
        default=0,
        title=doc_text.SUCCESS_CODE_TITLE,
        description=doc_text.SUCCESS_CODE_DESCRIPTION,
    )
    # Public English message, validated without silently rewriting caller text.
    message: str = Field(
        default="success",
        min_length=1,
        title=doc_text.MESSAGE_TITLE,
        description=doc_text.SUCCESS_MESSAGE_DESCRIPTION,
    )
    # Typed object payload; list results must be wrapped inside an object field.
    data: ObjectData = Field(
        title=doc_text.DATA_TITLE,
        description=doc_text.SUCCESS_DATA_DESCRIPTION,
    )

    @field_validator("message")
    @classmethod
    def public_message(cls, value: str) -> str:
        """Validate public text without rewriting the caller-selected message."""
        validate_message(value)
        return value

    @field_validator("data")
    @classmethod
    def object_only(cls, value: ObjectData) -> ObjectData:
        """Require a JSON object shape while retaining the original typed value."""
        require_object_data(value)
        return value


ErrorData = TypeVarWithDefault(
    "ErrorData", bound=BaseModel | dict[str, Any], default=dict[str, Any]
)


class ErrorResponse(BaseModel, Generic[ErrorData]):
    """All failures carry a negative code and object data; correlation is header-only."""

    # Reject undeclared fields, freeze the envelope, and publish explicit schema text.
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        json_schema_serialization_defaults_required=True,
        json_schema_extra={
            "title": doc_text.ERROR_TITLE,
            "description": doc_text.ERROR_DESCRIPTION,
        },
    )

    # Negative application failure code; strict typing excludes boolean inputs.
    code: int = Field(
        strict=True,
        lt=0,
        title=doc_text.ERROR_CODE_TITLE,
        description=doc_text.ERROR_CODE_DESCRIPTION,
    )
    # Public English message, validated without silently rewriting caller text.
    message: str = Field(
        min_length=1,
        title=doc_text.MESSAGE_TITLE,
        description=doc_text.ERROR_MESSAGE_DESCRIPTION,
    )
    # Explicit public error details; omitted data becomes an empty object.
    data: ErrorData | dict[str, Any] = Field(
        default_factory=dict,
        title=doc_text.DATA_TITLE,
        description=doc_text.ERROR_DATA_DESCRIPTION,
    )

    @field_validator("message")
    @classmethod
    def public_message(cls, value: str) -> str:
        """Reject blank/non-ASCII text; callers still own disclosure safety."""
        validate_message(value)
        return value
