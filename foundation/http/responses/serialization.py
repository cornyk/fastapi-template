"""Encode object payloads without choosing response status or application messages."""

from typing import Any

from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel


def require_object_data(value: Any) -> None:
    """Reject payloads that cannot be a JSON object, without encoding them.

    Scalars/arrays and root models raise TypeError; non-string keys in an input
    dict raise ValueError. Successful responses are encoded once by the route's
    response model, so this only checks the shape; values that cannot be
    encoded fail there.
    """
    if not isinstance(value, (BaseModel, dict)):
        raise TypeError("Response data must be an object")
    if isinstance(value, dict):
        if any(not isinstance(key, str) for key in value):
            raise ValueError("Response data keys must be strings")
    elif type(value).__pydantic_root_model__ or _has_model_serializer(type(value)):
        # The class alone does not tell what these serialize to; look at the result.
        encode_object_data(value)


def _has_model_serializer(model: type[BaseModel]) -> bool:
    """Whether a @model_serializer may replace the object with another shape."""
    return bool(model.__pydantic_decorators__.model_serializers)


def encode_object_data(value: Any) -> dict[str, Any]:
    """Convert a model or string-keyed dict to a JSON-compatible object.

    Scalars/arrays and models that serialize to non-objects raise TypeError;
    non-string keys in an input dict raise ValueError. Nested encoding uses
    FastAPI's encoder and its errors propagate. This does not redact fields or
    decide which database/application values are appropriate for public output.
    """
    if not isinstance(value, (BaseModel, dict)):
        raise TypeError("Response data must be an object")
    if isinstance(value, dict) and any(not isinstance(key, str) for key in value):
        raise ValueError("Response data keys must be strings")
    encoded = jsonable_encoder(value)
    if not isinstance(encoded, dict):
        raise TypeError("Response data must serialize to an object")
    return encoded
