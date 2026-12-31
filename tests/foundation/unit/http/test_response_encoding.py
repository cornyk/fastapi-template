"""Success payloads are shape-checked at once and encoded only by the route."""

import unittest
from typing import Any
from unittest.mock import patch

import httpx
from fastapi import FastAPI
from pydantic import BaseModel, RootModel, model_serializer

from foundation.http.responses.api_response import ApiResponse
from foundation.http.responses.models import SuccessResponse


class Item(BaseModel):
    name: str


class Names(RootModel[list[str]]):
    pass


class Labels(RootModel[dict[str, str]]):
    pass


class Flattened(BaseModel):
    name: str

    @model_serializer
    def flatten(self) -> Any:
        return self.name


class ResponseEncodingTests(unittest.IsolatedAsyncioTestCase):
    def test_success_does_not_encode_the_payload_itself(self):
        with patch(
            "foundation.http.responses.serialization.jsonable_encoder",
            side_effect=AssertionError("encoded before the route serializes"),
        ):
            for data in (None, {"items": [1]}, Item(name="fixture")):
                with self.subTest(data=data):
                    response = ApiResponse.success(data)
                    self.assertEqual(response.code, 0)

    def test_payloads_that_are_not_objects_are_still_rejected(self):
        for data in (["a"], "a", 1, Names(["a"]), Flattened(name="a")):
            with self.subTest(data=data), self.assertRaises(TypeError):
                ApiResponse.success(data)
        with self.assertRaises(ValueError):
            ApiResponse.success({1: "a"})
        self.assertEqual(ApiResponse.success(Labels({"a": "b"})).code, 0)

    async def test_unencodable_value_fails_the_request_instead_of_succeeding(self):
        app = FastAPI()

        @app.get("/broken", response_model=SuccessResponse[dict[str, Any]])
        async def broken():
            return ApiResponse.success({"value": object()})

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            self.assertEqual((await client.get("/broken")).status_code, 500)


if __name__ == "__main__":
    unittest.main()
