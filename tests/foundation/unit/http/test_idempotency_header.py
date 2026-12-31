"""The Idempotency-Key header dependency: validation, optional keys and OpenAPI."""

import unittest

import httpx
from fastapi import Depends, FastAPI

from foundation.http.idempotency import idempotency_key_header


class IdempotencyHeaderTests(unittest.IsolatedAsyncioTestCase):
    def app(self):
        app = FastAPI()

        @app.post("/required")
        async def required(key: str = Depends(idempotency_key_header())):
            return {"key": key}

        @app.post("/optional")
        async def optional(
            key: str | None = Depends(idempotency_key_header(required=False)),
        ):
            return {"key": key}

        return app

    async def post(self, path, headers=None):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app()), base_url="http://test"
        ) as client:
            return await client.post(path, headers=headers or {})

    async def test_valid_key_is_passed_to_the_route(self):
        response = await self.post("/required", {"Idempotency-Key": "order-2026_ABCD"})
        self.assertEqual(response.json(), {"key": "order-2026_ABCD"})

    async def test_missing_or_malformed_keys_are_validation_errors(self):
        for headers in (
            {},
            {"Idempotency-Key": "short"},
            {"Idempotency-Key": "a" * 129},
        ):
            with self.subTest(headers=headers):
                response = await self.post("/required", headers)
                self.assertEqual(response.status_code, 422)
        # The pattern is anchored: a valid substring does not make a key valid.
        response = await self.post("/required", {"Idempotency-Key": "valid-key-1 x"})
        self.assertEqual(response.status_code, 422)

    async def test_optional_key_may_be_absent_but_not_malformed(self):
        self.assertEqual((await self.post("/optional")).json(), {"key": None})
        response = await self.post("/optional", {"Idempotency-Key": "bad key"})
        self.assertEqual(response.status_code, 422)

    def test_openapi_documents_the_header(self):
        parameters = self.app().openapi()["paths"]["/required"]["post"]["parameters"]
        (header,) = [p for p in parameters if p["in"] == "header"]
        self.assertEqual(header["name"], "Idempotency-Key")
        self.assertTrue(header["required"])
        self.assertIn("retrying", header["description"])


if __name__ == "__main__":
    unittest.main()
