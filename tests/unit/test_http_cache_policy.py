"""The host's HTTP cache policy covers every response boundary."""

import unittest
from unittest.mock import Mock

import httpx
from fastapi import HTTPException, Response
from starlette.responses import RedirectResponse, StreamingResponse

from foundation.core.exceptions.business_error import BusinessError
from foundation.http.middleware.request import RequestMiddleware
from src.bootstrap.application import create_app
from src.bootstrap.settings import create_exception_handler
from src.common import response_def as codes
from src.common.response_policy import resolve_http_error
from tests.support import settings


class HttpCachePolicyTests(unittest.IsolatedAsyncioTestCase):
    async def test_project_success_errors_redirects_and_streams_are_not_cached(self):
        handler = create_exception_handler()
        handler.report = Mock()
        app = create_app(settings(), configure_logs=False, exception_handler=handler)

        @app.get("/fixture/success")
        async def success():
            return Response("fixture", headers={"Cache-Control": "public, max-age=60"})

        @app.get("/fixture/validate")
        async def validate(count: int):
            return {"count": count}

        @app.get("/fixture/business")
        async def business():
            raise BusinessError(-2001, "Unauthorized")

        @app.get("/fixture/system")
        async def system():
            raise RuntimeError("private failure")

        @app.get("/fixture/http")
        async def http_error():
            raise HTTPException(429, headers={"Retry-After": "3"})

        @app.get("/fixture/redirect")
        async def redirect():
            return RedirectResponse("/fixture/success")

        @app.get("/fixture/stream")
        async def stream():
            async def chunks():
                yield b"one"
                yield b"two"

            return StreamingResponse(chunks())

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test.invalid"
        ) as client:
            for path, status in (
                ("/fixture/success", 200),
                ("/fixture/validate?count=bad", 422),
                ("/fixture/business", 401),
                ("/fixture/system", 500),
                ("/fixture/http", 429),
                ("/fixture/absent", 404),
                ("/fixture/redirect", 307),
                ("/fixture/stream", 200),
                ("/health/live", 200),
            ):
                with self.subTest(path=path):
                    response = await client.get(
                        path, headers={"Origin": "https://admin.example.invalid:8443"}
                    )
                    self.assertEqual(
                        response.headers["access-control-allow-origin"],
                        "https://admin.example.invalid:8443",
                    )
                    self.assertEqual(
                        response.headers["access-control-expose-headers"],
                        "X-Request-ID",
                    )
                    self.assertEqual(response.status_code, status)
                    self.assertEqual(
                        response.headers.get_list("cache-control"), ["no-store"]
                    )
                    self.assertIn("x-request-id", response.headers)
                    if status == 401:
                        self.assertEqual(response.headers["www-authenticate"], "Bearer")
                    if status == 429:
                        self.assertEqual(response.headers["retry-after"], "3")
                    if path.endswith("stream"):
                        self.assertEqual(response.content, b"onetwo")

    async def test_cross_origin_preflight_and_actual_authorization(self):
        app = create_app(settings(), configure_logs=False)

        async def deny():
            raise BusinessError(
                codes.RESPCODE_UNAUTHENTICATED, codes.RESPMSG_UNAUTHENTICATED
            )

        app.add_api_route("/api/examples/update", deny, methods=["PUT"])
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="https://api.example.invalid"
        ) as client:
            path = "/api/examples/update"
            origin = "https://admin.example.invalid"
            for method in ("GET", "POST", "PUT", "DELETE", "PATCH", "PROPFIND"):
                response = await client.options(
                    path,
                    headers={
                        "Origin": origin,
                        "Access-Control-Request-Method": method,
                        "Access-Control-Request-Headers": "authorization, content-type",
                    },
                )
                self.assertEqual(response.status_code, 204)
                self.assertEqual(
                    response.headers["access-control-allow-origin"], origin
                )
                self.assertEqual(
                    response.headers["access-control-allow-methods"], method
                )
                self.assertEqual(
                    response.headers["access-control-allow-headers"],
                    "authorization, content-type",
                )
                self.assertNotIn("access-control-allow-credentials", response.headers)
                self.assertIn("Origin", response.headers["vary"])
                self.assertEqual(response.headers["cache-control"], "no-store")
                self.assertIn("x-request-id", response.headers)
            denied = await client.put(path, headers={"Origin": origin}, json={})
            self.assertEqual(denied.status_code, 401)
            self.assertEqual(denied.headers["access-control-allow-origin"], origin)
            for headers in ({}, {"Origin": ""}, {"Origin": "https://bad.invalid/path"}):
                result = await client.get("/health/live", headers=headers)
                self.assertEqual(result.headers["access-control-allow-origin"], "*")
            ordinary = await client.options(path)
            self.assertEqual(ordinary.status_code, 405)
            invalid = await client.options(
                path,
                headers={
                    "Origin": origin,
                    "Access-Control-Request-Method": "bad method",
                },
            )
            self.assertEqual(invalid.status_code, 400)

    async def test_foundation_without_host_policy_preserves_cache_headers(self):
        async def app(scope, receive, send):
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"cache-control", b"public, max-age=60")],
                }
            )
            await send({"type": "http.response.body", "body": b"fixture"})

        sent = []

        async def send(message):
            sent.append(message)

        await RequestMiddleware(
            app,
            error_resolver=resolve_http_error,
            exception_handler=create_exception_handler(),
        )({"type": "http", "headers": []}, None, send)
        self.assertEqual(
            dict(sent[0]["headers"])[b"cache-control"], b"public, max-age=60"
        )
