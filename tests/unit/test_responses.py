"""Unified response construction and HTTP failure boundaries."""

import json
import unittest
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, RootModel

from foundation.core.exceptions.business_error import BusinessError
from foundation.core.resources.scope import ResourceScope
from foundation.http.responses.api_response import ApiResponse
from foundation.http.responses.models import ErrorResponse, SuccessResponse
from foundation.http.routing.discovery import build_controller_routers
from src.bootstrap.settings import create_exception_handler
from src.common import response_def as codes
from src.common.response_policy import resolve_http_error
from src.controllers.health_controller import HealthController
from tests.support import build_app as create_app
from tests.support import isolated_logging, settings


class ResponseUtilityTests(unittest.TestCase):
    def test_code_and_message_can_be_passed_as_plain_parameters(self):

        result = ApiResponse.success(code=0, message="created", data={"id": 1})
        self.assertEqual(
            result.model_dump(), {"code": 0, "message": "created", "data": {"id": 1}}
        )
        error = ApiResponse.error(code=-1003, message="Conflict", status_code=409)
        self.assertEqual(error.status_code, 409)
        self.assertEqual(
            json.loads(error.body), {"code": -1003, "message": "Conflict", "data": {}}
        )

    def test_success_empty_and_typed_payloads(self):

        class Payload(BaseModel):
            created_at: datetime

        self.assertEqual(
            ApiResponse.success().model_dump(),
            {"code": 0, "message": "success", "data": {}},
        )
        result = ApiResponse.success(
            Payload(created_at=datetime(2026, 1, 1, tzinfo=UTC))
        )
        self.assertEqual(
            result.model_dump(mode="json")["data"],
            {"created_at": "2026-01-01T00:00:00Z"},
        )
        self.assertEqual(ApiResponse.success({"items": []}).data, {"items": []})

    def test_non_object_payloads_are_rejected(self):

        for data in ([], "text", 3, False, RootModel[list[int]]([1]), {1: "value"}):
            for build in (
                ApiResponse.success,
                lambda value: ApiResponse.error(
                    codes.RESPCODE_CONFLICT,
                    codes.RESPMSG_CONFLICT,
                    status_code=409,
                    data=value,
                ),
            ):
                with (
                    self.subTest(data=data),
                    self.assertRaises((TypeError, ValueError)),
                ):
                    build(data)

    def test_failure_uses_registered_message_status_and_safe_headers(self):

        response = ApiResponse.error(
            codes.RESPCODE_RATE_LIMITED,
            codes.RESPMSG_RATE_LIMITED,
            status_code=429,
            headers={
                "Retry-After": "10",
                "Content-Length": "999",
                "Content-Type": "text/plain",
            },
        )
        self.assertEqual(response.status_code, 429)
        self.assertEqual(
            json.loads(response.body),
            {"code": -1004, "message": "Too many requests", "data": {}},
        )
        self.assertEqual(response.headers["retry-after"], "10")
        self.assertEqual(int(response.headers["content-length"]), len(response.body))
        self.assertEqual(response.headers["content-type"], "application/json")

    def test_plain_parameters_reject_invalid_contracts(self):

        for code, message, status in [
            (0, "bad", 400),
            (1, "bad", 400),
            (True, "bad", 400),
            (-1, "bad", 200),
            (-1, "", 400),
            (-1, "   ", 400),
            (-1, 10, 400),
        ]:
            for build in (ApiResponse.error,):
                with (
                    self.subTest(code=code, status=status),
                    self.assertRaises((TypeError, ValueError)),
                ):
                    build(code=code, message=message, status_code=status)
        for code in (-1, 1, False, "0"):
            with self.subTest(code=code), self.assertRaises(ValueError):
                ApiResponse.success(code=code, message="success")
        error = BusinessError(codes.RESPCODE_CONFLICT, codes.RESPMSG_CONFLICT)
        self.assertEqual(error.code, -1003)
        self.assertEqual(error.message, codes.RESPMSG_CONFLICT)

    def test_response_messages_reject_non_ascii_text(self):

        message = "\u4e2d\u6587"
        builders = (
            lambda: ApiResponse.success(message=message),
            lambda: ApiResponse.error(-1003, message, status_code=409),
            lambda: BusinessError(-1003, message),
            lambda: ErrorResponse(code=-1003, message=message),
        )
        for build in builders:
            with self.subTest(builder=build), self.assertRaises(ValueError):
                build()

    def test_project_constants_are_plain_values_with_english_messages(self):

        names = {
            name.removeprefix("RESPCODE_")
            for name in vars(codes)
            if name.startswith("RESPCODE_")
        }
        messages = {
            name.removeprefix("RESPMSG_")
            for name in vars(codes)
            if name.startswith("RESPMSG_")
        }
        self.assertEqual(names, messages)
        values = []
        for name in names:
            code, message = (
                getattr(codes, "RESPCODE_" + name),
                getattr(codes, "RESPMSG_" + name),
            )
            self.assertIs(type(code), int)
            self.assertTrue(
                isinstance(message, str) and message.strip() and message.isascii()
            )
            values.append(code)
        self.assertEqual(len(values), len(set(values)))
        self.assertEqual(
            ApiResponse.success(
                code=codes.RESPCODE_SUCCESS, message=codes.RESPMSG_SUCCESS
            ).model_dump(),
            {"code": 0, "message": "success", "data": {}},
        )

    def test_envelope_validates_declared_payload_and_forbids_extra_fields(self):

        class Payload(BaseModel):
            count: int

        with self.assertRaises(ValueError):
            SuccessResponse[Payload](data={"count": "invalid"})
        with self.assertRaises(ValueError):
            SuccessResponse[Payload](data={"count": 1}, request_id="body-id")


class ResponseBoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):

        self.enterContext(isolated_logging())
        router = APIRouter()

        class Payload(BaseModel):
            count: int

        @router.post("/typed", response_model=SuccessResponse[Payload], status_code=201)
        async def typed(body: Payload):
            return ApiResponse.success(body)

        @router.get("/business")
        async def business():
            raise BusinessError(codes.RESPCODE_CONFLICT, codes.RESPMSG_CONFLICT)

        @router.get("/unknown")
        async def unknown():
            raise RuntimeError("password=private-password")

        @router.get("/unauthorized")
        async def unauthorized():
            raise HTTPException(
                401,
                detail="password=private-password",
                headers={"WWW-Authenticate": "Bearer"},
            )

        @router.get("/invalid-response", response_model=SuccessResponse[Payload])
        async def invalid_response():
            return ApiResponse.success({"count": "private-password"})

        self.app = create_app(
            settings(),
            routers=[router, *build_controller_routers(HealthController)],
            error_resolver=resolve_http_error,
            exception_handler=create_exception_handler(),
        )
        self.app.state.resource_scope = ResourceScope(
            SimpleNamespace(
                readiness=AsyncMock(return_value={"postgresql": "unavailable"})
            ),
            {},
        )
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app), base_url="http://test"
        )
        self.addAsyncCleanup(self.client.aclose)

    def assert_envelope(self, response, status, code):
        self.assertEqual(response.status_code, status)
        body = response.json()
        self.assertEqual(set(body), {"code", "message", "data"})
        self.assertEqual(body["code"], code)
        self.assertIsInstance(body["data"], dict)
        self.assertTrue(body["message"].isascii())
        self.assertEqual(response.headers["x-request-id"], "response-test")
        self.assertNotIn("private-password", response.text)
        return body

    async def test_success_and_framework_endpoints_share_envelope(self):
        for path, status, code in [
            ("/", 200, 0),
            ("/health/live", 200, 0),
            ("/health/ready", 503, -1005),
        ]:
            with self.subTest(path=path):
                response = await self.client.get(
                    path, headers={"X-Request-ID": "response-test"}
                )
                self.assert_envelope(response, status, code)
        response = await self.client.post(
            "/typed", json={"count": 2}, headers={"X-Request-ID": "response-test"}
        )
        self.assertEqual(self.assert_envelope(response, 201, 0)["data"], {"count": 2})

    async def test_ready_success_remains_success_and_contains_probe_results(self):
        self.app.state.resource_scope = ResourceScope(
            SimpleNamespace(readiness=AsyncMock(return_value={"postgresql": "ok"})), {}
        )
        response = await self.client.get(
            "/health/ready", headers={"X-Request-ID": "response-test"}
        )
        body = self.assert_envelope(response, 200, 0)
        self.assertEqual(
            body["data"], {"status": "ok", "services": {"postgresql": "ok"}}
        )

    async def test_error_policy_can_be_replaced_without_changing_framework(self):

        def resolve(status: int) -> tuple[int, str]:
            return -9000 - status, "Project-specific error"

        router = APIRouter()

        @router.get("/probe")
        async def probe(value: int):
            raise RuntimeError("private-password")

        app = create_app(
            settings(),
            routers=[router],
            error_resolver=resolve,
            exception_handler=create_exception_handler(),
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            for path, status in [
                ("/missing", 404),
                ("/probe", 422),
                ("/probe?value=1", 500),
            ]:
                with self.subTest(status=status):
                    response = await client.get(path)
                    self.assertEqual(response.status_code, status)
                    self.assertEqual(
                        response.json(),
                        {
                            "code": -9000 - status,
                            "message": "Project-specific error",
                            "data": {},
                        },
                    )

    async def test_all_error_paths_preserve_status_and_correlation(self):
        for method, path, status, code in [
            ("GET", "/missing", 404, -1002),
            ("GET", "/typed", 405, -1001),
            ("POST", "/typed", 422, -1001),
            ("GET", "/business", 409, -1003),
            ("GET", "/unknown", 500, -1000),
            ("GET", "/invalid-response", 500, -1000),
            ("GET", "/unauthorized", 401, -2001),
        ]:
            with self.subTest(path=path, status=status):
                response = await self.client.request(
                    method, path, headers={"X-Request-ID": "response-test"}
                )
                self.assert_envelope(response, status, code)
                if status == 405:
                    self.assertIn("POST", response.headers["allow"])
                if status == 401:
                    self.assertEqual(response.headers["www-authenticate"], "Bearer")
