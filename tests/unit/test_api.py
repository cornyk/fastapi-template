"""FastAPI 接口单元测试；通过注入替身隔离基础设施。"""

import importlib.util
import unittest
from contextlib import asynccontextmanager
from unittest.mock import patch

from fastapi import APIRouter
from fastapi.testclient import TestClient
from pydantic import BaseModel

from foundation.http.routing.discovery import build_controller_routers
from src.bootstrap.settings import create_exception_handler
from src.common.response_policy import resolve_http_error
from src.controllers.health_controller import HealthController
from tests.support import build_app as create_app
from tests.support import isolated_logging, settings

HAS_API = all(importlib.util.find_spec(name) for name in ["fastapi", "httpx"])


@unittest.skipUnless(HAS_API, "FastAPI/httpx not installed")
class APITests(unittest.TestCase):
    def setUp(self):
        self.enterContext(isolated_logging())

    def factory(self, health=None):
        events = []

        class Runtime:
            async def readiness(self, defaults):
                events.append("probe")
                return health or {
                    "postgresql": "ok",
                    "redis": "ok",
                    "meilisearch": "ok",
                    "beanstalkd": "ok",
                }

        @asynccontextmanager
        async def factory(config, factories=None, *, required=()):
            events.append("open")
            try:
                yield Runtime()
            finally:
                events.append("close")

        return factory, events

    def test_live_does_not_probe_dependencies_and_ready_reports_failure(self):

        factory, events = self.factory(
            {
                "postgresql": "unavailable",
                "redis": "ok",
                "meilisearch": "ok",
                "beanstalkd": "ok",
            }
        )
        with (
            patch("foundation.core.resources.scope.open_runtime", factory),
            TestClient(
                create_app(
                    settings(),
                    routers=build_controller_routers(HealthController),
                    error_resolver=resolve_http_error,
                    exception_handler=create_exception_handler(),
                )
            ) as client,
        ):
            response = client.get("/health/live")
            self.assertEqual(response.status_code, 200)
            self.assertNotIn("probe", events)
            response = client.get("/health/ready")
            self.assertEqual(response.status_code, 503)
            self.assertEqual(
                response.json()["data"]["services"]["postgresql"], "unavailable"
            )
            self.assertIn("X-Request-ID", response.headers)
        self.assertEqual(events[-1], "close")

    def test_errors_and_validation_never_echo_body_or_exception_secrets(self):

        class Input(BaseModel):
            count: int

        router = APIRouter()

        @router.post("/sample")
        def sample(body: Input):
            raise RuntimeError("private-password")

        factory, _ = self.factory()
        with (
            patch("foundation.core.resources.scope.open_runtime", factory),
            TestClient(
                create_app(
                    settings(),
                    routers=[router],
                    error_resolver=resolve_http_error,
                    exception_handler=create_exception_handler(),
                ),
                raise_server_exceptions=False,
            ) as client,
        ):
            response = client.post("/sample", json={"count": "private-password"})
            self.assertEqual(response.status_code, 422)
            self.assertNotIn("private-password", response.text)
            response = client.post("/sample", json={"count": 1})
            self.assertEqual(response.status_code, 500)
            self.assertNotIn("private-password", response.text)
            self.assertIn("X-Request-ID", response.headers)

    def test_staging_exposes_api_documentation(self):

        factory, _ = self.factory()
        with (
            patch("foundation.core.resources.scope.open_runtime", factory),
            TestClient(
                create_app(
                    settings(APP_ENV="staging"),
                    error_resolver=resolve_http_error,
                    exception_handler=create_exception_handler(),
                )
            ) as client,
        ):
            for path in ["/docs", "/openapi.json"]:
                self.assertEqual(client.get(path).status_code, 200)

    def test_production_disables_api_documentation(self):

        factory, _ = self.factory()
        with (
            patch("foundation.core.resources.scope.open_runtime", factory),
            TestClient(
                create_app(
                    settings(APP_ENV="production"),
                    error_resolver=resolve_http_error,
                    exception_handler=create_exception_handler(),
                )
            ) as client,
        ):
            for path in ["/docs", "/redoc", "/openapi.json"]:
                self.assertEqual(client.get(path).status_code, 404)


if __name__ == "__main__":
    unittest.main()
