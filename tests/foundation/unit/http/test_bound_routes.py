"""BoundAPIRoute resolves like FastAPI's APIRoute without per-request rebinding."""

import threading
import unittest
from unittest.mock import patch

import fastapi.dependencies.utils
import httpx
from fastapi import APIRouter, Depends, FastAPI
from fastapi.routing import APIRoute

from foundation.core.resources.injection import BoundAPIRoute


async def get_resource() -> str:
    """A binding point the host must replace, like get_runtime."""
    raise RuntimeError("resource is not bound")


class Repository:
    def __init__(self, resource: str = Depends(get_resource)) -> None:
        self.resource = resource
        self.thread = threading.get_ident()


class Service:
    def __init__(
        self,
        repository: Repository = Depends(Repository),
        again: Repository = Depends(Repository),
    ) -> None:
        self.repository = repository
        self.again = again
        self.thread = threading.get_ident()


def build_app(route_class: type[APIRoute], events: list[str]) -> FastAPI:
    """One router with a router-level generator dependency, included under a prefix."""

    async def guard():
        events.append("guard enter")
        try:
            yield "guarded"
        finally:
            events.append("guard exit")

    router = APIRouter(
        prefix="/v1", dependencies=[Depends(guard)], route_class=route_class
    )

    @router.get("/items")
    async def items(
        service: Service = Depends(Service),
        uncached: Repository = Depends(Repository, use_cache=False),
    ):
        return {
            "resource": service.repository.resource,
            "shared": service.repository is service.again,
            "uncached_is_new": uncached is not service.repository,
            "threads": [service.thread, service.repository.thread, uncached.thread],
        }

    app = FastAPI()
    app.include_router(router, prefix="/api")

    async def bound_resource() -> str:
        return "host"

    app.dependency_overrides[get_resource] = bound_resource
    return app


class BoundRouteTests(unittest.IsolatedAsyncioTestCase):
    async def get(self, app: FastAPI) -> dict:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test.invalid"
        ) as client:
            response = await client.get("/api/v1/items")
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    async def test_overrides_are_bound_once_instead_of_per_request(self):
        for route_class, rebuilds_per_request in (
            (APIRoute, True),
            (BoundAPIRoute, False),
        ):
            with self.subTest(route_class=route_class.__name__):
                app = build_app(route_class, [])
                await self.get(app)
                with patch.object(
                    fastapi.dependencies.utils,
                    "get_dependant",
                    wraps=fastapi.dependencies.utils.get_dependant,
                ) as rebuild:
                    for _ in range(3):
                        self.assertEqual((await self.get(app))["resource"], "host")
                # The control proves the counter observes FastAPI's per-request path.
                self.assertEqual(rebuild.called, rebuilds_per_request)

    async def test_changed_overrides_apply_from_the_next_request(self):
        app = build_app(BoundAPIRoute, [])
        self.assertEqual((await self.get(app))["resource"], "host")

        async def replacement() -> str:
            return "replacement"

        app.dependency_overrides[get_resource] = replacement
        self.assertEqual((await self.get(app))["resource"], "replacement")
        del app.dependency_overrides[get_resource]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app, raise_app_exceptions=False),
            base_url="http://test.invalid",
        ) as client:
            self.assertEqual((await client.get("/api/v1/items")).status_code, 500)

    async def test_constructors_run_on_the_loop_with_native_request_caching(self):
        body = await self.get(build_app(BoundAPIRoute, []))
        # One Repository per request is shared; use_cache=False still builds another.
        self.assertTrue(body["shared"])
        self.assertTrue(body["uncached_is_new"])
        self.assertEqual(set(body["threads"]), {threading.get_ident()})

        native = await self.get(build_app(APIRoute, []))
        self.assertTrue(native["shared"])
        self.assertTrue(native["uncached_is_new"])
        self.assertNotIn(threading.get_ident(), native["threads"])

    async def test_router_dependencies_and_generator_cleanup_still_run(self):
        events: list[str] = []
        await self.get(build_app(BoundAPIRoute, events))
        self.assertEqual(events, ["guard enter", "guard exit"])

    async def test_openapi_is_unchanged_after_binding(self):
        native = build_app(APIRoute, [])
        bound = build_app(BoundAPIRoute, [])
        await self.get(bound)
        self.assertEqual(bound.openapi(), native.openapi())


if __name__ == "__main__":
    unittest.main()
