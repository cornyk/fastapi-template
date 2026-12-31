"""The route index must answer every request exactly as FastAPI's full scan."""

import unittest
from unittest.mock import patch

import httpx
from fastapi import APIRouter, FastAPI, Request
from fastapi.routing import _IncludedRouter
from starlette.responses import PlainTextResponse
from starlette.routing import Mount, Route

from foundation.http.routing.index import index_routes


def endpoint(label: str):
    async def answer(request: Request):
        return {
            "label": label,
            "params": request.path_params,
            "url": str(request.url_for("named", key="k")),
            "routes": len(request.scope["router"].routes),
        }

    return answer


def build_app(*, indexed: bool) -> FastAPI:
    """Overlapping fixed, parameterized, mounted and nested routes."""
    app = FastAPI()
    first = APIRouter(prefix="/catalog")
    first.add_api_route("/items", endpoint("list"), methods=["GET"])
    first.add_api_route("/items/{key}", endpoint("item"), methods=["GET"], name="named")
    first.add_api_route("/slash/", endpoint("slash"), methods=["GET"])
    second = APIRouter()
    # Shadowed by the parameterized route above for GET, reachable for POST.
    second.add_api_route("/catalog/items/new", endpoint("new"), methods=["GET", "POST"])
    second.add_api_route("/catalog/items", endpoint("create"), methods=["POST"])
    second.add_api_route("/catalog/items", endpoint("duplicate"), methods=["GET"])
    inner = APIRouter(prefix="/inner")
    inner.add_api_route("/deep", endpoint("deep"), methods=["GET"])
    outer = APIRouter(prefix="/outer")
    outer.include_router(inner)
    app.include_router(first)
    app.include_router(second, prefix="")
    app.include_router(outer)

    async def raw(request: Request):
        return PlainTextResponse(f"raw {request.method}")

    app.router.routes.append(Route("/raw", raw))
    app.router.routes.append(Mount("/files", app=PlainTextResponse("file")))
    app.include_router(first, prefix="/v2")
    if indexed:
        index_routes(app)
    return app


PATHS = (
    "/",
    "/catalog/items",
    "/catalog/items/",
    "/catalog/items/new",
    "/catalog/items/7",
    "/catalog/items/7/",
    "/catalog/slash",
    "/catalog/slash/",
    "/catalog/items%0A",
    "/catalog//items",
    "/CATALOG/items",
    "/outer/inner/deep",
    "/outer/inner/deep/",
    "/raw",
    "/raw/",
    "/files",
    "/files/a/b",
    "/v2/catalog/items",
    "/v2/catalog/items/9",
    "/docs",
    "/openapi.json",
    "/missing",
    "/missing/",
)


async def ask(app: FastAPI, method: str, path: str) -> tuple[int, str, dict[str, str]]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.request(method, path)
    # Methods in Allow come from a set, whose order is not defined.
    allow = sorted(response.headers.get("allow", "").split(", "))
    return (
        response.status_code,
        response.text,
        {"allow": str(allow), "location": response.headers.get("location", "")},
    )


class RouteIndexTests(unittest.IsolatedAsyncioTestCase):
    async def test_every_answer_equals_the_full_scan(self):
        scanned, indexed = build_app(indexed=False), build_app(indexed=True)
        statuses = set()
        for path in PATHS:
            for method in ("GET", "POST", "HEAD", "OPTIONS", "DELETE"):
                with self.subTest(path=path, method=method):
                    expected = await ask(scanned, method, path)
                    self.assertEqual(await ask(indexed, method, path), expected)
                    statuses.add(expected[0])
        # The fixture covers matches, redirects, unknown paths and methods.
        self.assertEqual(statuses, {200, 307, 404, 405})

    async def test_routes_added_after_the_first_request_are_served(self):
        app = build_app(indexed=True)
        self.assertEqual((await ask(app, "GET", "/late"))[0], 404)
        app.add_api_route("/late", endpoint("late"), methods=["GET"])
        self.assertEqual((await ask(app, "GET", "/late"))[0], 200)
        router = APIRouter()
        app.include_router(router)
        self.assertEqual((await ask(app, "GET", "/later"))[0], 404)
        router.add_api_route("/later", endpoint("later"), methods=["GET"])
        self.assertEqual((await ask(app, "GET", "/later"))[0], 200)

    async def test_root_path_uses_the_full_scan(self):
        for root_path in ("/proxy", "/catalog"):
            apps = [build_app(indexed=flag) for flag in (False, True)]
            answers = []
            for app in apps:
                app.root_path = root_path
                answers.append(
                    [
                        await ask(app, "GET", path)
                        for path in ("/proxy/catalog/items", "/catalog/items", "/items")
                    ]
                )
            self.assertEqual(answers[0], answers[1])

    async def test_only_routers_that_can_match_are_tried(self):
        app = build_app(indexed=True)
        tried = []
        original = _IncludedRouter.matches

        def matches(route, scope):
            tried.append(route)
            return original(route, scope)

        # Nested routers and mounts are not judged by path, so they stay in.
        with patch.object(_IncludedRouter, "matches", matches):
            await ask(app, "GET", "/v2/catalog/items")
        self.assertEqual(
            {(r.include_context.prefix, r.original_router.prefix) for r in tried},
            {("/v2", "/catalog"), ("", "/outer"), ("/outer", "/inner")},
        )

    async def test_unknown_paths_do_not_accumulate_state(self):
        app = build_app(indexed=True)
        index = app.router.middleware_stack
        for number in range(50):
            await ask(app, "GET", f"/unknown/{number}")
        self.assertEqual(len(index._narrowed), 1)


if __name__ == "__main__":
    unittest.main()
