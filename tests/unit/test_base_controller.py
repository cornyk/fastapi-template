"""Verify inherited security through FastAPI, rather than class metadata alone."""

import unittest
from typing import Annotated

import httpx
from fastapi import Depends, FastAPI, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from foundation.http.routing.controller import (
    BaseController,
    ControllerDefinitionError,
    route,
)
from foundation.http.routing.discovery import build_controller_routers


class BaseControllerTests(unittest.IsolatedAsyncioTestCase):
    async def test_explicit_permissions_preserve_parent_auth_and_dependency_cache(self):
        calls = []
        allowed = False

        async def authenticate():
            calls.append("authentication")
            return "trusted"

        async def authorize(identity=Depends(authenticate)):
            if not allowed:
                raise HTTPException(status_code=403)

        dependencies = [Depends(authenticate), Depends(authorize)]

        class ProtectedController(BaseController):
            prefix = "/fixture"
            authentication = Depends(authenticate)

            @staticmethod
            @route("GET", "/item", dependencies=dependencies)
            async def item(identity=Depends(authenticate)):
                return {"identity": identity}

        # Mutating the caller's container must not remove the declared policy.
        dependencies.clear()
        app = FastAPI()
        for router in build_controller_routers(ProtectedController):
            app.include_router(router)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test.invalid"
        ) as client:
            self.assertEqual((await client.get("/fixture/item")).status_code, 403)
            self.assertEqual(calls, ["authentication"])
            allowed = True
            calls.clear()
            response = await client.get("/fixture/item")
            self.assertEqual(response.json(), {"identity": "trusted"})
            self.assertEqual(calls, ["authentication"])

    def test_invalid_endpoint_dependencies_are_rejected_at_declaration(self):
        for dependency in (object(), Depends(), Depends("not-callable")):
            with (
                self.subTest(dependency=dependency),
                self.assertRaises(ControllerDefinitionError),
            ):
                route("GET", "/item", dependencies=[dependency])

    async def test_default_auth_public_exception_and_dependency_cache(self):
        calls = []
        bearer = HTTPBearer(auto_error=False, scheme_name="FixtureBearer")

        async def authenticate(
            credentials: Annotated[
                HTTPAuthorizationCredentials | None, Depends(bearer)
            ],
        ) -> str:
            calls.append(credentials)
            if credentials is None or credentials.credentials != "valid":
                raise HTTPException(status_code=401)
            return "trusted"

        class ChannelBaseController(BaseController):
            authentication = Depends(authenticate)

        class AccountController(ChannelBaseController):
            prefix = "/accounts"
            tags = ("Accounts",)

            @staticmethod
            @route("GET", "/me", operation_id="account_me")
            async def me(identity: Annotated[str, Depends(authenticate)]):
                return {"identity": identity}

            @staticmethod
            @route("POST", "/login", public=True, operation_id="account_login")
            async def login():
                return {"ok": True}

        app = FastAPI()
        for router in build_controller_routers(AccountController):
            app.include_router(router)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test.invalid"
        ) as client:
            self.assertEqual((await client.post("/accounts/login")).status_code, 200)
            self.assertEqual(calls, [])
            self.assertEqual((await client.get("/accounts/me")).status_code, 401)
            self.assertEqual(
                (
                    await client.get(
                        "/accounts/me", headers={"Authorization": "Bearer wrong"}
                    )
                ).status_code,
                401,
            )
            calls.clear()
            result = await client.get(
                "/accounts/me", headers={"Authorization": "Bearer valid"}
            )
            self.assertEqual(result.json(), {"identity": "trusted"})
            self.assertEqual(len(calls), 1)
        paths = app.openapi()["paths"]
        self.assertEqual(paths["/accounts/login"]["post"]["security"], [])
        self.assertEqual(paths["/accounts/login"]["post"]["tags"], ["Accounts"])
        self.assertEqual(
            paths["/accounts/me"]["get"]["security"], [{"FixtureBearer": []}]
        )
        self.assertEqual(paths["/accounts/me"]["get"]["tags"], ["Accounts"])

    async def test_sibling_controllers_and_apps_do_not_share_routers(self):
        class FirstController(BaseController):
            prefix = "/first"

            @staticmethod
            @route("GET", "/item", public=True)
            async def item():
                return {"first": True}

        class SecondController(BaseController):
            prefix = "/second"

            @staticmethod
            @route("GET", "/item", public=True)
            async def item():
                return {"second": True}

        first = build_controller_routers(FirstController)
        again = build_controller_routers(FirstController)
        self.assertIsNot(first[0], again[0])
        first[0].add_api_route("/extra", FirstController.item)
        app = FastAPI()
        for router in (*again, *build_controller_routers(SecondController)):
            app.include_router(router)
        self.assertEqual(set(app.openapi()["paths"]), {"/first/item", "/second/item"})

    def test_missing_authentication_fails_instead_of_publishing_endpoint(self):
        class UnconfiguredController(BaseController):
            prefix = "/test"

            @staticmethod
            @route("GET", "/protected")
            async def protected():
                return {}

        with self.assertRaisesRegex(ControllerDefinitionError, "authentication"):
            build_controller_routers(UnconfiguredController)

    def test_public_must_be_boolean(self):
        with self.assertRaisesRegex(ControllerDefinitionError, "boolean"):
            route("GET", "/test", public="false")

    def test_instance_methods_are_rejected(self):
        class InvalidController(BaseController):
            prefix = "/test"

            @route("GET", "/test", public=True)
            async def endpoint(self):
                return {}

        with self.assertRaisesRegex(ControllerDefinitionError, "staticmethod"):
            build_controller_routers(InvalidController)

    def test_synchronous_handlers_are_rejected(self):
        with self.assertRaisesRegex(ControllerDefinitionError, "async"):

            @route("GET", "/test", public=True)
            def endpoint():
                return {}

    def test_security_metadata_cannot_override_protected_policy(self):
        class InvalidController(BaseController):
            prefix = "/test"
            authentication = Depends(lambda: None)

            @staticmethod
            @route("GET", "/test", openapi_extra={"security": []})
            async def endpoint():
                return {}

        with self.assertRaisesRegex(ControllerDefinitionError, "security"):
            build_controller_routers(InvalidController)

    async def test_optional_public_auth_preserves_anonymous_schema_and_runtime(self):
        optional_bearer = HTTPBearer(auto_error=False)

        class OptionalController(BaseController):
            prefix = "/test"

            @staticmethod
            @route("GET", "/optional", public=True, openapi_extra={"security": [{}]})
            async def endpoint(credentials=Depends(optional_bearer)):
                return {"has_token": credentials is not None}

        app = FastAPI()
        for router in build_controller_routers(OptionalController):
            app.include_router(router)
        self.assertEqual(
            app.openapi()["paths"]["/test/optional"]["get"]["security"],
            [{"HTTPBearer": []}, {}],
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            self.assertEqual(
                (await client.get("/test/optional")).json(), {"has_token": False}
            )
            self.assertEqual(
                (
                    await client.get(
                        "/test/optional", headers={"Authorization": "Bearer example"}
                    )
                ).json(),
                {"has_token": True},
            )

    def test_public_metadata_cannot_require_a_fictitious_scheme(self):
        class InvalidController(BaseController):
            prefix = "/test"

            @staticmethod
            @route(
                "GET", "/test", public=True, openapi_extra={"security": [{"Other": []}]}
            )
            async def endpoint():
                return {}

        with self.assertRaisesRegex(ControllerDefinitionError, "anonymous"):
            build_controller_routers(InvalidController)

    def test_shared_base_routes_cannot_be_silently_dropped(self):
        class ParentController(BaseController):
            prefix = "/test"

            @staticmethod
            @route("GET", "/inherited", public=True)
            async def endpoint():
                return {}

        class ChildController(ParentController):
            pass

        with self.assertRaisesRegex(ControllerDefinitionError, "inherited"):
            build_controller_routers(ChildController)
