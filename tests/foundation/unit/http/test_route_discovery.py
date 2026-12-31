"""Exercise controller discovery with isolated packages and real ASGI requests."""

import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from unittest.mock import patch

import httpx
from fastapi import FastAPI

from foundation.http.routing.discovery import RouteDiscoveryError, discover_routers


class RouteDiscoveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.dict(sys.modules))
        self.package = ModuleType("fixture_controllers")
        self.package.__path__ = [str(self.root)]
        sys.modules[self.package.__name__] = self.package

    def write(self, name, source):
        target = self.root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        parent = target.parent
        while parent != self.root:
            (parent / "__init__.py").touch()
            parent = parent.parent
        target.write_text(source)

    def controller(self, name, *, path="/items", method="get", operation="items"):
        class_name = "".join(part.capitalize() for part in Path(name).stem.split("_"))
        self.write(
            name,
            "from foundation.http.routing.controller import BaseController, route\n"
            f"class {class_name}(BaseController):\n"
            "    prefix = '/api'\n"
            "    @staticmethod\n"
            f"    @route('{method.upper()}', '{path}', public=True, operation_id='{operation}')\n"
            "    async def endpoint(): return {}\n",
        )

    async def test_packages_and_groups_mount_once_with_authentication_preserved(self):
        for group in ("second", "first"):
            self.write(
                f"{group}/admin_controller.py",
                "from fastapi import Depends, HTTPException\n"
                "from foundation.http.routing.controller import BaseController, route\n"
                "async def reject(): raise HTTPException(status_code=401)\n"
                "class AdminController(BaseController):\n"
                f"    prefix = '/api/{group}/auth'\n"
                "    authentication = Depends(reject)\n"
                "    @staticmethod\n"
                f"    @route('GET', '/login', public=True, operation_id='{group}_login')\n"
                "    async def login(): return {'public': True}\n"
                "    @staticmethod\n"
                f"    @route('GET', '/me', operation_id='{group}_me')\n"
                "    async def me(): return {'private': True}\n"
                "    @staticmethod\n"
                "    async def helper(): return {}\n",
            )
        first = discover_routers(self.package)
        second = discover_routers(self.package)
        self.assertEqual(len(first), 4)
        self.assertTrue(all(a is not b for a, b in zip(first, second, strict=True)))
        for routers in (first, second):
            app = FastAPI()
            for router in routers:
                app.include_router(router)
            self.assertEqual(
                list(app.openapi()["paths"]),
                [
                    "/api/first/auth/login",
                    "/api/first/auth/me",
                    "/api/second/auth/login",
                    "/api/second/auth/me",
                ],
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://test.invalid"
            ) as client:
                for group in ("first", "second"):
                    self.assertEqual(
                        (await client.get(f"/api/{group}/auth/login")).json(),
                        {"public": True},
                    )
                    self.assertEqual(
                        (await client.get(f"/api/{group}/auth/me")).status_code,
                        401,
                    )
                self.assertEqual((await client.get("/helper")).status_code, 404)

    def test_ignores_helpers_private_files_and_unrelated_packages(self):
        for name in (
            "helper.py",
            "note_service.py",
            "_private_controller.py",
            "_private/bad_controller.py",
            "admin/helper.py",
            "admin/_private/bad_controller.py",
        ):
            self.write(name, "raise RuntimeError('must not import')\n")
        self.assertEqual(discover_routers(self.package), ())

    def test_root_and_nested_controllers_are_discovered(self):
        for name in ("a", "group/b", "group/deeper/c"):
            stem = name.rsplit("/", 1)[-1]
            self.controller(f"{name}_controller.py", path=f"/{stem}", operation=stem)
        app = FastAPI()
        for router in discover_routers(self.package):
            app.include_router(router)
        self.assertEqual(list(app.openapi()["paths"]), ["/api/a", "/api/b", "/api/c"])

    def test_missing_controller_class_is_rejected(self):
        self.write(
            "identity/bad_controller.py",
            "from fastapi import APIRouter\npublic_router = APIRouter()\n",
        )
        with self.assertRaisesRegex(RouteDiscoveryError, "exactly one"):
            discover_routers(self.package)

    def test_wrong_class_name_is_rejected(self):
        self.write(
            "identity/bad_controller.py",
            "from foundation.http.routing.controller import BaseController\nclass WrongController(BaseController): pass\n",
        )
        with self.assertRaisesRegex(RouteDiscoveryError, "BadController"):
            discover_routers(self.package)

    def test_missing_authentication_aborts_discovery(self):
        self.write(
            "identity/bad_controller.py",
            "from foundation.http.routing.controller import BaseController, route\n"
            "class BadController(BaseController):\n"
            "    prefix = '/api'\n"
            "    @staticmethod\n"
            "    @route('GET', '/protected')\n"
            "    async def endpoint(): return {}\n",
        )
        with self.assertRaisesRegex(
            RouteDiscoveryError, "Invalid controller"
        ) as caught:
            discover_routers(self.package)
        self.assertIn("authentication", str(caught.exception.__cause__))

    def test_import_failure_is_not_silently_skipped_or_exposed(self):
        self.write(
            "identity/bad_controller.py",
            "raise RuntimeError('fixture-secret')\n",
        )
        with self.assertRaises(RouteDiscoveryError) as caught:
            discover_routers(self.package)
        self.assertIn(
            "fixture_controllers.identity.bad_controller",
            str(caught.exception),
        )
        self.assertNotIn("fixture-secret", str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)
        self.assertIsInstance(caught.exception.__cause__, RuntimeError)

    def test_package_import_failure_is_reported(self):
        self.write(
            "identity/__init__.py",
            "raise RuntimeError('fixture-secret')\n",
        )
        with self.assertRaisesRegex(
            RouteDiscoveryError, "fixture_controllers.identity"
        ):
            discover_routers(self.package)

    def test_duplicate_path_and_method_are_rejected(self):
        self.controller("a_controller.py", operation="a")
        self.controller("b_controller.py", operation="b")
        with self.assertRaisesRegex(RouteDiscoveryError, "Duplicate route"):
            discover_routers(self.package)

    def test_parameter_names_do_not_hide_duplicate_paths(self):
        self.controller("a_controller.py", path="/items/{id}", operation="a")
        self.controller(
            "b_controller.py",
            path="/items/{item_id}",
            operation="b",
        )
        with self.assertRaisesRegex(RouteDiscoveryError, "Duplicate route"):
            discover_routers(self.package)

    def test_different_methods_on_same_path_are_allowed(self):
        self.controller("a_controller.py", operation="a")
        self.controller("b_controller.py", method="post", operation="b")
        app = FastAPI()
        for router in discover_routers(self.package):
            app.include_router(router)
        self.assertEqual(set(app.openapi()["paths"]["/api/items"]), {"get", "post"})

    def test_duplicate_operation_ids_are_rejected_across_packages(self):
        self.controller("a_controller.py", path="/items")
        self.controller("nested/a_controller.py", path="/other")
        with self.assertRaisesRegex(RouteDiscoveryError, "Duplicate operationId"):
            discover_routers(self.package)

    def test_imported_controller_is_not_registered_twice(self):
        self.write(
            "shared.py",
            "from foundation.http.routing.controller import BaseController, route\n"
            "class SharedController(BaseController):\n"
            "    prefix = '/shared'\n"
            "    @staticmethod\n"
            "    @route('GET', '/ignored', public=True)\n"
            "    async def ignored(): return {}\n",
        )
        name = "identity/item_controller.py"
        self.controller(name)
        target = self.root / name
        target.write_text(
            "from fixture_controllers.shared import SharedController\n"
            + target.read_text()
        )
        app = FastAPI()
        for router in discover_routers(self.package):
            app.include_router(router)
        self.assertEqual(set(app.openapi()["paths"]), {"/api/items"})

    def test_subpackages_are_discovered_without_inferring_prefixes(self):
        self.controller(
            "admin/auth_controller.py",
            path="/admins/login",
            operation="admin_login",
        )
        self.controller(
            "public/auth_controller.py",
            path="/members/login",
            operation="member_login",
        )
        app = FastAPI()
        for router in discover_routers(self.package):
            app.include_router(router)
        self.assertEqual(
            list(app.openapi()["paths"]), ["/api/admins/login", "/api/members/login"]
        )
