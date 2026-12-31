"""OpenAPI export is an offline command with explicit check semantics."""

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

from fastapi import APIRouter

import cli
from src.bootstrap import commands as module
from src.common import contracts


class ExportOpenAPICommandTests(unittest.TestCase):
    def test_export_rejects_business_path_parameters_before_writing_contract(self):
        paths = (
            {"/api/examples/{example_id}": {"get": {}}},
            {
                "/api/examples": {
                    "delete": {"parameters": [{"name": "example_id", "in": "path"}]}
                }
            },
            {
                "/api/examples": {
                    "parameters": [{"name": "example_id", "in": "path"}],
                    "put": {},
                }
            },
        )
        for routes in paths:
            with (
                self.subTest(routes=routes),
                patch("src.bootstrap.application.create_app"),
                patch(
                    "src.common.contracts.project_openapi",
                    return_value={"paths": routes},
                ),
                self.assertRaisesRegex(ValueError, "Path parameters"),
            ):
                module.render_contract()

    def test_export_accepts_fixed_business_paths_with_query_and_body_inputs(self):
        schema = {
            "paths": {
                "/api/examples": {
                    "delete": {"parameters": [{"name": "example_id", "in": "query"}]},
                    "put": {"requestBody": {"content": {"application/json": {}}}},
                }
            }
        }
        with (
            patch("src.bootstrap.application.create_app"),
            patch("src.common.contracts.project_openapi", return_value=schema),
        ):
            self.assertIn('"/api/examples"', module.render_contract())

    def test_export_and_check_missing_stale_and_matching_contract(self):
        app = Mock()
        schema = {"paths": {"/api/example": {}}}
        with (
            tempfile.TemporaryDirectory() as directory,
            patch("src.bootstrap.application.create_app", return_value=app),
            patch(
                "src.common.contracts.project_openapi",
                return_value=schema,
            ),
            patch.object(
                module,
                "CONTRACT_PATH",
                Path(directory) / "contracts/openapi/openapi.json",
            ),
            patch(
                "src.bootstrap.settings.load_settings",
                side_effect=AssertionError("Must stay offline"),
            ),
            redirect_stdout(io.StringIO()) as output,
        ):
            path = module.CONTRACT_PATH
            self.assertEqual(cli.main(["dev:export_openapi", "--check"]), 1)
            self.assertFalse(path.exists())
            self.assertEqual(cli.main(["dev:export_openapi"]), 0)
            self.assertEqual(json.loads(path.read_text()), schema)
            self.assertEqual(cli.main(["dev:export_openapi", "--check"]), 0)
            path.write_text("stale")
            self.assertEqual(cli.main(["dev:export_openapi", "--check"]), 1)
            self.assertEqual(path.read_text(), "stale")
            self.assertEqual(cli.main(["dev:export_openapi"]), 0)
            self.assertIn("./cli.sh dev:export_openapi", output.getvalue())

    def test_contract_uses_the_routes_registered_on_the_application(self):
        router = APIRouter(prefix="/api", tags=["Fixture"])

        async def example() -> bool:
            return True

        router.add_api_route("/example", example, methods=["GET"])
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(module, "CONTRACT_PATH", Path(directory) / "openapi.json"),
            patch(
                "src.bootstrap.application.discover_routers", return_value=(router,)
            ) as discover,
            # 夹具应用没有项目路由，导航布局替换为只覆盖夹具标签的配置。
            patch.object(contracts, "TAG_GROUPS", (("Fixture", ("Fixture",)),)),
            redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(cli.main(["dev:export_openapi"]), 0)
            discover.assert_called_once()
            saved = json.loads(module.CONTRACT_PATH.read_text())
        self.assertEqual(set(saved["paths"]), {"/api/example"})

    def test_list_includes_export_description_and_help_shows_example(self):
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(["list"]), 0)
        self.assertIn("dev:export_openapi", output.getvalue())
        self.assertIn(
            "Generate or check the OpenAPI contract offline", output.getvalue()
        )
        with redirect_stdout(io.StringIO()) as output, self.assertRaises(SystemExit):
            cli.main(["dev:export_openapi", "--help"])
        self.assertIn("./cli.sh dev:export_openapi", output.getvalue())
