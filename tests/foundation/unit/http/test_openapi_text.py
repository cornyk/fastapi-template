"""Channel OpenAPI documents: English defaults and host translations."""

import json
import unittest

from fastapi import FastAPI

from foundation.http.responses import doc_text
from foundation.http.responses.metadata import REQUEST_ID_HEADERS
from foundation.http.responses.models import EmptyResponseData, SuccessResponse
from foundation.http.routing.openapi import channel_openapi


def build_app() -> FastAPI:
    app = FastAPI()

    @app.get(
        "/api/demo/ping",
        response_model=SuccessResponse[EmptyResponseData],
        responses={200: {"headers": REQUEST_ID_HEADERS}},
    )
    async def ping() -> SuccessResponse[EmptyResponseData]:
        return SuccessResponse(data=EmptyResponseData())

    @app.get(
        "/api/demo/secret",
        tags=["Secret"],
        operation_id="secret",
        openapi_extra={"security": [{"Bearer": []}]},
    )
    async def secret() -> dict[str, str]:
        return {}

    @app.get("/api/demo/open", tags=["Open"], operation_id="open")
    async def open_endpoint() -> dict[str, str]:
        return {}

    return app


class ChannelOpenApiTextTests(unittest.TestCase):
    def test_defaults_are_english_and_translations_replace_them(self):
        app = build_app()
        english = json.dumps(channel_openapi(app, prefix="/api/", title="Demo"))
        self.assertIn(doc_text.SUCCESS_TITLE, english)
        self.assertIn(doc_text.REQUEST_ID_HEADER_DESCRIPTION, english)
        self.assertTrue(english.isascii())

        translated = channel_openapi(
            app,
            prefix="/api/",
            title="Demo",
            text={
                doc_text.SUCCESS_TITLE: "Erfolg",
                doc_text.REQUEST_ID_HEADER_DESCRIPTION: "Anfrage-ID",
            },
        )
        rendered = json.dumps(translated)
        self.assertIn("Erfolg", rendered)
        self.assertIn("Anfrage-ID", rendered)
        self.assertNotIn(doc_text.SUCCESS_TITLE, rendered)
        # Untranslated defaults stay, and the English document is cached apart.
        self.assertIn(doc_text.EMPTY_DATA_TITLE, rendered)
        self.assertIn(
            doc_text.SUCCESS_TITLE,
            json.dumps(channel_openapi(app, prefix="/api/", title="Demo")),
        )

    def test_unknown_or_empty_translations_are_rejected(self):
        app = build_app()
        for text in ({"Not a foundation text": "x"}, {doc_text.DATA_TITLE: ""}):
            with self.subTest(text=text), self.assertRaises(ValueError):
                channel_openapi(app, prefix="/api/", title="Demo", text=text)


class ChannelOpenApiGroupingTests(unittest.TestCase):
    def test_tag_groups_order_tags_and_badges_mark_access(self):
        schema = channel_openapi(
            build_app(),
            prefix="/api/",
            title="Demo",
            tag_groups=(("Members", ("Secret",)), ("Visitors", ("Open",))),
            access_badges=({"name": "Public", "color": "green"}, {"name": "Login"}),
        )
        self.assertEqual([tag["name"] for tag in schema["tags"]], ["Secret", "Open"])
        self.assertEqual(
            schema["x-tagGroups"],
            [
                {"name": "Members", "tags": ["Secret"]},
                {"name": "Visitors", "tags": ["Open"]},
            ],
        )
        paths = schema["paths"]
        public = [{"name": "Public", "color": "green"}]
        self.assertEqual(paths["/api/demo/open"]["get"]["x-badges"], public)
        self.assertEqual(paths["/api/demo/ping"]["get"]["x-badges"], public)
        self.assertEqual(
            paths["/api/demo/secret"]["get"]["x-badges"], [{"name": "Login"}]
        )

    def test_defaults_keep_sorted_tags_without_extensions(self):
        schema = channel_openapi(build_app(), prefix="/api/", title="Demo")
        self.assertEqual([tag["name"] for tag in schema["tags"]], ["Open", "Secret"])
        self.assertNotIn("x-tagGroups", schema)
        self.assertNotIn("x-badges", schema["paths"]["/api/demo/open"]["get"])

    def test_featured_tag_adds_section_without_removing_module_tag(self):
        schema = channel_openapi(
            build_app(),
            prefix="/api/",
            title="Demo",
            tag_groups=(("Start", ("Sign in",)), ("All", ("Secret", "Open"))),
            featured_tags=(("Sign in", "Steps to sign in.", ("open",)),),
        )
        self.assertEqual(
            schema["paths"]["/api/demo/open"]["get"]["tags"], ["Sign in", "Open"]
        )
        self.assertEqual(
            schema["tags"][0], {"name": "Sign in", "description": "Steps to sign in."}
        )
        self.assertEqual(schema["tags"][1:], [{"name": "Secret"}, {"name": "Open"}])
        for featured in (
            (("Sign in", "Steps.", ("missing",)),),  # unknown operation id
            (("Open", "Steps.", ("open",)),),  # clashes with a module tag
            (("Sign in", "", ("open",)),),  # empty description
        ):
            with self.subTest(featured=featured), self.assertRaises(ValueError):
                channel_openapi(
                    build_app(), prefix="/api/", title="Demo", featured_tags=featured
                )

    def test_invalid_groupings_are_rejected(self):
        for groups in (
            (("Members", ("Secret",)),),  # Open is ungrouped
            (("All", ("Secret", "Open", "Unused")),),  # unused tag
            (("A", ("Secret", "Open")), ("B", ("Open",))),  # duplicate
            (("", ("Secret", "Open")),),  # empty name
        ):
            with self.subTest(groups=groups), self.assertRaises(ValueError):
                channel_openapi(
                    build_app(), prefix="/api/", title="Demo", tag_groups=groups
                )
        for badges in (({"name": ""}, {"name": "Login"}), ({"name": "Public"},)):
            with self.subTest(badges=badges), self.assertRaises(ValueError):
                channel_openapi(
                    build_app(), prefix="/api/", title="Demo", access_badges=badges
                )


if __name__ == "__main__":
    unittest.main()
