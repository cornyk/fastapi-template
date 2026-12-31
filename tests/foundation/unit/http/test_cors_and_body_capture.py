"""CORS allowlists and the access-log body switch."""

import unittest

from starlette.datastructures import Headers, MutableHeaders

from foundation.http.middleware.access_log import BodyPreview
from foundation.http.middleware.cors import (
    apply_cors_headers,
    cors_preflight,
    validate_origins,
)


def cors(origin, allowed=None):
    response = MutableHeaders()
    apply_cors_headers(Headers({"origin": origin}), response, allowed)
    return response


from tests.foundation.support import payload_logging


class CorsTests(unittest.TestCase):
    def test_without_allowlist_any_valid_origin_is_echoed(self):
        self.assertEqual(
            cors("https://a.example")["access-control-allow-origin"],
            "https://a.example",
        )
        self.assertEqual(cors("not an origin")["access-control-allow-origin"], "*")

    def test_allowlist_echoes_only_listed_origins(self):
        allowed = validate_origins({"https://app.example"})
        self.assertEqual(
            cors("https://app.example", allowed)["access-control-allow-origin"],
            "https://app.example",
        )
        rejected = cors("https://evil.example", allowed)
        self.assertNotIn("access-control-allow-origin", rejected)
        self.assertIn("Origin", rejected["vary"])

    def test_allowlist_entries_must_be_origins(self):
        for origins in ((), ("https://a.example/path",), ("null",), ("*",)):
            with self.subTest(origins=origins), self.assertRaises(ValueError):
                validate_origins(origins)

    def test_browsers_may_reuse_a_preflight_answer(self):
        request = {
            "origin": "https://a.example",
            "access-control-request-method": "PUT",
            "access-control-request-headers": "authorization, content-type",
        }
        response = cors_preflight("OPTIONS", Headers(request))
        self.assertEqual(response.status_code, 204)
        self.assertEqual(response.headers["access-control-max-age"], "7200")
        # The browser keys its cache by method and headers; a rejected request
        # must not be remembered as allowed.
        request["access-control-request-headers"] = "bad header"
        rejected = cors_preflight("OPTIONS", Headers(request))
        self.assertEqual(rejected.status_code, 400)
        self.assertNotIn("access-control-max-age", rejected.headers)


class BodyCaptureTests(unittest.TestCase):
    def setUp(self):
        # 这些用例核对开启 LOG_PAYLOADS 后的内容；默认关闭见 test_log_payloads。
        self.enterContext(payload_logging())

    def test_disabled_capture_records_sizes_only(self):
        preview = BodyPreview(capture=False)
        preview.feed(b'{"password": "secret"}', more=False)
        self.assertEqual(preview.render("application/json"), "[OMITTED bytes=22]")
        empty = BodyPreview(capture=False)
        empty.feed(b"", more=False)
        self.assertEqual(empty.render("application/json"), "-")
        enabled = BodyPreview()
        enabled.feed(b'{"a": 1}', more=False)
        self.assertIn("a", enabled.render("application/json"))


if __name__ == "__main__":
    unittest.main()
