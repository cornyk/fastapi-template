"""The public root acknowledges the request with an empty data object."""

import json
import unittest

from src.bootstrap.application import create_app
from tests.support import isolated_logging, settings


class RootTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(isolated_logging())

    async def test_root_returns_success_envelope_and_request_id(self):
        app = create_app(settings())
        sent = []
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/",
            "raw_path": b"/",
            "query_string": b"",
            "root_path": "",
            "headers": [],
            "client": ("127.0.0.1", 12345),
            "server": ("127.0.0.1", 8018),
        }

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message):
            sent.append(message)

        await app(scope, receive, send)
        response = next(
            message for message in sent if message["type"] == "http.response.start"
        )
        body = b"".join(
            message.get("body", b"")
            for message in sent
            if message["type"] == "http.response.body"
        )
        headers = dict(response["headers"])

        self.assertEqual(response["status"], 200)
        self.assertEqual(
            json.loads(body),
            {
                "code": 0,
                "message": "success",
                "data": {},
            },
        )
        self.assertIn(b"x-request-id", headers)


if __name__ == "__main__":
    unittest.main()
