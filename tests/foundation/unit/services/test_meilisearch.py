"""Meilisearch async HTTP protocol and authentication probes."""

import json
import unittest
from unittest.mock import patch

import httpx

from foundation.services.meilisearch.client import MeilisearchClient
from foundation.services.meilisearch.provider import MEILISEARCH
from tests.foundation.support import settings


class MeilisearchClientTests(unittest.IsolatedAsyncioTestCase):
    def search(self, handler):
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        search = MeilisearchClient(settings().profile(MEILISEARCH), client=client)
        self.addAsyncCleanup(search.close)
        return search, client

    async def test_health_checks_authenticated_index_read(self):
        paths = []

        async def respond(request):
            paths.append(request.url.path)
            self.assertEqual(request.headers["Authorization"], "Bearer search-secret")
            if request.url.path == "/health":
                return httpx.Response(200, json={"status": "available"})
            self.assertEqual(request.url.params["limit"], "0")
            return httpx.Response(200, json={"results": []})

        search, _ = self.search(respond)
        self.assertTrue(await search.ping())
        self.assertEqual(paths, ["/health", "/indexes"])

    async def test_search_only_keys_probe_one_index_with_an_empty_search(self):
        requests = []

        async def respond(request):
            requests.append((request.method, request.url.path, request.content))
            if request.url.path == "/health":
                return httpx.Response(200, json={"status": "available"})
            return httpx.Response(200, json={"hits": []})

        client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
        config = settings(MEILISEARCH_DEFAULT_PROBE_INDEX="products").profile(
            MEILISEARCH
        )
        search = MeilisearchClient(config, client=client)
        self.addAsyncCleanup(search.close)
        self.assertTrue(await search.ping())
        self.assertEqual(requests[1][:2], ("POST", "/indexes/products/search"))
        self.assertEqual(json.loads(requests[1][2]), {"q": "", "limit": 0})

    async def test_public_health_success_does_not_hide_invalid_key(self):
        async def respond(request):
            return (
                httpx.Response(200, json={"status": "available"})
                if request.url.path == "/health"
                else httpx.Response(401)
            )

        search, _ = self.search(respond)
        with self.assertRaises(httpx.HTTPStatusError):
            await search.ping()

    async def test_unavailable_health_stops_probe(self):
        paths = []

        async def respond(request):
            paths.append(request.url.path)
            return httpx.Response(200, json={"status": "unavailable"})

        search, _ = self.search(respond)
        self.assertFalse(await search.ping())
        self.assertEqual(paths, ["/health"])

    async def test_requests_preserve_payload_and_close_owned_pool(self):
        requests = []

        async def respond(request):
            requests.append(request)
            return httpx.Response(200, json={"uid": "products"})

        search, client = self.search(respond)
        response = await search.request("GET", "/indexes/products")
        self.assertEqual(response.json(), {"uid": "products"})
        await search.request(
            "POST", "/indexes/products/search", json={"q": "dress", "limit": 10}
        )
        await search.request(
            "POST", "/indexes/products/documents/delete-batch", json=[3, 5]
        )
        self.assertEqual(requests[0].url.path, "/indexes/products")
        self.assertEqual(requests[1].method, "POST")
        self.assertEqual(json.loads(requests[1].content), {"q": "dress", "limit": 10})
        # Document writes and batch deletes send JSON arrays.
        self.assertEqual(json.loads(requests[2].content), [3, 5])
        await search.close()
        self.assertTrue(client.is_closed)

    async def test_request_refuses_external_urls(self):
        async def respond(request):
            self.fail("Invalid destinations must not reach transport")

        search, _ = self.search(respond)
        for path in (
            "https://external.test/health",
            "//external.test/health",
            "health",
        ):
            with self.subTest(path=path), self.assertRaises(ValueError):
                await search.request("GET", path)

    def test_pool_limits_follow_the_profile(self):
        config = settings(MEILISEARCH_MAX_CONNECTIONS="6").profile(MEILISEARCH)
        with patch(
            "foundation.services.meilisearch.client.httpx.AsyncClient"
        ) as client_type:
            MeilisearchClient(config)
        limits = client_type.call_args.kwargs["limits"]
        self.assertEqual(
            (limits.max_connections, limits.max_keepalive_connections), (6, 3)
        )
