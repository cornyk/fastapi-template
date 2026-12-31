"""Named dependencies share execution sessions without owning global resources."""

import asyncio
import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
from fastapi import Depends, FastAPI
from sqlmodel.ext.asyncio.session import AsyncSession

from foundation.core.resources.bindings import get_runtime
from foundation.core.resources.injection import invoke
from foundation.core.resources.runtime import Runtime
from foundation.services.database.provider import get_db
from foundation.services.meilisearch.provider import get_meilisearch
from foundation.services.queue.provider import get_queue
from foundation.services.redis.client import RedisClient
from foundation.services.redis.provider import get_redis
from tests.foundation.support import settings


class NamedResourceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.opened = []
        self.closed = []
        self.default_cache = RedisClient()
        self.named_cache = RedisClient()
        self.default_cache.aclose = AsyncMock()
        self.named_cache.aclose = AsyncMock()
        self.search = object()
        self.queue = object()
        self.runtime = Runtime(
            settings(),
            {
                "database": {
                    name: self.database(name) for name in ("default", "reporting")
                },
                "redis": {"default": self.default_cache, "sessions": self.named_cache},
                "meilisearch": {"product": self.search},
                "queue": {"events": self.queue},
            },
        )

        async def runtime():
            return self.runtime

        self.overrides = {get_runtime: runtime}

    def database(self, name):
        @asynccontextmanager
        async def session():
            value = AsyncSession()
            self.opened.append((name, value))
            try:
                async with value:
                    yield value
            finally:
                self.assertFalse(value.in_transaction())
                self.closed.append((name, value))

        return SimpleNamespace(session=session)

    async def test_default_and_same_name_share_but_other_executions_are_isolated(self):
        async def handler(
            default=Depends(get_db()),
            explicit=Depends(get_db("default")),
            first=Depends(get_db("reporting")),
            second=Depends(get_db("reporting")),
        ):
            self.assertIs(default, explicit)
            self.assertIs(first, second)
            self.assertIsNot(default, first)
            await default.begin()
            await first.begin()
            return default, first

        one = await invoke(handler, dependency_overrides=self.overrides)
        two = await invoke(handler, dependency_overrides=self.overrides)
        self.assertIsNot(one[0], two[0])
        self.assertIsNot(one[1], two[1])
        self.assertEqual(len(self.opened), 4)
        self.assertEqual(len(self.closed), 4)

    async def test_named_pools_are_borrowed_and_raw_redis_matches_cache(self):
        async def handler(
            default=Depends(get_redis()),
            cache=Depends(get_redis("sessions")),
            raw=Depends(get_redis("sessions")),
            search=Depends(get_meilisearch("product")),
            queue=Depends(get_queue("events")),
        ):
            self.assertIs(default, self.default_cache)
            self.assertIs(cache, self.named_cache)
            self.assertIs(raw, cache)
            self.assertIs(search, self.search)
            self.assertIs(queue, self.queue)

        await invoke(handler, dependency_overrides=self.overrides)
        self.named_cache.aclose.assert_not_awaited()
        self.default_cache.aclose.assert_not_awaited()

    async def test_missing_connection_fails_without_fallback_and_closes_prior_session(
        self,
    ):
        async def handler(first=Depends(get_db()), missing=Depends(get_db("missing"))):
            self.fail("Missing profile must prevent execution")

        with self.assertRaises(KeyError):
            await invoke(handler, dependency_overrides=self.overrides)
        self.assertEqual(len(self.opened), 1)
        self.assertEqual(self.closed, self.opened)

    async def test_override_targets_only_the_selected_profile(self):
        replacement = object()

        async def replace():
            return replacement

        async def handler(
            default=Depends(get_db()), named=Depends(get_db("reporting"))
        ):
            self.assertIs(named, replacement)
            self.assertIsNot(default, replacement)

        await invoke(
            handler,
            dependency_overrides={**self.overrides, get_db("reporting"): replace},
        )
        self.assertEqual([name for name, _ in self.opened], ["default"])

    async def test_failure_and_cancellation_close_both_sessions(self):
        async def handler(
            failure, first=Depends(get_db()), second=Depends(get_db("reporting"))
        ):
            await first.begin()
            await second.begin()
            raise failure

        for error in (ValueError("fixture"), asyncio.CancelledError()):
            with self.assertRaises(type(error)) as caught:
                await invoke(handler, error, dependency_overrides=self.overrides)
            self.assertIs(caught.exception, error)
        self.assertEqual(len(self.opened), 4)
        self.assertEqual(len(self.closed), 4)

    async def test_concurrent_executions_do_not_share_named_sessions(self):
        ready = asyncio.Event()
        sessions = []

        async def handler(session=Depends(get_db("reporting"))):
            sessions.append(session)
            if len(sessions) == 2:
                ready.set()
            await asyncio.wait_for(ready.wait(), 2)
            return session

        first, second = await asyncio.gather(
            invoke(handler, dependency_overrides=self.overrides),
            invoke(handler, dependency_overrides=self.overrides),
        )
        self.assertIsNot(first, second)
        self.assertEqual(len(self.closed), 2)

    async def test_http_uses_named_session_without_exposing_connection_as_input(self):
        app = FastAPI()
        app.dependency_overrides.update(self.overrides)

        @app.get("/fixture")
        async def route(
            first=Depends(get_db("reporting")), second=Depends(get_db("reporting"))
        ):
            self.assertIs(first, second)
            return {"shared": True}

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test.invalid"
        ) as client:
            response = await client.get("/fixture?name=missing")
        self.assertEqual(response.json(), {"shared": True})
        self.assertEqual([name for name, _ in self.opened], ["reporting"])
        self.assertEqual(self.closed, self.opened)
        self.assertNotIn("parameters", app.openapi()["paths"]["/fixture"]["get"])

    def test_connection_names_are_explicit_lowercase_identifiers(self):
        for factory in (get_db, get_redis, get_redis, get_meilisearch, get_queue):
            for name in ("", "Reporting", " reporting", "a-b", None):
                with (
                    self.subTest(factory=factory.__name__, name=name),
                    self.assertRaises(ValueError),
                ):
                    factory(name)
