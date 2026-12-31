"""Opt-in, read-only checks against operator-configured services; no schema or data writes."""

import os
import unittest

from foundation.core.config.settings import load_settings
from foundation.core.resources.runtime import open_runtime
from src.bootstrap.settings import DEFAULT_ENV_FILE, SERVICE_PROVIDERS


@unittest.skipUnless(
    os.environ.get("RUN_SERVICE_TESTS") == "1",
    "Set RUN_SERVICE_TESTS=1 to check configured real services",
)
class ServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_four_services_are_reachable(self):

        config = load_settings(
            os.environ.get("SERVICE_ENV_FILE", str(DEFAULT_ENV_FILE)),
            providers=SERVICE_PROVIDERS,
        )
        async with open_runtime(
            config, required=[(provider, "default") for provider in SERVICE_PROVIDERS]
        ) as runtime:
            result = await runtime.health()
        self.assertEqual(
            result,
            {
                "postgresql": "ok",
                "redis": "ok",
                "meilisearch": "ok",
                "beanstalkd": "ok",
            },
        )


if __name__ == "__main__":
    unittest.main()
