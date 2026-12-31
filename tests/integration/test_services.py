"""只读检查 .env.test 中填写的每个连接；不写入结构或数据。"""

import unittest

from foundation.core.config.settings import Settings
from foundation.core.resources.runtime import probe
from src.bootstrap.settings import SERVICE_PROVIDERS
from tests.foundation.support import service_values


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_every_configured_service_is_reachable(self):
        settings = Settings.from_mapping(service_values(), providers=SERVICE_PROVIDERS)
        if not any(settings.profiles(provider) for provider in SERVICE_PROVIDERS):
            self.skipTest("No service configured in .env.test")
        report = await probe(settings)
        self.assertEqual({label: "ok" for label in report}, report)


if __name__ == "__main__":
    unittest.main()
