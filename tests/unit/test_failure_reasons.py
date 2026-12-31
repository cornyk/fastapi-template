"""宿主对基础设施故障的提示：命令与 Worker 边界在调用栈后附 provider 提示，API 启动校验必需连接。"""

import io
import unittest
from contextlib import redirect_stderr

import httpx

from foundation.core.config.settings import ConfigurationError, require_profiles
from foundation.core.exceptions.server_error import ServerError
from foundation.core.resources.runtime import StartupCheckError
from foundation.entry import console
from foundation.services.meilisearch.client import (
    MeilisearchStatusError,
    MeilisearchUnreachableError,
)
from src.bootstrap.application import API_REQUIRED_PROFILES
from src.bootstrap.settings import (
    create_exception_handler,
    project_settings_from_mapping,
)
from src.common import response_def as codes
from src.exceptions.exception_handler import ExceptionHandler
from tests.support import ENV, isolated_logging

_REQUEST = httpx.Request(
    "GET",
    "http://search.invalid/indexes",
    headers={"Authorization": "Bearer real-secret-key"},
)


def _rejected_key() -> MeilisearchStatusError:
    return MeilisearchStatusError(
        "Meilisearch returned HTTP 403",
        request=_REQUEST,
        response=httpx.Response(
            403, json={"code": "invalid_api_key"}, request=_REQUEST
        ),
    )


class BoundaryReasonTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.logs = self.enterContext(isolated_logging())

    def run_guarded(self, error, handler=None):
        def fail():
            raise error

        stderr = io.StringIO()
        with redirect_stderr(stderr), self.assertLogs("app", level="ERROR"):
            status = console.guarded(
                fail,
                exception_handler=handler
                or create_exception_handler(log_dir=self.logs),
            )
        return status, stderr.getvalue()

    def test_known_service_failure_prints_the_provider_reason(self):
        # 业务层包装为 ServerError 后，边界仍沿异常链找到 provider 的原因。
        wrapped = ServerError(
            codes.RESPCODE_SERVICE_UNAVAILABLE, codes.RESPMSG_SERVICE_UNAVAILABLE
        )
        wrapped.__cause__ = _rejected_key()
        for error in (_rejected_key(), wrapped):
            with self.subTest(error=type(error).__name__):
                status, output = self.run_guarded(error)
                self.assertEqual(status, 1)
                # 调用栈之后最后一行为 provider 给出的提示，只指出应检查的配置项。
                self.assertIn("Traceback (most recent call last)", output)
                self.assertEqual(
                    output.splitlines()[-1],
                    "Hint: Meilisearch rejected the API key "
                    "(HTTP 403 invalid_api_key); check MEILISEARCH_<NAME>_API_KEY "
                    "and the actions the key allows",
                )

    def test_unknown_failure_prints_the_traceback_without_a_hint(self):
        status, output = self.run_guarded(ValueError("fixture failure"))
        self.assertEqual(status, 1)
        self.assertIn("ValueError: fixture failure", output)
        self.assertNotIn("Hint:", output)

    def test_strict_startup_failure_is_a_configuration_error(self):
        # Worker 与命令在严格启动检查失败时按配置错误处理：退出 2 并输出原因。
        error = StartupCheckError(
            "Startup check failed: redis: Redis timed out; check REDIS_<NAME>_HOST"
        )
        status, output = self.run_guarded(error)
        self.assertEqual(status, 2)
        self.assertEqual(
            output,
            "Configuration error: Startup check failed: redis: Redis timed out; "
            "check REDIS_<NAME>_HOST\n",
        )

    def test_a_failing_description_keeps_the_type_and_exit_code(self):
        class Broken(ExceptionHandler):
            def describe_failure(self, error):
                raise RuntimeError("diagnostics bug")

        handler = Broken(log_dir=self.logs, providers=())
        status, output = self.run_guarded(_rejected_key(), handler)
        self.assertEqual(status, 1)
        self.assertIn("MeilisearchStatusError: Meilisearch returned HTTP 403", output)
        self.assertNotIn("Hint:", output)

    async def test_async_boundary_prints_the_same_reason(self):
        async def fail():
            raise MeilisearchUnreachableError("x", request=_REQUEST)

        stderr = io.StringIO()
        with redirect_stderr(stderr), self.assertLogs("app", level="ERROR"):
            status = await console.guarded_async(
                fail, exception_handler=create_exception_handler(log_dir=self.logs)
            )
        self.assertEqual(status, 1)
        output = stderr.getvalue()
        self.assertIn("Hint: Meilisearch is unreachable;", output)


class RequiredConnectionTests(unittest.TestCase):
    def test_api_requires_declared_connections_to_be_configured(self):
        # create_app 把 API_REQUIRED_PROFILES 交给资源作用域，启动时按此校验
        # （见 test_application_resources）；这里核对声明本身拒绝漏配的连接。
        values = {
            key: value for key, value in ENV.items() if not key.startswith("REDIS_")
        }
        with self.assertRaisesRegex(ConfigurationError, "REDIS_DEFAULT_HOST: required"):
            require_profiles(
                project_settings_from_mapping(values), API_REQUIRED_PROFILES
            )
        # 完整配置照常通过；只校验配置存在，不做网络探测。
        require_profiles(project_settings_from_mapping(ENV), API_REQUIRED_PROFILES)


if __name__ == "__main__":
    unittest.main()
