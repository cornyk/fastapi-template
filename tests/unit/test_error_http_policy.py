"""项目异常处理器按登记的错误码映射 HTTP 状态与协议头。"""

import unittest

from foundation.core.exceptions.business_error import BusinessError
from foundation.core.exceptions.server_error import ServerError
from src.bootstrap.settings import create_exception_handler


class ProjectErrorPolicyTests(unittest.TestCase):
    def test_project_handler_maps_registered_codes_to_http_policy(self):
        cases = [
            (ServerError, -1000, 500),
            (BusinessError, -1001, 422),
            (BusinessError, -1002, 404),
            (BusinessError, -1003, 409),
            (BusinessError, -1004, 429),
            (ServerError, -1005, 503),
            (BusinessError, -2001, 401),
            (BusinessError, -2002, 401),
            (BusinessError, -2003, 403),
        ]
        for error_type, code, expected in cases:
            with self.subTest(code=code):
                status, headers = create_exception_handler().resolve_error_http_policy(
                    error_type(code, "Fixture message")
                )
                self.assertEqual(status, expected)
                if expected == 401:
                    self.assertEqual(
                        headers,
                        {"WWW-Authenticate": "Bearer"},
                    )
                else:
                    self.assertEqual(headers, {})

    def test_unknown_or_misclassified_codes_keep_category_fallback(self):
        for error, expected in (
            (BusinessError(-9999, "Fixture business failure"), 400),
            (ServerError(-9999, "Fixture system failure"), 500),
            (ServerError(-2001, "Fixture mismatched code"), 500),
            (BusinessError(-1005, "Fixture mismatched code"), 400),
        ):
            with self.subTest(error=error):
                self.assertEqual(
                    create_exception_handler().resolve_error_http_policy(error),
                    (expected, {}),
                )
