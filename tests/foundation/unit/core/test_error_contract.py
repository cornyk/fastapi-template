"""Errors carry application facts and optional public data; hosts own transport status and retries."""

import unittest

from foundation.core.exceptions import server_error
from foundation.core.exceptions.business_error import BusinessError


class ErrorContractTests(unittest.TestCase):
    def test_business_error_has_no_http_or_retry_fields(self):
        error = BusinessError(-1003, "Conflict")
        self.assertEqual((error.code, error.message), (-1003, "Conflict"))
        self.assertIsNone(error.data)
        for field in ("status_code", "headers", "retryable"):
            self.assertFalse(hasattr(error, field), field)
        with self.assertRaises(TypeError):
            BusinessError(-1003, "Conflict", status_code=409)

    def test_public_data_is_keyword_only(self):
        data = {"line_ids": [1, 2]}
        self.assertIs(BusinessError(-1003, "Conflict", data=data).data, data)
        with self.assertRaises(TypeError):
            BusinessError(-1003, "Conflict", data)  # type: ignore[misc]

    def test_system_error_carries_code_message_and_native_cause(self):
        self.assertTrue(hasattr(server_error, "ServerError"))
        cause = OSError("fixture dependency failure")
        try:
            raise server_error.ServerError(
                -1005, "Service temporarily unavailable"
            ) from cause
        except server_error.ServerError as error:
            self.assertEqual(error.code, -1005)
            self.assertEqual(error.message, "Service temporarily unavailable")
            self.assertIs(error.__cause__, cause)
            self.assertIsNotNone(error.__traceback__)
            self.assertIsNone(error.data)
            for field in ("status_code", "headers", "retryable"):
                self.assertFalse(hasattr(error, field), field)
