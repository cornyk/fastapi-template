"""Exception reporting delegates once without owning alarm resources."""

import asyncio
import unittest
from unittest.mock import AsyncMock

from src.bootstrap.settings import create_exception_handler


class AlarmCallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_system_error_calls_callback_and_business_error_does_not(self):
        callback = AsyncMock()
        handler = create_exception_handler(report_alarm=callback)
        error = ValueError("fixture")
        await handler.report_external(error, boundary="cli", business=True)
        callback.assert_not_awaited()
        await handler.report_external(error, boundary="cli", business=False)
        callback.assert_awaited_once_with(error, boundary="cli")

    async def test_callback_failure_is_logged_without_replacing_original_error(self):
        callback = AsyncMock(side_effect=OSError("fixture unavailable"))
        handler = create_exception_handler(report_alarm=callback)
        error = ValueError("original")
        with self.assertLogs("app", level="ERROR") as logs:
            await handler.report_external(error, boundary="http", business=False)
        callback.assert_awaited_once()
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(str(error), "original")

    async def test_callback_cancellation_propagates(self):
        handler = create_exception_handler(
            report_alarm=AsyncMock(side_effect=asyncio.CancelledError())
        )
        with self.assertRaises(asyncio.CancelledError):
            await handler.report_external(
                ValueError("fixture"), boundary="worker", business=False
            )
