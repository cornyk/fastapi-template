"""Idempotency rules: key and scope formats, request fingerprints, replay decisions."""

import unittest

from foundation.core.idempotency import (
    IdempotencyInProgress,
    IdempotencyKeyReused,
    IdempotencyRecord,
    IdempotencyStatus,
    IdempotentReplay,
    check_key,
    check_scope,
    decide,
    request_fingerprint,
)


class FormatTests(unittest.TestCase):
    def test_keys_and_scopes(self):
        self.assertEqual(check_key("a1B2-c3_d4"), "a1B2-c3_d4")
        for key in ("short", "has space 123", "x" * 129, "中文中文中文中文", 12345678):
            with self.subTest(key=key), self.assertRaises(ValueError):
                check_key(key)
        self.assertEqual(
            check_scope("tenant:3:report.create"), "tenant:3:report.create"
        )
        for scope in ("", "Tenant:3", "a b", "x" * 101):
            with self.subTest(scope=scope), self.assertRaises(ValueError):
                check_scope(scope)


class FingerprintTests(unittest.TestCase):
    def test_same_fields_in_any_order_give_the_same_digest(self):
        first = request_fingerprint({"amount": 1200, "items": [1, 2], "note": "读者"})
        second = request_fingerprint({"note": "读者", "items": [1, 2], "amount": 1200})
        self.assertEqual(first, second)
        self.assertEqual(len(first), 64)
        self.assertNotEqual(first, request_fingerprint({"amount": 1201}))
        # Order inside lists is significant.
        self.assertNotEqual(
            request_fingerprint({"items": [1, 2]}),
            request_fingerprint({"items": [2, 1]}),
        )

    def test_non_json_values_are_rejected(self):
        for value in (object(), float("nan"), {1, 2}):
            with self.subTest(value=repr(value)), self.assertRaises(ValueError):
                request_fingerprint({"value": value})


class DecideTests(unittest.TestCase):
    def test_completed_same_request_replays_the_result_reference(self):
        record = IdempotencyRecord(
            "abc", IdempotencyStatus.COMPLETED, result_type="order", result_id="42"
        )
        self.assertEqual(decide(record, "abc"), IdempotentReplay("order", "42"))

    def test_different_content_or_unfinished_work_is_refused(self):
        with self.assertRaises(IdempotencyKeyReused):
            decide(IdempotencyRecord("abc", IdempotencyStatus.COMPLETED), "xyz")
        with self.assertRaises(IdempotencyInProgress):
            decide(IdempotencyRecord("abc", IdempotencyStatus.PROCESSING), "abc")
        # A reused key is reported even while the first request is running.
        with self.assertRaises(IdempotencyKeyReused):
            decide(IdempotencyRecord("abc", IdempotencyStatus.PROCESSING), "xyz")


if __name__ == "__main__":
    unittest.main()
