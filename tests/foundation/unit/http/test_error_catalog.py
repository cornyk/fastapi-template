"""Error catalog: one table answers code -> status and status -> code."""

import unittest

from foundation.http.responses.catalog import ErrorCatalog, ErrorEntry

ENTRIES = (
    ErrorEntry(-1000, "Internal error", 500),
    ErrorEntry(-1001, "Invalid request", 422),
    ErrorEntry(-1002, "Not found", 404),
    ErrorEntry(-1005, "Unavailable", 503),
    ErrorEntry(-2001, "Version changed", 409),
)


def catalog(**overrides):
    options = {
        "by_status": {404: -1002, 503: -1005},
        "client_default": -1001,
        "server_default": -1000,
    }
    return ErrorCatalog(ENTRIES, **(options | overrides))


class ErrorCatalogTests(unittest.TestCase):
    def test_both_directions_come_from_one_table(self):
        errors = catalog()
        self.assertEqual(errors.statuses[-2001], 409)
        self.assertEqual(errors.resolve(404), (-1002, "Not found"))
        self.assertEqual(errors.resolve(503), (-1005, "Unavailable"))
        # Other statuses fall back by class.
        self.assertEqual(errors.resolve(405), (-1001, "Invalid request"))
        self.assertEqual(errors.resolve(502), (-1000, "Internal error"))
        with self.assertRaises(ValueError):
            errors.resolve(200)

    def test_inconsistent_declarations_are_rejected(self):
        for overrides in (
            {"by_status": {404: -2001}},  # -2001 declares 409, not 404
            {"by_status": {404: -9999}},  # unknown code
            {"client_default": -1000},  # a 5xx code as the 4xx default
            {"server_default": -1001},
        ):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                catalog(**overrides)
        with self.assertRaises(ValueError):
            ErrorCatalog(
                (*ENTRIES, ErrorEntry(-2001, "Again", 409)),
                by_status={},
                client_default=-1001,
                server_default=-1000,
            )
        for bad in ((1, "x", 400), (-1, "", 400), (-1, "x", 200)):
            with self.subTest(entry=bad), self.assertRaises((ValueError, TypeError)):
                ErrorEntry(*bad)


if __name__ == "__main__":
    unittest.main()
