"""Opt-in MySQL driver checks against a disposable MySQL container.

Covers sessions and transactions through the shared Database adapter, the
readiness probe, and the safe reasons for rejected credentials.
"""

import os
import unittest

from sqlalchemy import text

from foundation.core.config.settings import Settings
from foundation.core.resources.runtime import open_runtime
from foundation.services.database.provider import DATABASE
from tests.foundation.support import start_disposable_mysql


@unittest.skipUnless(
    os.environ.get("RUN_MYSQL_INTEGRATION") == "1",
    "Set RUN_MYSQL_INTEGRATION=1 to launch disposable MySQL",
)
class MySqlDriverIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.server = await start_disposable_mysql(self)

    def settings(self, **overrides):
        return Settings.from_mapping(
            self.server.env() | overrides, providers=(DATABASE,)
        )

    async def test_sessions_commit_roll_back_and_probe(self):
        async with open_runtime(self.settings()) as runtime:
            self.assertEqual(await runtime.diagnose(), {"mysql": "ok"})
            database = runtime.get(DATABASE)
            async with database.session() as session, session.begin():
                await session.exec(
                    text(
                        "CREATE TABLE notes (id BIGINT AUTO_INCREMENT PRIMARY KEY, "
                        "body VARCHAR(50) NOT NULL, created_at BIGINT NOT NULL, "
                        "deleted_at BIGINT NOT NULL DEFAULT 0)"
                    )
                )
            async with database.session() as session, session.begin():
                await session.exec(
                    text("INSERT INTO notes (body, created_at) VALUES ('kept', 1)")
                )
            with self.assertRaises(RuntimeError):
                async with database.session() as session, session.begin():
                    await session.exec(
                        text("INSERT INTO notes (body, created_at) VALUES ('lost', 2)")
                    )
                    raise RuntimeError("roll back")
            async with database.session() as session:
                rows = (
                    await session.exec(
                        text("SELECT body, created_at, deleted_at FROM notes")
                    )
                ).all()
        self.assertEqual([tuple(row) for row in rows], [("kept", 1, 0)])

    async def test_rejected_credentials_have_a_safe_reason(self):
        config = self.settings(DATABASE_DEFAULT_PASSWORD="wrong-password")
        async with open_runtime(config) as runtime:
            with self.assertLogs("app", "WARNING") as logs:
                report = await runtime.diagnose()
        self.assertEqual(
            report,
            {
                "mysql": "unavailable: MySQL rejected the credentials or database "
                "access; check DATABASE_<NAME>_USERNAME, DATABASE_<NAME>_PASSWORD "
                "and the user's grants"
            },
        )
        self.assertNotIn("wrong-password", str(logs.output))


if __name__ == "__main__":
    unittest.main()
