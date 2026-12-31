"""HTTP to SQL to daily files, using an isolated SQLite engine and no external services."""

import logging
import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import patch

from fastapi import APIRouter
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlmodel import Session, create_engine

from foundation.core.logging.writer import flush_logs, shutdown_logging
from foundation.http.responses.api_response import ApiResponse
from foundation.services.database.sql_log import install_sql_logging
from tests.foundation.support import (
    FixtureHandler,
    payload_logging,
    resolve_http_error,
    settings,
)
from tests.foundation.support import build_app as create_app


class LogEndToEndTests(unittest.TestCase):
    def test_request_sql_and_failure_share_ids_in_daily_files(self):
        self.check_daily_files(payloads=True)

    def test_default_daily_files_never_contain_payload_values(self):
        self.check_daily_files(payloads=False)

    def check_daily_files(self, *, payloads):
        self.enterContext(payload_logging(payloads))
        names = (
            "",
            "app",
            "access",
            "sql",
            "sql_err",
            "redis",
            "redis_err",
        )
        snapshots = [
            (
                logging.getLogger(name),
                list(logging.getLogger(name).handlers),
                logging.getLogger(name).level,
                logging.getLogger(name).propagate,
            )
            for name in names
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = create_engine(f"sqlite:///{root / 'test.db'}")
            install_sql_logging(database, "default")
            router = APIRouter()

            @router.post("/sample")
            def sample(body: dict):
                with Session(database) as session:
                    value = session.execute(
                        text("SELECT :number"), {"number": body["number"]}
                    ).scalar()
                return ApiResponse.success({"number": value})

            @router.get("/broken")
            def broken():
                with Session(database) as session:
                    session.execute(
                        text("SELECT :password FROM missing_table"),
                        {"password": "never-visible"},
                    )

            @asynccontextmanager
            async def runtime(config, factories=None, *, required=()):
                yield object()

            try:
                with (
                    patch("foundation.core.resources.scope.open_runtime", runtime),
                    TestClient(
                        create_app(
                            settings(LOG_PAYLOADS=str(payloads).lower()),
                            routers=[router],
                            log_dir=root,
                            error_resolver=resolve_http_error,
                            exception_handler=FixtureHandler(),
                        )
                    ) as client,
                ):
                    response = client.post(
                        "/sample?label=demo",
                        json={"number": 42},
                        headers={"X-Request-ID": "req-success"},
                    )
                    self.assertEqual(
                        response.json(),
                        {"code": 0, "message": "success", "data": {"number": 42}},
                    )
                    self.assertEqual(response.headers["X-Request-ID"], "req-success")
                    failure = client.get(
                        "/broken", headers={"X-Request-ID": "req-failure"}
                    )
                    self.assertEqual(failure.status_code, 500)
                self.assertTrue(flush_logs())
                logs = {
                    kind: next(root.glob(f"{kind}_[0-9]*.log")).read_text()
                    for kind in ("access", "sql", "sql_err", "error")
                }
                for kind in ("access", "sql_err", "error"):
                    self.assertIn("[req-failure]", logs[kind])
                if not payloads:
                    everything = "".join(p.read_text() for p in root.glob("*.log"))
                    self.assertIn("SELECT ? FROM missing_table", logs["sql_err"])
                    self.assertIn("[OMITTED bytes=", logs["access"])
                    for value in ("never-visible", "number:42", "SELECT 42", "demo"):
                        self.assertNotIn(value, everything)
                    return
                self.assertIn(
                    'BODY:{number:42},STATUS:200,RESPONSE:{code:0,message:"success",data:{number:42}}',
                    logs["access"],
                )
                self.assertIn('QUERY:{label:"demo"}', logs["access"])
                self.assertRegex(
                    logs["sql"], r"\[req-success\]\[default\]\[[0-9.]+ms\]SELECT 42"
                )
                self.assertNotIn("never-visible", logs["access"])
                self.assertIn("never-visible", logs["error"])
                self.assertIn(
                    "SELECT 'never-visible' FROM missing_table", logs["sql_err"]
                )
                self.assertIn("Traceback (most recent call last):", logs["sql_err"])
                self.assertIn("Traceback (most recent call last):", logs["error"])
                self.assertEqual(len(logs["access"].splitlines()), 2)
            finally:
                shutdown_logging(directory=directory)
                database.dispose()
                for logger, handlers, level, propagate in snapshots:
                    for handler in logger.handlers[:]:
                        if handler not in handlers:
                            handler.close()
                    logger.handlers = handlers
                    logger.setLevel(level)
                    logger.propagate = propagate
