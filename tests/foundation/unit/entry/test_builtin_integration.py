"""The integration runner isolates its services in disposable containers, propagates failures and always cleans up.

The command is built from the foundation factory with fixture paths, images
and flags; the project wiring is checked in tests/unit/test_integration_check.py.
"""

import argparse
import asyncio
import io
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, patch

from foundation.entry.cli.builtin import integration as module

ROOT = Path("/fixture/backend")
POSTGRES_IMAGE = "postgres:fixture"
REDIS_IMAGE = "redis:fixture"
QUEUE_IMAGE = "queue:fixture"
MYSQL_IMAGE = "mysql:fixture"
SCOPES = {
    "app": ("tests/integration",),
    "foundation": ("tests/foundation/integration",),
    "all": ("tests/integration", "tests/foundation/integration"),
}
FLAGS = {
    "RUN_DB_INTEGRATION": "1",
    "RUN_QUEUE_INTEGRATION": "1",
    "RUN_REDIS_LOGGING_INTEGRATION": "1",
}


def build(sql_files):
    return module.check_integration_command(
        root=ROOT,
        test_scopes=SCOPES,
        default_scope="app",
        sql_files=sql_files,
        postgres_image=POSTGRES_IMAGE,
        redis_image=REDIS_IMAGE,
        local_images=(QUEUE_IMAGE, MYSQL_IMAGE),
        environment=FLAGS,
    )


def _args(*modules, keep_database=False, scope="app"):
    return argparse.Namespace(
        modules=list(modules), keep_database=keep_database, scope=scope
    )


class IntegrationCheckTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.sql = (folder / "1.0.sql", folder / "framework.sql")
        for path in self.sql:
            path.write_bytes(f"-- {path.name}".encode())
        self.command = build(self.sql)
        self.enterContext(patch.object(module.shutil, "which", return_value="/bin/x"))
        self.image = self.enterContext(
            patch.object(
                module, "_image_present", new_callable=AsyncMock, return_value=True
            )
        )
        self.postgres = self.enterContext(
            patch.object(
                module,
                "_start_postgres",
                new_callable=AsyncMock,
                return_value=("backend-integration-pg-x", 55432, "fixture-password"),
            )
        )
        self.psql = self.enterContext(
            patch.object(module, "_psql", new_callable=AsyncMock)
        )
        self.start = self.enterContext(
            patch.object(
                module,
                "_start_redis",
                new_callable=AsyncMock,
                return_value=(
                    "backend-integration-redis",
                    Path("/tmp/backend-integration-x/redis.sock"),
                ),
            )
        )
        self.stop = self.enterContext(
            patch.object(module, "_stop", new_callable=AsyncMock)
        )
        self.run = self.enterContext(
            patch.object(module.anyio, "run_process", new_callable=AsyncMock)
        )
        self.run.return_value = subprocess.CompletedProcess([], 0)
        self.output = self.enterContext(redirect_stdout(io.StringIO()))
        self.errors = self.enterContext(redirect_stderr(io.StringIO()))

    def database(self):
        return self.psql.await_args_list[0].args[3].split('"')[1]

    def stopped(self):
        return [call.args[0] for call in self.stop.await_args_list]

    async def test_runs_all_tests_on_prefixed_database_and_removes_containers(self):
        self.assertEqual(await self.command.handler(_args()), 0)
        database = self.database()
        self.assertTrue(database.startswith("test_integration_"))
        calls = self.psql.await_args_list
        self.assertEqual(
            calls[0].args,
            (
                "backend-integration-pg-x",
                "postgres",
                "-c",
                f'CREATE DATABASE "{database}"',
            ),
        )
        self.assertEqual(calls[1].args, ("backend-integration-pg-x", database))
        self.assertEqual(
            calls[1].kwargs["sql"],
            self.sql[0].read_bytes(),
        )
        self.assertEqual(calls[2].args, ("backend-integration-pg-x", database))
        self.assertEqual(calls[2].kwargs["sql"], self.sql[1].read_bytes())
        self.assertEqual(len(calls), 3)
        self.assertEqual(
            self.run.await_args.args[0],
            [
                sys.executable,
                "-m",
                "unittest",
                "discover",
                "-s",
                "tests/integration",
                "-t",
                ".",
            ],
        )
        env = self.run.await_args.kwargs["env"]
        self.assertEqual(env["RUN_DB_INTEGRATION"], "1")
        self.assertEqual(env["RUN_QUEUE_INTEGRATION"], "1")
        self.assertEqual(env["RUN_REDIS_LOGGING_INTEGRATION"], "1")
        self.assertEqual(
            env["DB_INTEGRATION_DATABASE_URL"],
            "postgresql+psycopg://postgres:fixture-password"
            f"@127.0.0.1:55432/{database}",
        )
        self.assertEqual(
            env["DB_INTEGRATION_REDIS_SOCKET"], "/tmp/backend-integration-x/redis.sock"
        )
        self.assertEqual(self.run.await_args.kwargs["cwd"], ROOT)
        self.assertFalse(self.run.await_args.kwargs["check"])
        self.assertTrue(
            str(self.start.await_args.args[0]).startswith("/tmp/backend-integration-")
        )
        self.assertEqual(
            self.stopped(), ["backend-integration-redis", "backend-integration-pg-x"]
        )

    async def test_scope_selects_app_foundation_or_both_directories(self):
        for scope, directories in (
            ("app", ["tests/integration"]),
            ("foundation", ["tests/foundation/integration"]),
            ("all", ["tests/integration", "tests/foundation/integration"]),
        ):
            with self.subTest(scope=scope):
                self.run.reset_mock()
                self.assertEqual(await self.command.handler(_args(scope=scope)), 0)
                self.assertEqual(
                    [call.args[0][5] for call in self.run.await_args_list],
                    directories,
                )

    async def test_scope_stops_at_the_first_failing_directory(self):
        self.run.return_value = subprocess.CompletedProcess([], 2)
        self.assertEqual(await self.command.handler(_args(scope="all")), 2)
        self.assertEqual(self.run.await_count, 1)

    async def test_selected_modules_replace_discovery(self):
        await self.command.handler(_args("tests.integration.test_cart"))
        self.assertEqual(
            self.run.await_args.args[0],
            [sys.executable, "-m", "unittest", "tests.integration.test_cart"],
        )

    async def test_test_failure_keeps_status_and_still_cleans_up(self):
        for code, expected in ((3, 3), (-15, 1)):
            with self.subTest(code=code):
                self.stop.reset_mock()
                self.run.return_value = subprocess.CompletedProcess([], code)
                self.assertEqual(await self.command.handler(_args()), expected)
                self.assertEqual(
                    self.stopped(),
                    ["backend-integration-redis", "backend-integration-pg-x"],
                )

    async def test_keep_database_keeps_only_the_postgres_container(self):
        self.assertEqual(await self.command.handler(_args(keep_database=True)), 0)
        self.assertEqual(self.stopped(), ["backend-integration-redis"])
        self.assertIn(
            f"Kept database {self.database()} in container backend-integration-pg-x",
            self.output.getvalue(),
        )

    async def test_postgres_start_failure_never_runs_tests(self):
        self.postgres.side_effect = RuntimeError("did not start")
        self.assertEqual(await self.command.handler(_args()), 1)
        self.psql.assert_not_awaited()
        self.start.assert_not_awaited()
        self.run.assert_not_awaited()
        self.stop.assert_not_awaited()
        self.assertIn("did not start", self.errors.getvalue())

    async def test_schema_failure_removes_container_without_running_tests(self):
        self.psql.side_effect = [None, subprocess.CalledProcessError(3, ["psql"])]
        self.assertEqual(await self.command.handler(_args()), 1)
        self.start.assert_not_awaited()
        self.run.assert_not_awaited()
        self.assertEqual(self.stopped(), ["backend-integration-pg-x"])
        self.assertIn("CalledProcessError", self.errors.getvalue())

    async def test_services_are_optional(self):
        command = module.check_integration_command(
            root=ROOT, test_scopes=SCOPES, default_scope="app"
        )
        self.assertEqual(await command.handler(_args()), 0)
        self.postgres.assert_not_awaited()
        self.start.assert_not_awaited()
        env = self.run.await_args.kwargs["env"]
        self.assertNotIn(module.DATABASE_URL_ENV, env)
        self.assertNotIn(module.REDIS_SOCKET_ENV, env)
        with self.assertRaises(ValueError):
            module.check_integration_command(
                root=ROOT,
                test_scopes=SCOPES,
                default_scope="app",
                sql_files=self.sql,
            )

    async def test_missing_tools_fail_without_side_effects(self):
        with patch.object(module.shutil, "which", return_value=None):
            self.assertEqual(await self.command.handler(_args()), 1)
        self.assertIn("missing tools: docker", self.errors.getvalue())
        self.image.assert_not_awaited()
        self.postgres.assert_not_awaited()
        self.run.assert_not_awaited()

    async def test_missing_first_local_image_fails_before_any_setup(self):
        self.image.return_value = False
        self.assertEqual(await self.command.handler(_args()), 1)
        self.image.assert_awaited_once_with(QUEUE_IMAGE)
        self.assertIn(QUEUE_IMAGE, self.errors.getvalue())
        self.postgres.assert_not_awaited()
        self.start.assert_not_awaited()
        self.run.assert_not_awaited()

    async def test_missing_later_local_image_fails_before_any_setup(self):
        self.image.side_effect = lambda image: image != MYSQL_IMAGE
        self.assertEqual(await self.command.handler(_args()), 1)
        self.assertIn(MYSQL_IMAGE, self.errors.getvalue())
        self.postgres.assert_not_awaited()
        self.start.assert_not_awaited()
        self.run.assert_not_awaited()


class DisposableContainerTests(unittest.IsolatedAsyncioTestCase):
    async def test_postgres_container_is_local_only_and_waits_for_tcp(self):
        probes = [1, 0]

        async def fake(command, **kwargs):
            if command[:2] == ["docker", "exec"]:
                return subprocess.CompletedProcess(command, probes.pop(0))
            if command[:2] == ["docker", "port"]:
                return subprocess.CompletedProcess(command, 0, b"127.0.0.1:55432\n")
            return subprocess.CompletedProcess(command, 0)

        with (
            patch.object(module, "_POSTGRES_POLL_SECONDS", 0),
            patch.object(
                module.anyio, "run_process", new_callable=AsyncMock, side_effect=fake
            ) as run,
        ):
            container, port, password = await module._start_postgres(POSTGRES_IMAGE)
        start = run.await_args_list[0].args[0]
        self.assertEqual(start[:4], ["docker", "run", "--rm", "--detach"])
        self.assertEqual(start[start.index("--name") + 1], container)
        self.assertTrue(container.startswith("backend-integration-pg-"))
        self.assertEqual(start[start.index("--publish") + 1], "127.0.0.1::5432")
        self.assertEqual(start[start.index("--tmpfs") + 1], "/var/lib/postgresql")
        self.assertIn(f"POSTGRES_PASSWORD={password}", start)
        self.assertGreaterEqual(len(password), 24)
        self.assertEqual(start[-1], POSTGRES_IMAGE)
        probe = run.await_args_list[1].args[0]
        self.assertEqual(probe[3:6], ["pg_isready", "--host", "127.0.0.1"])
        self.assertEqual(port, 55432)
        self.assertEqual(probes, [])

    async def test_postgres_never_ready_or_exposed_elsewhere_removes_container(self):
        cases = (
            (1, b"127.0.0.1:55432\n", "did not start"),
            (0, b"0.0.0.0:55432\n", "127.0.0.1"),
        )
        for probe_code, mapping, message in cases:

            async def fake(command, *, code=probe_code, ports=mapping, **kwargs):
                if command[:2] == ["docker", "exec"]:
                    return subprocess.CompletedProcess(command, code)
                if command[:2] == ["docker", "port"]:
                    return subprocess.CompletedProcess(command, 0, ports)
                return subprocess.CompletedProcess(command, 0)

            with (
                self.subTest(message=message),
                patch.object(module, "_POSTGRES_START_SECONDS", 0.05),
                patch.object(module, "_POSTGRES_POLL_SECONDS", 0.01),
                patch.object(
                    module.anyio,
                    "run_process",
                    new_callable=AsyncMock,
                    side_effect=fake,
                ) as run,
                self.assertRaisesRegex(RuntimeError, message),
            ):
                await module._start_postgres(POSTGRES_IMAGE)
            removal = run.await_args_list[-1].args[0]
            self.assertEqual(removal[:3], ["docker", "rm", "--force"])
            self.assertTrue(removal[3].startswith("backend-integration-pg-"))

    async def test_psql_runs_inside_container_and_stops_on_error(self):
        with patch.object(
            module.anyio,
            "run_process",
            new_callable=AsyncMock,
            return_value=subprocess.CompletedProcess([], 0),
        ) as run:
            await module._psql("pg", "test_integration_x", sql=b"SELECT 1;")
        command = run.await_args.args[0]
        self.assertEqual(command[:5], ["docker", "exec", "--interactive", "pg", "psql"])
        self.assertIn("ON_ERROR_STOP=1", command)
        self.assertEqual(command[-2:], ["-d", "test_integration_x"])
        self.assertEqual(run.await_args.kwargs["input"], b"SELECT 1;")
        self.assertTrue(run.await_args.kwargs["check"])

    async def test_redis_container_is_isolated_and_socket_only(self):
        with tempfile.TemporaryDirectory(prefix="backend-integration-") as folder:
            directory = Path(folder)

            async def start(command, **kwargs):
                # The fake container creates the socket in the mounted directory.
                (directory / "redis.sock").touch()
                return subprocess.CompletedProcess(command, 0)

            with patch.object(
                module.anyio, "run_process", new_callable=AsyncMock, side_effect=start
            ) as run:
                container, socket = await module._start_redis(directory, REDIS_IMAGE)
        command = run.await_args.args[0]
        self.assertTrue(container.startswith("backend-integration-"))
        self.assertEqual(socket, directory / "redis.sock")
        self.assertEqual(command[:4], ["docker", "run", "--rm", "--detach"])
        self.assertEqual(command[command.index("--network") + 1], "none")
        self.assertEqual(command[command.index("--entrypoint") + 1], "redis-server")
        self.assertEqual(
            command[command.index("--user") + 1],
            f"{module.os.getuid()}:{module.os.getgid()}",
        )
        self.assertEqual(
            command[command.index("--volume") + 1], f"{directory}:/run/integration"
        )
        image = command.index(REDIS_IMAGE)
        self.assertEqual(
            command[image + 1 :],
            [
                "--port",
                "0",
                "--unixsocket",
                "/run/integration/redis.sock",
                "--save",
                "",
                "--appendonly",
                "no",
                "--dir",
                "/run/integration",
            ],
        )
        self.assertNotIn("--publish", command)

    async def test_redis_socket_timeout_removes_container_and_fails(self):
        with (
            tempfile.TemporaryDirectory(prefix="backend-integration-") as folder,
            patch.object(module, "_REDIS_START_SECONDS", 0.05),
            patch.object(
                module.anyio,
                "run_process",
                new_callable=AsyncMock,
                return_value=subprocess.CompletedProcess([], 0),
            ) as run,
            self.assertRaisesRegex(RuntimeError, "did not start"),
        ):
            await module._start_redis(Path(folder), REDIS_IMAGE)
        removal = run.await_args_list[-1].args[0]
        self.assertEqual(removal[:3], ["docker", "rm", "--force"])

    async def test_cancelled_redis_wait_still_removes_the_container(self):
        with (
            tempfile.TemporaryDirectory(prefix="backend-integration-") as folder,
            patch.object(
                module.anyio,
                "run_process",
                new_callable=AsyncMock,
                return_value=subprocess.CompletedProcess([], 0),
            ) as run,
        ):
            task = asyncio.create_task(module._start_redis(Path(folder), REDIS_IMAGE))
            await asyncio.sleep(0.05)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        removal = run.await_args_list[-1].args[0]
        self.assertEqual(removal[:3], ["docker", "rm", "--force"])

    async def test_docker_failure_propagates_without_waiting(self):
        with (
            tempfile.TemporaryDirectory(prefix="backend-integration-") as folder,
            patch.object(
                module.anyio,
                "run_process",
                new_callable=AsyncMock,
                side_effect=subprocess.CalledProcessError(125, ["docker"]),
            ) as run,
            self.assertRaises(subprocess.CalledProcessError),
        ):
            await module._start_redis(Path(folder), REDIS_IMAGE)
        self.assertEqual(run.await_count, 1)

    async def test_stop_forces_removal_and_tolerates_missing_container(self):
        with patch.object(
            module.anyio,
            "run_process",
            new_callable=AsyncMock,
            return_value=subprocess.CompletedProcess([], 1),
        ) as run:
            await module._stop("backend-integration-abc")
        self.assertEqual(
            run.await_args.args[0],
            ["docker", "rm", "--force", "backend-integration-abc"],
        )
        self.assertFalse(run.await_args.kwargs["check"])

    async def test_image_check_never_pulls(self):
        for code, expected in ((0, True), (1, False)):
            with (
                self.subTest(code=code),
                patch.object(
                    module.anyio,
                    "run_process",
                    new_callable=AsyncMock,
                    return_value=subprocess.CompletedProcess([], code),
                ) as run,
            ):
                self.assertIs(await module._image_present("image:tag"), expected)
            self.assertEqual(
                run.await_args.args[0], ["docker", "image", "inspect", "image:tag"]
            )
