"""check:integration: run integration tests against disposable containers.

Every service is a throwaway Docker container; the development database, Redis
and queues and the project .env are never used:
- PostgreSQL: a pinned image published on a random 127.0.0.1 port with data in
  tmpfs; the database is created and the host's SQL files applied with psql
  inside the container, so no local PostgreSQL client is needed.
- Redis: no network at all, served only on a Unix socket in a temporary
  directory, without persistence.
- Other services (such as Beanstalkd or MySQL) are started per test case by
  the test suites from images that must already exist locally.
Containers and the temporary directory are removed at the end.

Tests find the services through DATABASE_URL_ENV and REDIS_SOCKET_ENV and are
enabled by the host's environment flags.
"""

import argparse
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path

import anyio

from foundation.entry.cli.command import Command

# Test databases and containers carry these prefixes; test guards accept only them.
DATABASE_PREFIX = "test_integration_"
SOCKET_DIR_PREFIX = "backend-integration-"
# Environment variables through which test suites reach the disposable services.
DATABASE_URL_ENV = "DB_INTEGRATION_DATABASE_URL"
REDIS_SOCKET_ENV = "DB_INTEGRATION_REDIS_SOCKET"
REQUIRED_TOOLS = ("docker",)
# Superuser of the test database; the password is random per run.
_POSTGRES_USER = "postgres"
# Where the temporary directory (with the Redis socket) is mounted.
_CONTAINER_SOCKET_DIR = "/run/integration"
# Start and removal budgets; exceeding them is an environment failure.
_REDIS_START_SECONDS = 10.0
_POSTGRES_START_SECONDS = 60.0
_POLL_SECONDS = 0.05
_POSTGRES_POLL_SECONDS = 0.25


async def _docker_output(*arguments: str) -> str:
    """Run a docker subcommand and return stdout; failures raise CalledProcessError."""
    result = await anyio.run_process(["docker", *arguments], stderr=None, check=True)
    return result.stdout.decode()


async def _image_present(image: str) -> bool:
    """Whether the image exists locally, never pulling; no Docker counts as missing."""
    result = await anyio.run_process(
        ["docker", "image", "inspect", image],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    return result.returncode == 0


async def _start_postgres(image: str) -> tuple[str, int, str]:
    """Start a disposable PostgreSQL; return (container, 127.0.0.1 port, password).

    Data lives in tmpfs and vanishes with the container. Readiness is pg_isready
    over TCP inside the container, skipping the image's socket-only init server.
    """
    container = f"{SOCKET_DIR_PREFIX}pg-{secrets.token_hex(4)}"
    password = secrets.token_urlsafe(24)
    await anyio.run_process(
        [
            "docker",
            "run",
            "--rm",
            "--detach",
            "--name",
            container,
            "--env",
            f"POSTGRES_USER={_POSTGRES_USER}",
            "--env",
            f"POSTGRES_PASSWORD={password}",
            "--tmpfs",
            "/var/lib/postgresql",
            "--publish",
            "127.0.0.1::5432",
            image,
        ],
        stdout=subprocess.DEVNULL,
        stderr=None,
        check=True,
    )
    try:
        ready = False
        with anyio.move_on_after(_POSTGRES_START_SECONDS):
            while not ready:
                probe = await anyio.run_process(
                    [
                        "docker",
                        "exec",
                        container,
                        "pg_isready",
                        "--host",
                        "127.0.0.1",
                        "--username",
                        _POSTGRES_USER,
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    check=False,
                )
                ready = probe.returncode == 0
                if not ready:
                    await anyio.sleep(_POSTGRES_POLL_SECONDS)
        if not ready:
            raise RuntimeError("Temporary PostgreSQL container did not start")
        mapping = (await _docker_output("port", container, "5432/tcp")).splitlines()
        host, _, port = mapping[0].rpartition(":")
        if host != "127.0.0.1":
            raise RuntimeError("Temporary PostgreSQL must only listen on 127.0.0.1")
        return container, int(port), password
    except BaseException:
        with anyio.CancelScope(shield=True):
            await _stop(container)
        raise


async def _psql(
    container: str, database: str, *arguments: str, sql: bytes | None = None
) -> None:
    """Run psql in the container, stopping on error without psqlrc; SQL via stdin."""
    await anyio.run_process(
        [
            "docker",
            "exec",
            "--interactive",
            container,
            "psql",
            "-X",
            "-q",
            "-v",
            "ON_ERROR_STOP=1",
            "--username",
            _POSTGRES_USER,
            "-d",
            database,
            *arguments,
        ],
        input=sql if sql is not None else b"",
        stdout=None,
        stderr=None,
        check=True,
    )


async def _start_redis(directory: Path, image: str) -> tuple[str, Path]:
    """Start a disposable Redis on a Unix socket only; return (container, socket).

    The image entrypoint is bypassed and the current uid:gid used, so the socket
    lands in the 0700 temporary directory and is directly usable. --network none
    opens no network and --rm removes the container once stopped.
    """
    container = f"{SOCKET_DIR_PREFIX}{secrets.token_hex(4)}"
    socket = directory / "redis.sock"
    await anyio.run_process(
        [
            "docker",
            "run",
            "--rm",
            "--detach",
            "--name",
            container,
            "--network",
            "none",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--entrypoint",
            "redis-server",
            "--volume",
            f"{directory}:{_CONTAINER_SOCKET_DIR}",
            image,
            "--port",
            "0",
            "--unixsocket",
            f"{_CONTAINER_SOCKET_DIR}/redis.sock",
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            _CONTAINER_SOCKET_DIR,
        ],
        stdout=subprocess.DEVNULL,
        stderr=None,
        check=True,
    )
    try:
        with anyio.move_on_after(_REDIS_START_SECONDS):
            while not socket.exists():
                await anyio.sleep(_POLL_SECONDS)
        if not socket.exists():
            raise RuntimeError("Temporary Redis container did not start")
    except BaseException:
        # Including cancellation (Ctrl+C) while waiting: the caller does not
        # know the container yet, so it must be removed here.
        with anyio.CancelScope(shield=True):
            await _stop(container)
        raise
    return container, socket


async def _stop(container: str) -> None:
    """Force-remove a container; an exited or missing one is not a failure."""
    with anyio.move_on_after(_REDIS_START_SECONDS):
        await anyio.run_process(
            ["docker", "rm", "--force", container],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )


def integration_test_runs(
    modules: Sequence[str], test_dirs: Sequence[str]
) -> list[list[str]]:
    """Run the given modules, or discover each test directory in turn."""
    if modules:
        return [["-m", "unittest", *modules]]
    return [
        ["-m", "unittest", "discover", "-s", directory, "-t", "."]
        for directory in test_dirs
    ]


def check_integration_command(
    *,
    root: Path,
    test_scopes: Mapping[str, Sequence[str]],
    default_scope: str,
    sql_files: Sequence[Path] = (),
    postgres_image: str | None = None,
    redis_image: str | None = None,
    local_images: Sequence[str] = (),
    environment: Mapping[str, str] | None = None,
    name: str = "check:integration",
) -> Command:
    """Build the command for a project's test scopes, SQL and pinned images.

    Each disposable service is optional: without postgres_image no database
    starts (and sql_files must be empty), without redis_image no Redis starts,
    and the matching URL variables are simply not set. sql_files are applied
    to the fresh database in the given order. local_images
    must already exist (they are never pulled). environment adds flags such as
    RUN_DB_INTEGRATION=1 for the test processes, on top of the service URLs.
    Missing tools, images or a failed setup return non-zero; skipped is never
    reported as passed.
    """
    scopes = {scope: tuple(dirs) for scope, dirs in test_scopes.items()}
    if default_scope not in scopes:
        raise ValueError("default_scope must be one of test_scopes")
    sql = tuple(sql_files)
    if sql and postgres_image is None:
        raise ValueError("sql_files need a postgres_image")
    images = tuple(local_images)
    flags = dict(environment or {})

    def configure_parser(parser: argparse.ArgumentParser) -> None:
        """Optional modules; otherwise discover the selected scope."""
        parser.add_argument(
            "--scope",
            choices=tuple(scopes),
            default=default_scope,
            help="Integration tests to run when no modules are given "
            f"(default: {default_scope})",
        )
        parser.add_argument(
            "modules",
            nargs="*",
            help="Dotted test modules, e.g. tests.integration.test_cart",
        )
        parser.add_argument(
            "--keep-database",
            action="store_true",
            help="Keep the disposable PostgreSQL container after the run",
        )

    async def run(args: argparse.Namespace) -> int:
        """Prepare the services, run the suites in turn and always clean up."""
        missing = [tool for tool in REQUIRED_TOOLS if shutil.which(tool) is None]
        if missing:
            print(
                f"{name} failed: missing tools: {', '.join(missing)}", file=sys.stderr
            )
            return 1
        for image in images:
            if not await _image_present(image):
                print(
                    f"{name} failed: missing local Docker image {image}",
                    file=sys.stderr,
                )
                return 1
        database = f"{DATABASE_PREFIX}{secrets.token_hex(4)}"
        directory = Path(tempfile.mkdtemp(prefix=SOCKET_DIR_PREFIX, dir="/tmp"))
        postgres: str | None = None
        redis: str | None = None
        try:
            child_environment = {**os.environ, **flags}
            if postgres_image is not None:
                print("Starting PostgreSQL container...", flush=True)
                postgres, port, password = await _start_postgres(postgres_image)
                print(f"Creating database {database}...", flush=True)
                await _psql(postgres, "postgres", "-c", f'CREATE DATABASE "{database}"')
                for path in sql:
                    print(f"Applying {path.name}...", flush=True)
                    await _psql(postgres, database, sql=path.read_bytes())
                child_environment[DATABASE_URL_ENV] = (
                    f"postgresql+psycopg://{_POSTGRES_USER}:{password}"
                    f"@127.0.0.1:{port}/{database}"
                )
            if redis_image is not None:
                redis, socket = await _start_redis(directory, redis_image)
                child_environment[REDIS_SOCKET_ENV] = str(socket)
            # All directories share one set of services; stop at the first failure.
            for arguments in integration_test_runs(args.modules, scopes[args.scope]):
                print(
                    f"Running integration tests: {' '.join(arguments[2:])}",
                    flush=True,
                )
                result = await anyio.run_process(
                    [sys.executable, *arguments],
                    cwd=root,
                    env=child_environment,
                    stdout=None,
                    stderr=None,
                    check=False,
                )
                if result.returncode:
                    print(
                        f"Integration tests failed (exit {result.returncode}).",
                        flush=True,
                    )
                    return result.returncode if result.returncode > 0 else 1
            print("All integration tests passed.")
            return 0
        except Exception as error:  # noqa: BLE001 - Local terminal boundary; never invoke external reporting.
            print(f"{name} failed: {type(error).__name__}: {error}", file=sys.stderr)
            return 1
        finally:
            with anyio.CancelScope(shield=True):
                if redis is not None:
                    await _stop(redis)
                if postgres is not None and not args.keep_database:
                    await _stop(postgres)
                elif postgres is not None:
                    print(
                        f"Kept database {database} in container {postgres}; "
                        f"remove it with: docker rm --force {postgres}"
                    )
                shutil.rmtree(directory, ignore_errors=True)

    return Command(
        name,
        "Run integration tests against disposable service containers",
        run,
        configure=configure_parser,
        example=f"./cli.sh {name} [--scope {'|'.join(scopes)}] [tests.module ...]",
    )
