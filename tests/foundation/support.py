"""foundation 测试的通用夹具：只依赖 foundation，不导入 src、入口或项目测试辅助。

这些夹具扮演"一个最小宿主"：通用异常处理器、按框架自带 provider 解析的配置、
隔离日志目录和一次性 Beanstalkd 容器。foundation 拆成独立包时可随测试整体迁出。
所有地址与凭据均为虚构值，不用于真实连接。
"""

import asyncio
import logging
import os
import secrets
import tempfile
import unittest
from collections.abc import Iterable
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from fastapi import APIRouter, FastAPI
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse

from foundation.core.config.settings import Settings
from foundation.core.exceptions.business_error import BusinessError
from foundation.core.exceptions.server_error import ServerError
from foundation.core.logging.safety import (
    log_exception,
    payloads_logged,
    set_payload_logging,
)
from foundation.core.logging.writer import shutdown_logging
from foundation.http.application import create_http_app
from foundation.http.errors import HttpExceptionHandler
from foundation.http.responses.api_response import ApiResponse
from foundation.http.responses.protocol import ErrorResolver
from foundation.services.database.provider import DATABASE
from foundation.services.meilisearch.provider import MEILISEARCH
from foundation.services.queue.provider import BEANSTALKD
from foundation.services.redis.provider import REDIS

BACKEND = Path(__file__).resolve().parents[2]
# 框架自带的四个 provider；foundation 测试不依赖项目的启用清单。
PROVIDERS = (DATABASE, REDIS, MEILISEARCH, BEANSTALKD)
BASE_ENV = {
    "DATABASE_DEFAULT_DRIVER": "postgresql",
    "DATABASE_DEFAULT_HOST": "127.0.0.1",
    "DATABASE_DEFAULT_PORT": "5432",
    "DATABASE_DEFAULT_USERNAME": "app",
    "DATABASE_DEFAULT_PASSWORD": "private-password",
    "DATABASE_DEFAULT_NAME": "app",
    "REDIS_DEFAULT_HOST": "127.0.0.1",
    "REDIS_DEFAULT_PORT": "6379",
    "REDIS_DEFAULT_PASSWORD": "redis-secret",
    "REDIS_DEFAULT_DB": "0",
    "MEILISEARCH_DEFAULT_HOST": "127.0.0.1",
    "MEILISEARCH_DEFAULT_PORT": "7700",
    "MEILISEARCH_DEFAULT_SCHEME": "http",
    "MEILISEARCH_DEFAULT_API_KEY": "search-secret",
    "BEANSTALKD_DEFAULT_HOST": "127.0.0.1",
    # 单测不连接真实服务：长驻入口的启动检查默认关闭，需要的用例显式开启。
    "DATABASE_DEFAULT_STARTUP_CHECK": "off",
    "REDIS_DEFAULT_STARTUP_CHECK": "off",
    "MEILISEARCH_DEFAULT_STARTUP_CHECK": "off",
    "BEANSTALKD_DEFAULT_STARTUP_CHECK": "off",
}
# check_integration 创建的临时目录前缀；集成测试只接受其中的 Redis socket。
INTEGRATION_SOCKET_PREFIX = "/tmp/backend-integration-"
# check_integration 预先在本机构建的 Beanstalkd 镜像；项目宿主测试核对两处一致。
BEANSTALKD_IMAGE = "beanstalkd:1.13-r1"
# check:integration 要求本机已有的 MySQL 镜像（--pull never）；项目宿主测试核对两处一致。
MYSQL_IMAGE = "mysql:8.4.13"
# 测试处理器的最小状态映射：错误码到 HTTP 状态由宿主决定，这里只覆盖夹具用到的码。
_STATUSES = {-1001: 422, -1002: 404, -1003: 409, -1004: 429, -1005: 503}


def settings(**overrides: str) -> Settings:
    """按框架自带 provider 解析基础配置，不加载任何项目扩展或业务队列要求。"""
    return Settings.from_mapping(BASE_ENV | overrides, providers=PROVIDERS)


def resolve_http_error(status_code: int) -> tuple[int, str]:
    """通用的 HTTP 状态到响应码、消息映射，替代宿主的项目码表。"""
    if type(status_code) is not int or not 400 <= status_code < 600:
        raise ValueError("Expected a failing HTTP status")
    if status_code < 500:
        return {
            404: (-1002, "Resource not found"),
            409: (-1003, "Conflict"),
            429: (-1004, "Too many requests"),
        }.get(status_code, (-1001, "Invalid request parameters"))
    if status_code == 503:
        return (-1005, "Service temporarily unavailable")
    return (-1000, "Internal server error")


class FixtureHandler(HttpExceptionHandler):
    """最小宿主异常处理器：按业务/系统分类写 app 日志，并渲染统一错误响应。"""

    def __init__(self, *, report_alarm: Any = None) -> None:
        """可选的外部上报回调，用于验证上报调度。"""
        self.report_alarm = report_alarm

    def report(self, error: Exception, *, boundary: str, business: bool) -> None:
        """业务失败记一行 ERROR，系统失败记录完整异常链。"""
        logger = logging.getLogger("app")
        if business:
            logger.error(
                "business_error boundary=%s code=%s message=%s",
                boundary,
                getattr(error, "code", None),
                str(error),
                extra={"error_kind": "business"},
            )
            return
        log_exception(
            logger,
            f"system_error boundary={boundary} error_type={type(error).__name__}",
            error,
            error_kind="system",
        )

    async def report_external(
        self, error: Exception, *, boundary: str, business: bool
    ) -> None:
        """只对系统失败调用已绑定的回调。"""
        if not business and self.report_alarm is not None:
            await self.report_alarm(error, boundary=boundary)

    def render(
        self, error: Exception, *, error_resolver: ErrorResolver
    ) -> JSONResponse:
        """业务与系统异常按码映射状态；框架异常保留状态及协议头。"""
        headers: dict[str, str] = {}
        if isinstance(error, (BusinessError, ServerError)):
            fallback = 500 if isinstance(error, ServerError) else 400
            status = _STATUSES.get(error.code, fallback)
            code, message = error.code, error.message
        else:
            if isinstance(error, RequestValidationError):
                status = 422
            elif isinstance(error, HTTPException):
                status = error.status_code
                headers = dict(error.headers or {})
            else:
                status = 500
            code, message = error_resolver(status)
        return ApiResponse.error(
            code=code, message=message, status_code=status, headers=headers
        )


def integration_redis_socket() -> str:
    """返回 check_integration 启动的一次性 Redis socket，拒绝其他地址以免误连业务 Redis。"""
    socket = os.environ.get("DB_INTEGRATION_REDIS_SOCKET", "")
    if not socket.startswith(INTEGRATION_SOCKET_PREFIX):
        raise RuntimeError("Redis must use the dedicated temporary test socket")
    return socket


async def _docker(*arguments: str) -> str:
    """执行一次 docker 命令并返回标准输出；失败时抛出，不吞掉环境错误。"""
    process = await asyncio.create_subprocess_exec(
        "docker",
        *arguments,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate()
    if process.returncode:
        raise RuntimeError(
            f"docker {arguments[0]} failed: {stderr.decode(errors='replace').strip()}"
        )
    return stdout.decode()


async def start_disposable_beanstalkd(case: unittest.IsolatedAsyncioTestCase) -> int:
    """为当前用例启动全新的一次性 Beanstalkd 容器，返回只绑定 127.0.0.1 的端口。

    每个用例独立实例；不挂卷、不开 binlog，用例结束后删除容器。就绪由调用方等待。
    """
    name = f"backend-integration-bs-{secrets.token_hex(4)}"
    await _docker(
        "run",
        "--rm",
        "--detach",
        "--pull",
        "never",
        "--name",
        name,
        "--user",
        "10001:10001",
        "--entrypoint",
        "beanstalkd",
        "--publish",
        "127.0.0.1::11300",
        BEANSTALKD_IMAGE,
        "-l",
        "0.0.0.0",
        "-p",
        "11300",
    )
    case.addAsyncCleanup(_docker, "rm", "--force", name)
    mapping = (await _docker("port", name, "11300/tcp")).splitlines()[0]
    host, _, port = mapping.rpartition(":")
    if host != "127.0.0.1":
        raise RuntimeError("Disposable Beanstalkd must only listen on 127.0.0.1")
    return int(port)


@dataclass(frozen=True)
class DisposableMySql:
    """一次性 MySQL 的连接信息；密码每次随机，只在本进程内使用。"""

    port: int
    database: str
    username: str
    password: str = field(repr=False)

    def env(self, name: str = "DEFAULT") -> dict[str, str]:
        """生成该实例的 DATABASE_<NAME>_* 配置，启动检查关闭。"""
        prefix = f"DATABASE_{name}_"
        return {
            prefix + "DRIVER": "mysql",
            prefix + "HOST": "127.0.0.1",
            prefix + "PORT": str(self.port),
            prefix + "USERNAME": self.username,
            prefix + "PASSWORD": self.password,
            prefix + "NAME": self.database,
            prefix + "STARTUP_CHECK": "off",
        }


async def start_disposable_mysql(
    case: unittest.IsolatedAsyncioTestCase,
) -> DisposableMySql:
    """为当前用例启动一次性 MySQL 容器并等到可登录，用例结束后删除。

    只发布到 127.0.0.1 的随机端口，数据在 tmpfs；初始化较慢，最多等待 120 秒。
    """
    name = f"backend-integration-my-{secrets.token_hex(4)}"
    server = DisposableMySql(
        port=0,
        database="test_integration_mysql",
        username="app",
        password=secrets.token_urlsafe(18),
    )
    await _docker(
        "run",
        "--rm",
        "--detach",
        "--pull",
        "never",
        "--name",
        name,
        "--tmpfs",
        "/var/lib/mysql",
        "--env",
        "MYSQL_RANDOM_ROOT_PASSWORD=yes",
        "--env",
        f"MYSQL_DATABASE={server.database}",
        "--env",
        f"MYSQL_USER={server.username}",
        "--env",
        f"MYSQL_PASSWORD={server.password}",
        "--publish",
        "127.0.0.1::3306",
        MYSQL_IMAGE,
    )
    case.addAsyncCleanup(_docker, "rm", "--force", name)
    mapping = (await _docker("port", name, "3306/tcp")).splitlines()[0]
    host, _, port = mapping.rpartition(":")
    if host != "127.0.0.1":
        raise RuntimeError("Disposable MySQL must only listen on 127.0.0.1")
    server = replace(server, port=int(port))
    import aiomysql  # noqa: PLC0415 - 仅在实际启动 MySQL 的集成用例中加载驱动。

    async with asyncio.timeout(120):
        while True:
            try:
                connection = await aiomysql.connect(
                    host="127.0.0.1",
                    port=server.port,
                    user=server.username,
                    password=server.password,
                    db=server.database,
                    connect_timeout=2,
                )
            except Exception:  # noqa: BLE001 - 初始化期间服务会多次拒绝连接。
                await asyncio.sleep(1)
                continue
            connection.close()
            return server


# isolated_logging 生效期间的临时日志目录栈。
_isolated_log_dir: list[Path] = []


def build_app(
    settings: Settings,
    *,
    routers: Iterable[APIRouter] = (),
    log_dir: str | Path | None = None,
    **options: Any,
) -> FastAPI:
    """用 foundation 通用工厂创建测试应用并挂载给定路由，日志默认进入隔离目录。"""
    if log_dir is None:
        log_dir = (
            _isolated_log_dir[-1]
            if _isolated_log_dir
            else Path(tempfile.gettempdir()) / "foundation-test-logs"
        )
    app = create_http_app(settings, log_dir=log_dir, **options)
    for router in routers:
        app.include_router(router)
    return app


@contextmanager
def payload_logging(enabled: bool = True):
    """临时设定日志是否记录实际内容，退出时恢复。"""
    previous = payloads_logged()
    set_payload_logging(enabled)
    try:
        yield
    finally:
        set_payload_logging(previous)


@contextmanager
def isolated_logging():
    """把日志写入临时目录，退出时排空写入线程并恢复各 logger 的原状态。"""
    names = (
        "",
        "app",
        "access",
        "sql",
        "sql_err",
        "redis",
        "redis_err",
        "send_request",
        "send_request_err",
        "httpx",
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
    payloads = payloads_logged()
    with tempfile.TemporaryDirectory() as directory:
        _isolated_log_dir.append(Path(directory))
        try:
            yield Path(directory)
        finally:
            _isolated_log_dir.pop()
            set_payload_logging(payloads)
            shutdown_logging(directory=directory)
            for logger, handlers, level, propagate in snapshots:
                for handler in logger.handlers[:]:
                    if handler not in handlers:
                        handler.close()
                logger.handlers = handlers
                logger.setLevel(level)
                logger.propagate = propagate


def run_commands(
    package,
    argv,
    *,
    exception_handler,
    env_file=None,
    dependency_overrides_factory=None,
    load_settings=None,
    run_recorder=None,
    builtin_commands=(),
):
    """以最小宿主运行一个命令包：通用配置、无宿主资源，可附加内置命令。"""
    from foundation.entry.cli.application import run_cli  # noqa: PLC0415 - 仅在调用时装配 CLI。

    return run_cli(
        argv,
        commands=package,
        builtin_commands=builtin_commands,
        env_file=env_file,
        exception_handler_factory=lambda _: exception_handler,
        load_settings=load_settings or (lambda _env: settings()),
        dependency_overrides_factory=dependency_overrides_factory,
        run_recorder=run_recorder,
    )
