"""foundation 测试的通用夹具：只依赖 foundation，不导入 src、入口或项目测试辅助。

这些夹具扮演"一个最小宿主"：通用异常处理器、按框架自带 provider 解析的配置、
隔离日志目录，以及在 .env.test 所填服务上创建并清理的临时资源。foundation 拆成独立包时可随测试整体迁出。
BASE_ENV 中的地址与凭据均为虚构值，不用于真实连接。
"""

import asyncio
import logging
import re
import secrets
import tempfile
import unittest
from collections.abc import Callable, Iterable
from contextlib import contextmanager
from functools import cache
from pathlib import Path
from typing import Any

from dotenv import dotenv_values
from fastapi import APIRouter, FastAPI
from fastapi.exceptions import RequestValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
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
from foundation.services.database.client import Database
from foundation.services.database.provider import DATABASE
from foundation.services.meilisearch.provider import MEILISEARCH
from foundation.services.queue.provider import BEANSTALKD
from foundation.services.redis.provider import REDIS, RedisConfig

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
# 集成测试使用的已有服务，格式同 .env；不提交，不存在时需要服务的用例跳过。
SERVICES_FILE = BACKEND / ".env.test"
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


@cache
def service_values() -> dict[str, str]:
    """读取 .env.test 中的原始配置；文件不存在时为空，绝不改用 .env。"""
    if not SERVICES_FILE.exists():
        return {}
    values = dotenv_values(SERVICES_FILE, interpolate=False)
    return {key: value or "" for key, value in values.items()}


@cache
def service_env(service: str) -> dict[str, str]:
    """返回一个服务的连接字段（如 HOST、PORT）；未填写时为空。

    service 为 postgresql、mysql 时取第一个使用该驱动的数据库连接，redis、
    beanstalkd 取 DEFAULT 连接。
    """
    values = service_values()
    if service in ("postgresql", "mysql"):
        prefixes = [
            key.removesuffix("DRIVER")
            for key, value in values.items()
            if re.fullmatch(r"DATABASE_[A-Z][A-Z0-9_]*_DRIVER", key)
            and value.strip().lower() == service
        ]
    else:
        prefixes = [f"{service.upper()}_DEFAULT_"]
    for prefix in prefixes:
        if values.get(prefix + "HOST"):
            return {
                key.removeprefix(prefix): value
                for key, value in values.items()
                if value and key.startswith(prefix)
            }
    return {}


def requires(*services: str) -> Callable[[Any], Any]:
    """用例所需服务未在 .env.test 中填写时跳过。"""
    missing = [service for service in services if not service_env(service)]
    return unittest.skipIf(
        missing, f"Not configured in .env.test: {', '.join(missing)}"
    )


def connection_env(prefix: str, fields: dict[str, str]) -> dict[str, str]:
    """把连接字段还原为 <PREFIX>_<字段> 配置；启动检查由用例自行触发，默认关闭。"""
    return {f"{prefix}_{key}": value for key, value in fields.items()} | {
        f"{prefix}_STARTUP_CHECK": "off"
    }


def random_name() -> str:
    """临时数据库、Tube 与键前缀的名称，与服务中已有的数据区分。"""
    return f"test_integration_{secrets.token_hex(6)}"


async def temporary_database(
    case: unittest.IsolatedAsyncioTestCase, service: str, *, name: str = "DEFAULT"
) -> dict[str, str]:
    """在已有服务上新建空数据库，返回指向它的 DATABASE_<name>_* 配置，用例结束后删除。

    .env.test 中的 NAME 只用于登录，不读写其中的数据；账号需有建库权限。
    """
    fields = service_env(service)
    server = Settings.from_mapping(
        connection_env("DATABASE_DEFAULT", fields), providers=(DATABASE,)
    ).profile(DATABASE)
    driver = DATABASE.driver(server)
    database = random_name()

    async def execute(statement: str) -> None:
        engine = create_async_engine(
            driver.url(server),
            isolation_level="AUTOCOMMIT",
            connect_args=driver.connect_args(server),
        )
        try:
            async with engine.connect() as connection:
                await connection.execute(text(statement))
        finally:
            await engine.dispose()

    # PostgreSQL 会拒绝删除仍有连接的库；失败的用例可能还留有连接。
    force = " WITH (FORCE)" if service == "postgresql" else ""
    await execute(f"CREATE DATABASE {database}")
    case.addAsyncCleanup(execute, f"DROP DATABASE {database}{force}")
    return connection_env(f"DATABASE_{name}", fields | {"NAME": database})


async def open_database(
    case: unittest.IsolatedAsyncioTestCase, service: str, *, pool_size: int
) -> Database:
    """以框架自己的驱动打开一个临时数据库，用例结束后关闭并删除。"""
    values = await temporary_database(case, service)
    values |= {"DATABASE_POOL_SIZE": str(pool_size), "DATABASE_MAX_OVERFLOW": "0"}
    config = Settings.from_mapping(values, providers=(DATABASE,)).profile(DATABASE)
    database = DATABASE.create(config)
    case.addAsyncCleanup(database.close)
    return database


def temporary_tube(
    case: unittest.IsolatedAsyncioTestCase, *, name: str = "DEFAULT"
) -> dict[str, str]:
    """返回使用随机 Tube 的 BEANSTALKD_<name>_* 配置，用例结束后清空该 Tube。"""
    fields = service_env("beanstalkd") | {"TUBE": random_name()}
    case.addAsyncCleanup(
        _drain_tube, fields["HOST"], int(fields.get("PORT", "11300")), fields["TUBE"]
    )
    return connection_env(f"BEANSTALKD_{name}", fields)


async def _drain_tube(host: str, port: int, tube: str) -> None:
    """删除 Tube 中剩余的任务；失败的用例可能留下就绪、延迟或 buried 任务。"""
    async with asyncio.timeout(10):
        reader, writer = await asyncio.open_connection(host, port)
        try:
            writer.write(f"use {tube}\r\n".encode())
            await reader.readline()
            for state in ("ready", "delayed", "buried"):
                while True:
                    writer.write(f"peek-{state}\r\n".encode())
                    reply = (await reader.readline()).split()
                    if reply[:1] != [b"FOUND"]:
                        break
                    await reader.readexactly(int(reply[2]) + 2)
                    writer.write(b"delete " + reply[1] + b"\r\n")
                    await reader.readline()
        finally:
            writer.close()
            await writer.wait_closed()


def temporary_keys(case: unittest.IsolatedAsyncioTestCase) -> tuple[RedisConfig, str]:
    """返回已有 Redis 的连接配置与随机键前缀，用例结束后只删除该前缀的键。"""
    config = Settings.from_mapping(
        connection_env("REDIS_DEFAULT", service_env("redis")), providers=(REDIS,)
    ).profile(REDIS)
    prefix = random_name() + ":"

    async def delete() -> None:
        client = REDIS.create(config)
        try:
            async for key in client.scan_iter(match=prefix + "*"):
                await client.delete(key)
        finally:
            await client.close()

    case.addAsyncCleanup(delete)
    return config, prefix


def write_env(path: Path, values: dict[str, str]) -> None:
    """写出 dotenv 文件；值加引号，密码中的 #、空格和引号可原样读回。"""
    path.write_text(
        "".join(
            "{}='{}'\n".format(key, value.replace("\\", "\\\\").replace("'", "\\'"))
            for key, value in values.items()
        ),
        encoding="utf-8",
    )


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
