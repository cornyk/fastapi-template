"""测试辅助配置；所有地址与凭据均为虚构值，不用于真实连接。"""

import logging
import os
import tempfile
import unittest
from collections.abc import Iterable
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import patch

from fastapi import APIRouter, FastAPI

from foundation.core.config.settings import Settings
from foundation.core.logging.writer import shutdown_logging
from foundation.entry.cli.application import run_cli
from foundation.entry.cli.builtin.integration import DATABASE_URL_ENV
from foundation.http.application import create_http_app
from src.bootstrap import settings as project_settings
from src.bootstrap.settings import configure_project, project_settings_from_mapping
from tests.foundation.support import (  # noqa: F401 - 业务集成测试共用的一次性服务夹具。
    INTEGRATION_SOCKET_PREFIX,
    integration_redis_socket,
    start_disposable_beanstalkd,
)

BACKEND = Path(__file__).resolve().parents[1]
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
# 项目启动要求的业务队列连接；foundation 通用测试可只使用 BASE_ENV。
QUEUE_ENV = {
    "BEANSTALKD_ALARM_HOST": "127.0.0.1",
    "BEANSTALKD_ALARM_TUBE": "alarm",
    "BEANSTALKD_ALARM_STARTUP_CHECK": "off",
}
ENV = BASE_ENV | QUEUE_ENV


def settings(**overrides):
    """与入口相同地解析基础配置、业务队列及全部项目扩展。"""
    return project_settings_from_mapping(ENV | overrides)


# MemoryRunRecorder 写入的运行记录，按写入顺序保存 ("start"|"finish", 记录)。
RECORDED_RUNS: list[tuple[str, Any]] = []


class MemoryRunRecorder:
    """单元测试用的运行记录器：不连数据库，写入 RECORDED_RUNS 供断言。"""

    async def start(self, run):
        """记录开始。"""
        RECORDED_RUNS.append(("start", run))

    async def finish(self, end):
        """记录结束；仅当同一 request_id 已开始时返回 True。"""
        started = any(
            kind == "start" and item.request_id == end.request_id
            for kind, item in RECORDED_RUNS
        )
        RECORDED_RUNS.append(("finish", end))
        return started


def run_commands(
    package,
    argv,
    *,
    exception_handler,
    env_file=None,
    dependency_overrides_factory=None,
    load_settings=configure_project,
    resources=None,
    run_recorder=MemoryRunRecorder,
    builtin_commands=(),
):
    """按真实 CLI 的装配方式运行单个命令包：项目配置加载、项目资源及惰性作用域。"""

    def load_resources():
        """与 cli.py 相同，仅在命令实际执行时加载项目资源声明。"""
        if resources is not None:
            return resources
        from src.bootstrap.resources import PROJECT_RESOURCES  # noqa: PLC0415 - 列表与帮助不加载资源实现。

        return PROJECT_RESOURCES

    return run_cli(
        argv,
        commands=package,
        builtin_commands=builtin_commands,
        env_file=env_file,
        exception_handler_factory=lambda _: exception_handler,
        load_settings=load_settings,
        load_resources=load_resources,
        dependency_overrides_factory=dependency_overrides_factory,
        run_recorder=run_recorder,
    )


# isolated_logging 生效期间的临时日志目录；为空时沿用项目日志目录。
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
            _isolated_log_dir[-1] if _isolated_log_dir else project_settings.LOG_DIR
        )
    app = create_http_app(settings, log_dir=log_dir, **options)
    for router in routers:
        app.include_router(router)
    return app


@contextmanager
def isolated_logging():
    """Route application-factory tests to a temporary log directory and restore ownership."""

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
    import api  # noqa: PLC0415 - 入口脚本持有 HOST 引用，需一并替换。
    import cli  # noqa: PLC0415
    from src.bootstrap import host as project_host  # noqa: PLC0415

    with tempfile.TemporaryDirectory() as directory:
        # 宿主描述在导入时确定日志目录；测试换成指向临时目录的副本。
        isolated_host = replace(project_host.HOST, log_dir=Path(directory))
        with (
            patch("src.bootstrap.settings.LOG_DIR", Path(directory)),
            patch("src.bootstrap.application.LOG_DIR", Path(directory)),
            patch.object(project_host, "HOST", isolated_host),
            patch.object(cli, "HOST", isolated_host),
            patch.object(api, "HOST", isolated_host),
        ):
            _isolated_log_dir.append(Path(directory))
            try:
                yield Path(directory)
            finally:
                _isolated_log_dir.pop()
                shutdown_logging(directory=directory)
                for logger, handlers, level, propagate in snapshots:
                    for handler in logger.handlers[:]:
                        if handler not in handlers:
                            handler.close()
                    logger.handlers = handlers
                    logger.setLevel(level)
                    logger.propagate = propagate


@contextmanager
def patched_host(**changes):
    """以修改后的宿主描述运行（例如替换 load_settings），入口脚本与 HOST 一并替换。"""
    import api  # noqa: PLC0415 - 入口脚本持有 HOST 引用。
    import cli  # noqa: PLC0415
    from src.bootstrap import host as project_host  # noqa: PLC0415

    changed = replace(project_host.HOST, **changes)
    with (
        patch.object(project_host, "HOST", changed),
        patch.object(cli, "HOST", changed),
        patch.object(api, "HOST", changed),
    ):
        yield changed


def integration_database(case: unittest.IsolatedAsyncioTestCase) -> tuple[Any, Any]:
    """连接 check:integration 提供的一次性 PostgreSQL，返回引擎与会话工厂；拒绝其他库。"""
    from sqlalchemy.engine import make_url  # noqa: PLC0415 - 仅数据库集成测试使用，单测导入本模块不加载。
    from sqlalchemy.ext.asyncio import (  # noqa: PLC0415 - 同上。
        async_sessionmaker,
        create_async_engine,
    )
    from sqlmodel.ext.asyncio.session import AsyncSession  # noqa: PLC0415 - 同上。

    url = make_url(os.environ[DATABASE_URL_ENV])
    if not url.database or not url.database.startswith("test_integration_"):
        raise RuntimeError("Refusing a database without the test_integration_ prefix")
    engine = create_async_engine(url)
    case.addAsyncCleanup(engine.dispose)
    return engine, async_sessionmaker(
        engine, class_=AsyncSession, expire_on_commit=False
    )
