"""本项目的宿主描述：API、控制台命令与常驻 Worker 共用的路径、配置、异常处理与资源。

api.py、cli.py 只把 HOST 交给 foundation 的 api_main、cli_main；模式解析、日志初始化、
进程控制、命令与 Worker 发现均由 foundation 完成。导入本模块不读取配置、不连接服务，
也不加载业务路由或服务 SDK。
"""

from collections.abc import Sequence
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from foundation.core.config.settings import Settings
from foundation.core.resources.injection import DependencyOverrides
from foundation.entry.host import Entry, Host
from foundation.patterns.command_run_sql import command_run_store
from src import commands, workers
from src.bootstrap.commands import BUILTIN_COMMANDS
from src.bootstrap.settings import (
    BACKEND_DIR,
    DEFAULT_ENV_FILE,
    LOG_DIR,
    RUNTIME_DIR,
    create_exception_handler,
    load_alarm_settings,
    load_project_settings,
)
from src.exceptions.exception_handler import ExceptionHandler
from src.models.command_run_model import CommandRunModel
from src.utils.alarm_util import AlarmUtil, get_alarm_util
from src.workers.schedule_settings import parse_schedule_file

if TYPE_CHECKING:
    from foundation.core.resources.scope import HostResource


def project_resources() -> Sequence["HostResource[Any]"]:
    """仅在实际执行时加载项目资源声明，list/help/status 不导入资源实现。"""
    from src.bootstrap.resources import PROJECT_RESOURCES  # noqa: PLC0415 - 执行时才加载。

    return PROJECT_RESOURCES


def exception_handler(entry: Entry) -> ExceptionHandler:
    """各入口的异常处理器。

    API 启动阶段只写日志（运行期告警由应用工厂绑定）；命令与 Worker 出错时才经
    load_alarm_settings 只校验告警队列配置并推送，无关连接配置错误不阻断上报；
    消费告警队列的 Worker（reports_failures_externally=False）不绑定异常告警。
    """
    if entry.kind == "api":
        return create_exception_handler(dev_console=entry.dev_console)
    report = (
        AlarmUtil.reporter(
            partial(load_alarm_settings, entry.env_file), app_mode=entry.kind
        )
        if entry.report_externally
        else None
    )
    return create_exception_handler(report_alarm=report, log_entry=entry.kind)


def dependency_overrides(entry: Entry) -> DependencyOverrides:
    """命令与 Worker 的手动告警使用本次执行（进程）已加载的配置。"""
    if entry.kind == "api":
        return {}
    return {get_alarm_util: AlarmUtil.dependency(app_mode=entry.kind)}


def schedule_file(settings: Settings) -> Path:
    """配置选择的调度文件（后端根目录下）。"""
    return BACKEND_DIR / settings.extension(parse_schedule_file)


HOST = Host(
    import_path="src.bootstrap.host:HOST",
    backend_dir=BACKEND_DIR,
    runtime_dir=RUNTIME_DIR,
    log_dir=LOG_DIR,
    env_file=DEFAULT_ENV_FILE,
    load_settings=load_project_settings,
    exception_handler=exception_handler,
    app_factory="src.bootstrap.application:create_app",
    commands=commands,
    workers=workers,
    builtin_commands=BUILTIN_COMMANDS,
    resources=project_resources,
    dependency_overrides=dependency_overrides,
    run_store=command_run_store(CommandRunModel),
    schedule_file=schedule_file,
    # 几乎每次定时运行都会在首次使用时加载的客户端库，改为由启动进程提前加载一次。
    schedule_modules=(
        "foundation.services.database.client",
        "sqlalchemy.dialects.postgresql.psycopg",
        "anyio._backends._asyncio",
    ),
)
