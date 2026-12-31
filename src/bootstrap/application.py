"""组合项目接口与基础层能力，不重复实现通用框架机制。"""

from fastapi import FastAPI

from foundation.core.config.settings import RequiredProfile, Settings
from foundation.http.application import create_http_app
from foundation.http.routing.discovery import discover_routers
from foundation.services.database.provider import DATABASE
from foundation.services.redis.provider import REDIS
from src import controllers
from src.bootstrap.resources import PROJECT_RESOURCES
from src.bootstrap.settings import LOG_DIR, create_exception_handler
from src.common.contracts import CONTRACT_TITLE
from src.common.response_policy import resolve_http_error
from src.controllers.docs_controller import DocsController
from src.exceptions.exception_handler import ExceptionHandler
from src.utils.alarm_util import AlarmUtil, get_alarm_util

# 对外文档的应用版本；在线文档与导出契约共用。
API_VERSION = "0.1.0"
# API 启动必需的连接，配置缺失时启动即失败；只校验配置存在、不做网络探测。
# 接口开始依赖搜索、队列或对象存储时，在此追加对应的 (provider, 连接名)。
API_REQUIRED_PROFILES: tuple[RequiredProfile, ...] = (
    (DATABASE, "default"),
    (REDIS, "default"),
)


def create_app(
    settings: Settings,
    *,
    configure_logs: bool = True,
    dev_console: bool = False,
    exception_handler: ExceptionHandler | None = None,
) -> FastAPI:
    """装配项目路由、响应策略和所需资源，创建应用时不连接外部服务。

    配置由入口显式加载并传入，不在此隐式读取默认文件。显式传入 Handler 时
    保留其上报回调；未绑定回调表示关闭异常告警，不影响业务通过依赖注入
    主动发送手动告警。
    """
    # 手动与异常告警共用本应用的一个工具实例。
    alarms = AlarmUtil.from_settings(settings, app_mode="web")

    async def provide_alarms() -> AlarmUtil:
        """业务通过 Depends(get_alarm_util) 取得本应用的告警工具。"""
        return alarms

    if exception_handler is None:
        exception_handler = create_exception_handler(report_alarm=alarms.report)

    app = create_http_app(
        settings,
        docs_url=None,
        openapi_url=None,
        title=CONTRACT_TITLE,
        version=API_VERSION,
        log_dir=LOG_DIR,
        error_resolver=resolve_http_error,
        exception_handler=exception_handler,
        resources=PROJECT_RESOURCES,
        required=API_REQUIRED_PROFILES,
        configure_logs=configure_logs,
        dev_console=dev_console,
        # 项目统一禁止浏览器和代理缓存 HTTP 响应，服务端 Redis 缓存不受影响。
        cache_control="no-store",
        allow_cross_origin=True,
    )
    app.description = (
        "所有 HTTP 响应统一返回 Cache-Control: no-store，"
        "禁止浏览器和代理缓存；服务端 Redis 缓存独立管理。"
    )
    # 路由发现与挂载归宿主；生产环境不挂载文档入口。
    for router in discover_routers(
        controllers,
        exclude=(DocsController,) if settings.app_env == "production" else (),
    ):
        app.include_router(router)

    app.dependency_overrides[get_alarm_util] = provide_alarms
    return app
