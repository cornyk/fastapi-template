"""注册项目首页、进程存活和依赖就绪检查；探针实现与文档元数据来自 foundation。"""

from fastapi import Depends, Request

from foundation.core.resources.bindings import get_runtime
from foundation.core.resources.runtime import Runtime
from foundation.http.health import (
    HEALTH_LIVE_OPENAPI,
    HEALTH_READY_OPENAPI,
    live_response,
    readiness_response,
)
from foundation.http.responses.api_response import ApiResponse
from foundation.http.routing.controller import BaseController, route
from foundation.services.database.provider import DATABASE
from foundation.services.redis.provider import REDIS

# 就绪检查的默认服务：未设置 <前缀>_<连接名>_READINESS 的连接，数据库与 Redis
# 纳入，其他（搜索、队列、对象存储）不可用时不影响接收请求；运维可按连接改为 true/false。
_READINESS_DEFAULTS = (DATABASE, REDIS)


class HealthController(BaseController):
    """公开的服务入口与进程探针。"""

    prefix = "/"
    tags = ("健康检查",)

    @staticmethod
    @route("GET", "/", public=True, include_in_schema=False)
    async def root(request: Request):
        """返回首页。"""
        return ApiResponse.success()

    @staticmethod
    @route("GET", "/health/live", public=True, **HEALTH_LIVE_OPENAPI)
    async def live():
        """检查进程能否响应，不访问外部依赖。"""
        return live_response()

    @staticmethod
    @route("GET", "/health/ready", public=True, **HEALTH_READY_OPENAPI)
    async def ready(request: Request, runtime: Runtime = Depends(get_runtime)):
        """按各连接的 READINESS 设置探测依赖，未设置时用项目默认服务。"""
        return await readiness_response(request, runtime, _READINESS_DEFAULTS)
