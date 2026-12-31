"""非生产环境的接口文档入口。"""

import json
from typing import Any

from fastapi import Request
from fastapi.responses import HTMLResponse

from foundation.http.routing.controller import BaseController, route
from src.common.contracts import CONTRACT_TITLE, project_openapi

# Scalar 固定版本及 jsDelivr 文件的 SRI 摘要；升级时须同时更新两者。
SCALAR_SCRIPT_URL = (
    "https://cdn.jsdelivr.net/npm/@scalar/api-reference@1.84.0"
    "/dist/browser/standalone.js"
)
SCALAR_SCRIPT_INTEGRITY = (
    "sha384-oruqEryU2Y5luzd58OzTqLrk0iEMpecWInwhLhWldN4wDVPCcMasIYv15/2GiN16"
)


# 当前服务之外可切换的目标环境，如 {"url": "https://test-api.example.com", "description": "测试环境"}；
# 只填公开的 API 基础地址，不含凭据。当前服务地址由页面按访问来源追加在首位。
SCALAR_EXTRA_SERVERS: tuple[dict[str, str], ...] = ()


def scalar_html(*, root: str) -> HTMLResponse:
    """渲染 Scalar 文档页；请求由浏览器直连后端，不经 Scalar 代理或 AI 服务。"""
    configuration = {
        "url": root + "/openapi.json",
        "servers": list(SCALAR_EXTRA_SERVERS),
        # 令牌仅保存在当前浏览器，刷新页面无需重新填写。
        "persistAuth": True,
        # 左侧导航直接显示每个接口的登录要求徽章。
        "showBadgesInSidebar": True,
        "telemetry": False,
        "agent": {"disabled": True},
        "mcp": {"disabled": True},
        "showDeveloperTools": "never",
        "withDefaultFonts": False,
        "documentDownloadType": "json",
    }
    # 防止配置中的 "</" 提前结束 script 标签。
    config_json = json.dumps(configuration, ensure_ascii=False).replace("</", "<\\/")
    root_json = json.dumps(root).replace("</", "<\\/")
    return HTMLResponse(
        f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{CONTRACT_TITLE}</title>
</head>
<body>
<div id="app"></div>
<script src="{SCALAR_SCRIPT_URL}" integrity="{SCALAR_SCRIPT_INTEGRITY}" crossorigin="anonymous"></script>
<script>
const configuration = {config_json};
// 当前服务按浏览器实际访问的地址确定，代理部署时保留服务前缀。
configuration.servers.unshift({{url: window.location.origin + {root_json}, description: "当前服务"}});
Scalar.createApiReference("#app", configuration);
</script>
</body>
</html>"""
    )


class DocsController(BaseController):
    """在线契约与交互式文档。"""

    prefix = "/"

    @staticmethod
    @route("GET", "/openapi.json", public=True, include_in_schema=False)
    async def contract(request: Request) -> dict[str, Any]:
        """公开契约；代理部署时以部署前缀作为在线调试地址。"""
        root = request.scope.get("root_path", "").rstrip("/")
        schema = project_openapi(request.app)
        return {**schema, "servers": [{"url": root}]} if root else schema

    @staticmethod
    @route("GET", "/docs", public=True, include_in_schema=False)
    async def docs(request: Request) -> HTMLResponse:
        """交互式文档入口。"""
        return scalar_html(root=request.scope.get("root_path", "").rstrip("/"))
