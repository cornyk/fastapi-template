"""项目接口契约的范围、标题与导航分组；在线文档和离线导出共用同一定义。"""

from typing import Any

from fastapi import FastAPI

from foundation.http.responses import doc_text
from foundation.http.routing.openapi import channel_openapi

# 契约覆盖的路径前缀；"/" 收录全部声明进文档的接口，含健康检查。
# 需要按调用端拆分文档时，为每个端声明各自的前缀（如 /api/admin/）、标题与分组。
CONTRACT_PREFIX = "/"
CONTRACT_TITLE = "后端接口文档"

# 文档导航分组：(分组名, 该组包含的 Controller 标签)，按此顺序展示。
# 每个接口标签必须且只能归入一组，新增标签须同步登记，否则生成契约时失败。
TAG_GROUPS: tuple[tuple[str, tuple[str, ...]], ...] = (("系统", ("健康检查",)),)
# 每个接口的登录要求徽章：(允许匿名访问, 需要登录)，依据契约实际 security 判定。
ACCESS_BADGES: tuple[dict[str, str], dict[str, str]] = (
    {"name": "无需登录", "color": "#16a34a"},
    {"name": "需要登录", "color": "#ea580c"},
)

# foundation 统一响应结构与请求标识头的英文文档默认值对应的中文说明（团队文档使用中文）。
FOUNDATION_DOC_TEXT_ZH: dict[str, str] = {
    doc_text.EMPTY_DATA_TITLE: "空数据",
    doc_text.EMPTY_DATA_DESCRIPTION: "操作成功，无业务数据。",
    doc_text.SUCCESS_TITLE: "成功响应",
    doc_text.SUCCESS_DESCRIPTION: "成功时返回 code、message 和对象类型的 data。",
    doc_text.SUCCESS_CODE_TITLE: "业务码",
    doc_text.SUCCESS_CODE_DESCRIPTION: "0 表示成功。",
    doc_text.SUCCESS_MESSAGE_DESCRIPTION: "调用方指定的英文成功消息，默认为 success。",
    doc_text.SUCCESS_DATA_DESCRIPTION: (
        "对象类型的数据；列表放在 items 字段中，无数据时返回空对象。"
    ),
    doc_text.ERROR_TITLE: "错误响应",
    doc_text.ERROR_DESCRIPTION: (
        "失败时返回负数错误码和对象类型的 data；请求关联标识仅通过响应头返回。"
    ),
    doc_text.ERROR_CODE_TITLE: "错误码",
    doc_text.ERROR_CODE_DESCRIPTION: "调用方指定的负整数错误码。",
    doc_text.ERROR_MESSAGE_DESCRIPTION: (
        "可公开的英文错误消息，不得包含内部异常详情或凭据。"
    ),
    doc_text.ERROR_DATA_DESCRIPTION: "明确允许公开的错误数据，无数据时返回空对象。",
    doc_text.MESSAGE_TITLE: "消息",
    doc_text.DATA_TITLE: "数据",
    doc_text.REQUEST_ID_HEADER_DESCRIPTION: (
        "用于关联 access、SQL 和错误日志的请求标识。"
    ),
    doc_text.REQUEST_ID_PARAMETER_DESCRIPTION: (
        "可选的请求关联标识，由 1 至 64 个 ASCII 字母、数字、下划线或连字符组成。"
        "未提供或格式无效时由服务端生成新标识，不因此拒绝请求。"
    ),
}


def project_openapi(app: FastAPI) -> dict[str, Any]:
    """返回应用实际注册的接口契约，调用方不得修改结果。"""
    return channel_openapi(
        app,
        prefix=CONTRACT_PREFIX,
        title=CONTRACT_TITLE,
        text=FOUNDATION_DOC_TEXT_ZH,
        tag_groups=TAG_GROUPS,
        access_badges=ACCESS_BADGES,
    )
