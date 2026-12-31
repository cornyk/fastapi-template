"""项目错误目录：每个错误码的对外消息与 HTTP 状态只在此登记一次。

由同一张表推出两个方向：错误码到 HTTP 状态（异常处理器的 status_by_code），以及框架
HTTP 状态到响应码和消息（resolve_http_error，用于 404 路由、422 校验、503 依赖不可用等）。
未登记的业务错误按 400、系统错误按 500 处理。
"""

from foundation.http.responses.catalog import ErrorCatalog, ErrorEntry
from src.common import response_def as codes

ERROR_CATALOG = ErrorCatalog(
    (
        ErrorEntry(codes.RESPCODE_INTERNAL_ERROR, codes.RESPMSG_INTERNAL_ERROR, 500),
        ErrorEntry(codes.RESPCODE_INVALID_REQUEST, codes.RESPMSG_INVALID_REQUEST, 422),
        ErrorEntry(codes.RESPCODE_NOT_FOUND, codes.RESPMSG_NOT_FOUND, 404),
        ErrorEntry(codes.RESPCODE_CONFLICT, codes.RESPMSG_CONFLICT, 409),
        ErrorEntry(codes.RESPCODE_RATE_LIMITED, codes.RESPMSG_RATE_LIMITED, 429),
        ErrorEntry(
            codes.RESPCODE_SERVICE_UNAVAILABLE, codes.RESPMSG_SERVICE_UNAVAILABLE, 503
        ),
        ErrorEntry(codes.RESPCODE_UNAUTHENTICATED, codes.RESPMSG_UNAUTHENTICATED, 401),
        ErrorEntry(codes.RESPCODE_SESSION_EXPIRED, codes.RESPMSG_SESSION_EXPIRED, 401),
        ErrorEntry(codes.RESPCODE_FORBIDDEN, codes.RESPMSG_FORBIDDEN, 403),
    ),
    # 框架状态使用的响应码；其他 4xx 为参数错误，其他 5xx 为内部错误。
    by_status={
        401: codes.RESPCODE_UNAUTHENTICATED,
        403: codes.RESPCODE_FORBIDDEN,
        404: codes.RESPCODE_NOT_FOUND,
        409: codes.RESPCODE_CONFLICT,
        429: codes.RESPCODE_RATE_LIMITED,
        503: codes.RESPCODE_SERVICE_UNAVAILABLE,
    },
    client_default=codes.RESPCODE_INVALID_REQUEST,
    server_default=codes.RESPCODE_INTERNAL_ERROR,
)


def resolve_http_error(status_code: int) -> tuple[int, str]:
    """返回框架 HTTP 状态对应的响应码和消息；实际 HTTP 状态由接口边界保留。"""
    return ERROR_CATALOG.resolve(status_code)
