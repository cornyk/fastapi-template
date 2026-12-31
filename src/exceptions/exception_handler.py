"""项目异常处理：在 foundation 默认处理器上声明本项目的错误目录与上报排除。

日志、告警、基础设施故障的 503 判定、框架异常与统一错误响应均由
foundation.http.errors.DefaultHttpExceptionHandler 提供；错误码对应的 HTTP 状态
来自 src/common/response_policy.py 的错误目录，异常附带的公开数据由各异常自身携带。
"""

from typing import ClassVar

from foundation.http.errors import DefaultHttpExceptionHandler
from src.common.response_policy import ERROR_CATALOG


class ExceptionHandler(DefaultHttpExceptionHandler):
    """本项目的异常策略：错误码对应的 HTTP 状态与上报排除。"""

    # 未登记的业务错误为 400、系统错误为 500；类别与状态冲突时同样回退。
    status_by_code = ERROR_CATALOG.statuses
    # 默认全部上报；只在明确无需异常日志和告警时添加具体类型（含其子类）。
    # BusinessError 仍写 ERROR，但不告警，因此不加入排除列表。
    dont_report: ClassVar[tuple[type[Exception], ...]] = ()
