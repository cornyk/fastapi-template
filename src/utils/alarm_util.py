"""项目告警的唯一入队入口：在 foundation 告警发布器上配置飞书卡片与告警队列。

自动异常和手动告警共用 foundation.patterns.alarm 的快照、截断、入队预算与失败记录；
本文件只定义项目策略：告警队列连接与任务名、渠道规则，以及飞书卡片的渲染和字节预算。
"""

import html
import json
import re
from collections.abc import Awaitable, Callable
from typing import Self

import anyio
from fastapi import Depends
from pydantic import JsonValue

from foundation.core.config.settings import Settings
from foundation.core.resources.bindings import get_settings
from foundation.patterns.alarm import (
    AlarmEvent,
    AlarmPolicy,
    AlarmPublisher,
    AlarmReporter,
    AppMode,
    validate_alarm_event,
)
from foundation.services.queue.beanstalk import BeanstalkQueue
from foundation.services.queue.provider import BEANSTALKD
from src.common.beanstalkd_key_def import (
    ALARM_ENQUEUE_CONCURRENCY,
    ALARM_ENQUEUE_TIMEOUT_SECONDS,
    ALARM_QUEUE,
    ALARM_TASK_NAME,
)
from src.integrations.feishu.client import FEISHU_MAX_MESSAGE_BYTES
from src.integrations.feishu.settings import (
    ALARM_CHANNEL_PATTERN,
    ALARM_DEVELOPER_CHANNEL,
)

__all__ = [
    "AlarmReporter",
    "AlarmUtil",
    "alarm_policy",
    "build_alarm_card",
    "get_alarm_util",
    "validate_alarm_fields",
]

# 卡片渲染的内部字节预算；预留机器人封装、时间戳和签名空间。
_ALARM_CARD_MAX_BYTES = FEISHU_MAX_MESSAGE_BYTES - 256
# 告警标题的级别图标，仅供本文件的卡片渲染使用。
_ALARM_LEVEL_ICONS = {
    "DEBUG": "⚪",
    "INFO": "🔵",
    "WARNING": "🟡",
    "ERROR": "🔴",
    "CRITICAL": "🔴",
}


def validate_alarm_fields(
    *,
    project: str,
    env: str,
    message: str,
    level: str,
    channel: str,
    time: str,
    app_mode: str,
    trace_id: str,
    server_name: str,
) -> None:
    """严格校验九字段告警快照（含项目渠道规则）；不转换类型或改写生产者元数据。"""
    validate_alarm_event(
        AlarmEvent(
            project=project,
            env=env,
            message=message,
            level=level,
            channel=channel,
            time=time,
            app_mode=app_mode,
            trace_id=trace_id,
            server_name=server_name,
        ),
        channel_pattern=ALARM_CHANNEL_PATTERN,
    )


def build_alarm_card(
    *,
    project: str,
    env: str,
    message: str,
    level: str,
    time: str,
    app_mode: str,
    trace_id: str,
    server_name: str,
) -> dict[str, JsonValue]:
    """生成飞书 Markdown 协议卡片；动态字段仅作为文本展示。"""
    fields = (
        ("项目环境", env),
        ("运行模式", app_mode),
        ("告警时间", time),
        ("告警实例", server_name),
        ("追踪 ID", trace_id),
        ("告警内容", message),
    )
    content = "\n".join(
        f"**{label}：** {_markdown_text(value)}" for label, value in fields
    )
    return {
        "schema": "2.0",
        "header": {
            "title": {
                "tag": "plain_text",
                "content": f"{_ALARM_LEVEL_ICONS[level]} {level} · {project}",
            },
        },
        "body": {
            "elements": [
                {"tag": "hr"},
                {"tag": "markdown", "content": content},
            ],
        },
    }


def _markdown_text(value: str) -> str:
    """转义动态 Markdown 和飞书标签；保留换行以便阅读多行异常。"""
    return re.sub(r"([\\`*_{}\[\]()#!|~])", r"\\\1", html.escape(value, quote=False))


def _card_fits(event: AlarmEvent) -> bool:
    """计入 Markdown 转义和多字节编码，为机器人签名预留预算。"""
    card = build_alarm_card(
        project=event.project,
        env=event.env,
        message=event.message,
        level=event.level,
        time=event.time,
        app_mode=event.app_mode,
        trace_id=event.trace_id,
        server_name=event.server_name,
    )
    return (
        len(json.dumps(card, ensure_ascii=False).encode("utf-8"))
        <= _ALARM_CARD_MAX_BYTES
    )


def alarm_policy() -> AlarmPolicy:
    """项目告警策略；调用时读取常量，测试可替换预算。"""
    return AlarmPolicy(
        task_name=ALARM_TASK_NAME,
        default_channel=ALARM_DEVELOPER_CHANNEL,
        channel_pattern=ALARM_CHANNEL_PATTERN,
        enqueue_timeout_seconds=ALARM_ENQUEUE_TIMEOUT_SECONDS,
        enqueue_concurrency=ALARM_ENQUEUE_CONCURRENCY,
        fits=_card_fits,
    )


class AlarmUtil(AlarmPublisher):
    """项目告警的唯一入口：单次入队有总预算且不自行重试未知结果。

    通过 from_settings 用已加载的配置创建，不连服务；report 可直接作为
    ExceptionHandler 的异常告警回调。send 返回 (alarm_id, confirmed)，仅表示队列确认。
    示例：await alarm.send(message="Task failed")；
    指定渠道：await alarm.send(message="Disk space low", channel="business", level="WARNING")。
    """

    def __init__(
        self,
        queue: BeanstalkQueue | None,
        *,
        environment: str,
        project: str = "Application",
        app_mode: AppMode = "cli",
        timezone: str = "UTC",
        hostname: str | None = None,
    ) -> None:
        """使用项目告警策略；队列按调用打开短连接，不打开常驻连接。"""
        super().__init__(
            queue,
            policy=alarm_policy(),
            environment=environment,
            project=project,
            app_mode=app_mode,
            timezone=timezone,
            hostname=hostname,
        )

    @classmethod
    def from_settings(cls, settings: Settings, *, app_mode: AppMode) -> Self:
        """用已校验的配置创建，使用 BEANSTALKD_ALARM_* 连接与 Tube，不连服务。"""
        return cls(
            BeanstalkQueue(settings.profile(BEANSTALKD, ALARM_QUEUE)),
            environment=settings.app_env,
            project=settings.app_name,
            timezone=settings.app_timezone,
            app_mode=app_mode,
        )

    @classmethod
    def reporter(
        cls, load_settings: Callable[[], Settings], *, app_mode: AppMode
    ) -> AlarmReporter:
        """CLI、Worker 的异常告警回调：出错时才调用 load_settings 读取配置并推送。

        load_settings 由宿主提供，只需校验告警队列连接，使无关配置写错时仍能
        上报；不缓存实例，list/help 等不出错的执行不会读取配置。读取失败由
        Handler 附加到原异常注记，不替换原异常。
        """

        async def report(error: Exception, *, boundary: str) -> None:
            """读取告警配置后经 send 推送。"""
            settings = await anyio.to_thread.run_sync(load_settings)
            await cls.from_settings(settings, app_mode=app_mode).send(message=error)

        return report

    @classmethod
    def dependency(cls, *, app_mode: AppMode) -> Callable[..., Awaitable["AlarmUtil"]]:
        """CLI、Worker 的手动告警依赖：用本次执行已加载的配置创建工具。"""

        async def provide(settings: Settings = Depends(get_settings)) -> AlarmUtil:
            """业务通过 Depends(get_alarm_util) 取得告警工具。"""
            return cls.from_settings(settings, app_mode=app_mode)

        return provide


async def get_alarm_util() -> AlarmUtil:
    """由宿主绑定共享工具实例；业务不加载配置，也不创建全局队列客户端。"""
    raise RuntimeError("Alarm utility is not bound by the application")
