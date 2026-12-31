"""告警常驻任务：选择告警队列并决定消息处理结果，不承担进程控制。"""

import logging

from fastapi import Depends

from foundation.core.exceptions.business_error import BusinessError
from foundation.entry.worker.base_worker import WorkerContext
from foundation.services.queue.beanstalk import LeaseLost, ReservedJob
from foundation.services.queue.worker import QueueWorker
from src.common.beanstalkd_key_def import ALARM_QUEUE, ALARM_TASK_NAME
from src.common.response_def import RESPCODE_INVALID_REQUEST
from src.integrations.feishu.client import (
    FEISHU_MIN_INTERVAL_SECONDS,
    validate_webhook_url,
)
from src.integrations.feishu.settings import (
    ALARM_DEVELOPER_CHANNEL,
    parse_feishu_alarm_channels,
    select_feishu_alarm_channel,
)
from src.services.alarm_service import AlarmService
from src.utils.alarm_util import validate_alarm_fields

# 自动发现 Worker 所需的名称、英文描述及 shell 调用示例。
WORKER_NAME = "alarm"
WORKER_DESCRIPTION = "Deliver system alarms to Feishu"
WORKER_EXAMPLE = "./cli.sh worker alarm start|stop|restart|status"


class AlarmWorker(QueueWorker):
    """每轮最多领取一个告警；当前投递及确认完成后才接受框架停止。"""

    # 自动发现后的命令名称，供进程控制选择该任务。
    name = WORKER_NAME
    # list 和帮助命令展示的英文说明。
    description = WORKER_DESCRIPTION
    # 入口帮助展示的完整运行示例。
    example = WORKER_EXAMPLE
    # 消费 BEANSTALKD_ALARM_* 配置的告警队列，不接受命令行动态指定其他队列。
    queue_name = ALARM_QUEUE
    # 告警投递失败只记本地日志，不再把自身失败投递到告警队列，避免递归。
    reports_failures_externally = False
    # 单消费者每条任务结束后等待，限制机器人发送频率；停止信号可中断等待。
    interval_seconds = FEISHU_MIN_INTERVAL_SECONDS

    async def validate(self, context: WorkerContext) -> None:
        """启动及 restart 停止旧进程前要求默认渠道机器人可用。

        自动异常固定发往 developer 渠道；缺失或地址非法时拒绝启动，避免 Worker
        运行后逐条丢弃全部告警。其他渠道仍在发送时按需选择，缺失只影响该渠道。
        自身失败不发异常告警（避免递归），由入口按消费的告警队列决定。
        """
        await super().validate(context)
        developer = select_feishu_alarm_channel(
            context.settings.extension(parse_feishu_alarm_channels),
            channel=ALARM_DEVELOPER_CHANNEL,
        )
        validate_webhook_url(webhook_url=developer.webhook_url)

    async def execute(
        self,
        job: ReservedJob,
        context: WorkerContext,
        service: AlarmService = Depends(AlarmService),
    ) -> None:
        """告警投递一次；失败记录日志后丢弃，不重试也不保留到 buried。"""
        try:
            envelope = job.message
            if envelope.name != ALARM_TASK_NAME:
                raise BusinessError(RESPCODE_INVALID_REQUEST, "Invalid alarm identity")
            payload = envelope.payload
            # 保留原消息校验接受的 Python 字段名；重复别名仍视为额外字段。
            app_mode_key = "appMode" if "appMode" in payload else "app_mode"
            trace_id_key = "traceId" if "traceId" in payload else "trace_id"
            server_name_key = "serverName" if "serverName" in payload else "server_name"
            if payload.keys() != {
                "project",
                "env",
                "message",
                "level",
                "channel",
                "time",
                app_mode_key,
                trace_id_key,
                server_name_key,
            }:
                raise BusinessError(RESPCODE_INVALID_REQUEST, "Invalid alarm payload")
            try:
                validate_alarm_fields(
                    project=payload["project"],
                    env=payload["env"],
                    message=payload["message"],
                    level=payload["level"],
                    channel=payload["channel"],
                    time=payload["time"],
                    app_mode=payload[app_mode_key],
                    trace_id=payload[trace_id_key],
                    server_name=payload[server_name_key],
                )
            except ValueError as error:
                raise BusinessError(
                    RESPCODE_INVALID_REQUEST, "Invalid alarm payload"
                ) from error
            # 渠道凭据随 Worker 配置在启动时加载；缺失渠道与发送失败同样记录后丢弃。
            credentials = select_feishu_alarm_channel(
                context.settings.extension(parse_feishu_alarm_channels),
                channel=payload["channel"],
            )
            await service.deliver(
                project=payload["project"],
                env=payload["env"],
                message=payload["message"],
                level=payload["level"],
                time=payload["time"],
                app_mode=payload[app_mode_key],
                trace_id=payload[trace_id_key],
                server_name=payload[server_name_key],
                webhook_url=credentials.webhook_url,
                signing_secret=credentials.signing_secret,
            )
        except LeaseLost:
            raise
        except Exception:
            # 此处已决定丢弃，只记录本地异常栈，不进入 Handler 的上报流程。
            logging.exception("Alarm delivery failed; discarding job_id=%s", job.job.id)
        # 取消不会进入此处；删除失败也必须向外传播，不能追加第二次队列操作。
        await job.delete()
