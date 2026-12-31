"""将入口已校验的告警字段投递到飞书机器人。"""

from src.integrations.feishu.client import send_card
from src.utils.alarm_util import build_alarm_card


class AlarmService:
    """消费明确的系统告警字段，不接收队列上下文。"""

    async def deliver(
        self,
        *,
        project: str,
        env: str,
        message: str,
        level: str,
        time: str,
        app_mode: str,
        trace_id: str,
        server_name: str,
        webhook_url: str,
        signing_secret: str,
    ) -> None:
        """飞书确认成功后才返回；失败传播，由 Worker 决定任务处置。"""
        card = build_alarm_card(
            project=project,
            env=env,
            message=message,
            level=level,
            time=time,
            app_mode=app_mode,
            trace_id=trace_id,
            server_name=server_name,
        )
        await send_card(
            card=card, webhook_url=webhook_url, signing_secret=signing_secret
        )
