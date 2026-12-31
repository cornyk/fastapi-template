"""飞书告警渠道的配置扩展解析，不读取文件、进程环境或发送请求。"""

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from foundation.core.config.settings import ConfigurationError

# 默认机器人渠道；告警工具和发送入口共用，避免默认投递目标不一致。
ALARM_DEVELOPER_CHANNEL = "developer"
# 渠道映射环境变量前缀的格式；生产端载荷校验和消费端配置选择共用。
ALARM_CHANNEL_PATTERN = r"^[a-z][a-z0-9_]{0,31}$"
# 渠道配置键前缀，完整键为 FEISHU_ALARM_<渠道>_WEBHOOK_URL / _SIGNING_SECRET。
_KEY_PREFIX = "FEISHU_ALARM_"
_WEBHOOK_SUFFIX = "_WEBHOOK_URL"
_SECRET_SUFFIX = "_SIGNING_SECRET"


@dataclass(frozen=True, slots=True)
class FeishuAlarmSettings:
    """消费者专用配置；Webhook 与签名密钥均不显示在对象 repr 中。"""

    # 机器人 HTTPS 入口；仅消费者读取，生产者不依赖此配置。
    webhook_url: str = field(repr=False)
    # 机器人可选签名密钥，空字符串表示未启用签名。
    signing_secret: str = field(default="", repr=False)


def parse_feishu_alarm_channels(
    values: Mapping[str, str | None],
) -> Mapping[str, FeishuAlarmSettings]:
    """作为 Settings 扩展收集各渠道配置，原始值由入口所选文件读取一次。

    只收集已填写 Webhook 的合法渠道，不在此校验地址格式：API、CLI 等告警
    生产者也会加载本扩展，机器人配置错误不能阻断这些入口启动；发送前由
    客户端校验地址，缺失渠道在选择时明确失败。
    """
    channels: dict[str, FeishuAlarmSettings] = {}
    for key, raw in values.items():
        if not (key.startswith(_KEY_PREFIX) and key.endswith(_WEBHOOK_SUFFIX)):
            continue
        channel = key[len(_KEY_PREFIX) : -len(_WEBHOOK_SUFFIX)].lower()
        webhook_url = (raw or "").strip()
        if re.fullmatch(ALARM_CHANNEL_PATTERN, channel) is None or not webhook_url:
            continue
        channels[channel] = FeishuAlarmSettings(
            webhook_url=webhook_url,
            signing_secret=values.get(_KEY_PREFIX + channel.upper() + _SECRET_SUFFIX)
            or "",
        )
    return MappingProxyType(channels)


def select_feishu_alarm_channel(
    channels: Mapping[str, FeishuAlarmSettings], *, channel: str
) -> FeishuAlarmSettings:
    """按渠道精确选择机器人配置，缺失时不回退到其他渠道。"""
    if re.fullmatch(ALARM_CHANNEL_PATTERN, channel) is None:
        raise ConfigurationError("Invalid alarm channel")
    selected = channels.get(channel)
    if selected is None:
        raise ConfigurationError(
            f"{_KEY_PREFIX}{channel.upper()}{_WEBHOOK_SUFFIX}: required"
        )
    return selected
