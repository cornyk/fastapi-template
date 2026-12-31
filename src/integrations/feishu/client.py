"""飞书机器人发送：按调用方提供的凭据构造签名与消息，并检查业务响应。"""

import base64
import hashlib
import hmac
import json
import re
import time

import httpx
from pydantic import JsonValue

from foundation.core.config.settings import ConfigurationError
from foundation.core.exceptions.server_error import ServerError
from foundation.http.outbound import send_request
from src.common.response_def import (
    RESPCODE_ALARM_REJECTED,
    RESPCODE_ALARM_RETRYABLE,
    RESPCODE_ALARM_UNKNOWN,
    RESPMSG_ALARM_REJECTED,
    RESPMSG_ALARM_RETRYABLE,
    RESPMSG_ALARM_UNKNOWN,
)

# 单条机器人消息的字节上限；告警生产端也引用此值预留卡片空间。
FEISHU_MAX_MESSAGE_BYTES = 20480
# 单个机器人消费者的最小发送间隔，单位秒；由告警 Worker 执行限速。
FEISHU_MIN_INTERVAL_SECONDS = 0.65
# 飞书 HTTP 总预算，单位秒；仅供本模块发送请求使用。
_FEISHU_HTTP_TIMEOUT_SECONDS = 5
# 飞书响应读取上限，单位字节，避免无界缓冲。
_FEISHU_MAX_RESPONSE_BYTES = 8192
# 机器人返回的限流业务码，不作为本项目对外响应码。
_FEISHU_BOT_RATE_LIMIT_CODE = 11232


def validate_webhook_url(*, webhook_url: str) -> None:
    """实际发送前校验地址，不发送请求。"""
    if (
        re.fullmatch(
            r"https://open\.feishu\.cn/open-apis/bot/v2/hook/[A-Za-z0-9_-]+",
            webhook_url,
        )
        is None
    ):
        raise ConfigurationError("Feishu alarm webhook must be a valid robot URL")


async def send_card(
    *,
    card: dict[str, JsonValue],
    webhook_url: str,
    signing_secret: str,
) -> None:
    """发送一次飞书卡片；样式及渠道凭据由调用方决定，HTTP 资源由请求工具管理。"""
    validate_webhook_url(webhook_url=webhook_url)
    body = _message_payload(card=card, signing_secret=signing_secret)
    try:
        response = await send_request(
            method="POST",
            url=webhook_url,
            body=body,
            timeout=_FEISHU_HTTP_TIMEOUT_SECONDS,
            retries=0,
            max_response_bytes=_FEISHU_MAX_RESPONSE_BYTES,
        )
    except httpx.HTTPStatusError as error:
        status = error.response.status_code
        if status == 429:
            raise ServerError(
                RESPCODE_ALARM_RETRYABLE, RESPMSG_ALARM_RETRYABLE
            ) from error
        if 400 <= status < 500:
            raise ServerError(
                RESPCODE_ALARM_REJECTED, RESPMSG_ALARM_REJECTED
            ) from error
        raise ServerError(RESPCODE_ALARM_UNKNOWN, RESPMSG_ALARM_UNKNOWN) from error
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as error:
        raise ServerError(RESPCODE_ALARM_RETRYABLE, RESPMSG_ALARM_RETRYABLE) from error
    except (httpx.HTTPError, TimeoutError) as error:
        # 读取或写入失败时飞书可能已收件，保留结果未知的语义，不重发。
        raise ServerError(RESPCODE_ALARM_UNKNOWN, RESPMSG_ALARM_UNKNOWN) from error
    _check_response(response)


def _message_payload(
    *, card: dict[str, JsonValue], signing_secret: str
) -> dict[str, JsonValue]:
    """封装卡片并签名；超限明确失败，不截断结构或丢失业务字段。"""
    payload: dict[str, JsonValue] = {"msg_type": "interactive", "card": card}
    if signing_secret:
        timestamp = str(int(time.time()))
        key = f"{timestamp}\n{signing_secret}".encode()
        payload["timestamp"] = timestamp
        # 飞书签名以时间戳和密钥作为 HMAC 密钥，消息体为空字节串。
        payload["sign"] = base64.b64encode(
            hmac.new(key, b"", hashlib.sha256).digest()
        ).decode("ascii")

    encoded = json.dumps(
        payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    if len(encoded) > FEISHU_MAX_MESSAGE_BYTES:
        raise ValueError("Feishu card exceeds message size limit")
    return payload


def _check_response(response: httpx.Response) -> None:
    """HTTP 成功后仍须验证整数业务码，避免将第三方拒绝当作送达。"""
    try:
        payload: object = response.json()
    except (ValueError, UnicodeError, RecursionError) as error:
        raise ServerError(RESPCODE_ALARM_UNKNOWN, RESPMSG_ALARM_UNKNOWN) from error
    if not isinstance(payload, dict) or type(payload.get("code")) is not int:
        raise ServerError(RESPCODE_ALARM_UNKNOWN, RESPMSG_ALARM_UNKNOWN)
    if payload["code"] == _FEISHU_BOT_RATE_LIMIT_CODE:
        raise ServerError(RESPCODE_ALARM_RETRYABLE, RESPMSG_ALARM_RETRYABLE)
    if payload["code"] != 0:
        raise ServerError(RESPCODE_ALARM_REJECTED, RESPMSG_ALARM_REJECTED)
