"""项目设定：路径、启用的服务、配置加载与异常处理器默认值，三入口共用。

foundation 的 load_settings 是读取 env 文件的唯一入口；飞书告警渠道、调度文件等项目配置段
作为扩展解析器随基础配置一次读取、在启动时统一校验，宿主代码不再自行解析
env 文件。本模块保持轻量：导入时不读取配置、不创建客户端，也不导入应用工厂、
业务路由或服务 SDK，命令与入口可随时取用其中的路径。
"""

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from foundation.core.config.service import ServiceProvider
from foundation.core.config.settings import (
    ConfigurationError,
    RequiredProfile,
    Settings,
    SettingsExtension,
    load_settings,
)
from foundation.core.logging.categories import entry_prefix
from foundation.entry.setup import configure
from foundation.services.database.provider import DATABASE
from foundation.services.meilisearch.provider import MEILISEARCH
from foundation.services.queue.provider import BEANSTALKD
from foundation.services.redis.provider import REDIS
from foundation.services.s3.provider import S3
from src.common.beanstalkd_key_def import ALARM_QUEUE
from src.common.response_policy import resolve_http_error
from src.exceptions.exception_handler import ExceptionHandler
from src.integrations.feishu.settings import parse_feishu_alarm_channels
from src.utils.alarm_util import AlarmReporter
from src.workers.schedule_settings import parse_schedule_file

# 从本文件位置定位后端根目录，不随执行命令的当前目录变化，也不依赖 foundation 的安装位置。
BACKEND_DIR = Path(__file__).resolve().parents[2]
# 默认读取的本地配置文件；显式入口参数可覆盖此路径。
DEFAULT_ENV_FILE = BACKEND_DIR / ".env"
# 日志、进程锁和控制通道统一存放于项目运行目录。
RUNTIME_DIR = BACKEND_DIR / "runtime"
# 三入口及异常兜底共用的日志输出目录。
LOG_DIR = RUNTIME_DIR / "logs"

# 本项目启用的基础设施服务：只有列在这里的服务会解析配置、打开连接、参与就绪检查及
# "依赖暂时不可用"判定；未列出的服务配置键整组忽略，其客户端库也不会被导入。
# 新增或替换服务（如增加 MySQL 驱动）只修改这里。
SERVICE_PROVIDERS: Sequence[ServiceProvider[Any, Any]] = (
    DATABASE,
    REDIS,
    MEILISEARCH,
    BEANSTALKD,
    S3,
)

# 业务队列必须显式配置主机与 Tube，不回退默认连接或默认 Tube；新增队列在此追加。
QUEUE_PROFILES: tuple[RequiredProfile, ...] = ((BEANSTALKD, ALARM_QUEUE),)
# 失败告警的生产者只需要告警队列，其他连接配置错误不阻断上报。
ALARM_QUEUE_PROFILES: tuple[RequiredProfile, ...] = ((BEANSTALKD, ALARM_QUEUE),)


def load_project_settings(env_file: str | Path | None) -> Settings:
    """读取所选配置文件并校验基础配置、业务队列及全部项目扩展，不初始化日志。"""
    settings = load_settings(
        env_file,
        providers=SERVICE_PROVIDERS,
        required=QUEUE_PROFILES,
        extensions=SETTINGS_EXTENSIONS,
    )
    validate_queue_routes(settings)
    return settings


def load_alarm_settings(env_file: str | Path | None) -> Settings:
    """失败告警专用：只启用 Beanstalkd 并要求告警队列连接。

    数据库、缓存等无关配置错误及项目扩展不参与，使配置部分错误时仍能上报。
    """
    return load_settings(
        env_file, providers=(BEANSTALKD,), required=ALARM_QUEUE_PROFILES
    )


def project_settings_from_mapping(values: Mapping[str, str | None]) -> Settings:
    """按与 load_project_settings 相同的规则校验内存中的配置，供离线导出与测试使用。"""
    settings = Settings.from_mapping(
        values,
        providers=SERVICE_PROVIDERS,
        required=QUEUE_PROFILES,
        extensions=SETTINGS_EXTENSIONS,
    )
    validate_queue_routes(settings)
    return settings


def configure_project(
    env_file: str | Path | None,
    *,
    dev_console: bool = False,
    log_entry: str | None = None,
) -> Settings:
    """校验完整项目配置后按宿主日志目录初始化日志，不创建服务客户端。

    log_entry 为 "cli" 或 "worker" 时日志文件带入口前缀并使用该入口的保留天数，
    None 表示 API。
    """
    return configure(
        env_file,
        dev_console=dev_console,
        log_dir=LOG_DIR,
        load=load_project_settings,
        log_entry=log_entry,
    )


def create_exception_handler(
    *,
    log_dir: str | Path | None = None,
    dev_console: bool = False,
    report_alarm: AlarmReporter | None = None,
    log_entry: str | None = None,
) -> ExceptionHandler:
    """按项目日志目录与启用的服务创建异常处理器；未传回调表示不发异常告警。

    默认日志目录在调用时读取，便于测试隔离日志目录；log_entry 决定日志尚未初始化时
    兜底写入的文件前缀，与入口的正常日志一致。
    """
    return ExceptionHandler(
        log_dir=LOG_DIR if log_dir is None else log_dir,
        providers=SERVICE_PROVIDERS,
        dev_console=dev_console,
        report_alarm=report_alarm,
        log_prefix=entry_prefix(log_entry),
        # 请求校验失败的业务日志使用项目码表中的 422 码与消息。
        error_resolver=resolve_http_error,
    )


def validate_queue_routes(settings: Settings) -> None:
    """QUEUE_PROFILES 中的业务队列不能指向同一服务器上的同一 Tube。

    各 Worker 只认自己的消息协议（告警 Worker 会删除非告警消息），共用 Tube 会丢失
    任务，因此直接拒绝启动。比较已校验的主机、端口和 Tube，端口写法差异
    （如 011300）不影响判断。
    """
    routes: dict[tuple[str, int, str], str] = {}
    for provider, name in QUEUE_PROFILES:
        profile = settings.profile(provider, name)
        other = routes.setdefault(
            (profile.host.lower(), profile.port, profile.tube), name
        )
        if other != name:
            raise ConfigurationError(
                f"BEANSTALKD_{other.upper()}_TUBE, BEANSTALKD_{name.upper()}_TUBE: "
                f"{other} and {name} must not share one queue"
            )


# 项目全部配置扩展；新增项目配置段只在此登记，入口和测试共用同一组解析器。
SETTINGS_EXTENSIONS: Sequence[SettingsExtension] = (
    parse_feishu_alarm_channels,
    parse_schedule_file,
)
