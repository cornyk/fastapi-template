"""调度文件选择的配置扩展解析，不读取文件、进程环境或校验文件内容。"""

import re
from collections.abc import Mapping

from foundation.core.config.settings import ConfigurationError

# 选择调度文件的配置项；不同环境通过各自的 env 文件选择不同调度文件。
SCHEDULE_FILE_FIELD = "SCHEDULE_FILE"
# 未配置时读取的调度文件。
DEFAULT_SCHEDULE_FILE = "schedule.cron"
# 调度文件只能是后端根目录下的 schedule[.<名称>].cron，与镜像复制规则一致。
_FILE_NAME = re.compile(r"schedule(\.[a-z0-9][a-z0-9_-]*)?\.cron")


def parse_schedule_file(values: Mapping[str, str | None]) -> str:
    """返回后端根目录下的调度文件名；格式不符时启动失败，不回退默认文件。

    文件是否存在及内容由调度 Worker 启动时校验，API 与其他命令不读取调度文件。
    """
    name = (values.get(SCHEDULE_FILE_FIELD) or "").strip() or DEFAULT_SCHEDULE_FILE
    if not _FILE_NAME.fullmatch(name):
        raise ConfigurationError(
            f"{SCHEDULE_FILE_FIELD}: expected schedule.cron or schedule.<name>.cron"
        )
    return name
