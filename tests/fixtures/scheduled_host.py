"""带示例调度命令的项目宿主；直接运行时等同以该宿主启动 cli.py。"""

import sys
from dataclasses import replace
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from foundation.entry.host import cli_main
from src.bootstrap.host import HOST
from tests.fixtures import scheduled_commands

SCHEDULE_FILE = Path(__file__).with_name("schedule.cron")
# 模板自带的调度文件为空，调度用例改用本目录的命令与调度文件。
SCHEDULED_HOST = replace(
    HOST, commands=scheduled_commands, schedule_file=lambda settings: SCHEDULE_FILE
)

if __name__ == "__main__":
    raise SystemExit(cli_main(SCHEDULED_HOST))
