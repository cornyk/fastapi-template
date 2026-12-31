"""调度测试用的命令：不连接服务，声明运行记录，供调度文件与启动进程用例引用。"""

import argparse

from foundation.core.resources.injection import DependencyOverrides
from foundation.entry.cli.command import command


def _bind(args: argparse.Namespace) -> DependencyOverrides:
    """选中执行后才加载；启动进程预加载命令时同样经过这里。"""
    import tests.fixtures.scheduled_service  # noqa: F401, PLC0415 - 验证预加载会执行 bind。

    return {}


@command("demo:sync", description="Fixture sync", record_runs=True, bind=_bind)
async def sync(args: argparse.Namespace) -> int:
    return 0


@command("demo:clean", description="Fixture cleanup", record_runs=True)
async def clean(args: argparse.Namespace) -> int:
    return 0


@command("demo:report", description="Fixture report", record_runs=True)
async def report(args: argparse.Namespace) -> int:
    return 0
