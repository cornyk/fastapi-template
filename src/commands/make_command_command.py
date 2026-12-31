"""生成带组名的控制台命令骨架：平铺在 src/commands，可被自动发现。"""

import argparse
import importlib
import keyword
import os
import sys
import tempfile
from functools import partial
from pathlib import Path

import anyio

from foundation.entry.cli.command import COMMAND_NAME_PATTERN, command
from foundation.entry.cli.discovery import CommandDiscoveryError, discover_commands
from foundation.entry.console import CommandError
from src.bootstrap.settings import BACKEND_DIR

# 自动发现命令所需的名称、英文描述及 shell 调用示例。
COMMAND_NAME = "make:command"
COMMAND_DESCRIPTION = "Generate a console command skeleton"
COMMAND_EXAMPLE = "./cli.sh make:command demo:sync --record-runs"

# 控制台入口保留的内置名称，项目命令不能使用。
_RESERVED = frozenset({"help", "list", "worker"})
# 说明展示在 list 与 --help 中，须为单行英文。
_DESCRIPTION_MAX_CHARS = 120


class GenerationError(ValueError):
    """代码生成失败，错误信息可直接展示。"""


def command_file(name: str) -> str:
    """校验 组:动作 名称并返回平铺文件名 <组>_<动作>_command.py。"""
    if not COMMAND_NAME_PATTERN.fullmatch(name) or ":" not in name:
        raise GenerationError(
            "Use a group:action name in lowercase snake_case, e.g. demo:sync."
        )
    group, action = name.split(":")
    if keyword.iskeyword(group) or keyword.iskeyword(action):
        raise GenerationError("Group and action must not be Python keywords.")
    return f"{group}_{action}_command.py"


def check_description(description: str) -> str:
    """说明须为非空单行 ASCII，避免破坏列表与帮助输出。"""
    text = description.strip()
    if (
        not text
        or not text.isascii()
        or not text.isprintable()
        or len(text) > _DESCRIPTION_MAX_CHARS
    ):
        raise GenerationError(
            f"Use a one-line ASCII description of at most {_DESCRIPTION_MAX_CHARS}"
            " characters."
        )
    return text


def render_command(name: str, description: str, *, record_runs: bool) -> str:
    """生成最小可运行命令：常量、参数配置与返回退出码的处理函数。"""
    command_file(name)
    description = check_description(description)
    record = "\n    record_runs=True," if record_runs else ""
    return f'''"""控制台命令 {name}：说明处理范围、批次上限与输出。"""

import argparse

from foundation.entry.cli.command import command

# 自动发现时展示的名称、说明和调用示例。
COMMAND_NAME = {name!r}
COMMAND_DESCRIPTION = {description!r}
COMMAND_EXAMPLE = {"./cli.sh " + name!r}


def _configure(parser: argparse.ArgumentParser) -> None:
    """声明本命令的参数；命令行禁止携带密码或连接串。"""


@command(
    COMMAND_NAME,
    description=COMMAND_DESCRIPTION,
    configure=_configure,
    example=COMMAND_EXAMPLE,{record}
)
async def run(args: argparse.Namespace) -> int:
    """处理有限范围后返回退出码：0 成功，非零失败。

    业务规则放在 Service；需要业务服务时用 @command(..., bind=...) 在选中执行后
    装配，命令发现阶段不导入业务服务。
    """
    return 0
'''


async def format_source(source: str) -> str:
    """显式读取项目 Ruff 配置，确保从任意工作目录生成的代码遵守同一规范。"""
    for arguments in (
        ["check", "--select", "I", "--fix", "--silent", "-"],
        ["format", "--silent", "-"],
    ):
        try:
            with anyio.fail_after(10):
                result = await anyio.run_process(
                    [
                        sys.executable,
                        "-m",
                        "ruff",
                        *arguments,
                        "--config",
                        str(BACKEND_DIR / "pyproject.toml"),
                    ],
                    input=source.encode("utf-8"),
                    check=False,
                )
        except (OSError, TimeoutError):
            raise GenerationError(
                "Cannot format generated code; check the project Ruff installation."
            ) from None
        if result.returncode:
            raise GenerationError(
                "Cannot format generated code; check the project Ruff installation."
            )
        source = result.stdout.decode("utf-8")
    return source


def _write_source(path: Path, source: str, *, force: bool) -> None:
    """写入前检查语法，再原子落盘；未经显式指定不覆盖已有文件。"""
    try:
        compile(source, str(path), "exec")
    except SyntaxError:
        raise GenerationError(
            "Generated code is invalid; no file was written."
        ) from None
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise GenerationError("Refusing to replace a symbolic link.")
    temporary: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as output:
            temporary = output.name
            output.write(source)
        # 非覆盖模式使用硬链接的原子排他语义，避免先检查再写入的竞争。
        if force:
            os.replace(temporary, path)
        else:
            os.link(temporary, path)
    except FileExistsError:
        raise GenerationError(
            "Output already exists; review it or use --force."
        ) from None
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def _existing_files() -> dict[str, str]:
    """已发现的项目命令名到所在文件名；发现失败时拒绝生成，避免掩盖重名。"""
    package = importlib.import_module("src.commands")
    try:
        commands = discover_commands(package)
    except CommandDiscoveryError as error:
        raise GenerationError(f"Cannot check existing commands: {error}") from None
    return {
        name: definition.handler.__module__.rsplit(".", 1)[-1] + ".py"
        for name, definition in commands.items()
    }


async def generate_command(
    name: str,
    *,
    description: str,
    output_dir: Path,
    record_runs: bool = False,
    force: bool = False,
) -> Path:
    """校验名称未被占用后生成命令文件。"""
    target = output_dir / command_file(name)
    if name in _RESERVED:
        raise GenerationError(f"{name} is a reserved built-in command.")
    existing = (await anyio.to_thread.run_sync(_existing_files)).get(name)
    # 同名命令在其他文件中时即使 --force 也拒绝，否则命令发现会因重名失败。
    if existing is not None and (existing != target.name or not force):
        raise GenerationError(f"Command {name} already exists in {existing}.")
    source = await format_source(
        render_command(name, description, record_runs=record_runs)
    )
    await anyio.to_thread.run_sync(partial(_write_source, target, source, force=force))
    return target


def configure_parser(parser: argparse.ArgumentParser) -> None:
    """声明本命令接受的参数及默认值，实际执行由 run 负责。"""
    parser.add_argument("name", help="group:action, for example demo:sync")
    parser.add_argument(
        "--description",
        default="Describe what this command does",
        help="One-line English summary shown by list and help",
    )
    parser.add_argument(
        "--record-runs",
        action="store_true",
        help="Write command_runs records; required for scheduled commands",
    )
    parser.add_argument("--output-dir", type=Path, default=BACKEND_DIR / "src/commands")
    parser.add_argument(
        "--force", action="store_true", help="Replace the existing generated file"
    )


@command(
    COMMAND_NAME,
    description=COMMAND_DESCRIPTION,
    example=COMMAND_EXAMPLE,
    configure=configure_parser,
)
async def run(args: argparse.Namespace) -> int:
    """将生成错误转为命令行可读提示，成功后输出生成文件名。"""
    try:
        target = await generate_command(
            args.name,
            description=args.description,
            output_dir=args.output_dir,
            record_runs=args.record_runs,
            force=args.force,
        )
    except GenerationError as error:
        raise CommandError(str(error)) from None
    except OSError:
        raise CommandError("Cannot write the selected file.") from None
    print(f"Generated {target.name}")
    return 0
