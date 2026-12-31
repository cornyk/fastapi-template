"""生成 Service 骨架：注入数据库会话与所需单表 DAO，事务由 Service 管理。"""

import argparse
import keyword
import os
import re
import sys
import tempfile
from functools import partial
from pathlib import Path

import anyio

from foundation.entry.cli.command import command
from foundation.entry.console import CommandError
from src.bootstrap.settings import BACKEND_DIR

# 自动发现命令所需的名称、英文描述及 shell 调用示例。
COMMAND_NAME = "make:service"
COMMAND_DESCRIPTION = "Generate a Service skeleton"
COMMAND_EXAMPLE = "./cli.sh make:service DemoService --dao DemoDAO"

_SERVICES_DIR = BACKEND_DIR / "src" / "services"
_DAOS_DIR = BACKEND_DIR / "src" / "daos"


class GenerationError(ValueError):
    """代码生成失败，错误信息可直接展示。"""


def identifier(value: str) -> str:
    """校验可安全用于文件名和模块名的小写标识符，拒绝关键字。"""
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value) or keyword.iskeyword(value):
        raise GenerationError("Use a lowercase snake_case identifier.")
    return value


def class_stem(name: str, suffix: str) -> str:
    """校验类名后缀，并将类名主体转换为对应文件名的 snake_case。"""
    if not re.fullmatch(r"[A-Z][A-Za-z0-9]*" + suffix, name) or name == suffix:
        raise GenerationError(f"Use a PascalCase class name ending in {suffix}.")
    stem = name[: -len(suffix)]
    stem = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", stem)
    return identifier(re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", stem).lower())


def render_service(class_name: str, daos: list[str]) -> str:
    """生成构造函数注入的 Service；不生成业务方法，由开发者按需求补充。"""
    class_stem(class_name, "Service")
    if len(set(daos)) != len(daos):
        raise GenerationError("Each DAO may be listed only once.")
    imports = "".join(
        f"from src.daos.{class_stem(dao, 'DAO')}_dao import {dao}\n"
        for dao in sorted(daos)
    )
    parameters = "".join(
        f"        {class_stem(dao, 'DAO')}_dao: {dao} = Depends({dao}),\n"
        for dao in daos
    )
    assignments = "".join(
        f"        self._{class_stem(dao, 'DAO')}_dao = {class_stem(dao, 'DAO')}_dao\n"
        for dao in daos
    )
    return f'''"""{class_name}：说明负责的业务规则与事务边界。"""

from fastapi import Depends
from sqlmodel.ext.asyncio.session import AsyncSession

from foundation.services.database.provider import get_db
{imports}

class {class_name}:
    """业务规则、授权复核与事务边界；跨表流程在此组合单表 DAO，DAO 不提交事务。"""

    def __init__(
        self,
        db: AsyncSession = Depends(get_db()),
{parameters}    ) -> None:
        self._db = db
{assignments}'''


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


async def generate_service(
    class_name: str,
    *,
    daos: list[str] | None = None,
    services_dir: Path = _SERVICES_DIR,
    daos_dir: Path = _DAOS_DIR,
    force: bool = False,
) -> Path:
    """校验 DAO 已存在后生成 Service 文件。"""
    stem = class_stem(class_name, "Service")
    daos = daos or []
    for dao in daos:
        if not (daos_dir / f"{class_stem(dao, 'DAO')}_dao.py").is_file():
            raise GenerationError(f"{dao} does not exist; generate it with make:dao.")
    target = services_dir / f"{stem}_service.py"
    source = await format_source(render_service(class_name, daos))
    await anyio.to_thread.run_sync(partial(_write_source, target, source, force=force))
    return target


def configure_parser(parser: argparse.ArgumentParser) -> None:
    """声明本命令接受的参数及默认值，实际执行由 run 负责。"""
    parser.add_argument("class_name", help="For example DemoService")
    parser.add_argument(
        "--dao",
        action="append",
        default=[],
        help="Existing DAO class to inject; repeat for several tables",
    )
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
    """将生成错误转为命令行可读提示，成功后输出生成文件的相对路径。"""
    try:
        target = await generate_service(
            args.class_name,
            daos=args.dao,
            force=args.force,
        )
    except GenerationError as error:
        raise CommandError(str(error)) from None
    except OSError:
        raise CommandError("Cannot write the selected file.") from None
    print(f"Generated {target.relative_to(BACKEND_DIR)}")
    return 0
