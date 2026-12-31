"""从 SQLModel 生成单表 DAO 查询骨架。"""

import argparse
import importlib
import keyword
import os
import re
import sys
import tempfile
from functools import partial
from pathlib import Path

import anyio
from sqlalchemy import Integer, Table
from sqlmodel import SQLModel

from foundation.entry.cli.command import command
from foundation.entry.console import CommandError
from src.bootstrap.settings import BACKEND_DIR

# 自动发现命令所需的名称、英文描述及 shell 调用示例。
COMMAND_NAME = "make:dao"
COMMAND_DESCRIPTION = "Generate a DAO from a SQLModel"
COMMAND_EXAMPLE = "./cli.sh make:dao DemoDAO"


class GenerationError(ValueError):
    """代码生成失败，错误信息可用于排查且不包含凭据。"""


def identifier(value: str) -> str:
    """校验可安全用于文件名和数据库对象名的小写标识符，拒绝关键字。"""
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value) or keyword.iskeyword(value):
        raise GenerationError("Use a lowercase snake_case identifier.")
    return value


def class_stem(name: str, suffix: str) -> str:
    """校验类名后缀，并将类名主体转换为对应文件名的 snake_case。"""
    if not re.fullmatch(r"[A-Z][A-Za-z0-9]*" + suffix, name):
        raise GenerationError(f"Use a PascalCase class name ending in {suffix}.")
    stem = name[: -len(suffix)]
    stem = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", stem)
    return identifier(re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", stem).lower())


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


async def write_source(path: Path, source: str, *, force: bool = False) -> None:
    """等待有界的原子文件写入完成后再返回。"""
    await anyio.to_thread.run_sync(partial(_write_source, path, source, force=force))


def _write_source(path: Path, source: str, *, force: bool = False) -> None:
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


def render_dao(class_name: str, model: type[SQLModel], module: str) -> str:
    """验证单表模型、整数主键和软删除字段，生成无事务副作用的查询骨架。"""
    class_stem(class_name, "DAO")
    if not isinstance(model, type) or not issubclass(model, SQLModel):
        raise GenerationError("The selected class must be a SQLModel table model.")
    table = getattr(model, "__table__", None)
    if not isinstance(table, Table) or list(table.primary_key.columns.keys()) != ["id"]:
        raise GenerationError("DAO generation requires a single id primary key.")
    if "deleted_at" not in table.c:
        raise GenerationError("DAO generation requires deleted_at.")
    for name in ("id", "deleted_at"):
        column = table.c[name]
        if column.nullable or not isinstance(column.type, Integer):
            raise GenerationError(
                "DAO id and deleted_at must be non-null integer columns."
            )
    model_name = model.__name__
    class_stem(model_name, "Model")
    if not all(
        part.isidentifier() and not part.startswith("_") for part in module.split(".")
    ):
        raise GenerationError("Invalid model module name.")
    source = f'''"""提供单表查询；授权校验和事务由调用方 Service 负责。"""

from typing import ClassVar

from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.common.constants import DAO_DEFAULT_PAGE_SIZE, DAO_MAX_PAGE_SIZE
from {module} import {model_name}


class {class_name}:
    """访问对应物理表，事务及业务授权由 Service 管理。"""

    # 本 DAO 唯一对应的表模型，查询统一通过 model 引用。
    model: ClassVar[type[{model_name}]] = {model_name}

    async def get_by_id(self, db: AsyncSession, *, record_id: int) -> {model_name} | None:
        """按主键读取未删除记录，不存在时返回 None。"""
        if type(record_id) is not int or record_id <= 0:
            raise ValueError("record_id must be a positive integer")
        statement = select(self.model).where(
            col(self.model.deleted_at) == 0,
            col(self.model.id) == record_id,
        )
        result = await db.exec(statement)
        return result.one_or_none()

    async def list_after(self, db: AsyncSession, *, after_id: int | None = None, limit: int = DAO_DEFAULT_PAGE_SIZE) -> list[{model_name}]:
        """按递增主键进行有界游标查询，结果不含已软删除记录。"""
        if type(limit) is not int or not 1 <= limit <= DAO_MAX_PAGE_SIZE:
            raise ValueError(f"limit must be an integer between 1 and {{DAO_MAX_PAGE_SIZE}}")
        if after_id is not None and (type(after_id) is not int or after_id <= 0):
            raise ValueError("after_id must be a positive integer")
        statement = select(self.model).where(col(self.model.deleted_at) == 0)
        if after_id is not None:
            statement = statement.where(col(self.model.id) > after_id)
        statement = statement.order_by(col(self.model.id)).limit(limit)
        result = await db.exec(statement)
        return list(result.all())
'''
    return source


async def generate_dao(
    class_name: str,
    *,
    output_dir: Path,
    model_name: str | None = None,
    force: bool = False,
) -> Path:
    """从本地 SQLModel 类生成 DAO 查询骨架。"""
    stem = class_stem(class_name, "DAO")
    model_name = model_name or class_name[:-3] + "Model"
    model_stem = class_stem(model_name, "Model")
    target = output_dir / (stem + "_dao.py")
    if not force and await anyio.to_thread.run_sync(target.exists):
        raise GenerationError("Output already exists; review it or use --force.")
    module = "src.models." + model_stem + "_model"
    try:
        model_module = await anyio.to_thread.run_sync(importlib.import_module, module)
        model = getattr(model_module, model_name)
    except (ImportError, AttributeError, SyntaxError):
        raise GenerationError(
            "Cannot load the Model; generate it first and check its imports."
        ) from None
    source = await format_source(render_dao(class_name, model, module))
    await write_source(target, source, force=force)
    return target


def configure_parser(parser: argparse.ArgumentParser) -> None:
    """声明本命令接受的参数及默认值，实际执行由 run 负责。"""
    parser.add_argument("class_name", help="For example DemoDAO or OrderItemDAO")
    parser.add_argument("--model", help="Override the inferred Model class name")
    parser.add_argument("--output-dir", type=Path, default=BACKEND_DIR / "src/daos")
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
        target = await generate_dao(
            args.class_name,
            output_dir=args.output_dir,
            model_name=args.model,
            force=args.force,
        )
    except GenerationError as error:
        raise CommandError(str(error)) from None
    except OSError:
        raise CommandError("Cannot write the selected file.") from None
    print(f"Generated {target.name}")
    return 0
