"""读取所选数据库连接（PostgreSQL、MySQL 或 SQLite）的表结构并生成 SQLModel 类，不执行 DDL。"""

import argparse
import asyncio
import keyword
import os
import re
import sys
import tempfile
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from types import MappingProxyType

import anyio
from dotenv import dotenv_values
from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    DefaultClause,
    Float,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
    PrimaryKeyConstraint,
    SmallInteger,
    String,
    Table,
    Text,
    TextClause,
    UniqueConstraint,
    Uuid,
    text,
)
from sqlalchemy import types as sqltypes
from sqlalchemy.dialects import mysql
from sqlalchemy.dialects import postgresql as pg
from sqlalchemy.engine import URL, Connection
from sqlalchemy.exc import NoSuchTableError, SAWarning, SQLAlchemyError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlmodel import SQLModel

from foundation.core.config.settings import CHECK_FIELDS, ConfigurationError, Settings
from foundation.entry.cli.command import command
from foundation.entry.console import CommandError
from foundation.services.database.provider import DATABASE
from src.bootstrap.settings import BACKEND_DIR

# 自动发现命令所需的名称、英文描述及 shell 调用示例。
COMMAND_NAME = "make:model"
COMMAND_DESCRIPTION = "Generate a SQLModel from a database table"
COMMAND_EXAMPLE = "./cli.sh make:model DemoModel"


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


def table_name(stem: str) -> str:
    """按常见英文复数规则推导表名，特殊业务词由命令参数显式覆盖。"""
    if re.search(r"[^aeiou]y$", stem):
        return stem[:-1] + "ies"
    if stem.endswith(("s", "x", "z", "ch", "sh")):
        return stem + "es"
    return stem + "s"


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


# 所选连接之外仍需读取的共享配置：连接超时与语句超时。
_SHARED_DATABASE_KEYS = frozenset(
    {"IO_TIMEOUT_SECONDS", "DATABASE_STATEMENT_TIMEOUT_MS"}
)
# 各驱动开启只读模式的语句；读取结构前执行，防止生成过程写库。
_READ_ONLY_STATEMENTS = {
    "postgresql": "SET TRANSACTION READ ONLY",
    "mysql": "SET TRANSACTION READ ONLY",
    "sqlite": "PRAGMA query_only = ON",
}
# 生成文件说明中的数据库产品名。
_PRODUCT_NAMES = {"postgresql": "PostgreSQL", "mysql": "MySQL", "sqlite": "SQLite"}


@dataclass(frozen=True)
class DatabaseConfig:
    """所选数据库连接的地址、驱动与连接参数；只解析该连接，不读取其他服务或连接。"""

    # 已校验的数据库连接信息，不进入对象的默认展示文本。
    url: URL = field(repr=False)
    # foundation 已注册的驱动名：postgresql、mysql 或 sqlite。
    driver: str = "postgresql"
    # 驱动给出的连接参数（连接超时、语句超时等）。
    connect_args: Mapping[str, object] = field(
        default_factory=lambda: MappingProxyType({}), repr=False
    )

    @classmethod
    def from_mapping(
        cls, values: Mapping[str, str | None], connection: str
    ) -> "DatabaseConfig":
        """按 foundation 驱动规则只校验所选连接，字段要求随 DRIVER 而定。

        其他连接与服务的配置被过滤掉，生成命令不因它们缺失或错误而失败；连接之间
        不继承或降级。错误信息只指出配置项，不包含配置值。
        """
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", connection):
            raise GenerationError("Invalid connection name.")
        name = connection.lower()
        prefix = "DATABASE_" + connection.upper() + "_"
        # 只保留该连接自身的字段，避免把 DATABASE_<NAME>_X_* 等其他连接一并解析。
        own = {prefix + suffix for suffix in (*DATABASE.profile_fields, *CHECK_FIELDS)}
        selected = {
            key: value
            for key, value in values.items()
            if key in own or key in _SHARED_DATABASE_KEYS
        }
        try:
            settings = Settings.from_mapping(
                selected, providers=(DATABASE,), required=((DATABASE, name),)
            )
        except ConfigurationError as error:
            raise GenerationError(str(error)) from None
        profile = settings.profile(DATABASE, name)
        driver = DATABASE.driver(profile)
        return cls(
            driver.url(profile),
            profile.driver,
            MappingProxyType(driver.connect_args(profile)),
        )


def _table_kind(connection: Connection, name: str, schema: str | None) -> str | None:
    """按数据库方言读取对象类型，统一为 table、view 或 None（不存在）。"""
    dialect = connection.dialect.name
    if dialect == "postgresql":
        kind = connection.execute(
            text(
                "SELECT c.relkind FROM pg_catalog.pg_class AS c "
                "JOIN pg_catalog.pg_namespace AS n ON c.relnamespace = n.oid "
                "WHERE c.relname = :name AND n.nspname = :schema"
            ),
            {"name": name, "schema": schema},
        ).scalar_one_or_none()
        return None if kind is None else ("table" if kind in ("r", "p") else "view")
    if dialect == "mysql":
        # schema 为空时读取连接当前所选的数据库。
        kind = connection.execute(
            text(
                "SELECT TABLE_TYPE FROM information_schema.TABLES "
                "WHERE TABLE_NAME = :name "
                "AND TABLE_SCHEMA = COALESCE(:schema, DATABASE())"
            ),
            {"name": name, "schema": schema},
        ).scalar_one_or_none()
        return None if kind is None else ("table" if kind == "BASE TABLE" else "view")
    if dialect == "sqlite":
        kind = connection.execute(
            text(
                "SELECT type FROM sqlite_master "
                "WHERE name = :name AND type IN ('table', 'view')"
            ),
            {"name": name},
        ).scalar_one_or_none()
        return None if kind is None else str(kind)
    raise GenerationError("Unsupported database driver for model generation.")


def reflect_table(connection: Connection, name: str, schema: str | None) -> Table:
    """只反射指定物理表，不沿外键加载其他表；schema 为 None 表示连接默认库。"""
    kind = _table_kind(connection, name, schema)
    if kind is None:
        raise GenerationError("Table does not exist in the selected schema.")
    if kind != "table":
        raise GenerationError("Views are not supported by the model generator.")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", SAWarning)
            table = Table(
                name,
                MetaData(),
                schema=schema,
                autoload_with=connection,
                resolve_fks=False,
            )
    except SAWarning:
        raise GenerationError(
            "Database reflection could not preserve the complete table structure."
        ) from None
    if connection.dialect.name != "postgresql" or schema is None:
        return table
    # SQLAlchemy 反射不包含 PostgreSQL 唯一约束的延迟检查选项，需要单独读取。
    preparer = connection.dialect.identifier_preparer
    qualified = preparer.quote_schema(schema) + "." + preparer.quote(name)
    rows = connection.execute(
        text(
            "SELECT conname, condeferrable, condeferred FROM pg_catalog.pg_constraint "
            "WHERE conrelid = pg_catalog.to_regclass(:name) AND contype IN ('p', 'u')"
        ),
        {"name": qualified},
    ).mappings()
    by_name = {constraint.name: constraint for constraint in table.constraints}
    for row in rows:
        constraint = by_name.get(row["conname"])
        if constraint is None:
            raise GenerationError("A database constraint was not reflected.")
        constraint.deferrable = row["condeferrable"]
        if constraint.deferrable:
            constraint.initially = "DEFERRED" if row["condeferred"] else "IMMEDIATE"
    return table


async def read_table(config: DatabaseConfig, name: str, schema: str | None) -> Table:
    """在只读模式和超时预算内反射指定表，任何退出路径均释放临时引擎。

    连接参数（连接与语句超时）由所选驱动给出；只读语句随驱动不同。
    """
    identifier(name)
    if schema is not None:
        identifier(schema)
    read_only = _READ_ONLY_STATEMENTS.get(config.driver)
    if read_only is None:
        raise GenerationError("Unsupported database driver for model generation.")
    engine = create_async_engine(
        config.url,
        echo=False,
        hide_parameters=False,
        connect_args=dict(config.connect_args),
    )
    try:
        async with asyncio.timeout(30), engine.connect() as connection:
            await connection.execute(text(read_only))
            return await connection.run_sync(reflect_table, name, schema)
    except NoSuchTableError:
        raise GenerationError("Table does not exist in the selected schema.") from None
    except (SQLAlchemyError, OSError, TimeoutError):
        raise GenerationError(
            "Database inspection failed; check the selected connection and permissions."
        ) from None
    finally:
        await engine.dispose()


# SQLite 及 MySQL 反射得到的通用大写类型（从 sqlalchemy 顶层导入）。
_GENERIC_UPPER_TYPES = {
    sqltypes.BIGINT,
    sqltypes.INTEGER,
    sqltypes.SMALLINT,
    sqltypes.BOOLEAN,
    sqltypes.VARCHAR,
    sqltypes.CHAR,
    sqltypes.TEXT,
    sqltypes.NUMERIC,
    sqltypes.DECIMAL,
    sqltypes.FLOAT,
    sqltypes.REAL,
    sqltypes.DOUBLE,
    sqltypes.DATE,
    sqltypes.DATETIME,
    sqltypes.BLOB,
}
# MySQL 方言专有类型，生成时以 mysql. 前缀保留长度、无符号、字符集等参数。
_MYSQL_TYPES = {
    mysql.BIGINT,
    mysql.INTEGER,
    mysql.MEDIUMINT,
    mysql.SMALLINT,
    mysql.TINYINT,
    mysql.VARCHAR,
    mysql.CHAR,
    mysql.TINYTEXT,
    mysql.TEXT,
    mysql.MEDIUMTEXT,
    mysql.LONGTEXT,
    mysql.DECIMAL,
    mysql.NUMERIC,
    mysql.DOUBLE,
    mysql.FLOAT,
    mysql.DATETIME,
    mysql.TIMESTAMP,
    mysql.BLOB,
    mysql.VARBINARY,
    mysql.BINARY,
}


def type_expression(column: Column, dialect: str = "postgresql") -> tuple[str, str]:
    """将受支持的 SQLAlchemy 类型映射为 Python 注解与可重建的列类型表达式。

    PostgreSQL 沿用 pg. 前缀；MySQL 专有类型使用 mysql. 前缀；SQLite 及其他
    通用类型直接从 sqlalchemy 导入。无法无损表达的类型明确失败。
    """
    mapping = {
        BigInteger: "int",
        Integer: "int",
        SmallInteger: "int",
        Boolean: "bool",
        String: "str",
        Text: "str",
        Numeric: "Decimal",
        Float: "float",
        Date: "date",
        DateTime: "datetime",
        Uuid: "UUID",
        LargeBinary: "bytes",
    }
    pg_types = {
        pg.BIGINT,
        pg.INTEGER,
        pg.SMALLINT,
        pg.BOOLEAN,
        pg.VARCHAR,
        pg.CHAR,
        pg.TEXT,
        pg.CITEXT,
        pg.NUMERIC,
        pg.FLOAT,
        pg.REAL,
        pg.DOUBLE_PRECISION,
        pg.DATE,
        pg.TIMESTAMP,
        pg.UUID,
        pg.BYTEA,
    }
    actual = type(column.type)
    if dialect == "postgresql":
        if actual is pg.INET:
            return (
                "IPv4Address | IPv6Address | IPv4Interface | IPv6Interface",
                "pg.INET()",
            )
        if actual not in mapping and actual not in pg_types:
            raise GenerationError(
                "Unsupported column type; add an explicit type mapping first."
            )
        prefix = "pg." if actual in pg_types else ""
    elif actual in mapping or actual in _GENERIC_UPPER_TYPES:
        prefix = ""
    elif dialect == "mysql" and actual in _MYSQL_TYPES:
        prefix = "mysql."
    else:
        raise GenerationError(
            "Unsupported column type; add an explicit type mapping first."
        )
    python_type = column.type.python_type.__name__
    return python_type, prefix + repr(column.type)


def default_expression(column: Column, python_type: str) -> str | None:
    """仅转换含义明确的字面量默认值，不执行数据库返回的文本。"""
    if column.identity is not None:
        return "None"
    if column.server_default is None:
        return "None" if column.nullable else None
    if not isinstance(column.server_default, DefaultClause):
        raise GenerationError(
            "Unsupported server default; add an explicit default mapping first."
        )
    raw = str(column.server_default.arg).strip()
    if raw.startswith("nextval(") and column.primary_key and python_type == "int":
        return "None"
    # MySQL 与 SQLite 反射的数字默认值可能带单引号，如 '0'。
    number = re.fullmatch(r"'?([+-]?\d+(?:\.\d+)?)'?", raw)
    if number and raw.startswith("'") != raw.endswith("'"):
        number = None
    if python_type == "bool" and raw.lower().strip("'") in ("true", "false", "1", "0"):
        return "True" if raw.lower().strip("'") in ("true", "1") else "False"
    if python_type == "int" and number and "." not in number.group(1):
        return str(int(number.group(1)))
    if python_type in ("float", "Decimal") and number:
        value = number.group(1)
        return f"Decimal({value!r})" if python_type == "Decimal" else repr(float(value))
    match = re.fullmatch(
        r"'((?:[^']|'')*)'(?:::(?:character varying|text|bpchar))?", raw
    )
    if python_type == "str" and match:
        return repr(match.group(1).replace("''", "'"))
    if raw.upper() == "NULL" and column.nullable:
        return "None"
    raise GenerationError(
        "Unsupported server default; add an explicit default mapping first."
    )


def render_model(class_name: str, table: Table, dialect: str = "postgresql") -> str:
    """生成保留表约束、索引及字段默认值的映射；无法无损表示时明确失败。

    dialect 为反射来源的驱动名，决定列类型的导入方式和生成文件说明。
    """
    if dialect not in _PRODUCT_NAMES:
        raise GenerationError("Unsupported database driver for model generation.")
    class_stem(class_name, "Model")
    identifier(table.name)
    if table.schema:
        identifier(table.schema)
    if not table.primary_key.columns:
        raise GenerationError("A primary key is required.")
    imports = {"Column", "Constraint", "Index"}
    python_imports = {"from typing import ClassVar"}
    fields: list[str] = []
    for column in table.columns:
        identifier(column.name)
        if hasattr(SQLModel, column.name) or column.name.startswith("model_"):
            raise GenerationError("Column name conflicts with SQLModel attributes.")
        if column.computed is not None or column.foreign_keys:
            raise GenerationError(
                "Computed columns and foreign keys require explicit modeling."
            )
        python_type, sql_type = type_expression(column, dialect)
        if sql_type.startswith("pg."):
            python_imports.add("from sqlalchemy.dialects import postgresql as pg")
        elif sql_type.startswith("mysql."):
            python_imports.add("from sqlalchemy.dialects import mysql")
        else:
            imports.add(sql_type.split("(")[0])
        default = default_expression(column, python_type)
        # Model 表示已持久化记录；数据库主键默认值仅保留在 Column 元数据中。
        if column.primary_key:
            default = None
        python_imports.update(
            {
                "IPv4Address | IPv6Address | IPv4Interface | IPv6Interface": "from ipaddress import IPv4Address, IPv6Address, IPv4Interface, IPv6Interface",
                "Decimal": "from decimal import Decimal",
                "date": "from datetime import date",
                "datetime": "from datetime import datetime",
                "UUID": "from uuid import UUID",
            }.get(python_type, "").splitlines()
        )
        column_args = [repr(column.name), sql_type]
        if column.identity is not None:
            imports.add("Identity")
            options = []
            for key in (
                "always",
                "start",
                "increment",
                "minvalue",
                "maxvalue",
                "cycle",
                "cache",
            ):
                value = getattr(column.identity, key)
                if value is not None:
                    options.append(f"{key}={value!r}")
            column_args.append("Identity(" + ", ".join(options) + ")")
        elif isinstance(column.server_default, DefaultClause):
            imports.add("text")
            column_args.append(
                f"server_default=text({str(column.server_default.arg)!r})"
            )
        if column.primary_key:
            column_args.append("primary_key=True")
            if column.autoincrement is False:
                column_args.append("autoincrement=False")
        column_args.append(f"nullable={column.nullable!r}")
        if column.comment is not None:
            column_args.append(f"comment={column.comment!r}")
        if not column.primary_key and (column.nullable or default == "None"):
            python_type += " | None"
        field_args = [] if default is None else [f"default={default}"]
        field_args.append("sa_column=Column(" + ", ".join(column_args) + ")")
        # 数据库注释逐行转换为 Python 注释，换行不能变成可执行代码。
        if column.comment:
            fields.extend(
                "    # " + line for line in ("字段说明：" + column.comment).splitlines()
            )
        else:
            fields.append(f"    # 数据库列 {column.name}，类型与约束由下方列声明保留。")
        fields.append(
            f"    {column.name}: {python_type} = Field(" + ", ".join(field_args) + ")"
        )

    table_args = []
    for constraint in sorted(
        table.constraints, key=lambda item: (type(item).__name__, item.name or "")
    ):
        if isinstance(constraint, (PrimaryKeyConstraint, UniqueConstraint)):
            kind = type(constraint).__name__
            imports.add(kind)
            arguments = [repr(column.name) for column in constraint.columns]
            arguments.append(f"name={constraint.name!r}")
            if constraint.deferrable is not None:
                arguments.append(f"deferrable={constraint.deferrable!r}")
            if constraint.initially is not None:
                arguments.append(f"initially={constraint.initially!r}")
            for key, value in sorted(constraint.dialect_kwargs.items()):
                if key not in ("postgresql_include", "postgresql_nulls_not_distinct"):
                    raise GenerationError("Unsupported constraint option.")
                arguments.append(f"{key}={value!r}")
            table_args.append(kind + "(" + ", ".join(arguments) + ")")
        elif isinstance(constraint, CheckConstraint):
            imports.add("CheckConstraint")
            arguments = [repr(str(constraint.sqltext)), f"name={constraint.name!r}"]
            if constraint.deferrable is not None:
                arguments.append(f"deferrable={constraint.deferrable!r}")
            if constraint.initially is not None:
                arguments.append(f"initially={constraint.initially!r}")
            for key, value in sorted(constraint.dialect_kwargs.items()):
                if key != "postgresql_not_valid":
                    raise GenerationError("Unsupported check constraint option.")
                arguments.append(f"{key}={value!r}")
            table_args.append("CheckConstraint(" + ", ".join(arguments) + ")")
        else:
            raise GenerationError("Unsupported table constraint.")
    for index in sorted(table.indexes, key=lambda item: item.name or ""):
        if not index.name:
            raise GenerationError("Unnamed indexes require explicit modeling.")
        index_columns = []
        for expression in index.expressions:
            if isinstance(expression, Column):
                index_columns.append(repr(expression.name))
            elif isinstance(expression, TextClause):
                # 表达式（如 lower(code)）反射为数据库给出的原文，已含必要的括号。
                imports.add("text")
                index_columns.append(f"text({str(expression)!r})")
            else:
                raise GenerationError("Unsupported index expression.")
        imports.add("Index")
        arguments = [
            repr(index.name),
            *index_columns,
            f"unique={index.unique!r}",
        ]
        for key, value in sorted(index.dialect_kwargs.items()):
            if key in ("postgresql_where", "sqlite_where"):
                imports.add("text")
                arguments.append(f"{key}=text({str(value)!r})")
            elif key in (
                "postgresql_include",
                "postgresql_using",
                "postgresql_ops",
                "postgresql_nulls_not_distinct",
                "mysql_length",
                "mysql_prefix",
                "mysql_using",
            ):
                arguments.append(f"{key}={value!r}")
            else:
                raise GenerationError("Unsupported index option.")
        table_args.append("Index(" + ", ".join(arguments) + ")")
    table_options = {"schema": table.schema, "comment": table.comment}
    # MySQL 未设置表说明时反射为空字符串，与未设置同样省略。
    table_args.append(
        repr({key: value for key, value in table_options.items() if value})
    )
    lines = [
        f'"""根据 {_PRODUCT_NAMES[dialect]} 元数据生成的数据库表映射。"""',
        "",
        *sorted(python_imports),
    ]
    if python_imports:
        lines.append("")
    lines += [
        "from sqlalchemy import (" + ", ".join(sorted(imports)) + ")",
        "from sqlmodel import Field, SQLModel",
        "",
        "",
        f"class {class_name}(SQLModel, table=True):",
        '    """映射数据库物理表，业务校验和事务由上层服务负责。"""',
        "",
        "    # 明确绑定反射得到的物理表名。",
        f"    __tablename__ = {table.name!r}",
        "    # 保留表级约束、索引、所属 schema 及表说明。",
        "    __table_args__: ClassVar[tuple[Constraint | Index | dict[str, str], ...]] = (",
        *("        " + argument + "," for argument in table_args),
        "    )",
        "",
        *fields,
        "",
    ]
    return "\n".join(lines)


# 每张表必须具备的三个 Unix 秒时间字段。
_TIMESTAMP_COLUMNS = ("created_at", "updated_at", "deleted_at")


def check_timestamp_columns(table: Table, dialect: str) -> None:
    """各数据库统一要求三个时间字段为非空 64 位整数，deleted_at 默认 0。

    时间值由业务代码写入 Unix 秒，不依赖数据库函数；结构不符时生成失败，
    避免不同数据库的表在软删除和时间语义上出现差异。SQLite 的 INTEGER 即
    64 位整数，其他数据库须为 BIGINT。
    """
    for name in _TIMESTAMP_COLUMNS:
        column = table.columns.get(name)
        wide = column is not None and (
            isinstance(column.type, BigInteger)
            or (dialect == "sqlite" and isinstance(column.type, Integer))
        )
        if column is None or not wide or column.nullable:
            raise GenerationError(
                "Tables need non-null BIGINT created_at, updated_at and deleted_at "
                "columns (Unix seconds)."
            )
    deleted = table.columns["deleted_at"].server_default
    raw = (
        str(deleted.arg).strip().strip("'")
        if isinstance(deleted, DefaultClause)
        else ""
    )
    if raw != "0":
        raise GenerationError("Column deleted_at needs the database default 0.")


async def generate_model(
    class_name: str,
    *,
    env_file: Path,
    output_dir: Path,
    table: str | None = None,
    schema: str | None = None,
    connection: str = "default",
    force: bool = False,
) -> Path:
    """从所选连接的数据库表生成代码文件，不修改数据库。

    schema 省略时：PostgreSQL 为 public，MySQL 为连接所选的数据库，SQLite 为
    主库；生成的模型只在显式指定 schema 时保留它（PostgreSQL 始终保留）。
    """
    stem = class_stem(class_name, "Model")
    name = identifier(table or table_name(stem))
    if schema is not None:
        schema = identifier(schema)
    target = output_dir / (stem + "_model.py")
    if not force and await anyio.to_thread.run_sync(target.exists):
        raise GenerationError("Output already exists; review it or use --force.")
    values: dict[str, str | None] = {}
    if await anyio.to_thread.run_sync(env_file.exists):
        values.update(
            await anyio.to_thread.run_sync(
                partial(dotenv_values, env_file, interpolate=False)
            )
        )
    config = DatabaseConfig.from_mapping(values, connection)
    if schema is None and config.driver == "postgresql":
        schema = "public"
    reflected = await read_table(config, name, schema)
    check_timestamp_columns(reflected, config.driver)
    source = await format_source(render_model(class_name, reflected, config.driver))
    await write_source(target, source, force=force)
    return target


def configure_parser(parser: argparse.ArgumentParser) -> None:
    """声明本命令接受的参数及默认值，实际执行由 run 负责。"""
    parser.add_argument("class_name", help="For example DemoModel or OrderItemModel")
    parser.add_argument("--table", help="Override the inferred plural table name")
    parser.add_argument(
        "--schema",
        default=None,
        help="PostgreSQL schema (default public) or MySQL database; omit for SQLite",
    )
    parser.add_argument(
        "--connection", default="default", help="Named DATABASE connection"
    )
    parser.add_argument("--env-file", type=Path, default=argparse.SUPPRESS)
    parser.add_argument("--output-dir", type=Path, default=BACKEND_DIR / "src/models")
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
    """调用生成流程并转换预期的配置或文件错误，不执行数据库结构变更。"""
    try:
        target = await generate_model(
            args.class_name,
            env_file=Path(args.env_file),
            output_dir=args.output_dir,
            table=args.table,
            schema=args.schema,
            connection=args.connection,
            force=args.force,
        )
    except GenerationError as error:
        raise CommandError(str(error)) from None
    except OSError:
        raise CommandError("Cannot read or write the selected file.") from None
    print(f"Generated {target.name}")
    return 0
