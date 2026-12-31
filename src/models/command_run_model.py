"""根据 framework.sql 维护的数据库表映射。"""

from typing import ClassVar

from sqlalchemy import (
    Column,
    Constraint,
    Identity,
    Index,
    PrimaryKeyConstraint,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects import postgresql as pg
from sqlmodel import Field, SQLModel


class CommandRunModel(SQLModel, table=True):
    """映射数据库物理表，业务校验和事务由上层服务负责。"""

    # 明确绑定物理表名。
    __tablename__ = "command_runs"
    # 保留表级约束、索引、所属 schema 及表说明。
    __table_args__: ClassVar[tuple[Constraint | Index | dict[str, str], ...]] = (
        PrimaryKeyConstraint(
            "id",
            name="command_runs_pkey",
            deferrable=False,
            postgresql_include=[],
        ),
        UniqueConstraint(
            "request_id",
            name="uq_command_runs_request_id",
            deferrable=False,
            postgresql_include=[],
            postgresql_nulls_not_distinct=False,
        ),
        Index(
            "idx_command_runs_command_started",
            "command",
            text("started_at DESC"),
            text("id DESC"),
            unique=False,
            postgresql_include=[],
        ),
        Index(
            "idx_command_runs_started",
            text("started_at DESC"),
            text("id DESC"),
            unique=False,
            postgresql_include=[],
        ),
        {
            "schema": "public",
            "comment": "声明 record_runs 的控制台命令每次运行一条，由命令自身在开始与结束时写入；超时或被信号终止由调度进程补写结果",
        },
    )

    # 字段说明：数据库生成的主键
    id: int = Field(
        sa_column=Column(
            "id",
            pg.BIGINT(),
            Identity(
                always=True,
                start=1,
                increment=1,
                minvalue=1,
                maxvalue=9223372036854775807,
                cycle=False,
                cache=1,
            ),
            primary_key=True,
            nullable=False,
            comment="数据库生成的主键",
        )
    )
    # 字段说明：本次运行的关联 ID，与日志和告警的追踪 ID 相同；调度启动时等于调度执行 ID
    request_id: str = Field(
        sa_column=Column(
            "request_id",
            pg.VARCHAR(length=64),
            nullable=False,
            comment="本次运行的关联 ID，与日志和告警的追踪 ID 相同；调度启动时等于调度执行 ID",
        )
    )
    # 字段说明：命令名，如 report:refresh
    command: str = Field(
        sa_column=Column(
            "command",
            pg.VARCHAR(length=100),
            nullable=False,
            comment="命令名，如 report:refresh",
        )
    )
    # 字段说明：命令参数原文（不含 --env-file 等全局选项），超长截断；参数不得包含密码或连接串
    arguments: str = Field(
        default="",
        sa_column=Column(
            "arguments",
            pg.VARCHAR(length=1000),
            server_default=text("''::character varying"),
            nullable=False,
            comment="命令参数原文（不含 --env-file 等全局选项），超长截断；参数不得包含密码或连接串",
        ),
    )
    # 字段说明：触发方式：1 手动、2 定时调度
    trigger_source: int = Field(
        sa_column=Column(
            "trigger_source",
            pg.SMALLINT(),
            nullable=False,
            comment="触发方式：1 手动、2 定时调度",
        )
    )
    # 字段说明：1 运行中、2 成功、3 失败、4 超时终止、5 被信号终止
    status: int = Field(
        default=1,
        sa_column=Column(
            "status",
            pg.SMALLINT(),
            server_default=text("1"),
            nullable=False,
            comment="1 运行中、2 成功、3 失败、4 超时终止、5 被信号终止",
        ),
    )
    # 字段说明：进程退出码；运行中为 0，被信号终止为负的信号编号
    exit_code: int = Field(
        default=0,
        sa_column=Column(
            "exit_code",
            pg.INTEGER(),
            server_default=text("0"),
            nullable=False,
            comment="进程退出码；运行中为 0，被信号终止为负的信号编号",
        ),
    )
    # 字段说明：开始时间，Unix 秒
    started_at: int = Field(
        sa_column=Column(
            "started_at",
            pg.BIGINT(),
            nullable=False,
            comment="开始时间，Unix 秒",
        )
    )
    # 字段说明：结束时间，Unix 秒；运行中为 0
    finished_at: int = Field(
        default=0,
        sa_column=Column(
            "finished_at",
            pg.BIGINT(),
            server_default=text("0"),
            nullable=False,
            comment="结束时间，Unix 秒；运行中为 0",
        ),
    )
    # 字段说明：运行耗时，毫秒；运行中为 0
    elapsed_ms: int = Field(
        default=0,
        sa_column=Column(
            "elapsed_ms",
            pg.BIGINT(),
            server_default=text("0"),
            nullable=False,
            comment="运行耗时，毫秒；运行中为 0",
        ),
    )
    # 字段说明：运行所在主机名
    host: str = Field(
        default="",
        sa_column=Column(
            "host",
            pg.VARCHAR(length=255),
            server_default=text("''::character varying"),
            nullable=False,
            comment="运行所在主机名",
        ),
    )
    # 字段说明：命令进程 ID
    pid: int = Field(
        default=0,
        sa_column=Column(
            "pid",
            pg.INTEGER(),
            server_default=text("0"),
            nullable=False,
            comment="命令进程 ID",
        ),
    )
    # 字段说明：失败时的异常类型与摘要，超长截断，不含堆栈；成功为空字符串
    error_summary: str = Field(
        default="",
        sa_column=Column(
            "error_summary",
            pg.VARCHAR(length=500),
            server_default=text("''::character varying"),
            nullable=False,
            comment="失败时的异常类型与摘要，超长截断，不含堆栈；成功为空字符串",
        ),
    )
    # 字段说明：创建时间，Unix 秒
    created_at: int = Field(
        sa_column=Column(
            "created_at",
            pg.BIGINT(),
            nullable=False,
            comment="创建时间，Unix 秒",
        )
    )
    # 字段说明：最近有效修改时间，Unix 秒，创建时与 created_at 相同
    updated_at: int = Field(
        sa_column=Column(
            "updated_at",
            pg.BIGINT(),
            nullable=False,
            comment="最近有效修改时间，Unix 秒，创建时与 created_at 相同",
        )
    )
    # 字段说明：软删除时间，Unix 秒；0 表示有效。运行记录不删除，保留该字段以符合三时间字段约定
    deleted_at: int = Field(
        default=0,
        sa_column=Column(
            "deleted_at",
            pg.BIGINT(),
            server_default=text("0"),
            nullable=False,
            comment="软删除时间，Unix 秒；0 表示有效。运行记录不删除，保留该字段以符合三时间字段约定",
        ),
    )
