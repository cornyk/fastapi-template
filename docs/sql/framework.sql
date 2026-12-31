-- 框架表：不属于任何业务版本，本文件始终保持最新的完整结构。
-- 空库初始化：执行本文件；已有库按发版说明执行对应升级语句，不重跑本文件。
-- 应用启动不建表、不改结构；schedule Worker 与 schedule:check 只核对结构，缺失时拒绝运行。
-- 自动提交、遇错停止；执行前按环境设置锁等待及语句超时。
-- 不设置外键或 CHECK；记录只追加和更新状态，不删除，长期保留。

-- 命令运行记录
-- 执行前检查，应为 NULL：SELECT to_regclass('public.command_runs');

CREATE TABLE public.command_runs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    request_id VARCHAR(64) NOT NULL,
    command VARCHAR(100) NOT NULL,
    arguments VARCHAR(1000) NOT NULL DEFAULT '',
    trigger_source SMALLINT NOT NULL,
    status SMALLINT NOT NULL DEFAULT 1,
    exit_code INTEGER NOT NULL DEFAULT 0,
    started_at BIGINT NOT NULL,
    finished_at BIGINT NOT NULL DEFAULT 0,
    elapsed_ms BIGINT NOT NULL DEFAULT 0,
    host VARCHAR(255) NOT NULL DEFAULT '',
    pid INTEGER NOT NULL DEFAULT 0,
    error_summary VARCHAR(500) NOT NULL DEFAULT '',
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT uq_command_runs_request_id UNIQUE (request_id)
);

CREATE INDEX idx_command_runs_command_started
    ON public.command_runs (command, started_at DESC, id DESC);
CREATE INDEX idx_command_runs_started
    ON public.command_runs (started_at DESC, id DESC);

COMMENT ON TABLE public.command_runs IS '声明 record_runs 的控制台命令每次运行一条，由命令自身在开始与结束时写入；超时或被信号终止由调度进程补写结果';
COMMENT ON COLUMN public.command_runs.id IS '数据库生成的主键';
COMMENT ON COLUMN public.command_runs.request_id IS '本次运行的关联 ID，与日志和告警的追踪 ID 相同；调度启动时等于调度执行 ID';
COMMENT ON COLUMN public.command_runs.command IS '命令名，如 report:refresh';
COMMENT ON COLUMN public.command_runs.arguments IS '命令参数原文（不含 --env-file 等全局选项），超长截断；参数不得包含密码或连接串';
COMMENT ON COLUMN public.command_runs.trigger_source IS '触发方式：1 手动、2 定时调度';
COMMENT ON COLUMN public.command_runs.status IS '1 运行中、2 成功、3 失败、4 超时终止、5 被信号终止';
COMMENT ON COLUMN public.command_runs.exit_code IS '进程退出码；运行中为 0，被信号终止为负的信号编号';
COMMENT ON COLUMN public.command_runs.started_at IS '开始时间，Unix 秒';
COMMENT ON COLUMN public.command_runs.finished_at IS '结束时间，Unix 秒；运行中为 0';
COMMENT ON COLUMN public.command_runs.elapsed_ms IS '运行耗时，毫秒；运行中为 0';
COMMENT ON COLUMN public.command_runs.host IS '运行所在主机名';
COMMENT ON COLUMN public.command_runs.pid IS '命令进程 ID';
COMMENT ON COLUMN public.command_runs.error_summary IS '失败时的异常类型与摘要，超长截断，不含堆栈；成功为空字符串';
COMMENT ON COLUMN public.command_runs.created_at IS '创建时间，Unix 秒';
COMMENT ON COLUMN public.command_runs.updated_at IS '最近有效修改时间，Unix 秒，创建时与 created_at 相同';
COMMENT ON COLUMN public.command_runs.deleted_at IS '软删除时间，Unix 秒；0 表示有效。运行记录不删除，保留该字段以符合三时间字段约定';
-- 执行后核对字段、默认值、可空性、约束和索引：\d+ public.command_runs
