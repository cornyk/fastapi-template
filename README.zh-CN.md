# FastAPI 模板

[English](README.md) | 简体中文

Python 3.11 + FastAPI 的后端起步工程：API、单次命令、常驻 Worker 与定时调度共用一套配置、日志、依赖注入和异常处理。不含业务代码，按 MVC 类型分目录。

| 能力 | 位置 |
| --- | --- |
| 框架层（可整体复用，不依赖业务） | `foundation/` |
| 项目装配：路径、启用的服务、资源、契约 | `src/bootstrap/` |
| MVC 各层 | `src/controllers/`、`src/schemas/`（请求与响应模型）、`src/services/`、`src/daos/`、`src/models/` |
| 健康检查、在线接口文档 | `src/controllers/health_controller.py`、`src/controllers/docs_controller.py` |
| 飞书告警：入队 → Worker 投递 | `src/utils/alarm_util.py`、`src/workers/alarm_worker.py` |
| 代码生成：`make:model`、`make:dao`、`make:service`、`make:command` | `src/commands/` |
| 框架表 `command_runs`（命令运行记录） | `docs/sql/framework.sql` |

服务适配：PostgreSQL / MySQL / SQLite、Redis、Beanstalkd、Meilisearch、S3。开发约定见 [AGENTS.md](AGENTS.md)。

## 启动

需要 Python 3.11、PostgreSQL、Redis 和 Beanstalkd。Meilisearch 与 S3 选填，不配置即不启用。

```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
cp .env.example .env
```

在 `.env` 中至少填写：

- `DATABASE_DEFAULT_HOST`、`DATABASE_DEFAULT_USERNAME`、`DATABASE_DEFAULT_PASSWORD`、`DATABASE_DEFAULT_NAME`
- `REDIS_DEFAULT_HOST`
- `BEANSTALKD_ALARM_HOST`（告警队列，三个入口启动时都会校验）

在数据库中执行一次 `docs/sql/framework.sql`（应用不自动建表），然后：

```bash
./cli.sh check:services     # 检查已配置的连接
./api.sh dev                # 热重载；./api.sh start 为生产方式
```

- 接口文档：<http://127.0.0.1:8000/docs>（`APP_ENV=production` 时关闭）
- 存活与就绪：`/health/live`、`/health/ready`

## 常驻任务与命令

```bash
./cli.sh list                              # 全部命令
./cli.sh worker alarm start                # 告警投递，需配置 FEISHU_ALARM_DEVELOPER_WEBHOOK_URL
./cli.sh worker schedule start             # 按 schedule.cron 调度，每个环境只运行一个
./cli.sh schedule:check                    # 校验调度文件与运行记录表
```

`start` 可换成 `stop`、`restart`、`status`，API 同理。

## 新增一个资源

以 `notes` 表为例，表须有 `id` 主键和 `created_at`、`updated_at`、`deleted_at` 三个 BIGINT 字段：

1. 在 `docs/sql/` 编写建表 SQL 并人工执行，把文件名加入 `tests/support.py` 的 `SQL_FILES`，供集成测试在空库执行。
2. 生成数据层：`./cli.sh make:model NoteModel`、`./cli.sh make:dao NoteDAO`。
3. 生成 Service：`./cli.sh make:service NoteService --dao NoteDAO`。
4. 编写 `src/schemas/note_schema.py` 与 `src/controllers/note_controller.py`，在 Controller 中设置 `prefix`，如 `/api/note`。Controller 会被自动发现，无需注册。
5. 把 Controller 的 `tags` 登记到 `src/common/contracts.py` 的 `TAG_GROUPS`，运行 `./cli.sh dev:export_openapi`。

模板没有内置登录。接口默认受保护：Controller 要么给出 `authentication`，要么在 `@route(...)` 中写 `public=True`，否则启动失败。接入登录时建一个 Base Controller 声明 `authentication = Depends(...)`，业务 Controller 继承它。

## 上线前确认

- 跨域：API 接受任意来源的浏览器请求。只供自己的前端使用时，在 `src/bootstrap/application.py` 保留 `allow_cross_origin=True`，另加 `cors_origins={"https://你的前端域名"}`。
- 日志：保持 `LOG_PAYLOADS=false`。开启后，密码、令牌和请求正文会原样写入 `runtime/logs/`。
- 反向代理：按实际部署填写 `API_FORWARDED_ALLOW_IPS`，否则客户端 IP 与限流不准。
- 设置 `APP_ENV=production`，关闭在线接口文档。

## 检查与测试

```bash
./cli.sh check:quality --scope all         # 格式、Lint、类型、单测、接口契约
./cli.sh check:integration --scope all     # 用 .env.test 中的服务跑集成测试
```

`--scope` 可选 `app`（默认，项目代码）、`foundation`、`all`。集成测试直接在本机运行，不启动任何服务。把要测试的服务写进 `.env.test`，格式同 `.env`，有哪个填哪个；缺少服务的用例会跳过，不会改用 `.env`。

- 数据库：填写 `DRIVER=postgresql` 或 `DRIVER=mysql` 的连接，也可各填一个；账号需有建库权限。
- Redis、Beanstalkd：填写 `DEFAULT` 连接。
- 测试只使用名为 `test_integration_<随机>` 的临时库、Tube 和 Redis 键，结束后删除；中途强行终止可能留下少量残留。不要填写生产环境。

## 用作新项目

复制目录（不含 `.venv`、`.env`、`runtime` 中的运行文件），再修改 `.env` 的 `APP_NAME` 和 `src/common/contracts.py` 的 `CONTRACT_TITLE`。

Docker 部署时，同一镜像按启动命令承担不同角色；在挂载的 `/app/.env` 中设置 `API_HOST=0.0.0.0`。
